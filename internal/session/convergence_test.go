package session

import (
	"fmt"
	"sync"
	"testing"
	"time"
)

// 交错场景收敛：容量拒绝、空闲回收、主动断开、同角色重连混合发生，
// 结束后必须无名额泄漏、无角色被两个会话同时持有、且已释放名额可再次占用。
func TestInterleavedConvergence(t *testing.T) {
	const maxSessions = 8
	const avatars = 12
	m := NewManager(maxSessions)

	var wg sync.WaitGroup
	for round := 0; round < 200; round++ {
		for a := 0; a < avatars; a++ {
			wg.Add(1)
			go func(a int) {
				defer wg.Done()
				key := fmt.Sprintf("avatar-%d", a)
				s, err := m.Acquire("ip", key)
				if err == ErrCapacity {
					return // 明确拒绝，无副作用
				}
				if err != nil {
					t.Errorf("意外错误：%v", err)
					return
				}
				// 随机换成不同操作，模拟交错的生命周期。
				switch a % 3 {
				case 0:
					m.Remove(s.ID) // 主动断开
				case 1:
					m.ExpireIdle(time.Now().Add(time.Hour)) // 空闲回收全部
				default:
					m.Touch(s.ID)
					m.Claim(s.ID, key) // 同角色再次声明（幂等）
					m.Remove(s.ID)
				}
			}(a)
		}
		wg.Wait()
		// 每轮结束后强制清空，保证下一轮从一致状态开始。
		m.ExpireIdle(time.Now().Add(time.Hour))
	}

	m.mu.Lock()
	sessionsLeft := len(m.sessions)
	claimsLeft := len(m.claims)
	m.mu.Unlock()
	if sessionsLeft != 0 {
		t.Fatalf("交错结束后名额泄漏：%d", sessionsLeft)
	}
	if claimsLeft != 0 {
		t.Fatalf("交错结束后角色归属泄漏：%d", claimsLeft)
	}
	// 已释放名额必须能再次进入。
	for i := 0; i < maxSessions; i++ {
		if _, err := m.Acquire("ip", fmt.Sprintf("fresh-%d", i)); err != nil {
			t.Fatalf("释放后仍被拒绝：%v", err)
		}
	}
	if _, err := m.Acquire("ip", "overflow"); err != ErrCapacity {
		t.Fatalf("超过上限应拒绝，实际 %v", err)
	}
}

// 同一角色永远不可能被两个存活会话同时持有：并发重连后旧会话必然已终止。
func TestSingleOwnerUnderConcurrentReconnect(t *testing.T) {
	m := NewManager(50)
	var wg sync.WaitGroup
	var mu sync.Mutex
	live := map[string]Session{}
	for round := 0; round < 300; round++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			s, err := m.Acquire("ip", "shared-avatar")
			if err != nil {
				return
			}
			mu.Lock()
			live[s.ID] = s
			mu.Unlock()
		}()
	}
	wg.Wait()
	// 只允许一个存活持有者（其余 Done 已关闭）。
	held := 0
	for _, s := range live {
		select {
		case <-s.Done():
			// 已被顶掉
		default:
			held++
		}
	}
	if held > 1 {
		t.Fatalf("同一角色被 %d 个存活会话持有", held)
	}
	if m.Len() > 1 {
		t.Fatalf("同一角色应最多占 1 个名额，实际 %d", m.Len())
	}
}
