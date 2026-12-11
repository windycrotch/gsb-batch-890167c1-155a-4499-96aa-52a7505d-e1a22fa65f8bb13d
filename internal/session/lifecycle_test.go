package session

import (
	"sync"
	"testing"
	"time"
)

// 容量已满必须显式报 ErrCapacity，释放后立即可再次占用（无泄漏）。
func TestCapacityIsReleasedOnRemove(t *testing.T) {
	m := NewManager(2)
	a, err := m.Acquire("ip-a", "")
	if err != nil {
		t.Fatal(err)
	}
	if _, err = m.Acquire("ip-b", ""); err != nil {
		t.Fatal(err)
	}
	if _, err = m.Acquire("ip-c", ""); err != ErrCapacity {
		t.Fatalf("满额应返回 ErrCapacity，实际 %v", err)
	}
	m.Remove(a.ID)
	if got := m.Len(); got != 1 {
		t.Fatalf("移除后名额未释放：len=%d", got)
	}
	if _, err = m.Acquire("ip-c", ""); err != nil {
		t.Fatalf("释放后应能进入：%v", err)
	}
}

// 同一角色重连必须顶掉旧会话，不因旧会话仍占名额而被拒。
func TestReconnectSameAvatarEvictsOldSession(t *testing.T) {
	m := NewManager(1)
	old, err := m.Acquire("ip-a", "avatar-1")
	if err != nil {
		t.Fatal(err)
	}
	// 容量=1，但同角色重连应先顶掉旧会话再占用。
	fresh, err := m.Acquire("ip-a", "avatar-1")
	if err != nil {
		t.Fatalf("同角色重连被容量拒绝：%v", err)
	}
	if fresh.ID == old.ID {
		t.Fatal("重连未生成新会话")
	}
	if m.Len() != 1 {
		t.Fatalf("顶掉后名额应仍为1，实际 %d", m.Len())
	}
	select {
	case <-old.Done():
	case <-time.After(time.Second):
		t.Fatal("旧会话未被通知顶掉")
	}
	if old.KickReason() != KickReconnect {
		t.Fatalf("顶掉原因应为重连，实际 %q", old.KickReason())
	}
}

// 重复登入（不同 DeviceID、同一角色）也顶掉旧会话，原因可区分。
func TestClaimMovesOwnershipAndEvicts(t *testing.T) {
	m := NewManager(4)
	first, err := m.Acquire("ip-a", "avatar-7")
	if err != nil {
		t.Fatal(err)
	}
	second, err := m.Acquire("ip-b", "")
	if err != nil {
		t.Fatal(err)
	}
	evicted, ok := m.Claim(second.ID, "avatar-7")
	if !ok || evicted.ID != first.ID {
		t.Fatalf("Claim 未返回旧会话：ok=%v evicted=%+v", ok, evicted)
	}
	select {
	case <-first.Done():
	default:
		t.Fatal("Claim 后旧会话未被通知")
	}
	// 旧会话被顶掉即退出，其名额随之释放，只剩新会话占用。
	if m.Len() != 1 {
		t.Fatalf("顶掉旧会话后名额应为1，实际 %d", m.Len())
	}
	// 再次 Claim 同一拥有者应幂等。
	if _, ok := m.Claim(second.ID, "avatar-7"); ok {
		t.Fatal("重复 Claim 不应再顶掉自己")
	}
}

// 空闲回收也释放归属，之后同一角色可正常占用。
func TestExpireIdleClearsClaim(t *testing.T) {
	m := NewManager(1)
	s, err := m.Acquire("ip", "avatar-x")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := m.Acquire("ip", "avatar-x"); err != nil {
		t.Fatal("同角色重连失败")
	}
	// 让唯一会话超期。
	if removed := m.ExpireIdle(time.Now().Add(time.Hour)); removed != 1 {
		t.Fatalf("过期会话未回收：%d", removed)
	}
	if m.Len() != 0 {
		t.Fatalf("过期后名额应清零：%d", m.Len())
	}
	if _, ok := m.claims["avatar-x"]; ok {
		t.Fatal("过期后角色归属未清理")
	}
	_ = s
}

// 满额且无同角色旧会话时，新角色重连不得误踢他人再被拒。
func TestAcquireDoesNotEvictUnrelatedWhenFull(t *testing.T) {
	m := NewManager(1)
	holder, err := m.Acquire("ip", "avatar-occupied")
	if err != nil {
		t.Fatal(err)
	}
	// 另一个角色尝试重连：不得顶掉 avatar-occupied。
	if _, err := m.Acquire("ip", "avatar-new"); err != ErrCapacity {
		t.Fatalf("满额应拒绝无关角色，实际 %v", err)
	}
	select {
	case <-holder.Done():
		t.Fatal("无关角色被误踢下线")
	default:
	}
	if m.Len() != 1 {
		t.Fatalf("误踢后名额错误：%d", m.Len())
	}
}

// 并发建立/释放不应泄漏名额，也不应超出上限。
func TestConcurrentAcquireReleaseNoLeak(t *testing.T) {
	m := NewManager(8)
	var wg sync.WaitGroup
	for i := 0; i < 64; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			key := ""
			if i%3 == 0 {
				key = "avatar-" + string(rune('a'+i%5))
			}
			s, err := m.Acquire("ip", key)
			if err != nil {
				if err != ErrCapacity {
					t.Errorf("意外错误：%v", err)
				}
				return
			}
			m.Touch(s.ID)
			m.Remove(s.ID)
		}(i)
	}
	wg.Wait()
	if m.Len() != 0 {
		t.Fatalf("并发后名额泄漏：%d", m.Len())
	}
	if len(m.claims) != 0 {
		t.Fatalf("并发后归属泄漏：%v", m.claims)
	}
}
