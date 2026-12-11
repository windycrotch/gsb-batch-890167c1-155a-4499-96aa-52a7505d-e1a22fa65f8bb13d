// Package session 管游戏网关的会话名额与角色归属。
//
// 两类约束必须由同一把锁原子判定，否则并发登入/重连会出现名额泄漏或同一角色被
// 两个连接同时持有：
//   - 连接容量：已登记会话数不得超过上限；
//   - 角色归属：同一角色标识同时只能有一个会话，新的登入/重连会顶掉旧会话。
//
// Acquire/Claim/Remove 都在同一临界区内完成名额与归属变更；被顶掉的会话通过
// Done 通道通知其持有者主动收尾（写出 on_kick_avatar 后关闭），而不是静默丢失。
package session

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"sync"
	"sync/atomic"
	"time"
)

var ErrCapacity = errors.New("session capacity reached")

// 顶掉原因：网关据此选择踢人类型与日志，不影响容量判定。
const (
	KickDuplicate = "duplicate" // 同一角色在另一连接登入
	KickReconnect = "reconnect" // 同一角色携带凭据重连
	KickIdle      = "idle"      // 管理端按空闲期限回收
)

type sessionState struct {
	done   chan struct{}
	reason atomic.Pointer[string]
}

type Session struct {
	ID       string
	Created  time.Time
	Touched  time.Time
	ClientIP string

	state *sessionState
}

// Done 在被顶掉或回收时关闭；持有者应尽快结束连接。
func (s Session) Done() <-chan struct{} {
	if s.state == nil {
		// 零值会话永远阻塞，调用方以 select 与自己的退出信号组合。
		return nil
	}
	return s.state.done
}

// KickReason 返回顶掉原因；空串表示会话未被顶掉。
func (s Session) KickReason() string {
	if s.state == nil {
		return ""
	}
	if reason := s.state.reason.Load(); reason != nil {
		return *reason
	}
	return ""
}

type Manager struct {
	mu       sync.Mutex
	max      int
	sessions map[string]Session
	// claims 记录角色标识到当前持有会话，保证同一角色只有一个活连接。
	claims map[string]string
}

func NewManager(max int) *Manager {
	if max < 1 {
		max = 1
	}
	return &Manager{max: max, sessions: make(map[string]Session, max), claims: make(map[string]string)}
}

// New 仅登记会话名额，不绑定角色；保留给登录服务与管理接口。
func (m *Manager) New(clientIP string) (Session, error) {
	return m.Acquire(clientIP, "")
}

// Acquire 原子地顶掉同角色旧会话并占用一个名额。
// avatarKey 为空表示身份尚未确定（新连接的 connect_server 阶段）。
// 容量已满时返回 ErrCapacity，调用方必须给出明确拒绝结果。
func (m *Manager) Acquire(clientIP, avatarKey string) (Session, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if avatarKey != "" {
		// 仅当确实存在同角色旧会话时才顶掉它：这是一种"替换"，名额净变化为 0，
		// 因此随后必然能占位，绝不会出现"踢掉旧会话却仍因满额被拒"的误伤。
		// 若无同角色旧会话且已满额，则不驱逐任何会话，直接明确拒绝。
		if _, held := m.claims[avatarKey]; held {
			m.evictLocked(avatarKey, KickReconnect)
		}
	}
	if len(m.sessions) >= m.max {
		return Session{}, ErrCapacity
	}
	var raw [16]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return Session{}, err
	}
	now := time.Now().UTC()
	s := Session{
		ID:       hex.EncodeToString(raw[:]),
		Created:  now,
		Touched:  now,
		ClientIP: clientIP,
		state:    &sessionState{done: make(chan struct{})},
	}
	m.sessions[s.ID] = s
	if avatarKey != "" {
		m.claims[avatarKey] = s.ID
	}
	return s, nil
}

// Claim 把已鉴权角色绑定到会话，并顶掉此前持有该角色的会话。
// 返回被顶掉的会话，空表示此前没有其它持有者。名额不变。
func (m *Manager) Claim(id, avatarKey string) (Session, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if avatarKey == "" {
		return Session{}, false
	}
	if _, ok := m.sessions[id]; !ok {
		return Session{}, false
	}
	if prev, ok := m.claims[avatarKey]; ok && prev != id {
		old, evicted := m.removeLocked(prev, KickDuplicate)
		m.claims[avatarKey] = id
		return old, evicted
	}
	m.claims[avatarKey] = id
	return Session{}, false
}

func (m *Manager) Touch(id string) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	s, ok := m.sessions[id]
	if !ok {
		return false
	}
	s.Touched = time.Now().UTC()
	m.sessions[id] = s
	return true
}

func (m *Manager) Remove(id string) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	_, removed := m.removeLocked(id, "")
	return removed
}

func (m *Manager) Len() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.sessions)
}

// ExpireIdle 回收超期会话并通知其持有者退出；返回回收数量。
func (m *Manager) ExpireIdle(before time.Time) int {
	m.mu.Lock()
	defer m.mu.Unlock()
	removed := 0
	for id, s := range m.sessions {
		if s.Touched.Before(before) {
			if _, ok := m.removeLocked(id, KickIdle); ok {
				removed++
			}
		}
	}
	return removed
}

// removeLocked 删除会话并清理归属；reason 非空时关闭 Done 通知持有者。
func (m *Manager) removeLocked(id, reason string) (Session, bool) {
	s, ok := m.sessions[id]
	if !ok {
		return Session{}, false
	}
	delete(m.sessions, id)
	for key, owner := range m.claims {
		if owner == id {
			delete(m.claims, key)
		}
	}
	if reason != "" {
		reasonCopy := reason
		s.state.reason.Store(&reasonCopy)
		close(s.state.done)
	}
	return s, true
}

func (m *Manager) evictLocked(avatarKey, reason string) {
	if id, ok := m.claims[avatarKey]; ok {
		m.removeLocked(id, reason)
	}
}
