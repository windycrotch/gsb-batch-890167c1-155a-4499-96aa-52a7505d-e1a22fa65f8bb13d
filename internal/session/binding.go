package session

import "sync"

// Binding 把一条传输连接与会话名额、角色归属串起来：
//   - Ensure 首次调用占用名额（容量已满返回 ErrCapacity，由网关给出明确拒绝）；
//   - 角色确定后再次调用 Ensure 只做 Claim，把该角色从旧会话转移过来；
//   - 被顶掉的会话通过 Evicted 通知连接收尾，而不是静默丢失；
//   - Close 在连接结束时释放名额，随后容量立即可用。
//
// Binding 自身只做状态持有，不写网络；收尾由持有连接的一侧执行。
type Binding struct {
	mgr    *Manager
	remote string

	mu       sync.Mutex
	current  *Session
	evicted  chan string
	closed   chan struct{}
	closeOne sync.Once
	watching bool
}

func NewBinding(mgr *Manager, remote string) *Binding {
	return &Binding{mgr: mgr, remote: remote, evicted: make(chan string, 1), closed: make(chan struct{})}
}

// Evicted 在会话被顶掉时收到一次原因；连接应写出踢人提示后关闭。
func (b *Binding) Evicted() <-chan string { return b.evicted }

// Closed 在 Close 后关闭，供 watcher 退出，避免每条连接遗留一个 goroutine。
func (b *Binding) Closed() <-chan struct{} { return b.closed }

// Ensure 保证当前连接持有名额，并在 avatarKey 非空时把角色归属转到本会话。
// 返回 ErrCapacity 表示此刻没有名额，调用方必须给出明确拒绝结果。
func (b *Binding) Ensure(avatarKey string) (Session, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.current != nil {
		if avatarKey != "" {
			b.mgr.Claim(b.current.ID, avatarKey)
		}
		return *b.current, nil
	}
	s, err := b.mgr.Acquire(b.remote, avatarKey)
	if err != nil {
		return Session{}, err
	}
	b.current = &s
	if !b.watching {
		b.watching = true
		go b.watch(s)
	}
	return s, nil
}

// watch 等待当前会话被顶掉或 Binding 关闭；被顶掉时发出通知。
func (b *Binding) watch(s Session) {
	select {
	case <-s.Done():
	case <-b.closed:
		return
	}
	reason := s.KickReason()
	if reason == "" {
		return
	}
	b.mu.Lock()
	current := b.current
	b.mu.Unlock()
	if current == nil || current.ID != s.ID {
		return
	}
	select {
	case b.evicted <- reason:
	default:
	}
}

// Touched 刷新会话活跃时间，供管理端空闲回收判定。
func (b *Binding) Touched() {
	b.mu.Lock()
	s := b.current
	b.mu.Unlock()
	if s != nil {
		b.mgr.Touch(s.ID)
	}
}

// Close 释放会话名额；重复调用安全。
func (b *Binding) Close() {
	b.closeOne.Do(func() { close(b.closed) })
	b.mu.Lock()
	s := b.current
	b.current = nil
	b.mu.Unlock()
	if s != nil {
		b.mgr.Remove(s.ID)
	}
}

// ID 返回当前会话 ID（未占位时为空），测试与日志使用。
func (b *Binding) ID() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.current == nil {
		return ""
	}
	return b.current.ID
}
