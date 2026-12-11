package actor

import (
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
)

// TimerInfo is the runtime handle of an actor timer.
//
// The timer goroutine only produces TimerInfo values onto the actor's
// timerChan; the actual callback is executed on the actor's message loop, so
// timer callbacks are serialized with message handling and never run after the
// actor has left the active state.
type TimerInfo struct {
	ID       string
	dueTime  time.Duration
	interval time.Duration
	callback func(interface{}) error
	args     interface{}

	active   atomic.Bool  // 使用原子操作保证线程安全
	nextTick atomic.Value // 下次触发时间

	tickMu   sync.Mutex
	ticker   *time.Ticker
	stopOnce sync.Once
	stopCh   chan struct{} // closed when the timer is stopped (CancelTimer or actor exit)
}

func (t *TimerInfo) Stop() bool {
	if !t.active.CompareAndSwap(true, false) {
		return false
	}

	t.tickMu.Lock()
	if t.ticker != nil {
		t.ticker.Stop()
	}
	t.tickMu.Unlock()

	t.stopOnce.Do(func() {
		close(t.stopCh)
	})
	return true
}

func (t *TimerInfo) Reset(interval time.Duration) bool {
	if interval > 0 {
		// 如果 interval 和 t.interval 相同，则不处理
		if t.interval == interval {
			return true
		}
		t.interval = interval
	}
	if t.interval <= 0 {
		return false
	}

	t.active.Store(true)
	t.nextTick.Store(time.Now().Add(t.interval))

	t.tickMu.Lock()
	defer t.tickMu.Unlock()
	if t.ticker == nil {
		t.ticker = time.NewTicker(t.interval)
	} else {
		t.ticker.Reset(t.interval)
	}
	return true
}

func (t *TimerInfo) IsActive() bool {
	return t.active.Load()
}

func (t *TimerInfo) Interval() time.Duration {
	return t.interval
}

func (t *TimerInfo) NextTrigger() time.Time {
	if v := t.nextTick.Load(); v != nil {
		return v.(time.Time)
	}
	return time.Time{}
}

func (t *TimerInfo) Execute() error {
	return t.callback(t.args)
}

func (t *TimerInfo) setTicker(tk *time.Ticker) {
	t.tickMu.Lock()
	t.ticker = tk
	t.tickMu.Unlock()
}

func NewTimerInfo(dueTime, interval time.Duration, callback func(interface{}) error, args interface{}) *TimerInfo {
	t := &TimerInfo{
		ID:       uuid.NewString(),
		dueTime:  dueTime,
		interval: interval,
		callback: callback,
		args:     args,
		stopCh:   make(chan struct{}),
	}
	t.active.Store(true)

	if dueTime != 0 {
		t.nextTick.Store(time.Now().Add(dueTime))
	} else {
		t.nextTick.Store(time.Now().Add(interval))
	}

	return t
}
