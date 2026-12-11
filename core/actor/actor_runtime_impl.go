package actor

import (
	"context"
	"fmt"
	"reflect"
	"runtime/debug"
	"sync"
	"sync/atomic"
	"time"

	"github.com/pojol/braid/core"
	"github.com/pojol/braid/core/node"
	"github.com/pojol/braid/lib/log"
	"github.com/pojol/braid/lib/mpsc"
	"github.com/pojol/braid/lib/pubsub"
	"github.com/pojol/braid/router/msg"
)

type RecoveryFunc func(interface{})
type EventHandler func(*msg.Wrapper) error

type systemKey struct{}
type actorKey struct{}

// Actor lifecycle states (atomic).
const (
	// actorStateActive: normal operation, external deliveries are accepted.
	actorStateActive int32 = 0
	// actorStateStopping: Exit has been signaled. External deliveries are
	// rejected; already queued messages and internal reenter results are still
	// drained within the drain window.
	actorStateStopping int32 = 1
	// actorStateStopped: the message loop has exited and the mailbox boundary
	// is sealed. No queue writes are accepted anymore.
	actorStateStopped int32 = 2
)

type Runtime struct {
	Id           string
	Ty           string
	Sys          core.ISystem
	q            *mpsc.Queue
	reenterQueue *mpsc.Queue

	// state is the actor lifecycle state (see actorState* constants).
	state int32

	// stopCh is closed exactly once when Exit begins. It broadcasts the
	// shutdown signal to the message loop and every timer goroutine.
	stopCh chan struct{}
	// loopDone is closed exactly once when the update() goroutine returns.
	loopDone chan struct{}

	exitOnce      sync.Once
	timerStopOnce sync.Once
	timersDone    chan struct{}

	// acceptMu serializes the "check state -> enqueue" critical sections of
	// external deliveries (Received) and internal reenter result delivery
	// against the final mailbox seal. It is never held while business handlers
	// execute.
	acceptMu sync.RWMutex

	chains   map[string]core.IChain
	recovery RecoveryFunc
	actorCtx *actorContext

	timers    map[core.ITimer]struct{}
	timersMu  sync.Mutex
	timerChan chan core.ITimer
	timerWg   sync.WaitGroup

	// reenter tracking for shutdown draining.
	reenterInflight atomic.Int64
	reenterMu       sync.Mutex
	reenterActive   map[*reenterSlot]struct{}
	// drainWake is a level-triggered kick (capacity 1, non-blocking send) that
	// wakes the drain loop when a reenter result is enqueued or settled.
	drainWake chan struct{}

	// DrainWindow bounds the graceful drain. Zero means defaultDrainWindow.
	// It is exported so embedders/tests can tighten the boundary.
	DrainWindow time.Duration
}

func (a *Runtime) Type() string {
	return a.Ty
}

func (a *Runtime) ID() string {
	return a.Id
}

func (a *Runtime) Init(ctx context.Context) {
	a.q = mpsc.New()
	a.reenterQueue = mpsc.New()
	atomic.StoreInt32(&a.state, actorStateActive)
	a.stopCh = make(chan struct{})
	a.loopDone = make(chan struct{})
	a.timersDone = make(chan struct{})
	a.drainWake = make(chan struct{}, 1)
	a.chains = make(map[string]core.IChain)
	a.recovery = defaultRecovery
	a.actorCtx = &actorContext{
		ctx: ctx,
	}

	a.actorCtx.ctx = context.WithValue(a.actorCtx.ctx, systemKey{}, a.Sys)
	a.actorCtx.ctx = context.WithValue(a.actorCtx.ctx, actorKey{}, a)

	a.timers = make(map[core.ITimer]struct{})
	a.timerChan = make(chan core.ITimer, 1024)
	a.reenterActive = make(map[*reenterSlot]struct{})

	go a.update()
}

func defaultRecovery(r interface{}) {
	log.WarnF("[braid.actor] Recovered from panic: %v\nStack trace:\n%s\n", r, debug.Stack())
}

func (a *Runtime) Context() core.ActorContext {
	return a.actorCtx
}

func (a *Runtime) OnEvent(ev string, chainFunc func(ctx core.ActorContext) core.IChain) error {
	if _, exists := a.chains[ev]; exists {
		return fmt.Errorf("actor: repeat register event %v", ev)
	}
	a.chains[ev] = chainFunc(a.actorCtx)
	return nil
}

// OnTimer register timer
//
//	dueTime: Delay time before starting the timer (in milliseconds). If 0, starts immediately
//	interval: Time interval between executions (in milliseconds). If 0, executes only once
//	f: Callback function
//	args: Arguments for the callback function
func (a *Runtime) OnTimer(dueTime int64, interval int64, f func(interface{}) error, args interface{}) core.ITimer {
	info := NewTimerInfo(
		time.Duration(dueTime)*time.Millisecond,
		time.Duration(interval)*time.Millisecond,
		f, args)

	a.timersMu.Lock()
	a.timers[info] = struct{}{}
	a.timersMu.Unlock()

	a.timerWg.Add(1)
	go a.runTimer(info)

	return info
}

// runTimer owns the timer's producer goroutine. It never executes business
// logic itself: it only delivers TimerInfo to the actor loop, where the
// callback runs serialized with messages. Every wait/delivery is selectable on
// the timer's own stop channel and the actor shutdown channel, so the
// goroutine always exits promptly on cancel or actor exit.
func (a *Runtime) runTimer(info *TimerInfo) {
	defer a.timerWg.Done()

	// Initial delayed trigger (interruptible by cancel/exit).
	if info.dueTime > 0 {
		d := time.NewTimer(info.dueTime)
		select {
		case <-d.C:
		case <-info.stopCh:
			d.Stop()
			return
		case <-a.stopCh:
			d.Stop()
			return
		}
		if !a.deliverTimer(info) {
			return
		}
	}

	// interval <= 0 means a one-shot timer.
	if info.interval <= 0 {
		if info.dueTime <= 0 {
			a.deliverTimer(info)
		}
		return
	}

	ticker := time.NewTicker(info.interval)
	info.setTicker(ticker)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			if !a.deliverTimer(info) {
				return
			}
		case <-info.stopCh:
			return
		case <-a.stopCh:
			return
		}
	}
}

// deliverTimer hands the timer firing to the actor loop. It returns false when
// the timer/actor is stopping and the delivery must be abandoned.
func (a *Runtime) deliverTimer(info *TimerInfo) bool {
	select {
	case a.timerChan <- info:
		return true
	case <-info.stopCh:
		return false
	case <-a.stopCh:
		return false
	}
}

func (a *Runtime) CancelTimer(t core.ITimer) {
	if t == nil {
		return
	}

	log.InfoF("[braid.timer] %v timer cancel", a.Id)

	t.Stop()

	a.timersMu.Lock()
	delete(a.timers, t)
	a.timersMu.Unlock()
}

// Sub subscribes to a message
//
//	If this is the first subscription to this topic, opts will take effect (you can set some options for the topic, such as ttl)
//	topic: A subject that contains a group of channels (e.g., if topic = offline messages, channel = actorId, then each actor can get its own offline messages in this topic)
//	channel: Represents different categories within a topic
//	callback: Callback function for successful subscription
func (a *Runtime) Sub(topic string, channel string, callback func(ctx core.ActorContext) core.IChain, opts ...pubsub.TopicOption) error {

	ch, err := a.Sys.Sub(topic, channel, opts...)
	if err != nil {
		return fmt.Errorf("failed to subscribe to topic %s: %w", topic, err)
	}

	ch.Arrived(a.q)

	a.OnEvent(channel, callback)

	return nil
}

func (a *Runtime) Call(idOrSymbol, actorType, event string, mw *msg.Wrapper) error {

	if mw.Req.Header.OrgActorID == "" { // Only record the original sender
		mw.Req.Header.OrgActorID = a.Id
		mw.Req.Header.OrgActorType = a.Ty
	}

	// Updated to the latest value on each call
	mw.Req.Header.PrevActorType = a.Ty

	return a.Sys.Call(idOrSymbol, actorType, event, mw)
}

// Received delivers an external message into the actor mailbox.
//
// Once Exit has moved the actor to actorStateStopping (or the loop has sealed
// the mailbox at actorStateStopped), every new external delivery is rejected
// with an error wrapping ErrActorMailboxClosed instead of being silently
// dropped. Deliveries that passed the boundary check before the shutdown
// transition are already linked into q and are guaranteed to be drained.
func (a *Runtime) Received(mw *msg.Wrapper) error {
	if mw != nil && mw.Req != nil && mw.Req.Header != nil && mw.Req.Header.OrgActorID != "" {
		if mw.Req.Header.OrgActorID == a.Id {
			return node.ErrSelfCall
		}
	}

	a.acceptMu.RLock()
	defer a.acceptMu.RUnlock()

	if atomic.LoadInt32(&a.state) != actorStateActive {
		event := ""
		if mw != nil && mw.Req != nil && mw.Req.Header != nil {
			event = mw.Req.Header.Event
		}
		log.WarnF("actor %v is closed, message %v will be rejected", a.Id, event)
		return fmt.Errorf("%w: actor %s rejected event %s", ErrActorMailboxClosed, a.Id, event)
	}

	mw.GetWg().Add(1)
	a.q.Push(mw)

	return nil
}

// ReenterCall initiates an asynchronous reentrant call whose terminal result is
// delivered back through this actor's reenterQueue and processed by the actor
// loop. The returned Future is always settled exactly once:
//
//   - on the normal path the target result/error is applied to the original
//     wrapper and the future completes;
//   - if the actor exits while the call is still in flight, the drain boundary
//     either lets the result be processed inside the drain window or completes
//     the future with ErrReenterDrainAborted, so callers never wait forever.
func (a *Runtime) ReenterCall(idOrSymbol, actorType, event string, rmw *msg.Wrapper) core.IFuture {
	if rmw.Req.Header.OrgActorID == "" {
		rmw.Req.Header.OrgActorID = a.Id
		rmw.Req.Header.OrgActorType = a.Ty
	}
	rmw.Req.Header.PrevActorType = a.Ty

	reenterFuture := NewFuture()

	// Registration and the active-state check share the acceptance lock with
	// Received and the final mailbox seal. A call started after the boundary
	// is rejected immediately with a recognizable error.
	a.acceptMu.RLock()
	if atomic.LoadInt32(&a.state) != actorStateActive {
		a.acceptMu.RUnlock()
		reenterFuture.Complete(&msg.Wrapper{
			Ctx: rmw.Ctx,
			Err: fmt.Errorf("%w: actor %s", ErrActorMailboxClosed, a.Id),
		})
		return reenterFuture
	}

	slot := &reenterSlot{future: reenterFuture, rmw: rmw}
	a.reenterMu.Lock()
	a.reenterActive[slot] = struct{}{}
	a.reenterMu.Unlock()
	a.reenterInflight.Add(1)
	a.acceptMu.RUnlock()

	deadline, ok := rmw.Ctx.Deadline()
	var timeout time.Duration
	if ok {
		timeout = time.Until(deadline)
	} else {
		timeout = 30 * time.Second
	}
	if timeout <= 0 {
		timeout = time.Millisecond
	}

	callCtx, cancel := context.WithTimeout(context.Background(), timeout)

	// Parent-context cancellation is routed through the same terminal delivery
	// path as the call result so accounting and settlement stay centralized.
	go func() {
		select {
		case <-rmw.Ctx.Done():
			log.WarnF("[ReenterCall] Context canceled: %v", rmw.Ctx.Err())
			cancel()
			a.deliverReenterResult(slot, &msg.Wrapper{Ctx: rmw.Ctx, Err: rmw.Ctx.Err()})
		case <-reenterFuture.done:
		}
	}()

	go func() {
		defer cancel()
		log.InfoF("[ReenterCall] Starting call to %s.%s", actorType, event)

		swappedWrapper := msg.Swap(rmw)

		err := a.Sys.Call(idOrSymbol, actorType, event, swappedWrapper)
		if err != nil {
			a.deliverReenterResult(slot, &msg.Wrapper{Ctx: callCtx, Err: err})
			return
		}

		a.deliverReenterResult(slot, swappedWrapper)
	}()

	return reenterFuture
}

// deliverReenterResult hands a terminal reenter outcome to the actor loop via
// the internal reenterQueue. It is safe to call from the call/cancel goroutines.
//
// Exactly one terminal outcome per slot is enqueued (the call goroutine and
// the context watcher may race). Once the mailbox is sealed the outcome is
// applied directly to the future; the drain abort may already have completed
// it, in which case Future.Complete is an idempotent no-op.
func (a *Runtime) deliverReenterResult(slot *reenterSlot, mw *msg.Wrapper) {
	if !slot.delivered.CompareAndSwap(false, true) {
		return
	}

	a.acceptMu.RLock()
	defer a.acceptMu.RUnlock()

	if atomic.LoadInt32(&a.state) == actorStateStopped {
		slot.future.Complete(mw)
		return
	}

	reenterMsg := &reenterMessage{
		slot: slot,
		msg:  mw,
		action: func(ret *msg.Wrapper) error {
			defer func() {
				if r := recover(); r != nil {
					log.ErrorF("panic in ReenterCall: %v", r)
					slot.rmw.Err = fmt.Errorf("panic in ReenterCall: %v", r)
					slot.future.Complete(slot.rmw)
				}
			}()

			if ret != nil && ret.Err != nil {
				slot.rmw.Err = ret.Err
				slot.future.Complete(slot.rmw)
				return ret.Err
			}

			slot.rmw.Res = ret.Res
			slot.future.Complete(slot.rmw)
			return nil
		},
	}

	a.reenterQueue.Push(reenterMsg)
	a.signalDrain()
}

func (a *Runtime) signalDrain() {
	select {
	case a.drainWake <- struct{}{}:
	default:
	}
}

// update is the single actor message-processing goroutine.
func (a *Runtime) update() {
	defer close(a.loopDone)

	for {
		select {
		case timerInfo := <-a.timerChan:
			// Once shutdown has started, buffered timer firings must not run
			// business logic.
			if atomic.LoadInt32(&a.state) != actorStateActive {
				continue
			}
			a.executeTimer(timerInfo)

		case <-a.q.C:
			item := a.q.Pop()
			mw, ok := item.(*msg.Wrapper)
			if !ok {
				log.WarnF("actor %v received non-Message type %v", a.Id, reflect.TypeOf(item))
				continue
			}
			a.handleMessage(mw)

		case <-a.reenterQueue.C:
			item := a.reenterQueue.Pop()
			a.handleReenterItem(item)

		case <-a.stopCh:
			a.runDrain()
			return
		}
	}
}

func (a *Runtime) executeTimer(timerInfo core.ITimer) {
	func() {
		defer func() {
			if r := recover(); r != nil {
				a.recovery(r)
			}
		}()

		if err := timerInfo.Execute(); err != nil {
			log.WarnF("actor %v timer callback error: %v", a.Id, err)
		}
	}()
}

func (a *Runtime) handleMessage(mw *msg.Wrapper) {
	func() {
		defer func() {
			if r := recover(); r != nil {
				a.recovery(r)
			}

			mw.GetWg().Done()
		}()

		if chain, ok := a.chains[mw.Req.Header.Event]; ok {
			if err := chain.Execute(mw); err != nil {
				log.WarnF("actor %v event %v execute err %v", a.Id, mw.Req.Header.Event, err)
			}
		} else {
			log.WarnF("actor %v No handlers for message type: %s", a.Id, mw.Req.Header.Event)
		}
	}()
}

func (a *Runtime) handleReenterItem(item interface{}) {
	reenterMsg, ok := item.(*reenterMessage)
	if !ok {
		log.WarnF("actor %v received non-reenter type %v", a.Id, reflect.TypeOf(item))
		return
	}

	func() {
		defer func() {
			if r := recover(); r != nil {
				a.recovery(r)
			}
		}()

		if reenterMsg.action != nil {
			if mw, ok := reenterMsg.msg.(*msg.Wrapper); ok {
				reenterMsg.action(mw)
			} else {
				log.WarnF("actor %v reenter message has unexpected payload type %T", a.Id, reenterMsg.msg)
			}
		}
	}()

	if reenterMsg.slot != nil {
		a.reenterMu.Lock()
		delete(a.reenterActive, reenterMsg.slot)
		a.reenterMu.Unlock()
		a.reenterInflight.Add(-1)
		a.signalDrain()
	}
}

// runDrain implements the bounded shutdown drain on the actor loop goroutine.
//
// It keeps consuming already-queued external messages and internal reenter
// results until the mailboxes and in-flight reenter calls are quiescent, or the
// drain window elapses. On timeout every still-pending reenter is completed
// with ErrReenterDrainAborted so callers get a recognizable error instead of
// hanging. The mailbox is then atomically sealed (stateStopped), after which no
// producer can write to the actor's queues.
func (a *Runtime) runDrain() {
	window := a.DrainWindow
	if window <= 0 {
		window = defaultDrainWindow
	}
	deadline := time.NewTimer(window)
	defer deadline.Stop()

	forced := false

	for {
		// Consume everything currently buffered before evaluating the boundary.
		a.pumpQueues()

		if !forced && a.drainQuiescent() && a.sealMailbox(true) {
			log.InfoF("[braid.actor] %s drain completed within window", a.Id)
			return
		}

		if forced {
			// Window elapsed: give every pending reenter a definitive error,
			// flush racing results, and seal the mailbox.
			a.abortPendingReenters(ErrReenterDrainAborted)
			a.pumpQueues()
			if a.queuesEmpty() && a.sealMailbox(false) {
				log.WarnF("[braid.actor] %s drain window %v elapsed; pending reenter calls aborted", a.Id, window)
				return
			}

			select {
			case <-a.drainWake:
			case <-time.After(5 * time.Millisecond):
			}
			continue
		}

		select {
		case <-deadline.C:
			forced = true
		case <-a.drainWake:
		}
	}
}

// pumpQueues processes all items currently available in both mailboxes without
// blocking. It must be called only from the actor loop goroutine.
func (a *Runtime) pumpQueues() {
	for {
		progressed := false

		select {
		case <-a.q.C:
			if item := a.q.Pop(); item != nil {
				if mw, ok := item.(*msg.Wrapper); ok {
					a.handleMessage(mw)
				} else {
					log.WarnF("actor %v received non-Message type %v", a.Id, reflect.TypeOf(item))
				}
				progressed = true
			}
		default:
		}

		select {
		case <-a.reenterQueue.C:
			if item := a.reenterQueue.Pop(); item != nil {
				a.handleReenterItem(item)
				progressed = true
			}
		default:
		}

		if !progressed {
			return
		}
	}
}

func (a *Runtime) queuesEmpty() bool {
	return a.q.Empty() && a.reenterQueue.Empty()
}

func (a *Runtime) drainQuiescent() bool {
	return a.queuesEmpty() && a.reenterInflight.Load() == 0
}

// sealMailbox performs the linearized state transition to actorStateStopped.
//
// Holding acceptMu write lock across the emptiness check and the state store
// excludes every producer's "check state -> enqueue" critical section, so once
// sealed no message can land in a closed mailbox. When requireQuiescent is true
// the seal also waits for all tracked reenter slots to settle.
func (a *Runtime) sealMailbox(requireQuiescent bool) bool {
	a.acceptMu.Lock()
	defer a.acceptMu.Unlock()

	if !a.queuesEmpty() {
		return false
	}
	if requireQuiescent {
		if a.reenterInflight.Load() != 0 {
			return false
		}
		a.reenterMu.Lock()
		active := len(a.reenterActive)
		a.reenterMu.Unlock()
		if active != 0 {
			return false
		}
	}

	atomic.StoreInt32(&a.state, actorStateStopped)
	return true
}

// abortPendingReenters settles all reenter slots that have not yet been
// processed by the loop with the given terminal error. It is called on the
// actor loop goroutine, which is the same goroutine that removes slots in
// handleReenterItem, so no slot can be processed concurrently.
func (a *Runtime) abortPendingReenters(cause error) {
	a.reenterMu.Lock()
	pending := make([]*reenterSlot, 0, len(a.reenterActive))
	for slot := range a.reenterActive {
		pending = append(pending, slot)
	}
	a.reenterActive = make(map[*reenterSlot]struct{})
	a.reenterMu.Unlock()

	for _, slot := range pending {
		errWrapper := &msg.Wrapper{Ctx: slot.rmw.Ctx, Err: cause}
		slot.future.Complete(errWrapper)
	}
}

// Exit signals the actor to stop and blocks until the message loop has finished
// its bounded drain and all timer goroutines have exited.
//
// Exit is safe to call concurrently and repeatedly: the shutdown channels are
// closed at most once and the timer teardown runs once.
func (a *Runtime) Exit() {
	a.exitOnce.Do(func() {
		log.DebugF("[braid.actor] %s exiting state %v remaining msg %v reenter %v",
			a.Id, atomic.LoadInt32(&a.state), a.q.Count(), a.reenterInflight.Load())

		// The acceptance lock makes the transition to "stopping" linearize
		// against any delivery already inside its enqueue critical section.
		a.acceptMu.Lock()
		atomic.StoreInt32(&a.state, actorStateStopping)
		close(a.stopCh)
		a.acceptMu.Unlock()
	})

	// Wait for the update loop to complete the drain and return.
	<-a.loopDone

	a.timerStopOnce.Do(func() {
		a.timersMu.Lock()
		timers := make([]core.ITimer, 0, len(a.timers))
		for t := range a.timers {
			timers = append(timers, t)
		}
		a.timersMu.Unlock()

		for _, t := range timers {
			a.CancelTimer(t)
		}

		// Wait for every timer producer goroutine to actually exit.
		a.timerWg.Wait()
		close(a.timersDone)
	})
	<-a.timersDone

	log.InfoF("[braid.actor] %s has exited", a.Id)
}
