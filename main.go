package orderedconcurrently

import (
	"container/heap"
	"context"
	"sync"
	"sync/atomic"
)

// Options options for Process
type Options struct {
	PoolSize         int
	OutChannelBuffer int
}

// OrderedOutput is the output channel type from Process
type OrderedOutput struct {
	Value     interface{}
	Remaining func() int
}

// WorkFunction interface
type WorkFunction interface {
	Run(ctx context.Context) interface{}
}

// Process processes work function based on input.
// It Accepts an WorkFunction read channel, work function and concurrent go routine pool size.
// It Returns an interface{} channel.
// If ctx is cancelled, undelivered results are dropped and the channel is closed.
//
// Shutdown converges under all three endings:
//
//   - Input channel closed: every accepted item is run and its result is
//     delivered in submission order before the output channel is closed.
//   - Context cancelled: intake and dispatch stop promptly, no further result
//     is delivered and the output channel is closed without waiting for work
//     that does not observe ctx.
//   - Both happen at nearly the same time: cancellation is authoritative for
//     delivery and the output channel is still closed exactly once.
//
// A slot of the in-flight window is reserved before an item is read from the
// input channel and released only after its ordered result has been handed to
// the output channel. The window capacity equals PoolSize, so the number of
// accepted-but-undelivered items never exceeds PoolSize; a blocked head item
// therefore cannot make the dispatcher swallow input without bound.
func Process(ctx context.Context, inputChan <-chan WorkFunction, options *Options) <-chan OrderedOutput {
	if ctx == nil {
		ctx = context.Background()
	}

	poolSize, outChannelBuffer := 1, 0
	if options != nil {
		if options.PoolSize > 1 {
			poolSize = options.PoolSize
		}
		if options.OutChannelBuffer > 0 {
			outChannelBuffer = options.OutChannelBuffer
		}
	}

	outputChan := make(chan OrderedOutput, outChannelBuffer)
	processChan := make(chan *processInput, poolSize)
	aggregatorChan := make(chan *processInput, poolSize)
	// inFlight is a counting semaphore implemented as a buffered channel of
	// capacity poolSize. The dispatcher sends a token to acquire a slot (and
	// does so BEFORE consuming the next input item); the ordered emitter
	// receives a token after each result is handed to outputChan. Because the
	// channel can hold at most poolSize tokens, at most poolSize items can be
	// reserved/dispatched but not yet delivered at any instant.
	inFlight := make(chan struct{}, poolSize)

	// buffered mirrors outputHeap.Len() so Remaining can be called from the
	// consumer's goroutine without touching the heap.
	var buffered int32

	// The aggregator/emitter is the ONLY goroutine that sends on outputChan
	// and the ONLY owner of its close (the deferred close below runs exactly
	// once, when this single goroutine exits). Every shutdown path therefore
	// closes the output channel exactly once and no send can race a close.
	go func() {
		var current uint64
		outputHeap := &processInputHeap{}
		defer func() {
			close(outputChan)
		}()
		remaining := func() int {
			return int(atomic.LoadInt32(&buffered))
		}

		// flushOrdered emits the contiguous prefix whose order equals current.
		// It reports true when cancellation terminated the flush before every
		// ready item could be handed off.
		flushOrdered := func() bool {
			for {
				top, ok := outputHeap.Peek()
				if !ok || top.order != current {
					return false
				}
				// Observe cancellation before touching the output channel so
				// that a cancelled batch stops delivering as early as possible.
				select {
				case <-ctx.Done():
					return true
				default:
				}
				value := heap.Pop(outputHeap).(*processInput).value
				atomic.StoreInt32(&buffered, int32(outputHeap.Len()))
				select {
				case outputChan <- OrderedOutput{Value: value, Remaining: remaining}:
				case <-ctx.Done():
					return true
				}
				// The result has been delivered: release its in-flight slot.
				<-inFlight
				current++
			}
		}

		for {
			select {
			case item, ok := <-aggregatorChan:
				if !ok {
					// aggregatorChan was closed after all workers exited.
					// Drain the reorder heap to deliver the complete ordered
					// tail on the normal shutdown path; the send still selects
					// on ctx so a cancel racing this close cannot block.
					flushOrdered()
					return
				}
				heap.Push(outputHeap, item)
				atomic.StoreInt32(&buffered, int32(outputHeap.Len()))
				if flushOrdered() {
					return
				}
			case <-ctx.Done():
				// Cancellation path: stop immediately and let the deferred
				// close signal the consumer. Do not wait for stranded workers
				// inside Run; their results are undelivered by contract.
				return
			}
		}
	}()

	poolWg := sync.WaitGroup{}
	poolWg.Add(poolSize)
	// Create a goroutine pool
	for i := 0; i < poolSize; i++ {
		go func() {
			defer poolWg.Done()
			for {
				var input *processInput
				select {
				case <-ctx.Done():
					return
				case input = <-processChan:
					if input == nil {
						// processChan closed and drained.
						return
					}
				}
				// A job that was already queued before cancellation must not
				// start running: stop the undelivered backlog as soon as the
				// cancellation signal is observed.
				if ctx.Err() != nil {
					return
				}
				input.value = input.workFn.Run(ctx)
				input.workFn = nil
				select {
				case aggregatorChan <- input:
				case <-ctx.Done():
					return
				}
			}
		}()
	}

	// Close aggregatorChan only once every worker has exited. A worker's
	// WaitGroup Done is deferred until after its final send attempt, so no
	// send can happen after this close.
	go func() {
		poolWg.Wait()
		close(aggregatorChan)
	}()

	// Dispatcher: the single sender on processChan and its closer.
	go func() {
		defer func() {
			close(processChan)
		}()
		var order uint64
		for {
			// Acquire a window slot before reading from inputChan. This keeps
			// the dispatcher from consuming an extra item that is not backed
			// by a slot while it waits for the window to free.
			select {
			case inFlight <- struct{}{}:
			case <-ctx.Done():
				return
			}

			var work WorkFunction
			var ok bool
			select {
			case work, ok = <-inputChan:
			case <-ctx.Done():
				// The reserved slot is abandoned together with the tearing
				// down pipeline; the semaphore is private to this Process.
				return
			}
			if !ok {
				// Input closed normally: return the unused reservation and
				// let the deferred close of processChan shut the pool down.
				<-inFlight
				return
			}

			select {
			case processChan <- &processInput{workFn: work, order: order}:
			case <-ctx.Done():
				return
			}
			order++
		}
	}()

	return outputChan
}
