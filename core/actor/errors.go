package actor

import (
	"errors"
	"time"
)

// Sentinel errors describing the actor shutdown/drain boundary.
//
// Callers can use errors.Is to distinguish a rejected delivery or an aborted
// reentrant call from ordinary business errors.
var (
	// ErrActorMailboxClosed is returned by Received (and by ReenterCall) once
	// the actor has entered the shutdown boundary and no longer accepts new
	// external deliveries.
	ErrActorMailboxClosed = errors.New("braid actor mailbox closed")

	// ErrReenterDrainAborted is the terminal error assigned to an in-flight
	// ReenterCall whose result could not be processed before the actor's drain
	// window elapsed. It guarantees the caller's future always settles.
	ErrReenterDrainAborted = errors.New("braid reenter call aborted: actor draining and drain window elapsed")
)

// defaultDrainWindow bounds how long an exiting actor waits for already queued
// messages and in-flight ReenterCalls to reach a terminal state. The fast path
// (empty queues, no in-flight calls) completes immediately; the window only
// binds stuck/long-running calls so node shutdown never drifts to the old
// ten-second force close.
const defaultDrainWindow = 2 * time.Second
