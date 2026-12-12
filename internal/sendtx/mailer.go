package sendtx

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"
)

// FakeMailer is a concurrency-safe in-memory outbound mail provider used by
// the acceptance sample and unit tests. It counts every accepted send per
// draft so tests can prove a draft with 40 concurrent submissions produced
// exactly one outbound message.
type FakeMailer struct {
	// Latency emulates the provider RPC latency. It is slept concurrently
	// (no lock held) so latency scales across parallel requests.
	Latency time.Duration

	mu      sync.Mutex
	calls   map[string]int
	fail    map[string]error
	unknown map[string]bool

	totalCalls atomic.Int64

	// OnSend, when non-nil, is invoked after counting and before the latency
	// wait. It can be used to synchronize the exact send point in tests.
	OnSend func(draft *Draft, callNumber int)
}

// NewFakeMailer creates a fake provider.
func NewFakeMailer() *FakeMailer {
	return &FakeMailer{
		calls:   make(map[string]int),
		fail:    make(map[string]error),
		unknown: make(map[string]bool),
	}
}

// SetFailure makes Send return err for draftID on every call.
func (m *FakeMailer) SetFailure(draftID string, err error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.fail[draftID] = err
}

// SetOutcomeUnknown makes Send return ErrOutcomeUnknown for draftID.
func (m *FakeMailer) SetOutcomeUnknown(draftID string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.unknown[draftID] = true
}

// Send implements MailSender.
func (m *FakeMailer) Send(ctx context.Context, draft *Draft) (string, error) {
	m.totalCalls.Add(1)

	m.mu.Lock()
	m.calls[draft.ID]++
	n := m.calls[draft.ID]
	failErr := m.fail[draft.ID]
	unknown := m.unknown[draft.ID]
	onSend := m.OnSend
	m.mu.Unlock()

	if onSend != nil {
		onSend(draft, n)
	}

	if m.Latency > 0 {
		t := time.NewTimer(m.Latency)
		select {
		case <-ctx.Done():
			t.Stop()
			return "", ctx.Err()
		case <-t.C:
		}
	}

	if unknown {
		return "", fmt.Errorf("%w: simulated provider timeout", ErrOutcomeUnknown)
	}
	if failErr != nil {
		return "", failErr
	}
	// Deterministic provider id that also encodes the per-draft call number;
	// the state machine guarantees n==1 for every draft under contention.
	return fmt.Sprintf("ses-%s-%d", draft.ID, n), nil
}

// Calls returns the number of outbound sends attempted for draftID.
func (m *FakeMailer) Calls(draftID string) int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.calls[draftID]
}

// TotalCalls returns the total number of outbound sends across all drafts.
func (m *FakeMailer) TotalCalls() int64 { return m.totalCalls.Load() }

// CallCounts returns a copy of the per-draft call counts.
func (m *FakeMailer) CallCounts() map[string]int {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make(map[string]int, len(m.calls))
	for k, v := range m.calls {
		out[k] = v
	}
	return out
}
