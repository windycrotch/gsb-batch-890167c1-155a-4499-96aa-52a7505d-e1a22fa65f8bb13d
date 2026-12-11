package main

import (
	"context"
	"crypto"
	"crypto/rand"
	"crypto/tls"
	"encoding/hex"
	"errors"
	"fmt"
	"log"
	"sync"
	"time"
)

// Sentinel errors the HTTP layer maps to status codes.
var (
	// ErrShuttingDown means the process is draining and no new signing work is
	// admitted. Callers get an explicit 503 rather than hanging.
	ErrShuttingDown = errors.New("signing service is shutting down")
	// ErrCardUnavailable wraps a failure to obtain a working card session even
	// after the automatic rebuild and one retried operation.
	ErrCardUnavailable = errors.New("smart card is unavailable")
)

// healthProbeTimeout bounds how long a health HTTP request waits for its turn
// at the card. The queue is FIFO and one signature takes a few tens of
// milliseconds, so this is generous; it only prevents a hung card from
// pinning the health endpoint forever.
const healthProbeTimeout = 10 * time.Second

// CardSession is one ready-to-use card context: the long-lived card (module
// plus current session), the selected certificate and the key handle resolved
// for that certificate.
type CardSession struct {
	Card        *card
	Certificate tls.Certificate
	Signer      *cardSigner
}

// CardProvider supplies card sessions to the queue. The production provider
// loads the PKCS#11 module once and rebuilds sessions on it; tests back it with
// a simulated module. Every method is invoked from the single queue worker
// (Open is also called once at startup before the worker starts), so an
// implementation does not need its own locking.
type CardProvider interface {
	// Open returns a session for the first use or after a total reset.
	Open(ctx context.Context) (*CardSession, error)
	// Recover rebuilds a usable session after an operation failed on dead.
	Recover(ctx context.Context, dead *CardSession) (*CardSession, error)
	// Close releases the card (logout, close session, unload module). It is
	// called only after the queue worker has stopped.
	Close()
}

type jobKind int

const (
	signJob jobKind = iota
	healthJob
)

func (k jobKind) String() string {
	switch k {
	case signJob:
		return "sign"
	case healthJob:
		return "health"
	default:
		return "unknown"
	}
}

type jobState string

const (
	jobQueued   jobState = "queued"
	jobRunning  jobState = "running"
	jobDone     jobState = "done"
	jobCanceled jobState = "canceled"
	jobFailed   jobState = "failed"
)

// queueJob is one FIFO queue entry. result is buffered so the worker can
// deliver even when the HTTP handler has already given up on the request.
type queueJob struct {
	seq      uint64
	kind     jobKind
	ctx      context.Context
	digest   []byte
	result   chan jobOutcome
	state    jobState
	enqueued time.Time
}

type jobOutcome struct {
	signature []byte
	healthy   bool
	err       error
}

func (j *queueJob) deliver(outcome jobOutcome) {
	select {
	case j.result <- outcome:
	default:
		// The buffer has capacity one and there is exactly one delivery, so
		// this only happens if a future change breaks the contract.
	}
}

// fifoQueue is an arrival-order queue. The slice head is the next job the
// single worker touches; cancellation never removes an entry eagerly because
// skipping at the head check is O(1) and keeps the ordering simple.
type fifoQueue struct {
	mu              sync.Mutex
	jobs            []*queueJob
	nextSeq         uint64
	admissionClosed bool
}

func (q *fifoQueue) enqueue(kind jobKind, ctx context.Context, digest []byte) (*queueJob, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.admissionClosed {
		return nil, ErrShuttingDown
	}
	q.nextSeq++
	job := &queueJob{
		seq:      q.nextSeq,
		kind:     kind,
		ctx:      ctx,
		digest:   digest,
		result:   make(chan jobOutcome, 1),
		state:    jobQueued,
		enqueued: time.Now(),
	}
	q.jobs = append(q.jobs, job)
	return job, nil
}

// popHead removes and returns the next job in arrival order, or nil.
func (q *fifoQueue) popHead() *queueJob {
	q.mu.Lock()
	defer q.mu.Unlock()
	if len(q.jobs) == 0 {
		return nil
	}
	job := q.jobs[0]
	q.jobs[0] = nil
	q.jobs = q.jobs[1:]
	job.state = jobRunning
	return job
}

func (q *fifoQueue) markState(job *queueJob, state jobState) {
	q.mu.Lock()
	job.state = state
	q.mu.Unlock()
}

// failAll delivers the shutdown error to every still-queued job.
func (q *fifoQueue) failAll(err error) {
	q.mu.Lock()
	jobs := q.jobs
	q.jobs = nil
	for _, job := range jobs {
		job.state = jobFailed
		job.result <- jobOutcome{err: err}
	}
	q.mu.Unlock()
}

func (q *fifoQueue) closeAdmission() {
	q.mu.Lock()
	q.admissionClosed = true
	q.mu.Unlock()
}

func (q *fifoQueue) length() int {
	q.mu.Lock()
	defer q.mu.Unlock()
	return len(q.jobs)
}

// JobInfo is a point-in-time view of a queued job, used by tests to
// synchronise on server-side cancellation without sleeping.
type JobInfo struct {
	Seq      uint64 `json:"seq"`
	Kind     string `json:"kind"`
	State    string `json:"state"`
	Digest   string `json:"digest"`
	Canceled bool   `json:"canceled"`
}

func (q *fifoQueue) snapshot() []JobInfo {
	q.mu.Lock()
	defer q.mu.Unlock()
	infos := make([]JobInfo, 0, len(q.jobs))
	for _, job := range q.jobs {
		infos = append(infos, JobInfo{
			Seq:      job.seq,
			Kind:     job.kind.String(),
			State:    string(job.state),
			Digest:   hex.EncodeToString(job.digest),
			Canceled: job.ctx.Err() != nil,
		})
	}
	return infos
}

func (q *fifoQueue) jobContextCanceled(seq uint64) bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	for _, job := range q.jobs {
		if job.seq == seq {
			return job.ctx.Err() != nil
		}
	}
	return false
}

// SigningService serialises all card work through one worker goroutine and a
// FIFO queue. It is the concurrency boundary the HTTP handler talks to.
type SigningService struct {
	provider CardProvider
	queue    *fifoQueue

	// wake is a one-token signal that a job was enqueued; the worker also
	// drains the queue in a loop after each job, so a coalesced signal cannot
	// lose work.
	wake chan struct{}
	// stop is closed by Close; done is closed when the worker exits.
	stop      chan struct{}
	done      chan struct{}
	closeOnce sync.Once

	mu      sync.Mutex
	current *CardSession
}

func NewSigningService(provider CardProvider) *SigningService {
	return &SigningService{
		provider: provider,
		queue:    &fifoQueue{},
		wake:     make(chan struct{}, 1),
		stop:     make(chan struct{}),
		done:     make(chan struct{}),
	}
}

// Adopt installs a session opened and validated during startup, avoiding a
// duplicate open before the first request.
func (s *SigningService) Adopt(session *CardSession) {
	s.mu.Lock()
	s.current = session
	s.mu.Unlock()
}

func (s *SigningService) Start() {
	go s.worker()
}

func (s *SigningService) signalWake() {
	select {
	case s.wake <- struct{}{}:
	default:
		// A wake is already pending; the worker's drain loop re-checks the
		// queue after every job anyway.
	}
}

// SignDigest queues a 32-byte digest for signing. The digest is signed exactly
// as supplied (the card layer adds the SHA-256 DigestInfo prefix and the card
// applies PKCS#1 v1.5 padding; the digest itself is never hashed again).
//
// If ctx is cancelled while the caller waits, SignDigest returns promptly;
// the queued job is still checked against the same context by the worker and
// abandoned before any card access.
func (s *SigningService) SignDigest(ctx context.Context, digest []byte) ([]byte, error) {
	job, err := s.queue.enqueue(signJob, ctx, digest)
	if err != nil {
		return nil, err
	}
	s.signalWake()

	select {
	case outcome := <-job.result:
		return outcome.signature, outcome.err
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// Health queues a cheap card presence probe. Health checks go through the
// same FIFO worker so they can never interleave with a signature's
// SignInit/Login/Sign sequence.
func (s *SigningService) Health(ctx context.Context) error {
	job, err := s.queue.enqueue(healthJob, ctx, nil)
	if err != nil {
		return err
	}
	s.signalWake()

	select {
	case outcome := <-job.result:
		return outcome.err
	case <-ctx.Done():
		return ctx.Err()
	}
}

// BeginShutdown stops admitting new jobs. Already-queued jobs keep being
// drained until Close stops the worker.
func (s *SigningService) BeginShutdown() {
	s.queue.closeAdmission()
}

// Close stops the worker (after the in-progress card operation finishes or
// ctx expires), then releases the card session. It is safe to call once from
// the shutdown path; the provider Close is idempotent for the production
// provider.
func (s *SigningService) Close(ctx context.Context) error {
	s.closeOnce.Do(func() { close(s.stop) })

	select {
	case <-s.done:
	case <-ctx.Done():
		log.Printf("signing worker did not drain within the shutdown budget (%v); closing the card anyway", ctx.Err())
	}
	s.provider.Close()
	return nil
}

// QueueLen is a test/observability helper.
func (s *SigningService) QueueLen() int { return s.queue.length() }

// AdmissionClosed reports whether BeginShutdown has run.
func (s *SigningService) AdmissionClosed() bool {
	s.queue.mu.Lock()
	defer s.queue.mu.Unlock()
	return s.queue.admissionClosed
}

// SnapshotJobs is a test/observability helper.
func (s *SigningService) SnapshotJobs() []JobInfo { return s.queue.snapshot() }

// JobContextCanceled reports whether the server-side context of a queued job
// has been cancelled (for example because its HTTP client disconnected).
func (s *SigningService) JobContextCanceled(seq uint64) bool {
	return s.queue.jobContextCanceled(seq)
}

func (s *SigningService) currentSession() *CardSession {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.current
}

func (s *SigningService) setCurrent(session *CardSession) {
	s.mu.Lock()
	s.current = session
	s.mu.Unlock()
}

func (s *SigningService) worker() {
	defer close(s.done)

	for {
		select {
		case <-s.stop:
			s.queue.failAll(ErrShuttingDown)
			return
		case <-s.wake:
		}

		for {
			select {
			case <-s.stop:
				s.queue.failAll(ErrShuttingDown)
				return
			default:
			}

			job := s.queue.popHead()
			if job == nil {
				break
			}
			s.processJob(job)
		}
	}
}

func (s *SigningService) processJob(job *queueJob) {
	defer func() {
		if recovered := recover(); recovered != nil {
			log.Printf("signing queue job %d panicked: %v", job.seq, recovered)
			job.deliver(jobOutcome{err: fmt.Errorf("signing worker panic: %v", recovered)})
		}
	}()

	// Cancellation gate: a request whose client went away while the job sat in
	// the FIFO queue is abandoned here, before any call reaches the card.
	// There is no card operation in progress at this point because the worker
	// processes one job at a time.
	if err := job.ctx.Err(); err != nil {
		s.queue.markState(job, jobCanceled)
		job.deliver(jobOutcome{err: err})
		return
	}

	switch job.kind {
	case healthJob:
		err := s.runWithRecovery(job.ctx, func(session *CardSession) error {
			return session.Card.Ping()
		})
		if err != nil {
			s.queue.markState(job, jobFailed)
		} else {
			s.queue.markState(job, jobDone)
		}
		job.deliver(jobOutcome{healthy: err == nil, err: err})

	case signJob:
		signature, err := s.signWithRecovery(job.ctx, job.digest)
		if err != nil {
			s.queue.markState(job, jobFailed)
		} else {
			s.queue.markState(job, jobDone)
		}
		job.deliver(jobOutcome{signature: signature, err: err})
	}
}

func (s *SigningService) signWithRecovery(ctx context.Context, digest []byte) ([]byte, error) {
	var signature []byte
	err := s.runWithRecovery(ctx, func(session *CardSession) error {
		sig, signErr := session.Signer.Sign(rand.Reader, digest, crypto.SHA256)
		if signErr != nil {
			return signErr
		}
		signature = sig
		return nil
	})
	return signature, err
}

// runWithRecovery executes op against the current session. On a card failure
// it asks the provider to rebuild the session and retries the operation once.
// Requests arriving while a rebuild is in flight are not blocked on a
// separate lock: the single worker runs the rebuild inline, so every other job
// simply waits its FIFO turn and then uses the fresh session. A rebuild that
// cannot succeed produces an explicit ErrCardUnavailable the HTTP layer turns
// into 503; no request hangs.
func (s *SigningService) runWithRecovery(ctx context.Context, op func(*CardSession) error) error {
	session := s.currentSession()
	if session == nil {
		opened, err := s.provider.Open(ctx)
		if err != nil {
			return fmt.Errorf("%w: open card session: %v", ErrCardUnavailable, err)
		}
		s.setCurrent(opened)
		session = opened
	}

	if err := op(session); err == nil {
		return nil
	} else {
		log.Printf("card operation failed: %v; rebuilding the session and retrying once", err)
		recovered, recoverErr := s.provider.Recover(ctx, session)
		if recoverErr != nil {
			s.setCurrent(nil)
			return fmt.Errorf("%w: session rebuild failed after %v: %v", ErrCardUnavailable, err, recoverErr)
		}
		s.setCurrent(recovered)
		if retryErr := op(recovered); retryErr != nil {
			s.setCurrent(nil)
			return fmt.Errorf("%w: card operation failed after session rebuild: %v (original failure: %v)", ErrCardUnavailable, retryErr, err)
		}
		return nil
	}
}
