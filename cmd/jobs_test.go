package cmd

import (
	"encoding/json"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/alfg/ffmpegd/ffmpeg"
)

// fakeJob is a controllable encode. Tests replace the real ffmpeg run with
// this so they can hold a job in the running state and finish it on demand.
type fakeJob struct {
	started chan struct{}
	finish  chan error
	once    sync.Once
}

func newFakeJobs(s *server) *fakeJob {
	f := &fakeJob{started: make(chan struct{}), finish: make(chan error, 8)}
	s.runJobFn = func(j *job) error {
		f.once.Do(func() { close(f.started) })
		return <-f.finish
	}
	return f
}

// mockConn builds a conn without a socket. Messages it is sent land in out.
func mockConn() *conn {
	return &conn{out: make(chan []byte, sendQueue), done: make(chan struct{})}
}

// waitState waits until job id reaches want, reading statuses off the conn.
func waitState(t *testing.T, c *conn, id string, want JobState) Status {
	t.Helper()
	deadline := time.After(3 * time.Second)
	for {
		select {
		case <-deadline:
			t.Fatalf("timed out waiting for job %s to reach %s", id, want)
			return Status{}
		case b := <-c.out:
			var st Status
			if err := json.Unmarshal(b, &st); err != nil {
				t.Fatalf("decode status: %v", err)
			}
			if st.ID == id && st.State == string(want) {
				return st
			}
		}
	}
}

func startWorker(s *server) {
	go s.worker()
}

func TestJobLifecycleTerminalIsUnique(t *testing.T) {
	s := newServer()
	jobs := newFakeJobs(s)
	startWorker(s)

	c := mockConn()
	sess := s.attach(c, "")

	j, err := s.submit(sess, Message{Type: "encode", Input: "in.mp4", Output: "out.mp4"})
	if err != nil {
		t.Fatal(err)
	}
	<-jobs.started

	// The job is running. A progress sample is reported while it is.
	s.setProgress(j, 42.5, "2.0x", 60)
	st := waitStatus(t, c, func(st Status) bool {
		return st.ID == j.id && st.State == string(StateRunning) && st.Percent == 42.5
	})
	if st.Speed != "2.0x" {
		t.Fatalf("unexpected progress: %+v", st)
	}

	// Cancellation kills it; the completion that follows must not overwrite it.
	if _, err := s.cancel(sess, j.id); err != nil {
		t.Fatal(err)
	}
	jobs.finish <- nil // ffmpeg would report the killed process; worker must keep cancelled.

	s.mu.Lock()
	final := j.state
	s.mu.Unlock()
	if final != StateCancelled {
		t.Fatalf("state is %s, want cancelled", final)
	}

	// A late progress tick cannot overwrite the terminal state.
	s.setProgress(j, 80, "3x", 90)
	s.mu.Lock()
	pct := j.percent
	s.mu.Unlock()
	if pct != 0 {
		t.Fatalf("late progress overwrote cancelled state: percent=%v", pct)
	}
}

func TestCancelDoesNotAffectOtherSession(t *testing.T) {
	s := newServer()
	jobs := newFakeJobs(s)
	startWorker(s)

	cA, cB := mockConn(), mockConn()
	a := s.attach(cA, "")
	b := s.attach(cB, "")

	ja, err := s.submit(a, Message{Input: "a.mp4", Output: "a-out.mp4"})
	if err != nil {
		t.Fatal(err)
	}
	<-jobs.started

	// B cancels: it has nothing running, and A's job must be untouched.
	if ids, err := s.cancel(b, ""); err == nil || len(ids) != 0 {
		t.Fatalf("B's cancel should be refused, got ids=%v err=%v", ids, err)
	}
	s.mu.Lock()
	state := ja.state
	s.mu.Unlock()
	if state != StateRunning {
		t.Fatalf("A's job was affected by B: %s", state)
	}

	// B naming A's job is refused explicitly.
	if _, err := s.cancel(b, ja.id); !errors.Is(err, errNotYourJob) {
		t.Fatalf("cross-session cancel by id: got %v, want errNotYourJob", err)
	}

	// A cancels its own job.
	if ids, err := s.cancel(a, ja.id); err != nil || len(ids) != 1 {
		t.Fatalf("A cancel: ids=%v err=%v", ids, err)
	}
	jobs.finish <- errors.New("killed")
}

func TestDisconnectDropsQueuedButKeepsRunning(t *testing.T) {
	s := newServer()
	jobs := newFakeJobs(s)
	startWorker(s)

	c := mockConn()
	sess := s.attach(c, "")

	first, _ := s.submit(sess, Message{Input: "1.mp4"})
	<-jobs.started
	second, _ := s.submit(sess, Message{Input: "2.mp4"})

	s.detach(c)

	s.mu.Lock()
	if first.state != StateRunning {
		t.Fatalf("running job was stopped on disconnect: %s", first.state)
	}
	if second.state != StateCancelled {
		t.Fatalf("queued job was not dropped: %s", second.state)
	}
	s.mu.Unlock()

	// The running job finishes and its terminal state is retained.
	jobs.finish <- nil
	deadline := time.Now().Add(2 * time.Second)
	for {
		s.mu.Lock()
		state := first.state
		s.mu.Unlock()
		if state == StateCompleted {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("job never completed: %s", state)
		}
		time.Sleep(5 * time.Millisecond)
	}

	// Reconnecting with the same session id sees the retained state.
	c2 := mockConn()
	s2 := s.rejoin(c2, sess.id)
	snap := s.snapshot(s2)
	var sawCompleted bool
	for _, st := range snap {
		if st.ID == first.id && st.State == string(StateCompleted) {
			sawCompleted = true
		}
	}
	if !sawCompleted {
		t.Fatalf("reconnect did not see the completed job: %+v", snap)
	}
}

func TestReconnectSeesRunningJob(t *testing.T) {
	s := newServer()
	jobs := newFakeJobs(s)
	startWorker(s)

	c := mockConn()
	sess := s.attach(c, "")
	j, _ := s.submit(sess, Message{Input: "in.mp4"})
	<-jobs.started
	s.setProgress(j, 33, "1.5x", 30)

	// Page reload: new connection, same session id.
	c2 := mockConn()
	s2 := s.rejoin(c2, sess.id)
	snap := s.snapshot(s2)
	if len(snap) != 1 || snap[0].ID != j.id || snap[0].State != string(StateRunning) || snap[0].Percent != 33 {
		t.Fatalf("unexpected snapshot: %+v", snap)
	}

	// The reloaded page also receives live progress.
	s.setProgress(j, 44, "1.6x", 31)
	st := waitFor(t, c2, j.id, string(StateRunning))
	if st.Percent != 44 {
		t.Fatalf("got %v", st.Percent)
	}
	jobs.finish <- nil
}

func waitStatus(t *testing.T, c *conn, pred func(Status) bool) Status {
	t.Helper()
	deadline := time.After(2 * time.Second)
	for {
		select {
		case <-deadline:
			t.Fatal("timed out waiting for a status")
			return Status{}
		case b := <-c.out:
			var st Status
			json.Unmarshal(b, &st)
			if pred(st) {
				return st
			}
		}
	}
}

func waitFor(t *testing.T, c *conn, id, state string) Status {
	return waitStatus(t, c, func(st Status) bool { return st.ID == id && st.State == state })
}

func TestQueueIsFIFOAndCapacityBounded(t *testing.T) {
	s := newServer()
	s.runJobFn = func(*job) error { return nil } // never reached
	// Fill the queue without starting the worker.
	var ids []string
	c := mockConn()
	sess := s.attach(c, "")
	for i := 0; i < maxQueuedJobs; i++ {
		j, err := s.submit(sess, Message{Input: "in.mp4"})
		if err != nil {
			t.Fatalf("submit %d: %v", i, err)
		}
		ids = append(ids, j.id)
	}
	if _, err := s.submit(sess, Message{Input: "in.mp4"}); !errors.Is(err, errQueueFull) {
		t.Fatalf("over capacity: got %v, want errQueueFull", err)
	}

	s.mu.Lock()
	for i, j := range s.queue {
		if j.id != ids[i] {
			t.Fatalf("queue order broken at %d", i)
		}
	}
	s.mu.Unlock()
}

func TestCancelQueuedJob(t *testing.T) {
	s := newServer()
	s.runJobFn = func(*job) error { return nil }
	c := mockConn()
	sess := s.attach(c, "")
	a, _ := s.submit(sess, Message{Input: "1.mp4"})
	b, _ := s.submit(sess, Message{Input: "2.mp4"})

	if ids, err := s.cancel(sess, b.id); err != nil || len(ids) != 1 || ids[0] != b.id {
		t.Fatalf("cancel queued: ids=%v err=%v", ids, err)
	}
	s.mu.Lock()
	qa, qb := a.state, b.state
	s.mu.Unlock()
	if qa != StateQueued || qb != StateCancelled {
		t.Fatalf("states a=%s b=%s", qa, qb)
	}
}

func TestShutdownCancelsQueuedAndReportsRunning(t *testing.T) {
	s := newServer()
	jobs := newFakeJobs(s)
	startWorker(s)

	c := mockConn()
	sess := s.attach(c, "")
	_, _ = s.submit(sess, Message{Input: "1.mp4", Output: "out.mp4"})
	<-jobs.started
	queued, _ := s.submit(sess, Message{Input: "2.mp4"})

	output, gotRunning := s.beginShutdown()
	if !gotRunning || output != "out.mp4" {
		t.Fatalf("beginShutdown returned %q/%v, want the running job", output, gotRunning)
	}
	s.mu.Lock()
	if queued.state != StateCancelled {
		t.Fatalf("queued job not cancelled: %s", queued.state)
	}
	s.mu.Unlock()

	// New work is refused.
	if _, err := s.submit(sess, Message{Input: "3.mp4"}); !errors.Is(err, errStopping) {
		t.Fatalf("got %v, want errStopping", err)
	}
	jobs.finish <- nil
	if !s.waitIdle(time.Now().Add(2 * time.Second)) {
		t.Fatal("server never became idle")
	}
}

func TestShutdownKillsAJobThatOverrunsItsGrace(t *testing.T) {
	s := newServer()
	s.grace = 50 * time.Millisecond
	s.killGrace = 500 * time.Millisecond

	// A job that ignores everything but the encoder being cancelled, like a
	// wedged ffmpeg that only dies when its process is killed.
	block := make(chan struct{})
	s.runJobFn = func(j *job) error {
		for {
			s.mu.Lock()
			enc := j.enc
			s.mu.Unlock()
			if enc != nil && enc.Cancelled() {
				return ffmpeg.ErrCancelled
			}
			select {
			case <-block:
				return errors.New("killed")
			case <-time.After(5 * time.Millisecond):
			}
		}
	}
	go s.worker()
	defer close(block)

	c := mockConn()
	sess := s.attach(c, "")
	s.submit(sess, Message{Input: "slow.mp4", Output: "slow-out.mp4"})
	deadline := time.Now().Add(2 * time.Second)
	for {
		s.mu.Lock()
		started := s.current != nil
		s.mu.Unlock()
		if started {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("job never started")
		}
		time.Sleep(5 * time.Millisecond)
	}

	start := time.Now()
	if _, running := s.beginShutdown(); !running {
		t.Fatal("expected a running job")
	}
	if s.waitIdle(start.Add(s.grace)) {
		t.Fatal("waitIdle should have timed out on the wedged job")
	}
	s.killRunning()
	if !s.waitIdle(time.Now().Add(s.grace + s.killGrace)) {
		t.Fatal("seeded job did not exit within the kill grace")
	}
	if elapsed := time.Since(start); elapsed > s.grace+s.killGrace {
		t.Fatalf("shutdown took %v", elapsed)
	}
}

func TestPruneKeepsNewestFinishedJobs(t *testing.T) {
	s := newServer()
	s.runJobFn = func(*job) error { return nil }
	c := mockConn()
	sess := s.attach(c, "")

	var ids []string
	for i := 0; i < maxRetainedJobs+5; i++ {
		j, err := s.submit(sess, Message{Input: "in.mp4"})
		if err != nil {
			t.Fatal(err)
		}
		ids = append(ids, j.id)
		s.mu.Lock()
		s.finishLocked(j, StateCompleted, nil)
		s.mu.Unlock()
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if len(sess.jobs) != maxRetainedJobs {
		t.Fatalf("kept %d jobs, want %d", len(sess.jobs), maxRetainedJobs)
	}
	if _, ok := sess.jobs[ids[0]]; ok {
		t.Fatal("oldest job was not pruned")
	}
	last := ids[len(ids)-1]
	if _, ok := sess.jobs[last]; !ok {
		t.Fatal("newest job was pruned")
	}
	if len(sess.order) != len(sess.jobs) {
		t.Fatalf("order has %d entries for %d jobs", len(sess.order), len(sess.jobs))
	}
}

func TestSessionPruningKeepsBounded(t *testing.T) {
	s := newServer()
	s.retention = time.Millisecond
	c := mockConn()
	sess := s.attach(c, "")
	s.submit(sess, Message{Input: "in.mp4"})
	s.detach(c)
	time.Sleep(5 * time.Millisecond)

	c2 := mockConn()
	s.attach(c2, "")
	s.mu.Lock()
	_, kept := s.sessions[sess.id]
	s.mu.Unlock()
	if kept {
		t.Fatal("idle session was not pruned")
	}
}
