package cmd

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"sync"
	"time"

	"github.com/alfg/ffmpegd/ffmpeg"
)

// JobState is where a submitted encode is in its lifecycle:
//
//	queued -> running -> completed | cancelled | failed
//
// The last three are terminal. Once a job reaches one of them it never
// changes state again, so a submitter sees exactly one of them per job.
type JobState string

const (
	StateQueued    JobState = "queued"
	StateRunning   JobState = "running"
	StateCompleted JobState = "completed"
	StateCancelled JobState = "cancelled"
	StateFailed    JobState = "failed"
)

// Terminal reports whether the state is final.
func (s JobState) Terminal() bool {
	return s == StateCompleted || s == StateCancelled || s == StateFailed
}

const (
	// Finished jobs kept per session, for reconnects. Together with
	// maxSessions this bounds the memory held by finished work: a job's
	// payload is released when it ends, so only its short status is kept.
	maxRetainedJobs = 50
	// An idle session is forgotten after this long.
	sessionRetention = 30 * time.Minute
	// Upper bound on remembered sessions.
	maxSessions = 256
)

var (
	errNotYourJob   = errors.New("job belongs to another client")
	errUnknownJob   = errors.New("unknown job")
	errJobFinished  = errors.New("job already finished")
	errNoActiveJob  = errors.New("no running or queued job")
	errStopping     = errors.New("server is shutting down")
	errQueueFull    = errors.New("too many encodes queued, try again later")
	errDroppedQueue = errors.New("dropped: submitter disconnected")
)

// job is one submitted encode. Mutable fields are guarded by server.mu.
type job struct {
	id      string
	session string
	msg     Message
	payload string // The encode options; released when the job ends.

	state   JobState
	percent float64
	speed   string
	fps     float64
	err     string

	enc *ffmpeg.FFmpeg
}

// session is one submitter. A reconnect that carries the same session id
// rejoins it, and with it the retained job states.
type session struct {
	id       string
	conns    map[*conn]struct{}
	jobs     map[string]*job
	order    []string // Job ids, oldest submission first.
	lastSeen time.Time
}

// server owns the queue, the sessions and the single encode worker.
type server struct {
	mu       sync.Mutex
	cond     *sync.Cond
	queue    []*job
	sessions map[string]*session
	jobsByID map[string]*job
	current  *job
	closing  bool

	progress  time.Duration
	retention time.Duration
	// grace is how long shutdown lets a running job finish before killing
	// it; killGrace is how long it then waits for the process to go away.
	grace     time.Duration
	killGrace time.Duration
	// runJobFn runs one job to completion; replaceable in tests.
	runJobFn func(*job) error
}

func newServer() *server {
	s := &server{
		sessions:  make(map[string]*session),
		jobsByID:  make(map[string]*job),
		progress:  progressInterval,
		retention: sessionRetention,
		grace:     shutdownGrace,
		killGrace: killWait,
	}
	s.cond = sync.NewCond(&s.mu)
	s.runJobFn = s.runJob
	return s
}

// newID returns a random 128-bit identifier as hex.
func newID() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		// crypto/rand failure is not expected; time keeps ids distinct enough.
		return fmt.Sprintf("%x", time.Now().UnixNano())
	}
	return hex.EncodeToString(b[:])
}

// ---------------------------------------------------------------------------
// Submission and queue

// submit queues a job for the session and returns it.
func (s *server) submit(sess *session, msg Message) (*job, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closing {
		return nil, errStopping
	}
	if len(s.queue) >= maxQueuedJobs {
		return nil, errQueueFull
	}

	j := &job{
		id:      newID(),
		session: sess.id,
		msg:     msg,
		payload: msg.Payload,
		state:   StateQueued,
	}
	s.queue = append(s.queue, j)
	s.jobsByID[j.id] = j
	sess.jobs[j.id] = j
	sess.order = append(sess.order, j.id)
	sess.lastSeen = time.Now()

	st := statusFor(j)
	st.Position = len(s.queue)
	s.notifyLocked(sess.id, st)
	s.cond.Signal()
	s.pruneJobsLocked(sess)
	return j, nil
}

// dequeue waits for the next job and marks it running. It returns nil when
// the server is shutting down and the queue is empty.
func (s *server) dequeue() *job {
	s.mu.Lock()
	defer s.mu.Unlock()
	for len(s.queue) == 0 {
		if s.closing {
			return nil
		}
		s.cond.Wait()
	}
	j := s.queue[0]
	s.queue = s.queue[1:]

	j.state = StateRunning
	j.enc = &ffmpeg.FFmpeg{}
	s.current = j
	s.notifyLocked(j.session, statusFor(j))
	// Everything behind this job moved up one place.
	s.notifyQueuePositionsLocked()
	return j
}

// notifyQueuePositionsLocked tells each waiting job its place in line, so a
// page shows the right position when the queue moves.
func (s *server) notifyQueuePositionsLocked() {
	for i, j := range s.queue {
		if j.state != StateQueued {
			continue
		}
		st := statusFor(j)
		st.Position = i + 1
		s.notifyLocked(j.session, st)
	}
}

// worker runs queued jobs one at a time, in submission order.
func (s *server) worker() {
	for {
		j := s.dequeue()
		if j == nil {
			return
		}
		err := s.runJobFn(j)

		s.mu.Lock()
		state := StateCompleted
		switch {
		case j.state.Terminal():
			// Cancellation (or shutdown) already recorded the terminal
			// state; keep it.
			state = ""
		case errors.Is(err, ffmpeg.ErrCancelled):
			state = StateCancelled
		case err != nil:
			state = StateFailed
		}
		if state != "" {
			s.finishLocked(j, state, err)
		}
		s.current = nil
		j.enc = nil
		s.cond.Broadcast()
		s.mu.Unlock()
	}
}

// finishLocked writes a terminal state exactly once. It returns false when
// the job already had one, so completion, cancellation and failure cannot
// overwrite each other, and no later progress can replace them.
func (s *server) finishLocked(j *job, state JobState, err error) bool {
	if j.state.Terminal() {
		return false
	}
	j.state = state
	switch state {
	case StateCompleted:
		j.percent = 100
		j.speed = ""
		j.fps = 0
	case StateCancelled:
		j.percent = 0
		j.speed = ""
		j.fps = 0
		if err != nil && !errors.Is(err, ffmpeg.ErrCancelled) {
			j.err = err.Error()
		}
	case StateFailed:
		if err != nil {
			j.err = err.Error()
		}
	}
	// The options are only needed while the job runs; dropping them keeps the
	// retained state of finished jobs small.
	j.payload = ""
	wasQueued := s.removeFromQueueLocked(j)
	s.notifyLocked(j.session, statusFor(j))
	if wasQueued {
		// The jobs behind this one moved up a place.
		s.notifyQueuePositionsLocked()
	}
	if sess := s.sessions[j.session]; sess != nil {
		s.pruneJobsLocked(sess)
	}
	return true
}

// setProgress records a sample only while the job is running, so a late tick
// can never overwrite a terminal state.
func (s *server) setProgress(j *job, percent float64, speed string, fps float64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if j.state != StateRunning {
		return
	}
	j.percent = percent
	j.speed = speed
	j.fps = fps
	s.notifyLocked(j.session, statusFor(j))
}

// removeFromQueueLocked takes a job out of the waiting queue, reporting
// whether it was there.
func (s *server) removeFromQueueLocked(j *job) bool {
	for i, q := range s.queue {
		if q == j {
			s.queue = append(s.queue[:i], s.queue[i+1:]...)
			return true
		}
	}
	return false
}

// queuePositionLocked returns the 1-based position of a queued job, or 0.
func (s *server) queuePositionLocked(j *job) int {
	for i, q := range s.queue {
		if q == j {
			return i + 1
		}
	}
	return 0
}

// cancel cancels one of the session's jobs (when id is set) or all of its
// queued and running jobs. It refuses jobs that belong to another session.
// Cancel is idempotent per job: only the first caller gets the id back.
func (s *server) cancel(sess *session, id string) ([]string, error) {
	s.mu.Lock()

	var targets []*job
	if id != "" {
		j := s.jobsByID[id]
		switch {
		case j == nil:
			s.mu.Unlock()
			return nil, errUnknownJob
		case j.session != sess.id:
			s.mu.Unlock()
			return nil, errNotYourJob
		case j.state.Terminal():
			s.mu.Unlock()
			return nil, errJobFinished
		}
		targets = []*job{j}
	} else {
		if cur := s.current; cur != nil && cur.session == sess.id && !cur.state.Terminal() {
			targets = append(targets, cur)
		}
		for _, j := range s.queue {
			if j.session == sess.id && !j.state.Terminal() {
				targets = append(targets, j)
			}
		}
		if len(targets) == 0 {
			s.mu.Unlock()
			return nil, errNoActiveJob
		}
	}

	var ids []string
	var encs []*ffmpeg.FFmpeg
	for _, j := range targets {
		if s.finishLocked(j, StateCancelled, nil) {
			ids = append(ids, j.id)
		}
		if j.enc != nil {
			encs = append(encs, j.enc)
		}
	}
	s.mu.Unlock()

	// Killing the process happens outside the lock, so status queries for
	// other clients never wait on it.
	for _, enc := range encs {
		enc.Cancel()
	}
	return ids, nil
}

// killRunning stops the ffmpeg process of the running job, if any.
func (s *server) killRunning() {
	s.mu.Lock()
	enc := (*ffmpeg.FFmpeg)(nil)
	if s.current != nil {
		enc = s.current.enc
	}
	s.mu.Unlock()
	if enc != nil {
		enc.Cancel()
	}
}

// ---------------------------------------------------------------------------
// Sessions and connections

// attach attaches c to a session, creating it when needed. An empty id picks
// a fresh session id, which the caller tells the client so it can reconnect.
func (s *server) attach(c *conn, id string) *session {
	s.mu.Lock()
	defer s.mu.Unlock()

	sess := s.sessions[id]
	if id == "" || sess == nil {
		if id == "" {
			id = newID()
		}
		sess = &session{id: id, conns: make(map[*conn]struct{}), jobs: make(map[string]*job)}
		s.sessions[id] = sess
	}
	sess.conns[c] = struct{}{}
	sess.lastSeen = time.Now()
	c.session = sess
	// Prune after the new connection is registered: a session with a live
	// connection is never dropped, and the count stays bounded even when
	// sessions are created faster than the reaper runs.
	s.pruneSessionsLocked()
	return sess
}

// rejoin moves c onto the session named id, creating it if the daemon has
// forgotten it, and returns it. Session ids are 128-bit bearer tokens handed
// only to the connection that created them, so presenting one is what proves
// the reconnect belongs to that submitter.
func (s *server) rejoin(c *conn, id string) *session {
	s.mu.Lock()
	defer s.mu.Unlock()

	if id == "" || (c.session != nil && id == c.session.id) {
		return c.session
	}
	sess := s.sessions[id]
	if sess == nil {
		sess = &session{id: id, conns: make(map[*conn]struct{}), jobs: make(map[string]*job)}
		s.sessions[id] = sess
	}
	if c.session != nil && c.session != sess {
		s.detachLocked(c)
	}
	sess.conns[c] = struct{}{}
	sess.lastSeen = time.Now()
	c.session = sess
	return sess
}

// detach removes a connection. When the session's last connection goes away,
// its queued jobs are dropped. A running job is left to finish and its final
// state is retained for a later reconnect.
func (s *server) detach(c *conn) {
	s.mu.Lock()
	s.detachLocked(c)
	s.mu.Unlock()
	c.close()
}

// detachLocked is detach for callers that already hold s.mu.
func (s *server) detachLocked(c *conn) {
	sess := c.session
	if sess == nil {
		return
	}
	delete(sess.conns, c)
	sess.lastSeen = time.Now()
	c.session = nil
	if len(sess.conns) == 0 {
		// Collect first: finishing a job removes it from the queue.
		var dropped []*job
		for _, j := range s.queue {
			if j.session == sess.id && !j.state.Terminal() {
				dropped = append(dropped, j)
			}
		}
		for _, j := range dropped {
			s.finishLocked(j, StateCancelled, errDroppedQueue)
		}
	}
}

// snapshot returns the session's jobs, oldest submission first, so a client
// that reconnects can rebuild the state of everything it submitted.
func (s *server) snapshot(sess *session) []Status {
	s.mu.Lock()
	defer s.mu.Unlock()

	out := make([]Status, 0, len(sess.order))
	for _, id := range sess.order {
		j := sess.jobs[id]
		if j == nil {
			continue
		}
		st := statusFor(j)
		if j.state == StateQueued {
			st.Position = s.queuePositionLocked(j)
		}
		out = append(out, st)
	}
	return out
}

// pruneJobsLocked drops the oldest finished jobs from a session once it holds
// too many. Queued and running jobs are never dropped, so a session can still
// have one long run at the front while newer finished jobs come and go.
func (s *server) pruneJobsLocked(sess *session) {
	var finished int
	for _, id := range sess.order {
		if j := sess.jobs[id]; j != nil && j.state.Terminal() {
			finished++
		}
	}
	excess := finished - maxRetainedJobs
	if excess <= 0 {
		return
	}

	kept := make([]string, 0, len(sess.order))
	for _, id := range sess.order {
		j := sess.jobs[id]
		if j != nil && j.state.Terminal() && excess > 0 {
			excess--
			delete(sess.jobs, id)
			delete(s.jobsByID, id)
			continue
		}
		kept = append(kept, id)
	}
	sess.order = kept
}

// pruneSessionsLocked forgets idle sessions after the retention period and
// keeps the total number of sessions bounded.
func (s *server) pruneSessionsLocked() {
	now := time.Now()
	for id, sess := range s.sessions {
		if len(sess.conns) == 0 && now.Sub(sess.lastSeen) > s.retention {
			s.dropSessionLocked(id, sess)
		}
	}
	for len(s.sessions) > maxSessions {
		var oldest *session
		for _, sess := range s.sessions {
			if len(sess.conns) > 0 {
				continue
			}
			if oldest == nil || sess.lastSeen.Before(oldest.lastSeen) {
				oldest = sess
			}
		}
		if oldest == nil {
			return
		}
		s.dropSessionLocked(oldest.id, oldest)
	}
}

func (s *server) dropSessionLocked(id string, sess *session) {
	delete(s.sessions, id)
	for jid := range sess.jobs {
		delete(s.jobsByID, jid)
	}
}

// reapSessions periodically forgets idle sessions. Pruning also happens on
// attach, but a long-lived connection can keep the daemon up for days.
func (s *server) reapSessions(every time.Duration) {
	ticker := time.NewTicker(every)
	defer ticker.Stop()
	for range ticker.C {
		s.mu.Lock()
		s.pruneSessionsLocked()
		s.mu.Unlock()
	}
}

// beginShutdown refuses new jobs, cancels everything still queued and returns
// the output path of the job that is running, if any, so the caller can report
// and wait for it.
func (s *server) beginShutdown() (output string, running bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.closing = true
	// Collect first: finishing a job removes it from the queue.
	queued := append([]*job(nil), s.queue...)
	for _, j := range queued {
		if !j.state.Terminal() {
			s.finishLocked(j, StateCancelled, errStopping)
		}
	}
	s.cond.Broadcast()
	if s.current != nil {
		return s.current.msg.Output, true
	}
	return "", false
}

// waitIdle blocks until the running job, if any, has finished or the
// deadline passes, and reports whether the server is idle.
func (s *server) waitIdle(deadline time.Time) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	for s.current != nil {
		left := time.Until(deadline)
		if left <= 0 {
			return false
		}
		// sync.Cond has no timed wait, so poll in short slices instead.
		s.mu.Unlock()
		slice := 20 * time.Millisecond
		if left < slice {
			slice = left
		}
		time.Sleep(slice)
		s.mu.Lock()
	}
	return true
}

// closeAll closes every live connection.
func (s *server) closeAll() {
	s.mu.Lock()
	var conns []*conn
	for _, sess := range s.sessions {
		for c := range sess.conns {
			conns = append(conns, c)
		}
	}
	s.mu.Unlock()
	for _, c := range conns {
		c.close()
	}
}

// ---------------------------------------------------------------------------
// Messages

func statusFor(j *job) Status {
	st := Status{
		ID:        j.id,
		State:     string(j.state),
		Type:      messageTypeFor(j.state),
		Percent:   j.percent,
		Speed:     j.speed,
		FPS:       j.fps,
		Err:       j.err,
		Input:     j.msg.Input,
		Output:    j.msg.Output,
		Cancelled: j.state == StateCancelled,
	}
	return st
}

func messageTypeFor(state JobState) string {
	switch state {
	case StateQueued:
		return "queued"
	case StateRunning:
		return "progress"
	case StateCompleted:
		return "done"
	case StateCancelled:
		return "cancelled"
	default:
		return "error"
	}
}

// notifyLocked queues v for every connection of a session. It runs under
// s.mu, so each connection receives state changes in the order they happened;
// the socket write itself is asynchronous.
func (s *server) notifyLocked(sessionID string, v any) {
	sess := s.sessions[sessionID]
	if sess == nil || len(sess.conns) == 0 {
		return
	}
	b, err := json.Marshal(v)
	if err != nil {
		return
	}
	for c := range sess.conns {
		c.send(b)
	}
}

// ---------------------------------------------------------------------------
// Running an encode

// runJob converts the payload, probes the input and runs the encode, reporting
// progress once per interval. It is the default runJobFn.
func (s *server) runJob(j *job) error {
	// Read the submitted options under the lock: a cancel may clear them while
	// recording the terminal state, and a job cancelled before it started has
	// nothing to encode.
	s.mu.Lock()
	ended := j.state.Terminal()
	payload := j.payload
	s.mu.Unlock()
	if ended {
		return ffmpeg.ErrCancelled
	}

	e, err := ffmpeg.NewEncode(j.msg.Input, j.msg.Output, payload)
	if err != nil {
		return err
	}
	defer e.Close()

	probe, err := ffmpeg.FFProbe{}.Run(j.msg.Input)
	if err != nil {
		return err
	}

	enc := j.enc
	stop := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		s.trackProgress(j, enc, e.OutputDuration(probe.Duration()), totalFrames(probe), stop)
	}()
	err = enc.RunEncode(e)
	close(stop)
	<-done
	return err
}

// trackProgress samples the running ffmpeg once per progress interval until
// stop is closed or the job reaches a terminal state.
func (s *server) trackProgress(j *job, enc *ffmpeg.FFmpeg, duration float64, frames int, stop <-chan struct{}) {
	ticker := time.NewTicker(s.progress)
	defer ticker.Stop()

	for {
		select {
		case <-stop:
			return
		case <-ticker.C:
			p := enc.Progress()
			if p.Passes == 0 {
				continue
			}

			frac := -1.0
			switch {
			case duration > 0:
				frac = float64(p.OutTimeUS) / 1e6 / duration
			case frames > 0:
				frac = float64(p.Frame) / float64(frames)
			}

			var pct float64
			if frac >= 0 {
				pct = (float64(p.Pass-1) + math.Min(frac, 1)) / float64(p.Passes) * 100
				// 100 tells the client the job finished, so stay just short
				// of it until the terminal state is recorded.
				pct = math.Min(math.Round(pct*100)/100, 99.99)
			}
			s.setProgress(j, pct, p.Speed, p.FPS)
		}
	}
}
