package acceptance

import (
	"database/sql"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/chararch/gobatch"
	"github.com/chararch/gobatch/internal/logs"
	"github.com/chararch/gobatch/status"
	_ "modernc.org/sqlite"
)

var testSeq int64

func uniqueName(prefix string) string {
	return fmt.Sprintf("%s-%d", prefix, atomic.AddInt64(&testSeq, 1))
}

type discardWriter struct{}

func (discardWriter) Write(p []byte) (int, error)       { return len(p), nil }
func (discardWriter) WriteString(s string) (int, error) { return len(s), nil }

const (
	sampleTotal = 2000
	chunkSize   = 100
	positionKey = "acceptance.sample.position"
	waitTimeout = 15 * time.Second
)

const sqliteSchema = `
CREATE TABLE BATCH_JOB_INSTANCE (
  JOB_INSTANCE_ID INTEGER PRIMARY KEY AUTOINCREMENT,
  JOB_NAME VARCHAR(100) NOT NULL,
  JOB_KEY VARCHAR(32) NOT NULL,
  JOB_PARAMS VARCHAR(512) NOT NULL,
  CREATE_TIME DATETIME NOT NULL
);
CREATE UNIQUE INDEX UNIQ_JOB_INST ON BATCH_JOB_INSTANCE(JOB_NAME, JOB_KEY);
CREATE TABLE BATCH_JOB_EXECUTION (
  JOB_EXECUTION_ID INTEGER PRIMARY KEY AUTOINCREMENT,
  VERSION BIGINT NOT NULL DEFAULT 0,
  JOB_INSTANCE_ID BIGINT NOT NULL,
  JOB_NAME VARCHAR(100) NOT NULL,
  CREATE_TIME DATETIME NOT NULL,
  START_TIME DATETIME NOT NULL DEFAULT '0001-01-01 00:00:00',
  END_TIME DATETIME NOT NULL DEFAULT '0001-01-01 00:00:00',
  STATUS VARCHAR(10) NOT NULL,
  EXIT_CODE VARCHAR(2500) NOT NULL DEFAULT '',
  EXIT_MESSAGE TEXT,
  LAST_UPDATED DATETIME NOT NULL
);
CREATE TABLE BATCH_STEP_EXECUTION (
  STEP_EXECUTION_ID INTEGER PRIMARY KEY AUTOINCREMENT,
  VERSION BIGINT NOT NULL DEFAULT 0,
  JOB_NAME VARCHAR(100) NOT NULL,
  JOB_INSTANCE_ID BIGINT NOT NULL,
  JOB_EXECUTION_ID BIGINT NOT NULL,
  STEP_NAME VARCHAR(100) NOT NULL,
  CREATE_TIME DATETIME NOT NULL,
  START_TIME DATETIME,
  END_TIME DATETIME,
  STATUS VARCHAR(10) NOT NULL,
  COMMIT_COUNT BIGINT,
  READ_COUNT BIGINT,
  FILTER_COUNT BIGINT,
  WRITE_COUNT BIGINT,
  READ_SKIP_COUNT BIGINT,
  WRITE_SKIP_COUNT BIGINT,
  PROCESS_SKIP_COUNT BIGINT,
  ROLLBACK_COUNT BIGINT,
  EXECUTION_CONTEXT TEXT NOT NULL,
  STEP_CONTEXT_ID BIGINT NOT NULL,
  EXIT_CODE VARCHAR(2500) NOT NULL DEFAULT '',
  EXIT_MESSAGE TEXT,
  LAST_UPDATED DATETIME
);
CREATE TABLE BATCH_STEP_CONTEXT (
  STEP_CONTEXT_ID INTEGER PRIMARY KEY AUTOINCREMENT,
  JOB_INSTANCE_ID BIGINT NOT NULL,
  STEP_NAME VARCHAR(100) NOT NULL,
  STEP_CONTEXT TEXT,
  CREATE_TIME DATETIME NOT NULL
);
CREATE UNIQUE INDEX UNIQ_JOB_INST_STEP ON BATCH_STEP_CONTEXT(JOB_INSTANCE_ID, STEP_NAME);
CREATE TABLE OUTPUT_RECORD (
  ID INTEGER PRIMARY KEY,
  PAYLOAD TEXT NOT NULL
);
`

type env struct {
	t  *testing.T
	db *sql.DB
	tm *trackingTxManager
}

func newEnv(t *testing.T) *env {
	t.Helper()
	gobatch.SetLogger(logs.NewLogger(discardWriter{}, logs.Error))
	dir := t.TempDir()
	dsn := dir + "/batch.db?_pragma=busy_timeout(10000)&_pragma=journal_mode(WAL)"
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	db.SetMaxOpenConns(10)
	if _, err := db.Exec(sqliteSchema); err != nil {
		t.Fatalf("create schema: %v", err)
	}
	tm := &trackingTxManager{inner: gobatch.NewTransactionManager(db)}
	gobatch.SetDB(db)
	gobatch.SetTransactionManager(tm)
	t.Cleanup(func() { _ = db.Close() })
	return &env{t: t, db: db, tm: tm}
}

func registerJob(t *testing.T, job gobatch.Job) {
	t.Helper()
	if err := gobatch.Register(job); err != nil {
		t.Fatalf("register job %s: %v", job.Name(), err)
	}
	t.Cleanup(func() { gobatch.Unregister(job) })
}

func jobStatus(t *testing.T, db *sql.DB, execID int64) status.BatchStatus {
	t.Helper()
	var s string
	if err := db.QueryRow(`SELECT STATUS FROM BATCH_JOB_EXECUTION WHERE JOB_EXECUTION_ID=?`, execID).Scan(&s); err != nil {
		t.Fatalf("query job status %d: %v", execID, err)
	}
	return status.BatchStatus(s)
}

func waitJobStatus(t *testing.T, db *sql.DB, execID int64, want status.BatchStatus) status.BatchStatus {
	t.Helper()
	deadline := time.Now().Add(waitTimeout)
	var last status.BatchStatus
	for time.Now().Before(deadline) {
		last = jobStatus(t, db, execID)
		if last == want {
			return last
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("job execution %d did not reach %s within %v, last=%s", execID, want, waitTimeout, last)
	return last
}

func jobInstanceID(t *testing.T, db *sql.DB, execID int64) int64 {
	t.Helper()
	var id int64
	if err := db.QueryRow(`SELECT JOB_INSTANCE_ID FROM BATCH_JOB_EXECUTION WHERE JOB_EXECUTION_ID=?`, execID).Scan(&id); err != nil {
		t.Fatalf("query instance id: %v", err)
	}
	return id
}

func countJobExecutions(t *testing.T, db *sql.DB, instanceID int64) int64 {
	t.Helper()
	var n int64
	if err := db.QueryRow(`SELECT COUNT(*) FROM BATCH_JOB_EXECUTION WHERE JOB_INSTANCE_ID=?`, instanceID).Scan(&n); err != nil {
		t.Fatalf("count job executions: %v", err)
	}
	return n
}

func latestStep(t *testing.T, db *sql.DB, instanceID int64, stepName string) (status.BatchStatus, int64) {
	t.Helper()
	var s string
	var commits int64
	err := db.QueryRow(`SELECT STATUS, COMMIT_COUNT FROM BATCH_STEP_EXECUTION WHERE JOB_INSTANCE_ID=? AND STEP_NAME=? ORDER BY STEP_EXECUTION_ID DESC LIMIT 1`,
		instanceID, stepName).Scan(&s, &commits)
	if err != nil {
		t.Fatalf("query latest step %s: %v", stepName, err)
	}
	return status.BatchStatus(s), commits
}

func countOutput(t *testing.T, db *sql.DB) (total int64, distinct int64) {
	t.Helper()
	if err := db.QueryRow(`SELECT COUNT(*), COUNT(DISTINCT ID) FROM OUTPUT_RECORD`).Scan(&total, &distinct); err != nil {
		t.Fatalf("count output: %v", err)
	}
	return total, distinct
}

func uniqueIDs(ids []int64) int {
	seen := make(map[int64]struct{}, len(ids))
	for _, id := range ids {
		seen[id] = struct{}{}
	}
	return len(seen)
}

func assertTxBalanced(t *testing.T, tm *trackingTxManager) {
	t.Helper()
	begin := atomic.LoadInt32(&tm.beginN)
	term := atomic.LoadInt32(&tm.termN)
	commit := atomic.LoadInt32(&tm.commitN)
	rollback := atomic.LoadInt32(&tm.rollbackN)
	if begin != term {
		t.Fatalf("transaction handle leak: begins=%d terminalCalls=%d", begin, term)
	}
	if commit+rollback != begin {
		t.Fatalf("transactions not settled: begins=%d commits=%d rollbacks=%d", begin, commit, rollback)
	}
}

// trackingTxManager wraps the production DefaultTxManager and counts the
// lifecycle calls so tests can prove every begun transaction is committed or
// rolled back.
type trackingTxManager struct {
	inner     gobatch.TransactionManager
	beginN    int32
	commitN   int32
	rollbackN int32
	termN     int32
}

func (m *trackingTxManager) BeginTx() (interface{}, gobatch.BatchError) {
	tx, err := m.inner.BeginTx()
	if err == nil {
		atomic.AddInt32(&m.beginN, 1)
	}
	return tx, err
}

func (m *trackingTxManager) Commit(tx interface{}) gobatch.BatchError {
	atomic.AddInt32(&m.termN, 1)
	err := m.inner.Commit(tx)
	if err == nil {
		atomic.AddInt32(&m.commitN, 1)
	}
	return err
}

func (m *trackingTxManager) Rollback(tx interface{}) gobatch.BatchError {
	atomic.AddInt32(&m.termN, 1)
	err := m.inner.Rollback(tx)
	if err == nil {
		atomic.AddInt32(&m.rollbackN, 1)
	}
	return err
}

type sampleItem struct {
	ID int64
}

type sampleReader struct {
	total  int64
	openN  int32
	closeN int32
}

func (r *sampleReader) Open(execution *gobatch.StepExecution) gobatch.BatchError {
	atomic.AddInt32(&r.openN, 1)
	pos, _ := execution.StepExecutionContext.GetInt64(positionKey, 0)
	execution.StepExecutionContext.Put(positionKey, pos)
	return nil
}

func (r *sampleReader) Read(chunkCtx *gobatch.ChunkContext) (interface{}, gobatch.BatchError) {
	execCtx := chunkCtx.StepExecution.StepExecutionContext
	pos, _ := execCtx.GetInt64(positionKey, 0)
	if pos >= r.total {
		return nil, nil
	}
	id := pos + 1
	execCtx.Put(positionKey, id)
	return sampleItem{ID: id}, nil
}

func (r *sampleReader) Close(execution *gobatch.StepExecution) gobatch.BatchError {
	atomic.AddInt32(&r.closeN, 1)
	return nil
}

type sampleWriter struct {
	db         *sql.DB
	openN      int32
	closeN     int32
	mu         sync.Mutex
	attemptIDs []int64
}

func (w *sampleWriter) Open(execution *gobatch.StepExecution) gobatch.BatchError {
	atomic.AddInt32(&w.openN, 1)
	return nil
}

func (w *sampleWriter) Write(items []interface{}, chunkCtx *gobatch.ChunkContext) gobatch.BatchError {
	ids := make([]int64, 0, len(items))
	for _, item := range items {
		ids = append(ids, item.(sampleItem).ID)
	}
	w.mu.Lock()
	w.attemptIDs = append(w.attemptIDs, ids...)
	w.mu.Unlock()
	tx, ok := chunkCtx.Tx.(*sql.Tx)
	if !ok {
		return gobatch.NewBatchError(gobatch.ErrCodeGeneral, "chunk transaction is not *sql.Tx")
	}
	for _, id := range ids {
		if _, err := tx.Exec(`INSERT INTO OUTPUT_RECORD(ID, PAYLOAD) VALUES(?, ?)`, id, fmt.Sprintf("rec-%d", id)); err != nil {
			return gobatch.NewBatchError(gobatch.ErrCodeDbFail, "write output record id:%d", id, err)
		}
	}
	return nil
}

func (w *sampleWriter) Close(execution *gobatch.StepExecution) gobatch.BatchError {
	atomic.AddInt32(&w.closeN, 1)
	return nil
}

func (w *sampleWriter) attempts() []int64 {
	w.mu.Lock()
	defer w.mu.Unlock()
	out := make([]int64, len(w.attemptIDs))
	copy(out, w.attemptIDs)
	return out
}

// testGate is a ChunkListener that parks the runner inside a chosen chunk's
// BeforeChunk callback until the test releases it or the chunk context is
// cancelled by a stop request. It makes stop/restart interleavings
// deterministic.
type testGate struct {
	target   int32
	calls    int32
	reached  chan struct{}
	release  chan struct{}
	once     sync.Once
	holdOnly bool
}

func newTestGate(targetCall int) *testGate {
	return &testGate{
		target:  int32(targetCall),
		reached: make(chan struct{}),
		release: make(chan struct{}),
	}
}

func (g *testGate) BeforeChunk(chunkCtx *gobatch.ChunkContext) gobatch.BatchError {
	n := atomic.AddInt32(&g.calls, 1)
	if n != g.target {
		return nil
	}
	g.once.Do(func() { close(g.reached) })
	if g.holdOnly {
		<-g.release
		return nil
	}
	select {
	case <-g.release:
	case <-chunkCtx.Ctx.Done():
	}
	return nil
}

func (g *testGate) AfterChunk(*gobatch.ChunkContext) gobatch.BatchError { return nil }
func (g *testGate) OnError(*gobatch.ChunkContext, gobatch.BatchError)   {}

func (g *testGate) WaitReached(t *testing.T) {
	t.Helper()
	select {
	case <-g.reached:
	case <-time.After(waitTimeout):
		t.Fatal("gate was never reached")
	}
}

func (g *testGate) Release() {
	select {
	case <-g.release:
	default:
		close(g.release)
	}
}

func buildSampleJob(name string, reader *sampleReader, writer *sampleWriter, gate *testGate) gobatch.Job {
	stepBuilder := gobatch.NewStep("sample-chunk").
		Reader(reader).
		Writer(writer).
		ChunkSize(chunkSize)
	if gate != nil {
		stepBuilder.Listener(gate)
	}
	step := stepBuilder.Build()
	return gobatch.NewJob(name, step).Build()
}
