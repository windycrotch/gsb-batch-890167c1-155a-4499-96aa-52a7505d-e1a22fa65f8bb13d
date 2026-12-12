package pipeline

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/attisvalentin/supacraft/internal/query"
	"github.com/attisvalentin/supacraft/internal/tenant"
	"github.com/google/uuid"
)

// Batch settlement limits and ledger statuses.
const (
	// MaxBatchOrders is the hard ceiling for one settlement batch.
	MaxBatchOrders = 200

	DefaultBatchTable        = "orders"
	DefaultBatchIDColumn     = "id"
	DefaultBatchStatusColumn = "status"
	DefaultBatchAmountColumn = "amount"
	DefaultBatchEmailColumn  = "email"

	DefaultPendingStatus = "pending"
	DefaultSettledStatus = "settled"

	batchStatusRunning     = "running"
	batchStatusCompleted   = "completed"
	batchStatusRolledBack = "rolled_back"

	batchNotifPending = "pending"
	batchNotifSent    = "sent"

	// defaultRollbackTimeout bounds the compensation transaction when the
	// request context has already been canceled.
	defaultRollbackTimeout = 10 * time.Second
)

// Recognizable sentinel errors. Callers use errors.Is to distinguish the
// failure class and decide whether retrying the same BatchID is safe.
var (
	// ErrBatchTooLarge means the selected batch exceeds MaxBatchOrders.
	ErrBatchTooLarge = errors.New("batch settlement exceeds the maximum of 200 orders")
	// ErrBatchConflict means another execution of the same BatchID is active
	// and the caller requested fail-fast conflict behavior.
	ErrBatchConflict = errors.New("batch settlement conflict: the same batch is already running")
	// ErrBatchRollbackFailed means compensation itself failed; the database
	// is left in an all-or-nothing committed state and the batch must be
	// retried. The returned *BatchSettleError carries the rollback cause.
	ErrBatchRollbackFailed = errors.New("batch settlement rollback failed; retry the same batch")
	// ErrBatchNotification means a customer notification failed and the
	// batch was compensated (amounts restored).
	ErrBatchNotification = errors.New("batch settlement notification failed")
	// ErrBatchCanceled means the request was canceled mid-settlement and the
	// batch was compensated.
	ErrBatchCanceled = errors.New("batch settlement canceled")
)

// Batch error codes surfaced on *BatchSettleError.Code.
const (
	BatchCodeInvalidRequest    = "invalid_request"
	BatchCodeTooLarge          = "too_large"
	BatchCodeConflict          = "conflict"
	BatchCodeDatabase          = "database_error"
	BatchCodeNotification      = "notification_failed"
	BatchCodeCanceled          = "canceled"
	BatchCodeRollbackFailed    = "rollback_failed"
	BatchCodeResumeFailed      = "resume_failed"
)

var (
	batchIdentRe = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]{0,63}$`)
	batchIDRe    = regexp.MustCompile(`^[A-Za-z0-9_-]{1,128}$`)
)

// BatchBusyPolicy decides what a concurrent caller of the same BatchID does
// while the first execution is still running.
type BatchBusyPolicy int

const (
	// BatchWaitForResult waits for the active execution and returns its
	// completed result (marked Replayed when the ledger already completed).
	BatchWaitForResult BatchBusyPolicy = iota
	// BatchReturnConflict fails fast with ErrBatchConflict.
	BatchReturnConflict
)

// BatchSettleConfig maps the orders table shape and the discount rule. All
// identifiers are validated before reaching SQL; values are bound parameters.
type BatchSettleConfig struct {
	Table         string
	IDColumn      string
	StatusColumn  string
	AmountColumn  string
	EmailColumn   string
	PendingStatus string
	SettledStatus string
	// DiscountRate is the fraction discounted, e.g. 0.10 settles at 90%.
	// Must be in [0, 1).
	DiscountRate float64
	// MaxOrders caps the selected batch; clamped to MaxBatchOrders.
	MaxOrders int
	// Subject/TextBody/HTMLBody are the settlement notification templates
	// rendered through the existing email.send interpolation
	// ({{order.id}}, {{order.email}}, {{order.original_amount}},
	// {{order.settled_amount}}). Empty values get built-in defaults.
	Subject  string
	TextBody string
	HTMLBody string
}

func (c BatchSettleConfig) normalized() (BatchSettleConfig, error) {
	out := c
	if out.Table == "" {
		out.Table = DefaultBatchTable
	}
	if out.IDColumn == "" {
		out.IDColumn = DefaultBatchIDColumn
	}
	if out.StatusColumn == "" {
		out.StatusColumn = DefaultBatchStatusColumn
	}
	if out.AmountColumn == "" {
		out.AmountColumn = DefaultBatchAmountColumn
	}
	if out.EmailColumn == "" {
		out.EmailColumn = DefaultBatchEmailColumn
	}
	if out.PendingStatus == "" {
		out.PendingStatus = DefaultPendingStatus
	}
	if out.SettledStatus == "" {
		out.SettledStatus = DefaultSettledStatus
	}
	if out.MaxOrders <= 0 || out.MaxOrders > MaxBatchOrders {
		out.MaxOrders = MaxBatchOrders
	}
	if out.DiscountRate < 0 || out.DiscountRate >= 1 {
		return out, fmt.Errorf("discount_rate must be in [0, 1), got %v", out.DiscountRate)
	}
	for label, ident := range map[string]string{
		"table": out.Table, "id_column": out.IDColumn,
		"status_column": out.StatusColumn, "amount_column": out.AmountColumn,
		"email_column": out.EmailColumn,
	} {
		if !batchIdentRe.MatchString(ident) {
			return out, fmt.Errorf("invalid %s identifier %q", label, ident)
		}
	}
	if strings.TrimSpace(out.Subject) == "" {
		out.Subject = "订单 {{order.id}} 结算通知"
	}
	if strings.TrimSpace(out.TextBody) == "" && strings.TrimSpace(out.HTMLBody) == "" {
		out.TextBody = "您的订单 {{order.id}} 已完成结算。\n" +
			"结算前金额：{{order.original_amount}}；折扣后金额：{{order.settled_amount}}。\n" +
			"感谢您的惠顾。"
	}
	return out, nil
}

// BatchSettleRequest is one retryable batch settlement invocation.
type BatchSettleRequest struct {
	// BatchID is the idempotency key of "the same batch". The same BatchID
	// is used for retries and concurrent duplicate submissions. When empty
	// a unique id is generated (a one-off batch with no replay identity).
	BatchID string
	Config  BatchSettleConfig

	// TenantConfig supplies SMTP settings for the existing email.send step
	// and change emission. Required for notification delivery.
	TenantConfig *tenant.TenantConfig
	// Mailer overrides delivery; when nil the context sandbox mailer is used
	// (testrun) or a real SMTP mailer is constructed, exactly like email.send.
	Mailer Mailer
	// OnBusy controls concurrent same-BatchID callers.
	OnBusy BatchBusyPolicy
	// RollbackTimeout bounds compensation once the request context is gone.
	RollbackTimeout time.Duration
}

// BatchOrderResult is the per-order outcome in a BatchSettleResult.
type BatchOrderResult struct {
	ID                 string  `json:"id"`
	Email              string  `json:"email"`
	OriginalAmount     float64 `json:"original_amount"`
	SettledAmount      float64 `json:"settled_amount"`
	NotificationStatus string  `json:"notification_status"`
	MessageID          string  `json:"message_id,omitempty"`
}

// BatchSettleResult is the outcome of a batch settlement.
type BatchSettleResult struct {
	BatchID           string              `json:"batch_id"`
	Status            string              `json:"status"`
	Total             int                 `json:"total"`
	Settled           int                 `json:"settled"`
	EmailsSent        int                 `json:"emails_sent"`
	EmailsAlreadySent int                 `json:"emails_already_sent"`
	Replayed          bool                `json:"replayed"`
	Orders            []BatchOrderResult `json:"orders"`
}

// BatchSettleError carries the failure class and compensation state.
type BatchSettleError struct {
	Code          string
	BatchID       string
	Cause         error
	RolledBack    bool
	RollbackErr   error
	FailedOrderID string
}

func (e *BatchSettleError) Error() string {
	var b strings.Builder
	fmt.Fprintf(&b, "batch settle %s failed (%s)", e.BatchID, e.Code)
	if e.FailedOrderID != "" {
		fmt.Fprintf(&b, " at order %s", e.FailedOrderID)
	}
	if e.Cause != nil {
		fmt.Fprintf(&b, ": %v", e.Cause)
	}
	if e.RollbackErr != nil {
		fmt.Fprintf(&b, " | rollback error: %v", e.RollbackErr)
	}
	if e.RolledBack {
		b.WriteString(" | batch amounts restored to pre-settlement values")
	}
	return b.String()
}

// Unwrap exposes the trigger and, when compensation failed, the rollback
// sentinel so errors.Is/errors.As classify the failure.
func (e *BatchSettleError) Unwrap() []error {
	if e.RollbackErr != nil {
		return []error{e.Cause, fmt.Errorf("%w: %w", ErrBatchRollbackFailed, e.RollbackErr)}
	}
	if e.Cause != nil {
		return []error{e.Cause}
	}
	return nil
}

// batchItem is one ledger row plus its in-memory snapshot.
type batchItem struct {
	OrderID            string
	Email              string
	OriginalStatus     string
	OriginalAmount     float64
	SettledAmount      float64
	OriginalAmountText string
	SettledAmountText  string
	NotificationStatus string
	MessageID          string
}

func (it *batchItem) result() BatchOrderResult {
	return BatchOrderResult{
		ID:                 it.OrderID,
		Email:              it.Email,
		OriginalAmount:     it.OriginalAmount,
		SettledAmount:      it.SettledAmount,
		NotificationStatus: it.NotificationStatus,
		MessageID:          it.MessageID,
	}
}

// batchRunGate is the in-process single-flight entry for an active BatchID.
type batchRunGate struct {
	done   chan struct{}
	result *BatchSettleResult
	err    error
}

// batchRunRegistry serializes concurrent submissions of the same batch within
// this process. Durable idempotency across calls/retries lives in the ledger.
type batchRunRegistry struct {
	mu   sync.Mutex
	runs map[string]*batchRunGate
	// OnBegin, when set, is invoked after a begin decision. owned reports
	// whether the caller owns the newly registered gate; false means it found
	// an active execution and will wait. It is an observability/test hook and
	// must not call back into the registry.
	OnBegin func(batchID string, owned bool)
}

func newBatchRunRegistry() *batchRunRegistry {
	return &batchRunRegistry{runs: make(map[string]*batchRunGate)}
}

var defaultBatchRegistry = newBatchRunRegistry()

// begin registers a running gate for id. When owned is false the returned
// gate belongs to another in-flight execution and the caller waits on it.
func (r *batchRunRegistry) begin(id string) (gate *batchRunGate, owned bool) {
	r.mu.Lock()
	if existing, ok := r.runs[id]; ok {
		r.mu.Unlock()
		if r.OnBegin != nil {
			r.OnBegin(id, false)
		}
		return existing, false
	}
	gate = &batchRunGate{done: make(chan struct{})}
	r.runs[id] = gate
	r.mu.Unlock()
	if r.OnBegin != nil {
		r.OnBegin(id, true)
	}
	return gate, true
}

func (r *batchRunRegistry) finish(id string, g *batchRunGate, result *BatchSettleResult, err error) {
	r.mu.Lock()
	if cur, ok := r.runs[id]; ok && cur == g {
		delete(r.runs, id)
	}
	r.mu.Unlock()
	g.result = result
	g.err = err
	close(g.done)
}

// BatchSettler executes retryable, idempotent batch settlements against one
// tenant SQLite database.
type BatchSettler struct {
	DB       *tenant.DB
	Registry *batchRunRegistry
}

// NewBatchSettler builds a settler for db. A nil registry uses the process
// default (correct for the API server and for tests sharing one process).
func NewBatchSettler(db *tenant.DB) *BatchSettler {
	return &BatchSettler{DB: db, Registry: defaultBatchRegistry}
}

// SettleBatch is the package-level convenience entry point.
func SettleBatch(ctx context.Context, db *tenant.DB, req BatchSettleRequest) (*BatchSettleResult, error) {
	return NewBatchSettler(db).Settle(ctx, req)
}

// Settle runs one batch settlement with the full retry/concurrency protocol.
func (s *BatchSettler) Settle(ctx context.Context, req BatchSettleRequest) (result *BatchSettleResult, err error) {
	cfg, err := req.Config.normalized()
	if err != nil {
		return nil, &BatchSettleError{Code: BatchCodeInvalidRequest, BatchID: strings.TrimSpace(req.BatchID), Cause: err}
	}
	batchID := strings.TrimSpace(req.BatchID)
	if batchID == "" {
		batchID = uuid.NewString()
	}
	if !batchIDRe.MatchString(batchID) {
		return nil, &BatchSettleError{Code: BatchCodeInvalidRequest, BatchID: batchID,
			Cause: fmt.Errorf("batch id must match %s", batchIDRe.String())}
	}
	if s == nil || s.DB == nil {
		return nil, &BatchSettleError{Code: BatchCodeDatabase, BatchID: batchID, Cause: errors.New("batch settler has no database")}
	}
	registry := s.Registry
	if registry == nil {
		registry = defaultBatchRegistry
	}

	gate, owned := registry.begin(batchID)
	if !owned {
		if req.OnBusy == BatchReturnConflict {
			return nil, &BatchSettleError{Code: BatchCodeConflict, BatchID: batchID,
				Cause: fmt.Errorf("%w: batch %s is already running", ErrBatchConflict, batchID)}
		}
		select {
		case <-gate.done:
			if gate.err != nil {
				return nil, gate.err
			}
			replayed := *gate.result
			replayed.Replayed = true
			return &replayed, nil
		case <-ctx.Done():
			return nil, &BatchSettleError{Code: BatchCodeCanceled, BatchID: batchID,
				Cause: fmt.Errorf("%w: waiting for concurrent batch: %w", ErrBatchCanceled, ctx.Err())}
		}
	}
	defer func() { registry.finish(batchID, gate, result, err) }()

	if err := ensureBatchLedger(ctx, s.DB); err != nil {
		return nil, &BatchSettleError{Code: BatchCodeDatabase, BatchID: batchID, Cause: fmt.Errorf("create batch ledger: %w", err)}
	}

	row, items, err := loadBatchState(ctx, s.DB, batchID)
	if err != nil {
		return nil, &BatchSettleError{Code: BatchCodeDatabase, BatchID: batchID, Cause: fmt.Errorf("load batch ledger: %w", err)}
	}

	// A completed batch is the durable idempotent replay: zero writes, zero
	// notifications, same result.
	if row != nil && row.Status == batchStatusCompleted {
		return resultFromItems(batchID, items, true), nil
	}

	// Existing non-completed ledger (rolled_back, or running left by a failed
	// compensation/process): resume from the stored snapshots. The write is
	// an absolute assignment computed from the ORIGINAL values, so retrying
	// can never compound a discount.
	if row != nil {
		for i := range items {
			if items[i].OriginalAmountText != "" {
				if v, perr := strconv.ParseFloat(items[i].OriginalAmountText, 64); perr == nil {
					items[i].OriginalAmount = v
				}
			}
			items[i].SettledAmount = roundMoney(items[i].OriginalAmount*(1-cfg.DiscountRate))
			items[i].SettledAmountText = formatMoney(items[i].SettledAmount)
		}
		if err := s.applySettlementWrite(ctx, cfg, batchID, items, req.TenantConfig); err != nil {
			return nil, &BatchSettleError{Code: BatchCodeResumeFailed, BatchID: batchID, Cause: err}
		}
	} else {
		// Fresh batch: select pending orders inside the write transaction so
		// the claim, the discounted write and the ledger rows commit together.
		items, err = s.planAndWriteNewBatch(ctx, cfg, batchID, req.TenantConfig)
		if err != nil {
			var tooLarge *BatchSettleError
			if errors.As(err, &tooLarge) {
				return nil, err
			}
			return nil, &BatchSettleError{Code: BatchCodeDatabase, BatchID: batchID, Cause: err}
		}
		if len(items) == 0 {
			now := time.Now().UnixMilli()
			if err := upsertBatchRow(ctx, s.DB, batchID, batchStatusCompleted, 0, 0, "", now); err != nil {
				return nil, &BatchSettleError{Code: BatchCodeDatabase, BatchID: batchID, Cause: err}
			}
			return &BatchSettleResult{BatchID: batchID, Status: batchStatusCompleted, Orders: []BatchOrderResult{}}, nil
		}
	}

	// Notification phase. Already-sent items (durable progress from an
	// earlier attempt) are skipped, guaranteeing at most one notification per
	// order across retries.
	mailer := resolveBatchMailer(ctx, req.Mailer)
	mailDeps := &StepDeps{
		Config:       req.TenantConfig,
		Mailer:       mailer,
		FunctionID:   "batch_settle",
		FunctionName: "batch_settle",
	}

	sentThisCall := 0
	alreadySent := 0
	for i := range items {
		it := &items[i]
		if it.NotificationStatus == batchNotifSent {
			alreadySent++
			continue
		}
		if err := ctx.Err(); err != nil {
			trigger := fmt.Errorf("%w: %w", ErrBatchCanceled, err)
			return nil, s.compensate(ctx, cfg, req, batchID, items, it.OrderID, trigger)
		}

		sendErr := sendSettlementNotification(ctx, mailDeps, cfg, it)
		if sendErr != nil {
			if ctx.Err() != nil {
				trigger := fmt.Errorf("%w: order %s aborted: %w", ErrBatchCanceled, it.OrderID, sendErr)
				return nil, s.compensate(ctx, cfg, req, batchID, items, it.OrderID, trigger)
			}
			trigger := fmt.Errorf("%w: order %s: %w", ErrBatchNotification, it.OrderID, sendErr)
			return nil, s.compensate(ctx, cfg, req, batchID, items, it.OrderID, trigger)
		}

		it.NotificationStatus = batchNotifSent
		sentThisCall++
		if err := markItemSent(ctx, s.DB, batchID, it); err != nil {
			// The email went out but its progress row could not be updated.
			// Treat as a batch failure and compensate; the retry skips only
			// durably-recorded sends, and the ledger lets ops reconcile.
			trigger := fmt.Errorf("record notification for order %s: %w", it.OrderID, err)
			return nil, s.compensate(ctx, cfg, req, batchID, items, it.OrderID, trigger)
		}
	}

	if err := markBatchCompleted(ctx, s.DB, batchID, len(items), len(items)); err != nil {
		return nil, s.compensate(ctx, cfg, req, batchID, items, "", fmt.Errorf("mark batch completed: %w", err))
	}

	res := resultFromItems(batchID, items, false)
	res.EmailsSent = sentThisCall
	res.EmailsAlreadySent = alreadySent
	return res, nil
}

// compensate restores every order's exact pre-settlement snapshot in one
// atomic transaction and marks the batch rolled_back. Compensation runs on a
// detached, bounded context so a canceled request still rolls the writeback
// back. A compensation failure returns ErrBatchRollbackFailed with no partial
// restore (the compensation transaction is rolled back as a unit).
func (s *BatchSettler) compensate(ctx context.Context, cfg BatchSettleConfig, req BatchSettleRequest, batchID string, items []batchItem, failedOrderID string, trigger error) *BatchSettleError {
	timeout := req.RollbackTimeout
	if timeout <= 0 {
		timeout = defaultRollbackTimeout
	}
	rbCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), timeout)
	defer cancel()

	rbErr := s.runRestore(rbCtx, cfg, batchID, items, req.TenantConfig)
	if rbErr != nil {
		return &BatchSettleError{
			Code:          BatchCodeRollbackFailed,
			BatchID:       batchID,
			Cause:         trigger,
			RolledBack:    false,
			RollbackErr:   rbErr,
			FailedOrderID: failedOrderID,
		}
	}

	code := BatchCodeNotification
	if errors.Is(trigger, ErrBatchCanceled) {
		code = BatchCodeCanceled
	}
	return &BatchSettleError{
		Code:          code,
		BatchID:       batchID,
		Cause:         trigger,
		RolledBack:    true,
		FailedOrderID: failedOrderID,
	}
}

// resolveBatchMailer mirrors the email.send step's mailer selection.
func resolveBatchMailer(ctx context.Context, override Mailer) Mailer {
	if sb := SandboxFrom(ctx); sb != nil && sb.Mailer != nil {
		return sb.Mailer
	}
	if override != nil {
		return override
	}
	return NewSMTPMailer()
}

// sendSettlementNotification renders and sends one order's notification
// through the existing email.send pipeline step (same validation, rendering,
// SMTP path and failure logging).
func sendSettlementNotification(ctx context.Context, deps *StepDeps, cfg BatchSettleConfig, it *batchItem) error {
	step := &tenant.FunctionStep{
		Type:    "email.send",
		Mode:    "raw",
		To:      []string{"{{order.email}}"},
		Subject: cfg.Subject,
		Text:    cfg.TextBody,
		HTML:    cfg.HTMLBody,
		Assign:  "emailResult",
	}
	pCtx := NewPipelineContext()
	pCtx.Set("order", map[string]any{
		"id":               it.OrderID,
		"email":            it.Email,
		"original_amount":  formatMoney(it.OriginalAmount),
		"settled_amount":   formatMoney(it.SettledAmount),
		"discount_rate":    cfg.DiscountRate,
		"amount":           formatMoney(it.SettledAmount),
	})
	if err := ExecuteEmailSend(ctx, step, pCtx, deps); err != nil {
		return err
	}
	if raw, ok := pCtx.Get("emailResult"); ok {
		if m, ok := raw.(map[string]any); ok {
			if mid, _ := m["message_id"].(string); mid != "" {
				it.MessageID = mid
			}
		}
	}
	return nil
}

// planAndWriteNewBatch selects pending orders and atomically writes the
// discounted amounts plus the ledger rows.
func (s *BatchSettler) planAndWriteNewBatch(ctx context.Context, cfg BatchSettleConfig, batchID string, tcfg *tenant.TenantConfig) ([]batchItem, error) {
	tx, err := s.DB.Begin(ctx)
	if err != nil {
		return nil, fmt.Errorf("begin write transaction: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	selectSQL := fmt.Sprintf(
		`SELECT %s, %s, %s, %s FROM %s WHERE %s = ? ORDER BY %s ASC LIMIT ?`,
		query.QuoteIdent(cfg.IDColumn), query.QuoteIdent(cfg.EmailColumn),
		query.QuoteIdent(cfg.AmountColumn), query.QuoteIdent(cfg.StatusColumn),
		query.QuoteIdent(cfg.Table), query.QuoteIdent(cfg.StatusColumn),
		query.QuoteIdent(cfg.IDColumn),
	)
	rows, err := tx.Query(ctx, selectSQL, cfg.PendingStatus, cfg.MaxOrders+1)
	if err != nil {
		return nil, fmt.Errorf("select pending orders: %w", err)
	}
	var items []batchItem
	for rows.Next() {
		var id, email, status string
		var amountRaw any
		if err := rows.Scan(&id, &email, &amountRaw, &status); err != nil {
			_ = rows.Close()
			return nil, fmt.Errorf("scan order: %w", err)
		}
		original, err := scanAmount(amountRaw)
		if err != nil {
			_ = rows.Close()
			return nil, fmt.Errorf("order %s amount: %w", id, err)
		}
		items = append(items, batchItem{
			OrderID:        id,
			Email:          email,
			OriginalStatus: status,
			OriginalAmount: original,
			OriginalAmountText: strconv.FormatFloat(original, 'g', -1, 64),
		})
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return nil, fmt.Errorf("select pending orders: %w", err)
	}
	if err := rows.Close(); err != nil {
		return nil, fmt.Errorf("close order rows: %w", err)
	}

	if len(items) > cfg.MaxOrders {
		return nil, &BatchSettleError{
			Code:    BatchCodeTooLarge,
			BatchID: batchID,
			Cause:   fmt.Errorf("%w: %d pending orders, limit is %d; split the batch", ErrBatchTooLarge, len(items)-1, cfg.MaxOrders),
		}
	}
	if len(items) == 0 {
		return nil, nil
	}

	now := time.Now().UnixMilli()
	for i := range items {
		items[i].SettledAmount = roundMoney(items[i].OriginalAmount * (1 - cfg.DiscountRate))
		items[i].SettledAmountText = formatMoney(items[i].SettledAmount)
	}

	updateSQL, updateArgs := buildDiscountUpdate(cfg, items, cfg.SettledStatus, cfg.PendingStatus)
	changed, err := query.QueryMaps(ctx, tx, time.UTC, updateSQL+" RETURNING *", updateArgs...)
	if err != nil {
		return nil, fmt.Errorf("write discounted amounts: %w", err)
	}
	if len(changed) != len(items) {
		// A concurrent writer changed the status precondition; do not settle
		// a subset. The transaction rolls back the claim and ledger inserts.
		return nil, &BatchSettleError{
			Code:    BatchCodeConflict,
			BatchID: batchID,
			Cause: fmt.Errorf("%w: %d of %d orders still matched the pending precondition",
				ErrBatchConflict, len(changed), len(items)),
		}
	}

	if err := upsertBatchRow(ctx, tx, batchID, batchStatusRunning, len(items), 0, "", now); err != nil {
		return nil, err
	}
	if err := insertBatchItems(ctx, tx, batchID, items, now); err != nil {
		return nil, err
	}
	if tcfg != nil {
		if err := tenant.EmitChanges(ctx, tx, tcfg, cfg.Table, tenant.OpUpdate, changed); err != nil {
			return nil, fmt.Errorf("emit order changes: %w", err)
		}
	}
	if err := tx.Commit(); err != nil {
		return nil, fmt.Errorf("commit batch write: %w", err)
	}
	return items, nil
}

// applySettlementWrite re-applies the absolute discounted values for a
// resumed batch. It does not use a status CAS: the rows may be pending (after
// a successful compensation) or still settled/discounted (after a failed
// compensation), and the absolute assignment converges either way.
func (s *BatchSettler) applySettlementWrite(ctx context.Context, cfg BatchSettleConfig, batchID string, items []batchItem, tcfg *tenant.TenantConfig) error {
	tx, err := s.DB.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin resume transaction: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	updateSQL, updateArgs := buildDiscountUpdate(cfg, items, cfg.SettledStatus, "")
	changed, err := query.QueryMaps(ctx, tx, time.UTC, updateSQL+" RETURNING *", updateArgs...)
	if err != nil {
		return fmt.Errorf("rewrite discounted amounts: %w", err)
	}
	if len(changed) != len(items) {
		return fmt.Errorf("resume write matched %d of %d orders", len(changed), len(items))
	}

	now := time.Now().UnixMilli()
	if err := upsertBatchRow(ctx, tx, batchID, batchStatusRunning, len(items), countSent(items), "", now); err != nil {
		return err
	}
	if err := insertBatchItems(ctx, tx, batchID, items, now); err != nil {
		return err
	}
	if tcfg != nil {
		if err := tenant.EmitChanges(ctx, tx, tcfg, cfg.Table, tenant.OpUpdate, changed); err != nil {
			return fmt.Errorf("emit order changes: %w", err)
		}
	}
	return tx.Commit()
}

// runRestore atomically restores each order's exact original amount and
// status from the batch snapshots and marks the ledger rolled_back.
func (s *BatchSettler) runRestore(ctx context.Context, cfg BatchSettleConfig, batchID string, items []batchItem, tcfg *tenant.TenantConfig) error {
	tx, err := s.DB.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin rollback transaction: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	restoreSQL, restoreArgs := buildRestoreUpdate(cfg, items)
	restored, err := query.QueryMaps(ctx, tx, time.UTC, restoreSQL+" RETURNING *", restoreArgs...)
	if err != nil {
		return fmt.Errorf("restore order amounts: %w", err)
	}
	if len(restored) != len(items) {
		return fmt.Errorf("restore matched %d of %d orders", len(restored), len(items))
	}

	now := time.Now().UnixMilli()
	if _, err := tx.Exec(ctx,
		`UPDATE "_supacraft_batch_settlements" SET status = ?, error = ?, updated_at = ? WHERE batch_id = ?`,
		batchStatusRolledBack, "notification/cancellation failure; amounts restored", now, batchID); err != nil {
		return fmt.Errorf("mark batch rolled back: %w", err)
	}
	if tcfg != nil {
		if err := tenant.EmitChanges(ctx, tx, tcfg, cfg.Table, tenant.OpUpdate, restored); err != nil {
			return fmt.Errorf("emit restore changes: %w", err)
		}
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit rollback: %w", err)
	}
	return nil
}
