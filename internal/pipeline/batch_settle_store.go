package pipeline

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/attisvalentin/supacraft/internal/query"
	"github.com/attisvalentin/supacraft/internal/tenant"
)

// batchLedgerDDL creates the durable idempotency/compensation ledger. It uses
// the _supacraft_ prefix like the jobs and changes tables. Additive only.
var batchLedgerDDL = []string{
	`CREATE TABLE IF NOT EXISTS "_supacraft_batch_settlements" (
		"batch_id"     TEXT PRIMARY KEY,
		"status"       TEXT NOT NULL,
		"total"        INTEGER NOT NULL DEFAULT 0,
		"emails_sent"  INTEGER NOT NULL DEFAULT 0,
		"error"        TEXT NOT NULL DEFAULT '',
		"created_at"   INTEGER NOT NULL,
		"updated_at"   INTEGER NOT NULL
	)`,
	`CREATE TABLE IF NOT EXISTS "_supacraft_batch_items" (
		"batch_id"             TEXT NOT NULL,
		"order_id"             TEXT NOT NULL,
		"email"                TEXT NOT NULL DEFAULT '',
		"original_status"      TEXT NOT NULL DEFAULT '',
		"original_amount"     TEXT NOT NULL,
		"settled_amount"       TEXT NOT NULL,
		"notification_status"  TEXT NOT NULL DEFAULT 'pending',
		"message_id"           TEXT NOT NULL DEFAULT '',
		"created_at"           INTEGER NOT NULL,
		"updated_at"           INTEGER NOT NULL,
		PRIMARY KEY ("batch_id", "order_id")
	)`,
	`CREATE INDEX IF NOT EXISTS "_supacraft_batch_items_batch" ON "_supacraft_batch_items" ("batch_id")`,
}

func ensureBatchLedger(ctx context.Context, db *tenant.DB) error {
	for _, stmt := range batchLedgerDDL {
		if _, err := db.Exec(ctx, stmt); err != nil {
			return err
		}
	}
	return nil
}

type batchRow struct {
	Status     string
	Total      int
	EmailsSent int
	Error      string
	CreatedAt  int64
	UpdatedAt  int64
}

func loadBatchState(ctx context.Context, db *tenant.DB, batchID string) (*batchRow, []batchItem, error) {
	var r batchRow
	err := db.QueryRow(ctx,
		`SELECT "status", "total", "emails_sent", "error", "created_at", "updated_at"
		 FROM "_supacraft_batch_settlements" WHERE "batch_id" = ?`, batchID).
		Scan(&r.Status, &r.Total, &r.EmailsSent, &r.Error, &r.CreatedAt, &r.UpdatedAt)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, nil, nil
		}
		return nil, nil, err
	}

	rows, err := db.Query(ctx,
		`SELECT "order_id", "email", "original_status", "original_amount", "settled_amount",
		        "notification_status", "message_id"
		 FROM "_supacraft_batch_items" WHERE "batch_id" = ? ORDER BY rowid`, batchID)
	if err != nil {
		return nil, nil, err
	}
	defer rows.Close()

	var items []batchItem
	for rows.Next() {
		var it batchItem
		if err := rows.Scan(&it.OrderID, &it.Email, &it.OriginalStatus,
			&it.OriginalAmountText, &it.SettledAmountText,
			&it.NotificationStatus, &it.MessageID); err != nil {
			return nil, nil, err
		}
		if v, perr := strconv.ParseFloat(it.OriginalAmountText, 64); perr == nil {
			it.OriginalAmount = v
		}
		if v, perr := strconv.ParseFloat(it.SettledAmountText, 64); perr == nil {
			it.SettledAmount = v
		}
		items = append(items, it)
	}
	if err := rows.Err(); err != nil {
		return nil, nil, err
	}
	return &r, items, nil
}

// upsertBatchRow inserts or updates the batch header inside q (a pool or tx).
func upsertBatchRow(ctx context.Context, q tenant.Querier, batchID, status string, total, emailsSent int, errMsg string, nowMS int64) error {
	_, err := q.Exec(ctx,
		`INSERT INTO "_supacraft_batch_settlements"
		   ("batch_id","status","total","emails_sent","error","created_at","updated_at")
		 VALUES (?,?,?,?,?,?,?)
		 ON CONFLICT("batch_id") DO UPDATE SET
		   "status" = excluded."status",
		   "total" = excluded."total",
		   "emails_sent" = excluded."emails_sent",
		   "error" = excluded."error",
		   "updated_at" = excluded."updated_at"`,
		batchID, status, total, emailsSent, errMsg, nowMS, nowMS)
	if err != nil {
		return fmt.Errorf("upsert batch row: %w", err)
	}
	return nil
}

// insertBatchItems writes the item snapshots. On conflict it refreshes the
// snapshot/amount columns but preserves the durable notification progress.
func insertBatchItems(ctx context.Context, q tenant.Querier, batchID string, items []batchItem, nowMS int64) error {
	if len(items) == 0 {
		return nil
	}
	var b strings.Builder
	b.WriteString(`INSERT INTO "_supacraft_batch_items"
		("batch_id","order_id","email","original_status","original_amount","settled_amount",
		 "notification_status","message_id","created_at","updated_at") VALUES `)
	args := make([]any, 0, len(items)*10)
	for i, it := range items {
		if i > 0 {
			b.WriteByte(',')
		}
		b.WriteString(`(?,?,?,?,?,?,?,?,?,?)`)
		args = append(args,
			batchID, it.OrderID, it.Email, it.OriginalStatus,
			it.OriginalAmountText, it.SettledAmountText,
			it.NotificationStatus, it.MessageID, nowMS, nowMS)
	}
	b.WriteString(` ON CONFLICT("batch_id","order_id") DO UPDATE SET
		"email" = excluded."email",
		"original_status" = excluded."original_status",
		"original_amount" = excluded."original_amount",
		"settled_amount" = excluded."settled_amount",
		"updated_at" = excluded."updated_at"`)
	if _, err := q.Exec(ctx, b.String(), args...); err != nil {
		return fmt.Errorf("insert batch items: %w", err)
	}
	return nil
}

func markItemSent(ctx context.Context, db *tenant.DB, batchID string, it *batchItem) error {
	nowMS := time.Now().UnixMilli()
	_, err := db.Exec(ctx,
		`UPDATE "_supacraft_batch_items" SET "notification_status" = ?, "message_id" = ?, "updated_at" = ?
		 WHERE "batch_id" = ? AND "order_id" = ?`,
		batchNotifSent, it.MessageID, nowMS, batchID, it.OrderID)
	if err != nil {
		return fmt.Errorf("mark item %s sent: %w", it.OrderID, err)
	}
	return nil
}

func markBatchCompleted(ctx context.Context, db *tenant.DB, batchID string, total, emailsSent int) error {
	nowMS := time.Now().UnixMilli()
	if _, err := db.Exec(ctx,
		`UPDATE "_supacraft_batch_settlements" SET "status" = ?, "total" = ?, "emails_sent" = ?, "error" = '', "updated_at" = ?
		 WHERE "batch_id" = ?`,
		batchStatusCompleted, total, emailsSent, nowMS, batchID); err != nil {
		return fmt.Errorf("mark batch completed: %w", err)
	}
	return nil
}

func countSent(items []batchItem) int {
	n := 0
	for i := range items {
		if items[i].NotificationStatus == batchNotifSent {
			n++
		}
	}
	return n
}

func resultFromItems(batchID string, items []batchItem, replayed bool) *BatchSettleResult {
	res := &BatchSettleResult{
		BatchID:  batchID,
		Status:   batchStatusCompleted,
		Total:    len(items),
		Settled:  len(items),
		Replayed: replayed,
		Orders:   make([]BatchOrderResult, 0, len(items)),
	}
	for i := range items {
		res.Orders = append(res.Orders, items[i].result())
		if items[i].NotificationStatus == batchNotifSent {
			res.EmailsSent++
		}
	}
	if replayed {
		res.EmailsAlreadySent = res.EmailsSent
	}
	return res
}

// buildDiscountUpdate builds the absolute discounted write:
//
//	UPDATE <table> SET <amount> = CASE <id> WHEN ? THEN ? ... END,
//	                 <status> = ?
//	WHERE <id> IN (...)[ AND <status> = ?]
//
// Values are absolute (computed from the original snapshot), never relative
// to the current column value, so a retry after a failed rollback cannot
// compound the discount.
func buildDiscountUpdate(cfg BatchSettleConfig, items []batchItem, newStatus, statusCAS string) (string, []any) {
	var b strings.Builder
	fmt.Fprintf(&b, `UPDATE %s SET %s = CASE %s`,
		query.QuoteIdent(cfg.Table), query.QuoteIdent(cfg.AmountColumn), query.QuoteIdent(cfg.IDColumn))
	args := make([]any, 0, len(items)*2+2)
	for _, it := range items {
		b.WriteString(` WHEN ? THEN ?`)
		args = append(args, it.OrderID, it.SettledAmount)
	}
	b.WriteString(` END, `)
	fmt.Fprintf(&b, `%s = ?`, query.QuoteIdent(cfg.StatusColumn))
	args = append(args, newStatus)

	fmt.Fprintf(&b, ` WHERE %s IN (`, query.QuoteIdent(cfg.IDColumn))
	for i, it := range items {
		if i > 0 {
			b.WriteByte(',')
		}
		b.WriteByte('?')
		args = append(args, it.OrderID)
	}
	b.WriteByte(')')
	if statusCAS != "" {
		fmt.Fprintf(&b, ` AND %s = ?`, query.QuoteIdent(cfg.StatusColumn))
		args = append(args, statusCAS)
	}
	return b.String(), args
}

// buildRestoreUpdate builds the exact snapshot restore:
//
//	UPDATE <table> SET
//	  <amount> = CASE <id> WHEN ? THEN ? ... END,
//	  <status> = CASE <id> WHEN ? THEN ? ... END
//	WHERE <id> IN (...);
func buildRestoreUpdate(cfg BatchSettleConfig, items []batchItem) (string, []any) {
	var b strings.Builder
	fmt.Fprintf(&b, `UPDATE %s SET `, query.QuoteIdent(cfg.Table))

	fmt.Fprintf(&b, `%s = CASE %s`, query.QuoteIdent(cfg.AmountColumn), query.QuoteIdent(cfg.IDColumn))
	args := make([]any, 0, len(items)*4+len(items))
	for _, it := range items {
		b.WriteString(` WHEN ? THEN ?`)
		args = append(args, it.OrderID, it.OriginalAmount)
	}
	b.WriteString(` END, `)

	fmt.Fprintf(&b, `%s = CASE %s`, query.QuoteIdent(cfg.StatusColumn), query.QuoteIdent(cfg.IDColumn))
	for _, it := range items {
		b.WriteString(` WHEN ? THEN ?`)
		args = append(args, it.OrderID, it.OriginalStatus)
	}
	b.WriteString(` END`)

	fmt.Fprintf(&b, ` WHERE %s IN (`, query.QuoteIdent(cfg.IDColumn))
	for i, it := range items {
		if i > 0 {
			b.WriteByte(',')
		}
		b.WriteByte('?')
		args = append(args, it.OrderID)
	}
	b.WriteByte(')')
	return b.String(), args
}

// scanAmount normalizes a SQLite amount column value (REAL/INTEGER/TEXT).
func scanAmount(v any) (float64, error) {
	switch x := v.(type) {
	case nil:
		return 0, nil
	case float64:
		return x, nil
	case float32:
		return float64(x), nil
	case int64:
		return float64(x), nil
	case int:
		return float64(x), nil
	case int32:
		return float64(x), nil
	case string:
		return strconv.ParseFloat(strings.TrimSpace(x), 64)
	case []byte:
		return strconv.ParseFloat(strings.TrimSpace(string(x)), 64)
	default:
		return 0, fmt.Errorf("unsupported amount type %T", v)
	}
}

// roundMoney rounds to cents (half away from zero, matching money semantics).
func roundMoney(v float64) float64 {
	if v >= 0 {
		return math.Floor(v*100+0.5) / 100
	}
	return -math.Floor(-v*100+0.5) / 100
}

// formatMoney renders a money value with exactly two decimals for templates.
func formatMoney(v float64) string {
	return strconv.FormatFloat(roundMoney(v), 'f', 2, 64)
}
