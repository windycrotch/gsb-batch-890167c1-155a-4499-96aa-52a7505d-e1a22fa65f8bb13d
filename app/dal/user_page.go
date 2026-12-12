package dal

import (
	"context"
	"strings"

	"forgeturl-server/api/common"
	"forgeturl-server/conf"
	"forgeturl-server/dal/model"
	"forgeturl-server/dal/query"

	"gorm.io/gen"
	"gorm.io/gorm"
)

type userPageImpl struct{}

var UserPage = &userPageImpl{}

func (*userPageImpl) GetUserPageIds(ctx context.Context, uid int64, tx ...*query.Query) ([]string, error) {
	u := Q.UserPage
	if len(tx) > 0 {
		u = tx[0].UserPage
	}
	pageids := make([]string, 0)
	err := u.WithContext(ctx).Select(u.Pid).Where(u.UID.Eq(uid)).Order(u.Sort.Asc(), u.ID.Asc()).Scan(&pageids)
	if err != nil {
		return nil, transGormErr(err)
	}
	return pageids, nil
}

// SaveUserPageIds rewrites the membership list of one space. It must run inside
// WithUserPageLock. It applies a diff against the rows actually stored rather
// than deleting the whole list and reinserting it: an error between the delete
// and the insert of the old implementation could commit an empty or partial
// membership list, and a concurrent reader could observe one. Each statement
// here is scoped to this uid, so a failure rolls the whole transaction back
// without touching any other user's rows.
func (*userPageImpl) SaveUserPageIds(ctx context.Context, uid int64, pageids []string, tx ...*query.Query) error {
	u := Q.UserPage
	if len(tx) > 0 {
		u = tx[0].UserPage
	}

	rows, err := u.WithContext(ctx).Select(u.Pid).Where(u.UID.Eq(uid)).Find()
	if err != nil {
		return transGormErr(err)
	}
	existing := make(map[string]bool, len(rows))
	for _, row := range rows {
		existing[row.Pid] = true
	}

	wanted := make(map[string]bool, len(pageids))
	newRows := make([]*model.UserPage, 0, len(pageids))
	for idx, pageid := range pageids {
		if wanted[pageid] {
			// Never create a second (uid, pid) row; the unique index would turn
			// it into an error anyway, fail loudly before writing anything.
			return common.ErrBadRequest("duplicate page id")
		}
		wanted[pageid] = true
		if !existing[pageid] {
			newRows = append(newRows, &model.UserPage{UID: uid, Pid: pageid, Sort: int64(idx)})
		}
	}

	removed := make([]string, 0)
	for pid := range existing {
		if !wanted[pid] {
			removed = append(removed, pid)
		}
	}
	if len(removed) > 0 {
		// Physical delete: a soft-deleted row keeps (uid, pid) occupied by the
		// unique index and would block joining the same link again later.
		if _, err = u.WithContext(ctx).Unscoped().Where(u.UID.Eq(uid), u.Pid.In(removed...)).Delete(); err != nil {
			return transGormErr(err)
		}
	}

	if len(newRows) > 0 {
		// A legacy soft-deleted row can still occupy (uid, pid): hard-remove it
		// first so the plain insert cannot collide with the unique index.
		newPids := make([]string, 0, len(newRows))
		for _, row := range newRows {
			newPids = append(newPids, row.Pid)
		}
		if _, err = u.WithContext(ctx).Unscoped().Where(u.UID.Eq(uid), u.Pid.In(newPids...)).Delete(); err != nil {
			return transGormErr(err)
		}
		if err = u.WithContext(ctx).Create(newRows...); err != nil {
			return transGormErr(err)
		}
	}

	if len(pageids) > 0 {
		// Realign every surviving row's position in one statement. CASE is
		// valid in both MySQL and SQLite (used by the in-process tests), unlike
		// MySQL-specific VALUES() references inside an upsert.
		caseSQL, args := buildSortCaseExpr(pageids)
		if err = u.WithContext(ctx).UnderlyingDB().
			Model(&model.UserPage{}).
			Where("uid = ? AND pid IN ?", uid, pageids).
			UpdateColumn("sort", gorm.Expr(caseSQL, args...)).Error; err != nil {
			return transGormErr(err)
		}
	}
	return nil
}

// buildSortCaseExpr renders "CASE pid WHEN ? THEN ? ... ELSE sort END" with
// every literal passed as a bound parameter, so neither ids nor positions can
// be interpreted as SQL.
func buildSortCaseExpr(pageids []string) (string, []interface{}) {
	var builder strings.Builder
	builder.WriteString("CASE pid")
	args := make([]interface{}, 0, len(pageids)*2)
	for idx, pageid := range pageids {
		builder.WriteString(" WHEN ? THEN ?")
		args = append(args, pageid, int64(idx))
	}
	builder.WriteString(" ELSE sort END")
	return builder.String(), args
}

func (*userPageImpl) DeleteUserPageId(ctx context.Context, uid int64, pageid string, tx ...*query.Query) (int64, error) {
	u := Q.UserPage
	if len(tx) > 0 {
		u = tx[0].UserPage
	}
	result, err := u.WithContext(ctx).Unscoped().Where(u.UID.Eq(uid), u.Pid.Eq(pageid)).Delete()
	if err != nil {
		return 0, transGormErr(err)
	}
	return result.RowsAffected, nil
}

// RealDeletePage is used when the page itself is deleted. Entries held through
// a shared link (R/E/A ids) are intentionally kept so each holder's space
// shows an inaccessible placeholder they can remove themselves; the owner's
// own O entry is removed together with the page.
func (*userPageImpl) RealDeletePage(ctx context.Context, page *model.Page, tx ...*query.Query) error {
	u := Q.UserPage
	if len(tx) > 0 {
		u = tx[0].UserPage
	}
	_, err := u.WithContext(ctx).Unscoped().Where(u.UID.Eq(page.UID), u.Pid.Eq(page.Pid)).Delete()
	if err != nil {
		return transGormErr(err)
	}
	return nil
}

func (*userPageImpl) BatchRemovePageLink(ctx context.Context, pageid string, tx ...*query.Query) (int64, error) {
	// 批量删除pageid
	u := Q.UserPage
	if len(tx) > 0 {
		u = tx[0].UserPage
	}
	pT := conf.ParseIdType(pageid)
	var result gen.ResultInfo
	if pT == conf.OwnerPage {
		// 删除该页面，必须是通过uid删除
		return 0, common.ErrNotSupport()
	}

	result, err := u.WithContext(ctx).Where(u.Pid.Eq(pageid)).Delete()
	if err != nil {
		return 0, transGormErr(err)
	}
	return result.RowsAffected, nil
}
