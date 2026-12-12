package api

import (
	"context"
	"slices"

	"forgeturl-server/api/common"
	"forgeturl-server/api/space"
	"forgeturl-server/conf"
	"forgeturl-server/dal"
	"forgeturl-server/dal/query"
	"forgeturl-server/pkg/middleware"
	gapi "github.com/sunmi-OS/gocore/v2/api"
)

func validateSharedPageID(id string) error {
	if !conf.ValidPageID(id) {
		return common.ErrBadRequest("invalid share id")
	}
	switch conf.ParseIdType(id) {
	case conf.ReadOnlyPage, conf.EditPage, conf.AdminPage:
		return nil
	default:
		return common.ErrBadRequest("expected a shared page id")
	}
}

func (s spaceServiceImpl) AddSharedPage(c *gapi.Context, req *space.AddSharedPageReq) (*space.AddSharedPageResp, error) {
	return addSharedPage(c.Request.Context(), middleware.GetLoginUid(c), req.PageId)
}

func addSharedPage(ctx context.Context, uid int64, id string) (*space.AddSharedPageResp, error) {
	if uid == 0 {
		return nil, common.ErrNeedLogin("")
	}
	if err := validateSharedPageID(id); err != nil {
		return nil, err
	}
	resp := &space.AddSharedPageResp{}
	err := dal.WithUserPageLock(ctx, uid, func(tx *query.Query) error {
		page, err := dal.Page.GetPageBrief(ctx, uid, id, tx)
		if err != nil {
			return err
		}
		if page.UID == uid {
			resp.PageBrief = toPageBrief(uid, page.Pid, page)
			resp.AlreadyAdded = true
			resp.PageIds, err = dal.UserPage.GetUserPageIds(ctx, uid, tx)
			return err
		}
		resp.PageBrief = toPageBrief(uid, id, page)
		resp.PageIds, resp.AlreadyAdded, err = dal.UserPage.AppendSharedPage(ctx, uid, id, tx)
		return err
	})
	if err != nil {
		return nil, err
	}
	return resp, nil
}

func (s spaceServiceImpl) RemoveSharedPage(c *gapi.Context, req *space.RemoveSharedPageReq) (*space.RemoveSharedPageResp, error) {
	return removeSharedPage(c.Request.Context(), middleware.GetLoginUid(c), req.PageId)
}

func removeSharedPage(ctx context.Context, uid int64, id string) (*space.RemoveSharedPageResp, error) {
	if uid == 0 {
		return nil, common.ErrNeedLogin("")
	}
	if err := validateSharedPageID(id); err != nil {
		return nil, err
	}
	resp := &space.RemoveSharedPageResp{}
	err := dal.WithUserPageLock(ctx, uid, func(tx *query.Query) error {
		page, err := dal.Page.GetPageBrief(ctx, uid, id, tx)
		if err != nil && !common.IsErrNotFound(err) {
			return err
		}
		if err == nil && page.UID == uid {
			return common.ErrBadRequest("owned pages cannot be removed as a shared entry")
		}
		// Resolve membership from the stored list rather than trusting the
		// request: an id the space never held must not delete anything, and the
		// returned list always reflects the rows actually committed.
		resp.PageIds, err = dal.UserPage.GetUserPageIds(ctx, uid, tx)
		if err != nil {
			return err
		}
		if !slices.Contains(resp.PageIds, id) {
			// Idempotent: removing a revoked placeholder twice, or an id that
			// was never in this space, leaves the current list untouched.
			return nil
		}
		if _, err = dal.UserPage.DeleteUserPageId(ctx, uid, id, tx); err != nil {
			return err
		}
		resp.PageIds = slices.DeleteFunc(append([]string(nil), resp.PageIds...), func(existing string) bool {
			return existing == id
		})
		return nil
	})
	if err != nil {
		return nil, err
	}
	return resp, nil
}
