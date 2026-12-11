/*
 * SPDX-License-Identifier: Apache-2.0
 * Copyright 2021 The LibreGraph Authors.
 */

package ldif

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"

	ber "github.com/go-asn1-ber/asn1-ber"
	"github.com/go-ldap/ldap/v3"
	"github.com/go-ldap/ldif"
	"github.com/sirupsen/logrus"

	"github.com/libregraph/idm/pkg/ldapdn"
	"github.com/libregraph/idm/pkg/ldapserver"
	"github.com/libregraph/idm/server/handler"
)

type ldifHandler struct {
	logger  logrus.FieldLogger
	fn      string
	options *Options

	baseDN                  string
	adminDN                 string
	allowLocalAnonymousBind bool

	ctx context.Context

	current atomic.Value

	paging *pagingStore
}

var _ handler.Handler = (*ldifHandler)(nil) // Verify that *ldifHandler implements handler.Handler.

func NewLDIFHandler(logger logrus.FieldLogger, fn string, options *Options) (handler.Handler, error) {
	if fn == "" {
		return nil, fmt.Errorf("file name is empty")
	}
	if options.BaseDN == "" {
		return nil, fmt.Errorf("base dn is empty")
	}

	fn, err := filepath.Abs(fn)
	if err != nil {
		return nil, err
	}
	logger = logger.WithField("fn", fn)

	h := &ldifHandler{
		logger:  logger,
		fn:      fn,
		options: options,

		allowLocalAnonymousBind: options.AllowLocalAnonymousBind,

		ctx: context.Background(),

		paging: newPagingStore(0, 0),
	}
	if h.baseDN, err = ldapdn.ParseNormalize(options.BaseDN); err != nil {
		return nil, err
	}
	if h.adminDN, err = ldapdn.ParseNormalize(options.AdminDN); err != nil {
		return nil, err
	}

	err = h.open()
	if err != nil {
		return nil, err
	}

	return h, nil
}

func (h *ldifHandler) open() error {
	if !strings.EqualFold(h.options.BaseDN, h.baseDN) {
		return fmt.Errorf("mismatched BaseDN")
	}

	info, err := os.Stat(h.fn)
	if err != nil {
		return fmt.Errorf("failed to open LDIF: %w", err)
	}

	var l *ldif.LDIF
	index := newIndexMapRegister()

	if info.IsDir() {
		h.logger.Debugln("loading LDIF files from folder")
		h.options.templateBasePath = h.fn
		var parseErrors []error
		l, parseErrors, err = parseLDIFDirectory(h.fn, h.options)
		if err != nil {
			return err
		}
		if len(parseErrors) > 0 {
			for _, parseErr := range parseErrors {
				h.logger.WithError(parseErr).Errorln("LDIF error")
			}
			return fmt.Errorf("error in LDIF files")
		}
	} else {
		h.logger.Debugln("loading LDIF")
		h.options.templateBasePath = filepath.Dir(h.fn)
		l, err = parseLDIFFile(h.fn, h.options)
		if err != nil {
			return err
		}
	}

	t, err := treeFromLDIF(l, index, h.options)
	if err != nil {
		return err
	}

	// Store parsed data as memory value.
	value := &ldifMemoryValue{
		l: l,
		t: t,

		index: index,
	}
	h.current.Store(value)

	h.logger.WithFields(logrus.Fields{
		"version":       l.Version,
		"entries_count": len(l.Entries),
		"tree_length":   t.Len(),
		"base_dn":       h.options.BaseDN,
		"indexes":       len(index),
	}).Debugln("loaded LDIF")

	return nil
}

func (h *ldifHandler) load() *ldifMemoryValue {
	value := h.current.Load()
	return value.(*ldifMemoryValue)
}

func (h *ldifHandler) WithContext(ctx context.Context) handler.Handler {
	if ctx == nil {
		panic("nil context")
	}

	h2 := new(ldifHandler)
	*h2 = *h
	h2.ctx = ctx
	return h2
}

func (h *ldifHandler) Reload(ctx context.Context) error {
	err := h.open()
	if err != nil {
		return err
	}
	// Existing cursors refer to the data which was replaced, so all cookies
	// issued before the reload become invalid.
	h.paging.invalidateAll()
	return nil
}

func (h *ldifHandler) Add(_ string, _ *ldap.AddRequest, _ net.Conn) (ldapserver.LDAPResultCode, error) {
	return ldap.LDAPResultUnwillingToPerform, errors.New("unsupported operation")
}

func (h *ldifHandler) Bind(bindDN, bindSimplePw string, conn net.Conn) (ldapserver.LDAPResultCode, error) {
	bindDN = strings.ToLower(bindDN)

	logger := h.logger.WithFields(logrus.Fields{
		"bind_dn":     bindDN,
		"remote_addr": conn.RemoteAddr().String(),
	})

	if err := h.validateBindDN(bindDN, conn); err != nil {
		logger.WithError(err).Debugln("ldap bind request BindDN validation failed")
		return ldap.LDAPResultInsufficientAccessRights, nil
	}

	if bindSimplePw == "" {
		logger.Debugf("ldap anonymous bind request")
		if bindDN == "" {
			return ldap.LDAPResultSuccess, nil
		} else {
			return ldap.LDAPResultUnwillingToPerform, nil
		}
	} else {
		logger.Debugf("ldap bind request")
	}

	current := h.load()

	entryRecord, found := current.t.Get([]byte(bindDN))
	if !found {
		err := fmt.Errorf("user not found")
		logger.WithError(err).Debugf("ldap bind error")
		return ldap.LDAPResultInvalidCredentials, nil
	}
	entry := entryRecord.(*ldifEntry)

	if err := entry.validatePassword(bindSimplePw); err != nil {
		logger.WithError(err).Debugf("ldap bind credentials error")
		return ldap.LDAPResultInvalidCredentials, nil
	}
	return ldap.LDAPResultSuccess, nil
}

func (h *ldifHandler) Delete(_ string, _ *ldap.DelRequest, _ net.Conn) (ldapserver.LDAPResultCode, error) {
	return ldap.LDAPResultUnwillingToPerform, errors.New("unsupported operation")
}

func (h *ldifHandler) Modify(_ string, _ *ldap.ModifyRequest, _ net.Conn) (ldapserver.LDAPResultCode, error) {
	return ldap.LDAPResultUnwillingToPerform, errors.New("unsupported operation")
}

func (h *ldifHandler) ModifyDN(_ string, _ *ldap.ModifyDNRequest, _ net.Conn) (ldapserver.LDAPResultCode, error) {
	return ldap.LDAPResultUnwillingToPerform, errors.New("unsupported operation")
}

func (h *ldifHandler) ModifyPasswordExop(_ string, _ *ldap.PasswordModifyRequest, _ net.Conn) (ldapserver.LDAPResultCode, error) {
	return ldap.LDAPResultUnwillingToPerform, errors.New("unsupported operation")
}

func (h *ldifHandler) Search(bindDN string, searchReq *ldap.SearchRequest, conn net.Conn) (ldapserver.ServerSearchResult, error) {
	bindDN = strings.ToLower(bindDN)
	searchBaseDN := strings.ToLower(searchReq.BaseDN)
	logger := h.logger.WithFields(logrus.Fields{
		"bind_dn":        bindDN,
		"search_base_dn": searchBaseDN,
		"remote_addr":    conn.RemoteAddr().String(),
		"controls":       searchReq.Controls,
		"size_limit":     searchReq.SizeLimit,
	})

	logger.Debugf("ldap search request for %s", searchReq.Filter)

	if err := h.validateBindDN(bindDN, conn); err != nil {
		logger.WithError(err).Debugln("ldap search request BindDN validation failed")
		return ldapserver.ServerSearchResult{
			ResultCode: ldap.LDAPResultInsufficientAccessRights,
		}, err
	}

	indexFilter, _ := parseFilterToIndexFilter(searchReq.Filter)

	if !strings.HasSuffix(searchBaseDN, h.baseDN) {
		err := fmt.Errorf("ldap search BaseDN is not in our BaseDN %s", h.baseDN)
		return ldapserver.ServerSearchResult{
			ResultCode: ldap.LDAPResultInsufficientAccessRights,
		}, err
	}

	filterPacket, err := ldapserver.CompileFilter(searchReq.Filter)
	if err != nil {
		return ldapserver.ServerSearchResult{
			ResultCode: ldap.LDAPResultOperationsError,
		}, err
	}

	doneControls := []ldap.Control{}
	var pagingControl *ldap.ControlPaging
	var pagingCookie []byte
	if paging := ldap.FindControl(searchReq.Controls, ldap.ControlTypePaging); paging != nil {
		pagingControl = paging.(*ldap.ControlPaging)
		if searchReq.SizeLimit > 0 && pagingControl.PagingSize >= uint32(searchReq.SizeLimit) {
			pagingControl = nil
		} else {
			pagingCookie = pagingControl.Cookie
		}
	}

	if pagingControl == nil {
		// Plain search: collect and return the complete result in one go.
		current := h.load()
		matched, resultCode, err := h.collectSearchEntries(current, searchReq, filterPacket, indexFilter, searchReq.SizeLimit)
		if err != nil {
			return ldapserver.ServerSearchResult{ResultCode: resultCode}, err
		}
		entries, resultCode, err := h.projectEntries(matched, searchReq)
		if err != nil {
			return ldapserver.ServerSearchResult{ResultCode: resultCode}, err
		}
		return ldapserver.ServerSearchResult{
			Entries:    entries,
			Referrals:  []string{},
			Controls:   doneControls,
			ResultCode: ldap.LDAPResultSuccess,
		}, nil
	}

	pagingLogger := logger.WithField("paging_size", pagingControl.PagingSize)

	if len(pagingCookie) == 0 {
		// A paging request without cookie starts a new paged search sequence.
		if pagingControl.PagingSize == 0 {
			// Abandon without a cookie: nothing to abandon.
			return pagedSearchResult(nil, ""), nil
		}

		current := h.load()
		// The size limit applies to the whole paged search, so the snapshot is
		// capped once here instead of per page.
		matched, resultCode, err := h.collectSearchEntries(current, searchReq, filterPacket, indexFilter, searchReq.SizeLimit)
		if err != nil {
			return ldapserver.ServerSearchResult{ResultCode: resultCode}, err
		}
		if len(matched) == 0 {
			// Empty result: no cursor is needed.
			return pagedSearchResult(nil, ""), nil
		}

		cursor, err := h.paging.create(connIdentity(conn), searchBaseDN, searchReq.Scope, searchReq.Filter, matched)
		if err != nil {
			pagingLogger.WithError(err).Warnln("ldap search paging cursor create failed")
			return ldapserver.ServerSearchResult{
				ResultCode: ldap.LDAPResultBusy,
			}, err
		}
		return h.servePagingCursor(cursor, pagingControl.PagingSize, searchReq, pagingLogger), nil
	}

	if pagingControl.PagingSize == 0 {
		// A paging request with a cookie and size 0 abandons the cursor. The
		// cursor is removed immediately; an unknown cursor is rejected rather
		// than silently accepted so clients cannot mistake an expired cookie
		// for a completed search.
		if !h.paging.remove(string(pagingCookie)) {
			pagingLogger.WithField("paging_cookie", string(pagingCookie)).Debugln("ldap search paging abandon unknown cursor")
			return ldapserver.ServerSearchResult{
				ResultCode: ldap.LDAPResultUnwillingToPerform,
			}, fmt.Errorf("unknown paging cookie")
		}
		pagingLogger.WithField("paging_cookie", string(pagingCookie)).Debugln("ldap search paging cursor abandoned")
		return pagedSearchResult(nil, ""), nil
	}

	cursor, status := h.paging.acquire(string(pagingCookie))
	if status == pagingNotFound {
		pagingLogger.WithField("paging_cookie", string(pagingCookie)).Debugln("ldap search paging continue unknown cursor")
		return ldapserver.ServerSearchResult{
			ResultCode: ldap.LDAPResultUnwillingToPerform,
		}, fmt.Errorf("unknown paging cookie")
	}

	// A cookie is only valid for the search it was created for. Reject
	// mismatches instead of mixing results from different searches.
	if cursor.baseDN != searchBaseDN || cursor.scope != searchReq.Scope || cursor.filter != searchReq.Filter {
		h.paging.release(cursor, cursor.more())
		pagingLogger.WithField("paging_cookie", string(pagingCookie)).Debugln("ldap search paging cursor search mismatch")
		return ldapserver.ServerSearchResult{
			ResultCode: ldap.LDAPResultUnwillingToPerform,
		}, fmt.Errorf("paging cookie does not match search")
	}

	return h.servePagingCursor(cursor, pagingControl.PagingSize, searchReq, pagingLogger), nil
}

// servePagingCursor returns the next page from the cursor and hands the cursor
// back to the store. The client receives an empty cookie once the result set is
// exhausted, which is how RFC 2696 signals the end of a paged search.
func (h *ldifHandler) servePagingCursor(
	cursor *pagingCursor,
	pageSize uint32,
	searchReq *ldap.SearchRequest,
	logger logrus.FieldLogger,
) ldapserver.ServerSearchResult {
	page, more := cursor.take(pageSize)
	entries, resultCode, err := h.projectEntries(page, searchReq)
	if err != nil {
		h.paging.release(cursor, false)
		return ldapserver.ServerSearchResult{ResultCode: resultCode}
	}
	h.paging.release(cursor, more)

	cookie := ""
	if more {
		cookie = cursor.cookie
	}
	logger.WithField("paging_cookie", cursor.cookie).Debugln("ldap search paging page served")

	return pagedSearchResult(entries, cookie)
}

func pagedSearchResult(entries []*ldap.Entry, cookie string) ldapserver.ServerSearchResult {
	if entries == nil {
		entries = []*ldap.Entry{}
	}
	return ldapserver.ServerSearchResult{
		Entries:   entries,
		Referrals: []string{},
		Controls: []ldap.Control{
			&ldap.ControlPaging{
				PagingSize: 0,
				Cookie:     []byte(cookie),
			},
		},
		ResultCode: ldap.LDAPResultSuccess,
	}
}

// collectSearchEntries returns the entries matching the search filter and
// scope. Index lookups are used when possible, otherwise the whole tree is
// walked. The returned slice is an ordered result snapshot; it is shared by all
// pages of a paging cursor and never modified afterwards. A non-zero limit caps
// the number of collected entries.
func (h *ldifHandler) collectSearchEntries(
	current *ldifMemoryValue,
	searchReq *ldap.SearchRequest,
	filterPacket *ber.Packet,
	indexFilter [][]string,
	limit int,
) ([]*ldifEntry, ldapserver.LDAPResultCode, error) {
	searchBaseDN := strings.ToLower(searchReq.BaseDN)
	matches := make([]*ldifEntry, 0)
	seen := make(map[*ldifEntry]struct{})

	consider := func(entryRecord *ldifEntry) (ldapserver.LDAPResultCode, error) {
		if limit > 0 && len(matches) >= limit {
			return ldap.LDAPResultSuccess, nil
		}
		if _, cached := seen[entryRecord]; cached {
			// Prevent duplicates, in particular from multiple index lookups.
			return ldap.LDAPResultSuccess, nil
		}
		seen[entryRecord] = struct{}{}

		// Apply filter.
		keep, resultCode := ldapserver.ServerApplyFilter(filterPacket, entryRecord.Entry)
		if resultCode != ldap.LDAPResultSuccess {
			return resultCode, errors.New("search filter apply error")
		}
		if !keep {
			return ldap.LDAPResultSuccess, nil
		}

		// Filter scope.
		keep, resultCode = ldapserver.ServerFilterScope(searchReq.BaseDN, searchReq.Scope, entryRecord.Entry)
		if resultCode != ldap.LDAPResultSuccess {
			return resultCode, errors.New("search scope apply error")
		}
		if !keep {
			return ldap.LDAPResultSuccess, nil
		}

		matches = append(matches, entryRecord)
		return ldap.LDAPResultSuccess, nil
	}

	load := true
	if len(indexFilter) > 0 {
		// Get entries with help of index.
		load = false
		var results []*[]*ldifEntry
		for _, f := range indexFilter {
			indexed, found := current.index.Load(f[0], f[1], f[2:]...)
			if !found {
				load = true
				break
			}
			results = append(results, &indexed)
		}
		if !load {
			for _, indexed := range results {
				for _, entryRecord := range *indexed {
					if !strings.HasSuffix(entryRecord.DN, searchBaseDN) {
						continue
					}
					if resultCode, err := consider(entryRecord); err != nil {
						return nil, resultCode, err
					}
				}
			}
		}
	}
	if load {
		// Walk through all entries (this is slow).
		h.logger.WithField("filter", searchReq.Filter).Warnln("ldap search filter does not match any index, using slow walk")
		var resultCode ldapserver.LDAPResultCode
		var considerErr error
		current.t.WalkSuffix([]byte(searchBaseDN), func(key []byte, entryRecord interface{}) bool {
			var err error
			resultCode, err = consider(entryRecord.(*ldifEntry))
			if err != nil {
				considerErr = err
				return true
			}
			return false
		})
		if considerErr != nil {
			return nil, resultCode, considerErr
		}
	}

	return matches, ldap.LDAPResultSuccess, nil
}

// projectEntries makes the per-request copies of the matched entries and
// applies attribute selection. The underlying snapshot is left untouched.
func (h *ldifHandler) projectEntries(
	matched []*ldifEntry,
	searchReq *ldap.SearchRequest,
) ([]*ldap.Entry, ldapserver.LDAPResultCode, error) {
	entries := make([]*ldap.Entry, 0, len(matched))
	for _, entryRecord := range matched {
		entry := entryRecord.Entry

		// Make a copy, before filtering attributes.
		e := &ldap.Entry{
			DN:         entry.DN,
			Attributes: make([]*ldap.EntryAttribute, len(entry.Attributes)),
		}
		copy(e.Attributes, entry.Attributes)

		// Filter attributes from entry.
		resultCode, err := ldapserver.ServerFilterAttributes(searchReq.Attributes, e)
		if err != nil {
			return nil, resultCode, err
		}

		entries = append(entries, e)
	}
	return entries, ldap.LDAPResultSuccess, nil
}

// connIdentity returns a process-unique identity for an LDAP connection which
// is used to release paging cursors when the client goes away.
func connIdentity(conn net.Conn) string {
	if conn == nil {
		return ""
	}
	return fmt.Sprintf("%p", conn)
}

func (h *ldifHandler) validateBindDN(bindDN string, conn net.Conn) error {
	if bindDN == "" {
		if h.allowLocalAnonymousBind {
			host, _, _ := net.SplitHostPort(conn.RemoteAddr().String())
			if net.ParseIP(host).IsLoopback() {
				return nil
			}
			return fmt.Errorf("anonymous BindDN rejected")
		}
		return fmt.Errorf("anonymous BindDN not allowed")
	}

	if strings.HasSuffix(bindDN, h.baseDN) {
		return nil
	}
	return fmt.Errorf("the BindDN is not in our BaseDN: %s", h.baseDN)
}

func (h *ldifHandler) Close(bindDN string, conn net.Conn) error {
	h.logger.WithFields(logrus.Fields{
		"bind_dn":     bindDN,
		"remote_addr": conn.RemoteAddr().String(),
	}).Debugln("ldap close")

	// The client is gone; any paging cursors it still owns can never be
	// continued and must not leak.
	if removed := h.paging.removeByOwner(connIdentity(conn)); removed > 0 {
		h.logger.WithField("cursors_removed", removed).Debugln("ldap close released paging cursors")
	}

	return nil
}
