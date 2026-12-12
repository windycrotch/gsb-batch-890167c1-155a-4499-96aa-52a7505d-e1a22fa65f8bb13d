package okta

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"strings"

	"github.com/okta/okta-sdk-golang/v2/okta"
	"github.com/okta/okta-sdk-golang/v2/okta/query"
	oktav4 "github.com/okta/okta-sdk-golang/v4/okta"
	"github.com/turbot/steampipe-plugin-sdk/v6/grpc/proto"
	"github.com/turbot/steampipe-plugin-sdk/v6/plugin/transform"

	"github.com/turbot/steampipe-plugin-sdk/v6/plugin"
)

//// TABLE DEFINITION

func tableOktaFactor() *plugin.Table {
	return &plugin.Table{
		Name:        "okta_factor",
		Description: "Represents an Okta Factor.",
		Get: &plugin.GetConfig{
			Hydrate:      getOktaFactor,
			KeyColumns:   plugin.AllColumns([]string{"id", "user_id"}),
			IgnoreConfig: &plugin.IgnoreConfig{ShouldIgnoreErrorFunc: isNotFoundError([]string{"Not found", "Invalid Factor"})},
		},
		List: &plugin.ListConfig{
			// The list owns user enumeration itself instead of using a
			// ParentHydrate over okta_user. With a parent hydrate the SDK first
			// enumerated (and streamed) every user and the per-user hydrate then
			// discarded non-matching parents; combined with the manual factor
			// paging this produced empty results for filtered users and
			// lost/duplicated pages.
			Hydrate: listOktaFactors,
			KeyColumns: []*plugin.KeyColumn{
				{Name: "user_id", Require: plugin.Optional},
			},
		},
		Columns: commonColumns([]*plugin.Column{
			// Top Columns
			{Name: "id", Type: proto.ColumnType_STRING, Description: "Unique key for the factor.", Transform: transform.FromField("Factor.Id")},
			{Name: "user_id", Type: proto.ColumnType_STRING, Description: "Unique key for the user that owns the factor."},
			{Name: "user_name", Type: proto.ColumnType_STRING, Description: "Unique identifier for the user (username)."},
			{Name: "factor_type", Type: proto.ColumnType_STRING, Description: "Type of the factor.", Transform: transform.FromField("Factor.FactorType")},
			{Name: "created", Type: proto.ColumnType_TIMESTAMP, Description: "Timestamp when the factor was created.", Transform: transform.FromField("Factor.Created")},

			// Other Columns
			{Name: "last_updated", Type: proto.ColumnType_TIMESTAMP, Description: "The timestamp when the factor was last updated.", Transform: transform.FromField("Factor.LastUpdated")},
			{Name: "provider", Type: proto.ColumnType_STRING, Description: "The provider for the factor.", Transform: transform.FromField("Factor.Provider")},
			{Name: "status", Type: proto.ColumnType_STRING, Description: "The current status of the factor.", Transform: transform.FromField("Factor.Status")},

			// JSON Columns
			{Name: "profile", Type: proto.ColumnType_JSON, Description: "Specific attributes related to the Factor.", Transform: transform.FromField("Factor.Profile")},
			{Name: "embedded", Type: proto.ColumnType_JSON, Description: "Embedded resources related to the Factor.", Transform: transform.FromField("Factor.Embedded")},
			{Name: "verify", Type: proto.ColumnType_JSON, Description: "Verification details for the Factor.", Transform: transform.FromField("Factor.Verify")},

			// Steampipe Columns
			{Name: "title", Type: proto.ColumnType_STRING, Transform: transform.FromField("Factor.Id"), Description: titleDescription},
		}),
	}
}

type UserFactorInfo struct {
	UserId   string
	UserName string
	Factor   OktaFactor
}

// OktaFactor keeps the SDK-modeled common fields while overriding Profile with
// the raw decoded value. The v4 SDK decodes factors into a oneOf union that
// silently drops factor types it does not model (e.g. "signed_nonce", Okta
// Verify with FastPass); decoding the raw JSON ourselves preserves every
// field, including an arbitrary type-specific profile.
type OktaFactor struct {
	oktav4.UserFactor
	Profile interface{}
}

//// LIST FUNCTION

// listOktaFactors lists Okta factors.
//
//   - With a user_id qualifier (single value or a list), only the named users
//     are queried and only their factors are streamed. A user that does not
//     exist (or has no factors) yields an empty result for that target.
//   - Without a user_id qualifier, every Okta user is enumerated (with user
//     paging) and each user's factors are paged independently.
func listOktaFactors(ctx context.Context, d *plugin.QueryData, _ *plugin.HydrateData) (interface{}, error) {
	logger := plugin.Logger(ctx)
	client, err := connectFactorClient(ctx, d)
	if err != nil {
		logger.Error("okta_factor.listOktaFactors", "connect_error", err)
		return nil, err
	}

	targets, enumerateAll := factorListTargets(d)
	if enumerateAll {
		return nil, listFactorsForAllUsers(ctx, d, client)
	}

	for _, target := range targets {
		if d.RowsRemaining(ctx) == 0 {
			return nil, nil
		}
		userName := target.userName
		if userName == "" {
			// Best-effort login enrichment for filtered queries; a failure here
			// must not prevent the factors from being returned.
			userName = lookupOktaUserLogin(ctx, client, target.userID)
		}
		if err := streamUserFactors(ctx, d, client, target.userID, userName); err != nil {
			return nil, err
		}
	}
	return nil, nil
}

// factorTarget is one user whose factors should be listed.
type factorTarget struct {
	userID   string
	userName string
}

// factorListTargets resolves the user_id qualifier into the users to scan.
// The boolean result is true when no user_id qualifier is present, meaning all
// users must be enumerated. A present-but-empty qualifier resolves to no
// targets (empty result) rather than falling back to a full enumeration.
func factorListTargets(d *plugin.QueryData) ([]factorTarget, bool) {
	qual := d.EqualsQuals["user_id"]
	if qual == nil {
		return nil, true
	}

	var ids []string
	if list := qual.GetListValue(); list != nil {
		for _, value := range list.Values {
			if id := value.GetStringValue(); id != "" {
				ids = append(ids, id)
			}
		}
	} else if id := qual.GetStringValue(); id != "" {
		ids = append(ids, id)
	}

	if len(ids) == 0 {
		return nil, false
	}

	targets := make([]factorTarget, 0, len(ids))
	seen := make(map[string]struct{}, len(ids))
	for _, id := range ids {
		if _, ok := seen[id]; ok {
			continue
		}
		seen[id] = struct{}{}
		targets = append(targets, factorTarget{userID: id})
	}
	return targets, false
}

// listFactorsForAllUsers pages through the user collection and streams every
// user's factors. User ids are de-duplicated across pages as a guard against a
// server that repeats a page.
func listFactorsForAllUsers(ctx context.Context, d *plugin.QueryData, client *okta.Client) error {
	logger := plugin.Logger(ctx)

	params := query.Params{Limit: 200}
	users, resp, err := client.User.ListUsers(ctx, &params)
	if err != nil {
		if isFactorContextCanceled(ctx, err) {
			return nil
		}
		logger.Error("okta_factor.listOktaFactors", "list_users_error", err)
		return fmt.Errorf("okta_factor: failed to list users: %w", err)
	}

	seenUsers := make(map[string]struct{})
	for {
		for _, user := range users {
			if d.RowsRemaining(ctx) == 0 {
				return nil
			}
			if user == nil || user.Id == "" {
				continue
			}
			if _, ok := seenUsers[user.Id]; ok {
				continue
			}
			seenUsers[user.Id] = struct{}{}

			if err := streamUserFactors(ctx, d, client, user.Id, oktaUserLogin(user)); err != nil {
				return err
			}
		}

		if resp == nil || !resp.HasNextPage() {
			return nil
		}
		var nextUsers []*okta.User
		if resp, err = resp.Next(ctx, &nextUsers); err != nil {
			if isFactorContextCanceled(ctx, err) {
				return nil
			}
			logger.Error("okta_factor.listOktaFactors", "list_users_paging_error", err)
			return fmt.Errorf("okta_factor: failed to page users: %w", err)
		}
		users = nextUsers
	}
}

// lookupOktaUserLogin returns the login (username) for a user, or "" when it
// cannot be determined. It is best-effort.
func lookupOktaUserLogin(ctx context.Context, client *okta.Client, userID string) string {
	if userID == "" {
		return ""
	}
	user, _, err := client.User.GetUser(ctx, userID)
	if err != nil || user == nil {
		return ""
	}
	return oktaUserLogin(user)
}

func oktaUserLogin(user *okta.User) string {
	if user == nil || user.Profile == nil {
		return ""
	}
	if login, ok := (*user.Profile)["login"].(string); ok {
		return login
	}
	return ""
}

// streamUserFactors follows the factor pages for one user until exhausted,
// streaming every factor. Factor ids are de-duplicated within the listing so a
// repeated page can never produce duplicate rows; page URLs are tracked to
// break any Link-header loop. A single malformed factor is logged and skipped
// instead of aborting the whole batch.
func streamUserFactors(ctx context.Context, d *plugin.QueryData, client *okta.Client, userID, userName string) error {
	logger := plugin.Logger(ctx)
	if userID == "" {
		return nil
	}

	executor := client.GetRequestExecutor()
	nextURL := "/api/v1/users/" + url.PathEscape(userID) + "/factors"

	seenFactorIDs := make(map[string]struct{})
	seenPageURLs := make(map[string]struct{})

	for nextURL != "" {
		if d.RowsRemaining(ctx) == 0 {
			return nil
		}
		if _, repeated := seenPageURLs[nextURL]; repeated {
			// The server keep returning the same next link; stop rather than
			// looping forever or re-streaming the same page.
			return nil
		}
		seenPageURLs[nextURL] = struct{}{}

		req, err := executor.NewRequest(http.MethodGet, nextURL, nil)
		if err != nil {
			logger.Error("okta_factor.listOktaFactors", "request_error", "user_id", userID, err)
			return fmt.Errorf("okta_factor: failed to build factors request for user %s: %w", userID, err)
		}

		var page []json.RawMessage
		resp, err := executor.Do(ctx, req, &page)
		if err != nil {
			// Cancellation/timeout is a normal stop: release the cached
			// session so the next query builds a fresh one, and return without
			// turning the cancellation into a query error.
			if isFactorContextCanceled(ctx, err) {
				evictFactorSession(d, client)
				return nil
			}
			// Unknown user or a user without factors surfaces as 404; the
			// contract asks for an empty set, not an error.
			if isOktaNotFoundError(err) {
				return nil
			}
			// Any other failure (including rate-limit retries exhausted)
			// invalidates the session that produced it; drop it so the next
			// query establishes a clean session.
			evictFactorSession(d, client)
			logger.Error("okta_factor.listOktaFactors", "api_error", "user_id", userID, err)
			return fmt.Errorf("okta_factor: failed to list factors for user %s: %w", userID, classifyFactorError(err))
		}

		for _, raw := range page {
			factor, parseErr := parseFactor(raw)
			if parseErr != nil {
				logger.Warn("okta_factor.listOktaFactors", "parse_error", "user_id", userID, "error", parseErr)
				continue
			}

			if id := factor.GetId(); id != "" {
				if _, exists := seenFactorIDs[id]; exists {
					continue
				}
				seenFactorIDs[id] = struct{}{}
			}

			d.StreamListItem(ctx, UserFactorInfo{UserId: userID, UserName: userName, Factor: factor})

			// Context can be cancelled due to manual cancellation or the limit
			// has been hit.
			if d.RowsRemaining(ctx) == 0 {
				return nil
			}
		}

		if resp == nil || !resp.HasNextPage() {
			return nil
		}
		// The SDK strips scheme/host from the Link header, so NextPage is a
		// path relative to the configured Okta org URL.
		nextURL = resp.NextPage
	}

	return nil
}

//// HYDRATE FUNCTIONS

func getOktaFactor(ctx context.Context, d *plugin.QueryData, _ *plugin.HydrateData) (interface{}, error) {
	logger := plugin.Logger(ctx)
	userID := d.EqualsQuals["user_id"].GetStringValue()
	factorID := d.EqualsQuals["id"].GetStringValue()

	if userID == "" || factorID == "" {
		return nil, nil
	}

	client, err := connectFactorClient(ctx, d)
	if err != nil {
		logger.Error("okta_factor.getOktaFactor", "connection_error", err)
		return nil, err
	}

	userName := lookupOktaUserLogin(ctx, client, userID)

	// Decode the raw response so factor types unknown to the v4 SDK (e.g.
	// "signed_nonce") are preserved rather than dropped.
	executor := client.GetRequestExecutor()
	req, err := executor.NewRequest(http.MethodGet,
		fmt.Sprintf("/api/v1/users/%s/factors/%s", url.PathEscape(userID), url.PathEscape(factorID)), nil)
	if err != nil {
		logger.Error("okta_factor.getOktaFactor", "request_error", err)
		return nil, err
	}

	var raw json.RawMessage
	if _, err := executor.Do(ctx, req, &raw); err != nil {
		if isOktaNotFoundError(err) || isFactorContextCanceled(ctx, err) {
			return nil, nil
		}
		evictFactorSession(d, client)
		logger.Error("okta_factor.getOktaFactor", "api_error", err)
		return nil, fmt.Errorf("okta_factor: failed to get factor %s for user %s: %w", factorID, userID, classifyFactorError(err))
	}

	f, err := parseFactor(raw)
	if err != nil {
		logger.Error("okta_factor.getOktaFactor", "parse_error", err)
		return nil, err
	}

	return &UserFactorInfo{UserId: userID, UserName: userName, Factor: f}, nil
}

//// UTILITY FUNCTIONS

// parseFactor decodes a factor from its raw API representation, keeping the
// common fields and the type-specific profile for any factor type. A missing
// profile simply leaves OktaFactor.Profile nil, which the JSON column renders
// as SQL NULL.
func parseFactor(raw []byte) (OktaFactor, error) {
	var base oktav4.UserFactor
	if err := json.Unmarshal(raw, &base); err != nil {
		return OktaFactor{}, err
	}
	var extra struct {
		Profile interface{} `json:"profile"`
	}
	if err := json.Unmarshal(raw, &extra); err != nil {
		return OktaFactor{}, err
	}
	return OktaFactor{UserFactor: base, Profile: extra.Profile}, nil
}

// isOktaNotFoundError reports whether err is an Okta 404-style "not found"
// response (unknown user or factor).
func isOktaNotFoundError(err error) bool {
	if err == nil {
		return false
	}
	msg := err.Error()
	return strings.Contains(msg, "Not found") || strings.Contains(msg, "Invalid Factor")
}

// isFactorContextCanceled reports whether err (or ctx) represents a
// cancellation/deadline rather than an API failure.
func isFactorContextCanceled(ctx context.Context, err error) bool {
	if ctx != nil && ctx.Err() != nil {
		return true
	}
	if err == nil {
		return false
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "context canceled") ||
		strings.Contains(msg, "context deadline exceeded") ||
		strings.Contains(msg, "operation was canceled")
}

// classifyFactorError adds an explicit, actionable message when the SDK's
// retry budget for rate limiting has been exhausted, while preserving the
// original error via %w for errors.Is/As.
func classifyFactorError(err error) error {
	if err == nil {
		return nil
	}
	msg := strings.ToLower(err.Error())
	if strings.Contains(msg, "too many requests") || strings.Contains(msg, "rate limit") {
		return fmt.Errorf("okta rate limit retries exhausted: %w", err)
	}
	return err
}
