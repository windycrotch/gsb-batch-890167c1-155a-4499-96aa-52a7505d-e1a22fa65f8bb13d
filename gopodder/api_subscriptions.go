package gopodder

import (
	"context"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"time"
)

type subscriptionChangeRequest struct {
	Add    []string `json:"add"`
	Remove []string `json:"remove"`
}

type subscriptionChangeResponse struct {
	Timestamp  int64      `json:"timestamp"`
	UpdateURLs [][]string `json:"update_urls"`
}

type subscriptionChangesResponse struct {
	Add       []string `json:"add"`
	Remove    []string `json:"remove"`
	Timestamp int64    `json:"timestamp"`
}

func (a *API) handleGetAllSubscriptions(w http.ResponseWriter, r *http.Request) {
	if _, ok := parseUserPath(r); !ok {
		http.Error(w, "forbidden", http.StatusForbidden)
		return
	}
	username := UsernameFromContext(r.Context())

	subs, err := a.store.GetSubscriptions(r.Context(), username)
	if err != nil {
		a.logger.Error("failed to get all subscriptions", "err", err)
		http.Error(w, "internal error", http.StatusInternalServerError)
		return
	}

	writeSubscriptions(w, r, username, subs)
}

// writeSubscriptions answers in the format the request path asks for: OPML,
// plain text with one URL per line, or JSON.
func writeSubscriptions(w http.ResponseWriter, r *http.Request, username string, subs []string) {
	switch {
	case strings.HasSuffix(r.URL.Path, ".opml"):
		writeOPML(w, fmt.Sprintf("%s subscriptions", username), subs)
	case strings.HasSuffix(r.URL.Path, ".txt"):
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		for _, u := range subs {
			_, _ = fmt.Fprintln(w, u)
		}
	default:
		writeJSON(w, http.StatusOK, subs)
	}
}

func (a *API) handleGetSubscriptions(w http.ResponseWriter, r *http.Request) {
	deviceID, ok := parseDevicePath(r)
	if !ok {
		http.Error(w, "forbidden", http.StatusForbidden)
		return
	}
	username := UsernameFromContext(r.Context())

	_ = a.store.UpsertDevice(r.Context(), username, deviceID, DeviceUpdate{})

	subs, err := a.store.GetSubscriptions(r.Context(), username)
	if err != nil {
		a.logger.Error("failed to get subscriptions", "err", err)
		http.Error(w, "internal error", http.StatusInternalServerError)
		return
	}

	a.logger.Debug("device pulled subscriptions", "username", username, "device", deviceID, "count", len(subs))
	a.store.TouchDeviceActivity(r.Context(), username, deviceID, time.Now())
	writeSubscriptions(w, r, username, subs)
}

func (a *API) handleUploadSubscriptions(w http.ResponseWriter, r *http.Request) {
	deviceID, ok := parseDevicePath(r)
	if !ok {
		http.Error(w, "forbidden", http.StatusForbidden)
		return
	}
	username := UsernameFromContext(r.Context())

	var urls []string
	if err := readJSON(r, &urls); err != nil {
		http.Error(w, "invalid request body", http.StatusBadRequest)
		return
	}
	urls = filterValidURLs(urls)

	a.logger.Debug("device pushed full subscription list (PUT)", "username", username, "device", deviceID, "count", len(urls))

	if err := a.store.UpsertDevice(r.Context(), username, deviceID, DeviceUpdate{}); err != nil {
		a.logger.Error("failed to ensure device exists", "err", err)
		http.Error(w, "internal error", http.StatusInternalServerError)
		return
	}

	now := time.Now().Unix()
	if err := a.store.ReplaceSubscriptions(r.Context(), username, urls, now); err != nil {
		a.logger.Error("failed to upload subscriptions", "err", err)
		http.Error(w, "internal error", http.StatusInternalServerError)
		return
	}

	a.store.TouchDeviceActivity(r.Context(), username, deviceID, time.Now())
	w.WriteHeader(http.StatusOK)
}

func (a *API) handleGetSubscriptionChanges(w http.ResponseWriter, r *http.Request) {
	deviceID, ok := parseDevicePath(r)
	if !ok {
		http.Error(w, "forbidden", http.StatusForbidden)
		return
	}
	username := UsernameFromContext(r.Context())

	_ = a.store.UpsertDevice(r.Context(), username, deviceID, DeviceUpdate{})

	// The cursor is the per-user monotonic change-log sequence. A pull returns
	// every event with seq > since and hands back the highest delivered seq,
	// so a change committed before the cursor was obtained is never in a gap
	// and a cursor walk never repeats an event.
	since := parseQueryInt64(r, "since", 0)

	changes, cursor, err := a.store.PullSubscriptionChanges(r.Context(), username, since)
	if err != nil {
		a.logger.Error("failed to get subscription changes", "err", err)
		http.Error(w, "internal error", http.StatusInternalServerError)
		return
	}

	a.logger.Debug("device pulled subscription changes", "username", username, "device", deviceID, "since", since, "cursor", cursor, "add", len(changes.Add), "remove", len(changes.Remove))
	a.metrics.IncSyncOperation("pull")
	a.store.TouchDeviceActivity(r.Context(), username, deviceID, time.Now())

	add := changes.Add
	if add == nil {
		add = []string{}
	}
	remove := changes.Remove
	if remove == nil {
		remove = []string{}
	}
	writeJSON(w, http.StatusOK, subscriptionChangesResponse{
		Add:       add,
		Remove:    remove,
		Timestamp: cursor,
	})
}

func (a *API) handleUploadSubscriptionChanges(w http.ResponseWriter, r *http.Request) {
	deviceID, ok := parseDevicePath(r)
	if !ok {
		http.Error(w, "forbidden", http.StatusForbidden)
		return
	}
	username := UsernameFromContext(r.Context())

	var req subscriptionChangeRequest
	if err := readJSON(r, &req); err != nil {
		http.Error(w, "invalid request body", http.StatusBadRequest)
		return
	}

	// Reject a URL present on both sides before any filtering or database
	// write: the request is atomic and must leave no trace. Check the raw
	// lists so an overlap is caught even if the shared URL would later be
	// filtered as an unsupported protocol.
	if hasOverlap(req.Add, req.Remove) {
		http.Error(w, "same feed in add and remove", http.StatusBadRequest)
		return
	}

	beforeFilterAdd := len(req.Add)
	req.Add = filterValidURLs(req.Add)
	if len(req.Add) < beforeFilterAdd {
		a.logger.Warn("some subscription add URLs were rejected (only http/https allowed)", "username", username, "device", deviceID, "rejected", beforeFilterAdd-len(req.Add))
	}
	beforeFilterRemove := len(req.Remove)
	req.Remove = filterValidURLs(req.Remove)
	if len(req.Remove) < beforeFilterRemove {
		a.logger.Warn("some subscription remove URLs were rejected (only http/https allowed)", "username", username, "device", deviceID, "rejected", beforeFilterRemove-len(req.Remove))
	}
	a.logger.Debug("device pushed subscription changes", "username", username, "device", deviceID, "add", len(req.Add), "remove", len(req.Remove))

	if err := a.store.UpsertDevice(r.Context(), username, deviceID, DeviceUpdate{}); err != nil {
		a.logger.Error("failed to ensure device exists", "err", err)
		http.Error(w, "internal error", http.StatusInternalServerError)
		return
	}

	a.warnUnmatchedRemovals(r.Context(), username, deviceID, req.Remove)

	// The store collapses the batch to the effective state transitions and
	// appends one log event per transition. A repeated identical batch finds
	// every URL already in the requested state, appends nothing and gets the
	// same cursor back, so clients do not re-pull in a loop.
	cursor, err := a.store.PushSubscriptionChanges(r.Context(), username, req.Add, req.Remove)
	if err != nil {
		a.logger.Error("failed to update subscriptions", "err", err)
		http.Error(w, "internal error", http.StatusInternalServerError)
		return
	}
	a.metrics.IncSyncOperation("push")
	a.store.TouchDeviceActivity(r.Context(), username, deviceID, time.Now())
	writeJSON(w, http.StatusOK, subscriptionChangeResponse{
		Timestamp:  cursor,
		UpdateURLs: [][]string{},
	})
}

func (a *API) warnUnmatchedRemovals(ctx context.Context, username, device string, removed []string) {
	if len(removed) == 0 {
		return
	}
	active, err := a.store.GetSubscriptions(ctx, username)
	if err != nil {
		return
	}
	activeSet := make(map[string]struct{}, len(active))
	for _, u := range active {
		activeSet[u] = struct{}{}
	}
	var unmatched []string
	for _, u := range removed {
		if _, ok := activeSet[u]; !ok {
			unmatched = append(unmatched, u)
		}
	}
	if len(unmatched) > 0 {
		a.logger.Warn("subscription removals had no effect (URLs not found, possibly stored under different URLs due to HTTP redirects)",
			"username", username, "device", device, "count", len(unmatched), "urls", unmatched)
	}
}

func hasOverlap(a, b []string) bool {
	set := make(map[string]struct{}, len(a))
	for _, v := range a {
		set[v] = struct{}{}
	}
	return slices.ContainsFunc(b, func(v string) bool {
		_, ok := set[v]
		return ok
	})
}
