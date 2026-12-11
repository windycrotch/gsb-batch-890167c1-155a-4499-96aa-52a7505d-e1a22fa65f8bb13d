// Package sysmap implements the resilient, convergent system-mapping
// operations used by the scc_system_mapping Terraform resource and by the
// bulk import runner.
//
// The package turns the Cloud Connector REST API into operations that are
// safe to retry and re-run:
//
//   - transient 5xx / 429 responses and connection resets are retried with a
//     bounded exponential back-off and a hard 30s budget (see api.RetryConfig);
//   - SCC mutation-lock contention (ConcurrentModificationException) is retried;
//   - a create that hits an already-existing mapping is reconciled by reading
//     the server record and reported as "converged" instead of a conflict;
//   - a delete that receives 404 is reported as "already_deleted".
package sysmap

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"

	"github.com/SAP/terraform-provider-scc/internal/api"
	apiobjects "github.com/SAP/terraform-provider-scc/internal/api/apiObjects"
	"github.com/SAP/terraform-provider-scc/internal/api/endpoints"
)

// Key is the server-side identity of a system mapping: the combination of
// region host, subaccount, virtual host and virtual port that the SCC API uses
// in the mapping URL.
type Key struct {
	RegionHost  string
	Subaccount  string
	VirtualHost string
	VirtualPort string
}

// BaseEndpoint returns the collection endpoint for the key's subaccount.
func (k Key) BaseEndpoint() string {
	return endpoints.GetSystemMappingBaseEndpoint(k.RegionHost, k.Subaccount)
}

// Endpoint returns the single-mapping endpoint.
func (k Key) Endpoint() string {
	return endpoints.GetSystemMappingEndpoint(k.RegionHost, k.Subaccount, k.VirtualHost, k.VirtualPort)
}

// Mapping is one desired system mapping: its identity key plus the JSON body
// accepted by the SCC create/update endpoints.
type Mapping struct {
	Key  Key
	Body map[string]any
}

// Outcome describes how an operation converged the server state.
type Outcome string

const (
	// OutcomeCreated means the POST created a new record.
	OutcomeCreated Outcome = "created"
	// OutcomeConverged means the record already existed (re-run or a concurrent
	// batch won the create race) and its server state was adopted.
	OutcomeConverged Outcome = "converged"
	// OutcomeUpdated means the PUT applied the desired configuration.
	OutcomeUpdated Outcome = "updated"
	// OutcomeDeleted means the DELETE removed the record.
	OutcomeDeleted Outcome = "deleted"
	// OutcomeAlreadyDeleted means the DELETE received 404; the desired state
	// (absence) already held.
	OutcomeAlreadyDeleted Outcome = "already_deleted"
)

// Result is the successful outcome of a create/update operation.
type Result struct {
	Mapping  apiobjects.SystemMapping
	Outcome  Outcome
	Requests int
}

// Syncer performs mapping operations against one RestApiClient with the
// bounded retry policy and convergence semantics described in the package
// docs.
type Syncer struct {
	Client *api.RestApiClient
	Retry  api.RetryConfig
}

// NewSyncer builds a Syncer with the production retry policy.
func NewSyncer(client *api.RestApiClient) *Syncer {
	return &Syncer{Client: client, Retry: api.DefaultRetryConfig()}
}

// NewSyncerWithConfig builds a Syncer with an explicit (normalized) retry
// policy, primarily for tests with immediate sleeps and small attempt caps.
func NewSyncerWithConfig(client *api.RestApiClient, cfg api.RetryConfig) *Syncer {
	return &Syncer{Client: client, Retry: api.NormalizeRetryConfig(cfg)}
}

// mutationStatusRetry retries ordinary transient server errors and SCC's
// internal mutation-lock contention. Duplicate-conflict responses (409 or a
// 400 carrying an "already exists" marker) are intentionally NOT retried here;
// CreateOrAdopt reconciles them by reading the existing record.
func mutationStatusRetry(statusCode int, body []byte) bool {
	return api.IsRetryableHTTPStatus(statusCode, body) ||
		api.IsTransientLockConflict(statusCode, body)
}

// call executes one logical HTTP call through the retry layer and returns the
// final response (for success), the number of HTTP requests sent and a typed
// API error for terminal failures.
func (s *Syncer) call(ctx context.Context, method, endpoint string, body []byte, statusClassifier func(int, []byte) bool) (*http.Response, int, *api.APIError) {
	cfg := s.Retry
	if statusClassifier != nil {
		cfg.ShouldRetryStatus = statusClassifier
	}
	result := s.Client.DoRequestWithRetry(ctx, method, endpoint, body, "", "", cfg)
	if apiErr := api.ErrorFromRetryResult(result, cfg, method, endpoint); apiErr != nil {
		return result.Response, result.Report.Attempts, apiErr
	}
	return result.Response, result.Report.Attempts, nil
}

// Get reads one mapping from the server.
func (s *Syncer) Get(ctx context.Context, key Key) (apiobjects.SystemMapping, int, *api.APIError) {
	resp, attempts, apiErr := s.call(ctx, http.MethodGet, key.Endpoint(), nil, nil)
	if apiErr != nil {
		return apiobjects.SystemMapping{}, attempts, apiErr
	}
	defer func() { _ = resp.Body.Close() }()

	var obj apiobjects.SystemMapping
	if err := json.NewDecoder(resp.Body).Decode(&obj); err != nil {
		return apiobjects.SystemMapping{}, attempts, &api.APIError{
			Method:    http.MethodGet,
			URL:       key.Endpoint(),
			Attempts:  attempts,
			Transport: false,
			Err:       fmt.Errorf("failed to decode system mapping response: %w", err),
		}
	}
	return obj, attempts, nil
}

// CreateOrAdopt ensures the mapping exists with the desired configuration.
// It POSTs the mapping with bounded retries; when the server reports that the
// mapping already exists (a re-run after partial success or a concurrent
// import), it reads the existing record and returns OutcomeConverged. A
// conflict followed by a 404 on read (concurrent deletion / eventual
// consistency) triggers a bounded re-create round.
func (s *Syncer) CreateOrAdopt(ctx context.Context, mapping Mapping) (*Result, *api.APIError) {
	bodyBytes, err := json.Marshal(mapping.Body)
	if err != nil {
		return nil, &api.APIError{
			Method: http.MethodPost, URL: mapping.Key.BaseEndpoint(),
			Err: fmt.Errorf("failed to marshal system mapping body: %w", err),
		}
	}

	const maxReconcileRounds = 3
	totalRequests := 0

	for round := 0; round < maxReconcileRounds; round++ {
		_, attempts, apiErr := s.call(ctx, http.MethodPost, mapping.Key.BaseEndpoint(), bodyBytes, mutationStatusRetry)
		totalRequests += attempts

		if apiErr == nil {
			fetched, getAttempts, getErr := s.Get(ctx, mapping.Key)
			totalRequests += getAttempts
			if getErr != nil {
				getErr.Requests = totalRequests
				return nil, getErr
			}
			return &Result{Mapping: fetched, Outcome: OutcomeCreated, Requests: totalRequests}, nil
		}

		// The mapping already exists server-side: converge by adopting it.
		if api.IsAlreadyExistsConflict(apiErr.StatusCode, []byte(apiErr.Body)) {
			fetched, getAttempts, getErr := s.Get(ctx, mapping.Key)
			totalRequests += getAttempts
			if getErr == nil {
				return &Result{Mapping: fetched, Outcome: OutcomeConverged, Requests: totalRequests}, nil
			}
			if getErr.StatusCode == http.StatusNotFound && round < maxReconcileRounds-1 {
				// Race with a concurrent delete or stale conflict; try create again.
				continue
			}
			getErr.Requests = totalRequests
			return nil, getErr
		}

		// Any other terminal failure (validation 4xx, auth, retry exhaustion,
		// transport failure) is explicit and actionable.
		apiErr.Requests = totalRequests
		return nil, apiErr
	}

	return nil, &api.APIError{
		Method:    http.MethodPost,
		URL:       mapping.Key.BaseEndpoint(),
		Requests:  totalRequests,
		Exhausted: true,
		Hint:      fmt.Sprintf("create reconciliation did not converge after %d rounds", maxReconcileRounds),
		Err:       fmt.Errorf("create reconciliation rounds exhausted for %s", mapping.Key.Endpoint()),
	}
}

// Update applies the desired configuration with a PUT and then reads the
// persisted record. Retryable server errors and lock contention are retried
// inside the bounded HTTP layer.
func (s *Syncer) Update(ctx context.Context, mapping Mapping) (*Result, *api.APIError) {
	bodyBytes, err := json.Marshal(mapping.Body)
	if err != nil {
		return nil, &api.APIError{
			Method: http.MethodPut, URL: mapping.Key.Endpoint(),
			Err: fmt.Errorf("failed to marshal system mapping body: %w", err),
		}
	}

	_, attempts, apiErr := s.call(ctx, http.MethodPut, mapping.Key.Endpoint(), bodyBytes, mutationStatusRetry)
	if apiErr != nil {
		apiErr.Requests = attempts
		return nil, apiErr
	}

	fetched, getAttempts, getErr := s.Get(ctx, mapping.Key)
	totalRequests := attempts + getAttempts
	if getErr != nil {
		getErr.Requests = totalRequests
		return nil, getErr
	}
	return &Result{Mapping: fetched, Outcome: OutcomeUpdated, Requests: totalRequests}, nil
}

// Delete removes the mapping. A 404 is treated as success
// (OutcomeAlreadyDeleted) so a re-run of a destroyed batch does not fail the
// whole operation. Retryable server/transport errors are retried.
func (s *Syncer) Delete(ctx context.Context, key Key) (Outcome, int, *api.APIError) {
	_, attempts, apiErr := s.call(ctx, http.MethodDelete, key.Endpoint(), nil, mutationStatusRetry)
	if apiErr != nil {
		if apiErr.StatusCode == http.StatusNotFound {
			return OutcomeAlreadyDeleted, attempts, nil
		}
		apiErr.Requests = attempts
		return "", attempts, apiErr
	}
	return OutcomeDeleted, attempts, nil
}
