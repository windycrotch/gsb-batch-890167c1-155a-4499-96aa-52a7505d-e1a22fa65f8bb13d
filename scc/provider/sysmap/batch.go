package sysmap

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/SAP/terraform-provider-scc/internal/api"
	"github.com/SAP/terraform-provider-scc/validation/systemMapping"
)

// DefaultBatchConcurrency matches Terraform's default resource parallelism
// (10). The server mock used by the verification suite applies a fixed 20ms
// per-request delay; with POST+GET per mapping this keeps a 50-mapping batch
// comfortably below the 3s P95 target.
const DefaultBatchConcurrency = 10

// BatchItem is one desired mapping in a bulk import.
type BatchItem struct {
	Ref     string
	Mapping Mapping
}

// ItemResult is the per-mapping outcome of a batch run.
type ItemResult struct {
	Ref      string
	Key      Key
	Outcome  Outcome
	Requests int
	OK       bool
	Error    *api.APIError
}

// BatchReport aggregates a bulk import run.
type BatchReport struct {
	// Results has one entry per INPUT item (duplicate keys within the batch
	// share the result of the single operation performed for the key).
	Results []ItemResult
	// UniqueCount is the number of distinct keys actually submitted.
	UniqueCount int
	// TotalRequests is the total number of HTTP requests sent for the batch.
	TotalRequests int
	Succeeded     int
	Failed        int
	Duration      time.Duration
	// ValidationErrors is populated by RunValidatedBatch when pre-flight
	// validation rejected rows; in that case no HTTP request is sent.
	ValidationErrors []systemMapping.FieldError
}

// AllSucceeded reports whether every input item converged.
func (r *BatchReport) AllSucceeded() bool {
	return r != nil && r.Failed == 0 && len(r.ValidationErrors) == 0
}

// FailedResults returns the results that did not converge.
func (r *BatchReport) FailedResults() []ItemResult {
	if r == nil {
		return nil
	}
	var out []ItemResult
	for _, res := range r.Results {
		if !res.OK {
			out = append(out, res)
		}
	}
	return out
}

// BatchOptions configures RunBatch.
type BatchOptions struct {
	// Concurrency is the maximum number of mappings applied concurrently.
	Concurrency int
	// Retry is the per-call bounded retry policy. Zero values use the
	// production defaults (4 attempts, 30s elapsed cap).
	Retry api.RetryConfig
}

// RunBatch imports items concurrently against client. Keys duplicated within
// the batch are collapsed to a single server operation (the first occurrence);
// identical keys submitted by SEPARATE batches/processes are reconciled
// server-side via CreateOrAdopt's conflict handling.
func RunBatch(ctx context.Context, client *api.RestApiClient, items []BatchItem, opts BatchOptions) *BatchReport {
	if opts.Concurrency <= 0 {
		opts.Concurrency = DefaultBatchConcurrency
	}
	cfg := opts.Retry
	if cfg.MaxAttempts == 0 {
		cfg = api.DefaultRetryConfig()
	} else {
		cfg = api.NormalizeRetryConfig(cfg)
	}
	syncer := NewSyncerWithConfig(client, cfg)

	report := &BatchReport{Results: make([]ItemResult, len(items))}

	// Deduplicate by key while preserving the mapping from every input item to
	// the unique operation that represented it.
	uniqueItems := make([]BatchItem, 0, len(items))
	ownerByKey := make(map[Key]int, len(items))
	ownerOf := make([]int, len(items))
	for i, item := range items {
		if owner, ok := ownerByKey[item.Mapping.Key]; ok {
			ownerOf[i] = owner
			continue
		}
		owner := len(uniqueItems)
		ownerByKey[item.Mapping.Key] = owner
		ownerOf[i] = owner
		uniqueItems = append(uniqueItems, item)
	}
	report.UniqueCount = len(uniqueItems)

	uniqueResults := make([]ItemResult, len(uniqueItems))
	sem := make(chan struct{}, opts.Concurrency)
	var wg sync.WaitGroup

	start := time.Now()
	for i, item := range uniqueItems {
		wg.Add(1)
		go func(i int, item BatchItem) {
			defer wg.Done()
			select {
			case sem <- struct{}{}:
			case <-ctx.Done():
				uniqueResults[i] = ItemResult{
					Ref: item.Ref, Key: item.Mapping.Key, OK: false,
					Error: &api.APIError{Transport: true, Err: ctx.Err()},
				}
				return
			}
			defer func() { <-sem }()

			res, apiErr := syncer.CreateOrAdopt(ctx, item.Mapping)
			ir := ItemResult{Ref: item.Ref, Key: item.Mapping.Key}
			if apiErr != nil {
				ir.OK = false
				ir.Error = apiErr
				ir.Requests = apiErr.Requests
				if ir.Requests == 0 {
					ir.Requests = apiErr.Attempts
				}
			} else {
				ir.OK = true
				ir.Outcome = res.Outcome
				ir.Requests = res.Requests
			}
			uniqueResults[i] = ir
		}(i, item)
	}
	wg.Wait()
	report.Duration = time.Since(start)

	// Expand unique results back to every input item.
	for i := range items {
		owner := ownerOf[i]
		ur := uniqueResults[owner]
		copy := ur
		copy.Ref = items[i].Ref
		report.Results[i] = copy
	}

	for _, res := range uniqueResults {
		report.TotalRequests += res.Requests
		if res.OK {
			report.Succeeded++
		} else {
			report.Failed++
		}
	}
	return report
}

// ImportEntry is the five-field mapping row used by the validated bulk import
// entry point. BackendType defaults to abapSys when empty (the Terraform schema
// requires it; bulk rows describe the connectivity mapping itself).
type ImportEntry struct {
	Ref                string
	RegionHost         string
	Subaccount         string
	VirtualHost        string
	VirtualPort        string
	InternalHost       string
	InternalPort       string
	Protocol           string
	BackendType        string
	AuthenticationMode string
	Description        string
}

// Mapping builds the SCC request body for the entry.
func (e ImportEntry) Mapping() Mapping {
	backendType := e.BackendType
	if backendType == "" {
		backendType = "abapSys"
	}
	authMode := e.AuthenticationMode
	if authMode == "" {
		authMode = "NONE"
	}
	body := map[string]any{
		"virtualHost":        e.VirtualHost,
		"virtualPort":        e.VirtualPort,
		"localHost":          e.InternalHost,
		"localPort":          e.InternalPort,
		"protocol":           e.Protocol,
		"backendType":        backendType,
		"authenticationMode": authMode,
	}
	if e.Description != "" {
		body["description"] = e.Description
	}
	return Mapping{
		Key: Key{
			RegionHost:  e.RegionHost,
			Subaccount:  e.Subaccount,
			VirtualHost: e.VirtualHost,
			VirtualPort: e.VirtualPort,
		},
		Body: body,
	}
}

// ValidationSpec converts the entry to the validation package's row shape.
func (e ImportEntry) ValidationSpec(index int) systemMapping.MappingSpec {
	return systemMapping.MappingSpec{
		Ref:          e.Ref,
		Index:        index,
		VirtualHost:  e.VirtualHost,
		VirtualPort:  e.VirtualPort,
		InternalHost: e.InternalHost,
		InternalPort: e.InternalPort,
		Protocol:     e.Protocol,
	}
}

// RunValidatedBatch validates all entries first. When any row has a field
// error the returned report carries the locatable FieldError list and performs
// ZERO HTTP requests, so an operator can fix exactly the reported mapping and
// field and re-run. Valid batches are applied with RunBatch's concurrent,
// retrying, reconciling engine.
func RunValidatedBatch(ctx context.Context, client *api.RestApiClient, entries []ImportEntry, opts BatchOptions) *BatchReport {
	specs := make([]systemMapping.MappingSpec, len(entries))
	for i, e := range entries {
		specs[i] = e.ValidationSpec(i)
	}
	fieldErrs := systemMapping.ValidateMappingBatch(specs)
	if len(fieldErrs) > 0 {
		return &BatchReport{
			Results:          make([]ItemResult, len(entries)),
			ValidationErrors: fieldErrs,
		}
	}

	items := make([]BatchItem, len(entries))
	for i, e := range entries {
		ref := e.Ref
		if ref == "" {
			ref = fmt.Sprintf("mapping #%d", i)
		}
		items[i] = BatchItem{Ref: ref, Mapping: e.Mapping()}
	}
	return RunBatch(ctx, client, items, opts)
}
