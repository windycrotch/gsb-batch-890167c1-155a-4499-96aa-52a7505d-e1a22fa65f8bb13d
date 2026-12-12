package natsapi

import (
	"encoding/json"
	"errors"
	"fmt"
	"time"

	intauth "github.com/gogrlx/grlx/v2/internal/auth"
	"github.com/gogrlx/grlx/v2/internal/jobs"
	"github.com/gogrlx/grlx/v2/internal/rbac"
)

var jobStore *jobs.Store

func init() {
	jobStore = jobs.NewStore()
	// Install the cancel dispatcher: it reads the package-level NATS
	// connection at call time so tests (and reconnects) are respected.
	jobs.RegisterCancelDispatcher(func(sproutID, jid string) error {
		if natsConn == nil {
			return fmt.Errorf("NATS connection not available")
		}
		cancelMsg, err := json.Marshal(map[string]string{"jid": jid})
		if err != nil {
			return err
		}
		if err := natsConn.Publish(SproutSubject(sproutID, SproutCancel), cancelMsg); err != nil {
			return err
		}
		// Ensure the command actually left the client within the convergence
		// budget; a silently dropped publish must surface as a failure.
		if err := natsConn.FlushTimeout(2 * time.Second); err != nil {
			return err
		}
		return nil
	})
}

// JobsListParams holds optional parameters for listing jobs.
type JobsListParams struct {
	Limit int    `json:"limit,omitempty"`
	User  string `json:"user,omitempty"` // filter by invoking user pubkey
}

// JobsGetParams identifies a job by JID.
type JobsGetParams struct {
	JID string `json:"jid"`
}

// JobsForSproutParams identifies a sprout for job listing.
type JobsForSproutParams struct {
	SproutID string `json:"sprout_id"`
}

func handleJobsList(params json.RawMessage) (any, error) {
	var p JobsListParams
	if len(params) > 0 {
		json.Unmarshal(params, &p)
	}
	limit := p.Limit
	if limit <= 0 {
		limit = 50
	}
	summaries, err := jobStore.ListAllJobs(limit)
	if err != nil {
		return nil, err
	}
	if summaries == nil {
		summaries = []jobs.JobSummary{}
	}

	// Scope filtering: if the user has scoped view access, filter the
	// job list to only include jobs for sprouts they can view.
	if !intauth.DangerouslyAllowRoot() {
		var tp tokenParams
		if len(params) > 0 {
			json.Unmarshal(params, &tp)
		}
		if tp.Token != "" {
			sproutIDs := make([]string, 0, len(summaries))
			seen := make(map[string]bool)
			for _, s := range summaries {
				if s.SproutID != "" && !seen[s.SproutID] {
					sproutIDs = append(sproutIDs, s.SproutID)
					seen[s.SproutID] = true
				}
			}
			allowed := filterSproutsByScope(tp.Token, rbac.ActionView, sproutIDs)
			if allowed != nil {
				allowedSet := make(map[string]bool, len(allowed))
				for _, id := range allowed {
					allowedSet[id] = true
				}
				filtered := make([]jobs.JobSummary, 0, len(summaries))
				for _, s := range summaries {
					if s.SproutID == "" || allowedSet[s.SproutID] {
						filtered = append(filtered, s)
					}
				}
				summaries = filtered
			}
		}
	}

	// Filter by invoking user if requested.
	if p.User != "" {
		filtered := make([]jobs.JobSummary, 0, len(summaries))
		for _, s := range summaries {
			if s.InvokedBy == p.User {
				filtered = append(filtered, s)
			}
		}
		summaries = filtered
	}

	return summaries, nil
}

func handleJobsGet(params json.RawMessage) (any, error) {
	var p JobsGetParams
	if err := json.Unmarshal(params, &p); err != nil {
		return nil, err
	}
	if p.JID == "" {
		return nil, fmt.Errorf("jid is required")
	}
	summary, err := jobStore.FindJob(p.JID)
	if err != nil {
		return nil, err
	}
	return summary, nil
}

// JobsDeleteParams identifies a job to delete by JID.
type JobsDeleteParams struct {
	JID string `json:"jid"`
}

func handleJobsDelete(params json.RawMessage) (any, error) {
	var p JobsDeleteParams
	if err := json.Unmarshal(params, &p); err != nil {
		return nil, err
	}
	if p.JID == "" {
		return nil, fmt.Errorf("jid is required")
	}

	// Look up the job first to check scope access.
	summary, err := jobStore.FindJob(p.JID)
	if err != nil {
		return nil, err
	}

	// Scope check: verify the user can delete jobs on this sprout.
	if !intauth.DangerouslyAllowRoot() {
		var tp tokenParams
		if len(params) > 0 {
			json.Unmarshal(params, &tp)
		}
		if tp.Token != "" && summary.SproutID != "" {
			if err := checkScopedAccess(tp.Token, rbac.ActionJobAdmin, []string{summary.SproutID}); err != nil {
				return nil, rbac.ErrAccessDenied
			}
		}
	}

	if err := jobStore.DeleteJob(p.JID); err != nil {
		return nil, err
	}

	return JobsDeleteResponse{
		JID:     p.JID,
		Message: "job deleted",
	}, nil
}

func handleJobsCancel(params json.RawMessage) (any, error) {
	var p JobsGetParams
	if err := json.Unmarshal(params, &p); err != nil {
		return nil, err
	}
	if p.JID == "" {
		return nil, fmt.Errorf("jid is required")
	}

	summary, err := jobStore.FindJob(p.JID)
	if err != nil {
		return nil, err
	}

	// Re-check scope against the sprout that actually owns the job.
	if !intauth.DangerouslyAllowRoot() {
		var tp tokenParams
		if len(params) > 0 {
			json.Unmarshal(params, &tp)
		}
		if tp.Token != "" && summary.SproutID != "" {
			if err := checkScopedAccess(tp.Token, rbac.ActionJobAdmin, []string{summary.SproutID}); err != nil {
				return nil, rbac.ErrAccessDenied
			}
		}
	}

	// Accept and freeze the job. The store owns the guard against
	// non-cancellable terminal states, the idempotent-repeat window, and the
	// dispatch-failure fallback to JobCancelFailed.
	frozen, err := jobStore.CancelJob(p.JID)
	if err != nil {
		// A dispatch failure still moved the job to a retryable terminal
		// state; report it with the state included so clients can surface it.
		if frozen != nil && errors.Is(err, jobs.ErrCancelDispatch) {
			return JobsCancelResponse{
				JID:     frozen.JID,
				Sprout:  frozen.SproutID,
				Status:  frozen.Status.String(),
				Message: cancelMessage(frozen),
			}, err
		}
		return nil, err
	}

	return JobsCancelResponse{
		JID:     frozen.JID,
		Sprout:  frozen.SproutID,
		Status:  frozen.Status.String(),
		Message: cancelMessage(frozen),
	}, nil
}

func cancelMessage(summary *jobs.JobSummary) string {
	if summary.CancelError != "" {
		return fmt.Sprintf("cancel dispatch failed: %s", summary.CancelError)
	}
	return "cancel request published"
}

func handleJobsListForSprout(params json.RawMessage) (any, error) {
	var p JobsForSproutParams
	if err := json.Unmarshal(params, &p); err != nil {
		return nil, err
	}
	if p.SproutID == "" {
		return nil, fmt.Errorf("sprout_id is required")
	}

	summaries, err := jobStore.ListJobsForSprout(p.SproutID)
	if err != nil {
		return nil, err
	}
	if summaries == nil {
		summaries = []jobs.JobSummary{}
	}
	return summaries, nil
}
