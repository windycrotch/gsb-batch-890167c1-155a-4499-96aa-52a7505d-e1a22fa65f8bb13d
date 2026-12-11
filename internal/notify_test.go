package internal

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	githosts "github.com/jonhadfield/githosts-utils/v2"
	"github.com/stretchr/testify/require"
	tozdErrors "gitlab.com/tozd/go/errors"
)

// partialFailureResults models a round in which some repositories succeeded
// and some failed - the case that previously produced contradictory
// conclusions across notification channels.
func partialFailureResults() BackupResults {
	results := []ProviderBackupResults{
		{
			Provider: "GitHub",
			Results: githosts.ProviderBackupResult{
				BackupResults: []githosts.RepoBackupResults{
					{Repo: "https://github.com/example/ok-one", Status: "ok"},
					{Repo: "https://github.com/example/ok-two", Status: "ok"},
					{Repo: "https://github.com/example/broken", Status: "failed", Error: tozdErrors.New("clone failed")},
				},
			},
		},
	}

	return BackupResults{Results: &results}
}

func totalFailureResults() BackupResults {
	results := []ProviderBackupResults{
		{
			Provider: "GitHub",
			Results: githosts.ProviderBackupResult{
				BackupResults: []githosts.RepoBackupResults{
					{Repo: "https://github.com/example/broken-one", Status: "failed", Error: tozdErrors.New("clone failed")},
					{Repo: "https://github.com/example/broken-two", Status: "failed", Error: tozdErrors.New("clone failed")},
				},
			},
		},
	}

	return BackupResults{Results: &results}
}

func TestClassifyBackup(t *testing.T) {
	tests := []struct {
		name      string
		succeeded int
		failed    int
		want      backupOutcome
	}{
		{name: "all succeeded", succeeded: 8, failed: 0, want: outcomeSuccess},
		{name: "partial failure", succeeded: 5, failed: 3, want: outcomePartialFailure},
		{name: "total failure", succeeded: 0, failed: 8, want: outcomeTotalFailure},
		{name: "single failure", succeeded: 0, failed: 1, want: outcomeTotalFailure},
		{name: "nothing ran", succeeded: 0, failed: 0, want: outcomeSuccess},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, classifyBackup(tc.succeeded, tc.failed))
		})
	}
}

// TestChannelsAgreeOnConclusion walks every (succeeded, failed) combination
// and checks that the per-channel renderings - title, webhook event type and
// push status - all draw the same conclusion from the same round.
func TestChannelsAgreeOnConclusion(t *testing.T) {
	for succeeded := 0; succeeded <= 3; succeeded++ {
		for failed := 0; failed <= 3; failed++ {
			outcome := classifyBackup(succeeded, failed)

			title := backupStatusTitle(succeeded, failed)
			event := backupEventType(succeeded, failed)

			pushURL, err := withPushStatus("http://kuma.example/api/push/abc", succeeded, failed)
			require.NoError(t, err)

			switch outcome {
			case outcomeSuccess:
				require.Equal(t, titleBackupsSucceeded, title, "title for %d/%d", succeeded, failed)
				require.Equal(t, eventBackupsComplete, event, "event for %d/%d", succeeded, failed)
				require.Contains(t, pushURL, "status=up", "push status for %d/%d", succeeded, failed)
			case outcomePartialFailure:
				require.Equal(t, titleBackupsErrors, title, "title for %d/%d", succeeded, failed)
				require.Equal(t, eventBackupsWithErrors, event, "event for %d/%d", succeeded, failed)
				require.Contains(t, pushURL, "status=down", "push status for %d/%d", succeeded, failed)
			case outcomeTotalFailure:
				require.Equal(t, titleBackupsFailed, title, "title for %d/%d", succeeded, failed)
				require.Equal(t, eventBackupsFailed, event, "event for %d/%d", succeeded, failed)
				require.Contains(t, pushURL, "status=down", "push status for %d/%d", succeeded, failed)
			}
		}
	}
}

// TestPartialAndTotalFailureAreDistinguishable ensures a round in which every
// repository failed is reported differently from one in which only some did.
func TestPartialAndTotalFailureAreDistinguishable(t *testing.T) {
	require.NotEqual(t, backupStatusTitle(5, 3), backupStatusTitle(0, 8))
	require.NotEqual(t, backupEventType(5, 3), backupEventType(0, 8))
}

// TestNotifySendsSameConclusionToEveryChannel configures the webhook and ntfy
// channels against local servers and verifies both receive the partial-failure
// conclusion for the same round.
func TestNotifySendsSameConclusionToEveryChannel(t *testing.T) {
	results := partialFailureResults()
	succeeded, failed := getBackupsStats(results)
	require.Equal(t, 2, succeeded)
	require.Equal(t, 1, failed)

	webhookPayloads := make(chan webhookPayloadEnvelope, 1)
	webhookSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		require.NoError(t, err)

		var payload webhookPayloadEnvelope
		require.NoError(t, json.Unmarshal(body, &payload))

		webhookPayloads <- payload

		w.WriteHeader(http.StatusOK)
	}))
	defer webhookSrv.Close()

	ntfyTitles := make(chan string, 1)
	ntfySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ntfyTitles <- r.Header.Get("Title")

		w.WriteHeader(http.StatusOK)
	}))
	defer ntfySrv.Close()

	t.Setenv(envSobaWebHookURL, webhookSrv.URL)
	t.Setenv(envSobaNtfyURL, ntfySrv.URL)

	httpClient = getHTTPClient("")

	notify(results, succeeded, failed)

	select {
	case payload := <-webhookPayloads:
		require.Equal(t, eventBackupsWithErrors, payload.Type)
		require.Equal(t, 2, payload.Stats.Succeeded)
		require.Equal(t, 1, payload.Stats.Failed)
	case <-time.After(5 * time.Second):
		t.Fatal("webhook channel did not receive a request")
	}

	select {
	case title := <-ntfyTitles:
		require.Equal(t, titleBackupsErrors, title)
	case <-time.After(5 * time.Second):
		t.Fatal("ntfy channel did not receive a request")
	}
}

// TestNotifyChannelFailureDoesNotBlockOthers runs one channel that keeps
// returning 500 alongside a healthy channel and verifies the healthy channel
// is notified promptly - a failing channel's retries must not hold up the
// rest of the notification chain.
func TestNotifyChannelFailureDoesNotBlockOthers(t *testing.T) {
	results := partialFailureResults()
	succeeded, failed := getBackupsStats(results)

	failingSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer failingSrv.Close()

	var ntfyReceivedAt atomic.Int64

	ntfySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ntfyReceivedAt.Store(time.Now().UnixNano())

		w.WriteHeader(http.StatusOK)
	}))
	defer ntfySrv.Close()

	t.Setenv(envSobaWebHookURL, failingSrv.URL)
	t.Setenv(envSobaNtfyURL, ntfySrv.URL)

	httpClient = getHTTPClient("")

	start := time.Now()
	notify(results, succeeded, failed)

	received := ntfyReceivedAt.Load()
	require.NotZero(t, received, "healthy channel was never notified")
	require.Less(t, time.Unix(0, received).Sub(start), 2*time.Second,
		"healthy channel was blocked by the failing channel's retries")
}

// TestNotifyChannelFailureDoesNotChangeOutcome verifies notify neither returns
// nor alters the round's failure count when every channel fails to send.
func TestNotifyChannelFailureDoesNotChangeOutcome(t *testing.T) {
	results := partialFailureResults()
	succeeded, failed := getBackupsStats(results)

	failingSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer failingSrv.Close()

	t.Setenv(envSobaWebHookURL, failingSrv.URL)
	t.Setenv(envSobaNtfyURL, failingSrv.URL)

	httpClient = getHTTPClient("")

	notify(results, succeeded, failed)

	// The round's outcome is derived from the backup results alone.
	newSucceeded, newFailed := getBackupsStats(results)
	require.Equal(t, succeeded, newSucceeded)
	require.Equal(t, failed, newFailed)
}

// TestNotifyOnFailureOnlySkipsSuccessfulRounds keeps the existing opt-in
// behaviour: with SOBA_NOTIFY_ON_FAILURE_ONLY set, a clean round sends nothing.
func TestNotifyOnFailureOnlySkipsSuccessfulRounds(t *testing.T) {
	results := []ProviderBackupResults{
		{
			Provider: "GitHub",
			Results: githosts.ProviderBackupResult{
				BackupResults: []githosts.RepoBackupResults{{Repo: "https://github.com/example/ok", Status: "ok"}},
			},
		},
	}
	backupResults := BackupResults{Results: &results}

	succeeded, failed := getBackupsStats(backupResults)
	require.Zero(t, failed)

	var calls atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)

		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	t.Setenv(envSobaWebHookURL, srv.URL)
	t.Setenv(envSobaNtfyURL, srv.URL)
	t.Setenv(envSobaNotifyOnFailureOnly, "true")

	httpClient = getHTTPClient("")

	notify(backupResults, succeeded, failed)
	require.Zero(t, calls.Load(), "no notification should be sent for a successful round")
}

func TestGetResultsErrorsIncludesRepoFailures(t *testing.T) {
	errs := getResultsErrors(partialFailureResults())
	require.Len(t, errs, 1)
	require.Contains(t, errs[0].Error(), "clone failed")
	require.Contains(t, errs[0].Error(), "https://github.com/example/broken")
}
