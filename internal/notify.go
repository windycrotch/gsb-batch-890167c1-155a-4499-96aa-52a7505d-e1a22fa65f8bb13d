package internal

import (
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/slack-go/slack"

	"github.com/hashicorp/go-retryablehttp"
	"gitlab.com/tozd/go/errors"
)

const (
	envSobaNtfyURL             = "SOBA_NTFY_URL"
	envSlackChannelID          = "SLACK_CHANNEL_ID"
	envSlackAPIToken           = "SLACK_API_TOKEN" //nolint:gosec
	envTelegramBotToken        = "SOBA_TELEGRAM_BOT_TOKEN"
	envTelegramChatID          = "SOBA_TELEGRAM_CHAT_ID"
	envSobaNotifyOnFailureOnly = "SOBA_NOTIFY_ON_FAILURE_ONLY"

	titleBackupsSucceeded = "🚀 soba backups succeeded"
	titleBackupsErrors    = "️⚠️ soba backups completed with errors"
	titleBackupsFailed    = "️🚨 soba backups failed"
)

// backupOutcome is the single conclusion drawn from a backup round. Every
// notification channel (titles, webhook event types, push-status heartbeats)
// derives its wording from this one classification so the channels can never
// disagree about the same round.
type backupOutcome int

const (
	// outcomeSuccess: no failures. A round with nothing to report (0/0) lands
	// here too - there is no failure to raise, and startup validation
	// guarantees at least one provider ran.
	outcomeSuccess backupOutcome = iota
	// outcomePartialFailure: some repositories succeeded and some failed.
	outcomePartialFailure
	// outcomeTotalFailure: failures occurred and nothing succeeded.
	outcomeTotalFailure
)

// classifyBackup reduces a round's counts to its outcome. Any failure means
// the round is not a success; partial and total failure are distinguished so
// consumers can alert differently on "some repos missing" vs "everything
// failed".
func classifyBackup(succeeded, failed int) backupOutcome {
	switch {
	case failed > 0 && succeeded > 0:
		return outcomePartialFailure
	case failed > 0:
		return outcomeTotalFailure
	default:
		return outcomeSuccess
	}
}

func backupStatusTitle(succeeded, failed int) string {
	switch classifyBackup(succeeded, failed) {
	case outcomePartialFailure:
		return titleBackupsErrors
	case outcomeTotalFailure:
		return titleBackupsFailed
	default:
		return titleBackupsSucceeded
	}
}

func getResultsErrors(results BackupResults) []errors.E {
	var errs []errors.E

	if results.Results == nil {
		return nil
	}

	for _, providerResults := range *results.Results {
		if providerResults.Results.Error != nil {
			errs = append(errs, providerResults.Results.Error)
		}

		// Include per-repository failures so a round that failed only at
		// repository level still surfaces the cause in the notification body
		// instead of a bare "completed with errors" title. The message is
		// composed explicitly because errors.Wrap hides the wrapped error's
		// text from Error(), which would leave only the repo name.
		for _, repoResult := range providerResults.Results.BackupResults {
			if repoResult.Error == nil {
				continue
			}

			if repoResult.Repo != "" {
				errs = append(errs, errors.Errorf("%s: %s", repoResult.Repo, repoResult.Error.Error()))
			} else {
				errs = append(errs, repoResult.Error)
			}
		}
	}

	return errs
}

// newNotifyHTTPClient builds a client for a notification channel with the
// short notification retry budget, so a channel that keeps returning 5xx
// cannot stall the round for the minutes-long waits the shared provider
// client allows. Transport and request timeout are inherited from the shared
// client. retryablehttp clients are non-copyable (sync.Once), so construct a
// fresh one per channel.
func newNotifyHTTPClient(c *retryablehttp.Client) *retryablehttp.Client {
	nc := retryablehttp.NewClient()
	if c != nil && c.HTTPClient != nil {
		nc.HTTPClient = c.HTTPClient
	}

	nc.RetryMax = notifyRetryMax
	nc.RetryWaitMin = notifyRetryWaitMin
	nc.RetryWaitMax = notifyRetryWaitMax
	nc.Logger = nil

	return nc
}

func notify(backupResults BackupResults, succeeded int, failed int) {
	errs := getResultsErrors(backupResults)

	// Check if we should only notify on failure
	notifyOnFailureOnly := envTrue(envSobaNotifyOnFailureOnly)

	// Skip notifications if success-only and no failures
	if notifyOnFailureOnly && failed == 0 {
		logger.Println("skipping notification (no failures)")

		return
	}

	// Each configured channel is dispatched in its own goroutine. A channel
	// that fails or keeps retrying must neither change the round's outcome
	// nor delay or skip the remaining channels, so sends are concurrent and
	// every send is isolated behind a recover.
	var wg sync.WaitGroup

	dispatch := func(name string, send func()) {
		wg.Add(1)

		go func() {
			defer wg.Done()

			defer func() {
				if r := recover(); r != nil {
					logger.Printf("%s notification failed: %v", name, r)
				}
			}()

			send()
		}()
	}

	if webHookURL := os.Getenv(envSobaWebHookURL); webHookURL != "" {
		dispatch("webhook", func() {
			err := sendWebhook(httpClient, sobaTime{
				Time: time.Now(),
				f:    time.RFC3339,
			}, backupResults, webHookURL, os.Getenv(envSobaWebHookFormat))
			if err != nil {
				logger.Printf("error sending webhook: %s", err)
			} else {
				logger.Println("webhook sent")
			}
		})
	}

	if ntfyURL := os.Getenv(envSobaNtfyURL); ntfyURL != "" {
		dispatch("ntfy", func() {
			sendNtfy(httpClient, ntfyURL, succeeded, failed, errs)
		})
	}

	if slackChannelID := os.Getenv(envSlackChannelID); slackChannelID != "" {
		dispatch("slack", func() {
			sendSlackMessage(slackChannelID, succeeded, failed, errs)
		})
	}

	telegramBotToken := os.Getenv(envTelegramBotToken)
	telegramChatID := os.Getenv(envTelegramChatID)

	if telegramBotToken != "" && telegramChatID != "" {
		dispatch("telegram", func() {
			sendTelegramMessage(httpClient, telegramBotToken, telegramChatID, succeeded, failed, errs)
		})
	}

	wg.Wait()
}

func sendTelegramMessage(hc *retryablehttp.Client, botToken, chatID string, succeeded, failed int, errs []errors.E) {
	text := backupStatusTitle(succeeded, failed)

	text += fmt.Sprintf("\ncompleted: %d, failed: %d",
		succeeded, failed)

	if len(errs) > 0 && errs[0] != nil {
		text = fmt.Sprintf("%s\nerror: %s", text, errs[0].Error())
	}

	apiURL := "https://api.telegram.org/bot" + botToken + "/sendMessage?chat_id=" +
		chatID + "&text=" + url.QueryEscape(text)

	req, err := retryablehttp.NewRequest(http.MethodPost, apiURL, nil)
	if err != nil {
		logger.Printf("telegram failed to create request: %v", err)

		return
	}

	req.Header.Add("Content-Type", "application/json")

	// Build a dedicated client with the logger disabled — the Telegram URL
	// contains the bot token in its path, and the shared retryablehttp logger
	// would otherwise leak it at debug log level. It also carries the short
	// notification retry budget rather than the shared provider client's
	// minutes-long waits, so a failing Telegram API cannot stall the round.
	tc := newNotifyHTTPClient(hc)

	resp, err := tc.Do(req)
	if err != nil {
		logger.Printf("telegram failed to send api request - error: %s", err)

		return
	}

	defer resp.Body.Close()

	_, err = io.ReadAll(resp.Body)
	if err != nil {
		logger.Printf("telegram failed to read response: %v", err)

		return
	}

	if resp.StatusCode != http.StatusOK {
		// Do not log response body — Telegram error responses can echo
		// chat_id and other metadata that is sensitive in shared deployments.
		logger.Printf("telegram failed to send message - code [%d]", resp.StatusCode)

		return
	}

	logger.Printf("telegram message successfully sent to chat id %s", chatID)
}

func sendNtfy(hc *retryablehttp.Client, nURL string, succeeded, failed int, errs []errors.E) {
	nu, err := url.Parse(nURL)
	if err != nil {
		logger.Printf("ntfy failed to parse url: %v", err)

		return
	}

	var req *retryablehttp.Request

	msg := fmt.Sprintf("completed: %d, failed: %d",
		succeeded, failed)

	if len(errs) > 0 && errs[0] != nil {
		msg = fmt.Sprintf("%s\nerror: %s", msg, errs[0].Error())
	}

	req, err = retryablehttp.NewRequest(http.MethodPost, nu.String(),
		strings.NewReader(msg))
	if err != nil {
		logger.Printf("ntfy failed to create request: %v", err)

		return
	}

	req.Header.Set("Title", backupStatusTitle(succeeded, failed))

	req.Header.Set("Tags", "soba,backup,git")

	// Dedicated client with the notification retry budget: the shared
	// provider client's minute-scale retry waits would let a failing ntfy
	// server stall the end of the round.
	resp, err := newNotifyHTTPClient(hc).Do(req)
	if err != nil {
		logger.Printf("ntfy request failed: %s", err)

		return
	}

	defer resp.Body.Close()

	logger.Println("ntfy publish sent")
}

func sendSlackMessage(slackChannelID string, succeeded, failed int, errs []errors.E) {
	errorMsgs := make([]string, 0)

	for _, err := range errs {
		if err != nil {
			errorMsgs = append(errorMsgs, err.Error())
		}
	}

	title := backupStatusTitle(succeeded, failed)

	attachment := slack.Attachment{
		Pretext: fmt.Sprintf("succeeded: %d, failed: %d", succeeded, failed),
		Text:    strings.Join(errorMsgs, "\n"),
	}

	api := slack.New(os.Getenv(envSlackAPIToken))

	channelID, timestamp, err := api.PostMessage(
		slackChannelID,
		slack.MsgOptionText(title, false),
		slack.MsgOptionAttachments(attachment),
		slack.MsgOptionAsUser(true),
	)
	if err != nil {
		logger.Println(err.Error())

		return
	}

	logger.Printf("slack message successfully sent to channel %s at %s", channelID, timestamp)
}
