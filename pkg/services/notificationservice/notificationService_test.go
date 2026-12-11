// SPDX-FileCopyrightText: 2026 Greenbone AG <https://greenbone.net>
//
// SPDX-License-Identifier: AGPL-3.0-or-later

package notificationservice_test

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/greenbone/opensight-notification-service/pkg/delivery"
	"github.com/greenbone/opensight-notification-service/pkg/models"
	"github.com/greenbone/opensight-notification-service/pkg/services/notificationservice"
	"github.com/greenbone/opensight-notification-service/pkg/services/notificationservice/mocks"
	"github.com/greenbone/opensight-notification-service/test/deliveryverify"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

func fastServiceConfig() delivery.Config {
	return delivery.Config{}.WithFastTiming()
}

func shutdownService(t *testing.T, svc notificationservice.NotificationService) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if shutdowner, ok := svc.(notificationservice.Shutdowner); ok {
		_ = shutdowner.Shutdown(ctx)
	}
}

func newTestService(
	t *testing.T,
	repo notificationservice.NotificationRepository,
	ruleService notificationservice.RuleService,
	channelService notificationservice.NotificationChannelService,
	mailService notificationservice.MailService,
	mattermostService notificationservice.WebhookService,
	teamsService notificationservice.WebhookService,
	cfg delivery.Config,
) notificationservice.NotificationService {
	t.Helper()
	svc := notificationservice.NewNotificationService(
		repo, ruleService, channelService, mailService, mattermostService, teamsService,
		notificationservice.WithDeliveryLedger(delivery.NewMemoryLedger()),
		notificationservice.WithDeliveryConfig(cfg),
	)
	t.Cleanup(func() { shutdownService(t, svc) })
	return svc
}

func testNotification() models.Notification {
	return models.Notification{
		Id:          "notification-uuid-1",
		Origin:      "Test Origin",
		OriginClass: "/serviceID/origin1",
		Timestamp:   "2024-01-01T00:00:00Z",
		Title:       "Test Notification",
		Detail:      "This is a test notification",
		Level:       "info",
	}
}

func ptr[T any](v T) *T { return &v }

// Test_NotificationService_CreateNotification_StoreFailure verifies that a
// repository failure is returned to the caller and no forwarding is started.
func Test_NotificationService_CreateNotification_StoreFailure(t *testing.T) {
	t.Parallel()

	notification := testNotification()
	mockNotificationRepo := mocks.NewNotificationRepository(t)
	ruleService := mocks.NewRuleService(t) // no rule calls expected

	mockNotificationRepo.EXPECT().
		CreateNotification(mock.Anything, mock.Anything).
		Return(models.Notification{}, assert.AnError).Once()

	svc := newTestService(t, mockNotificationRepo, ruleService, nil, nil, nil, nil, fastServiceConfig())

	_, err := svc.CreateNotification(context.Background(), notification)
	require.Error(t, err)
}

// Test_NotificationService_CreateNotification_MailForwardedOnce verifies the
// happy path through the generated mocks: the stored notification id is used
// for the delivery identity and the mail is sent exactly once.
func Test_NotificationService_CreateNotification_MailForwardedOnce(t *testing.T) {
	t.Parallel()

	notification := testNotification()
	stored := notification
	stored.Id = "notification-uuid-1"

	mockNotificationRepo := mocks.NewNotificationRepository(t)
	ruleService := mocks.NewRuleService(t)
	channelService := mocks.NewNotificationChannelService(t)
	mailService := mocks.NewMailService(t)

	mailChannel := models.NotificationChannel{
		Id:          "mail-channel-id",
		ChannelType: models.ChannelTypeMail,
		ChannelName: "Mail Channel",
	}
	actions := []models.Action{{
		Channel:   models.ChannelReference{ID: mailChannel.Id, Type: mailChannel.ChannelType},
		Recipient: "a@example.com",
	}}

	mockNotificationRepo.EXPECT().
		CreateNotification(mock.Anything, mock.MatchedBy(func(n models.Notification) bool {
			return n.Title == notification.Title
		})).Return(stored, nil).Once()
	ruleService.EXPECT().ProcessRules(mock.Anything, mock.Anything).Return(actions, nil).Once()
	channelService.EXPECT().
		GetNotificationChannelByIdAndType(mock.Anything, mailChannel.Id, models.ChannelTypeMail).
		Return(mailChannel, nil).Once()

	received := make(chan string, 1)
	mailService.EXPECT().SendMail(
		mock.Anything,
		mailChannel,
		"a@example.com",
		mock.MatchedBy(func(subject string) bool { return strings.Contains(subject, notification.Title) }),
		notification.Detail,
	).RunAndReturn(func(_ context.Context, _ models.NotificationChannel, recipient, _, _ string) error {
		received <- recipient
		return nil
	}).Once()

	svc := newTestService(t, mockNotificationRepo, ruleService, channelService, mailService, nil, nil, fastServiceConfig())

	created, err := svc.CreateNotification(context.Background(), notification)
	require.NoError(t, err)
	assert.Equal(t, stored.Id, created.Id)

	select {
	case recipient := <-received:
		assert.Equal(t, "a@example.com", recipient)
	case <-time.After(3 * time.Second):
		t.Fatal("timeout waiting for mail forwarding")
	}
}

// Test_NotificationService_Forwarding_AllChannelTypes verifies dispatch to
// Mattermost, Teams and Mail independently; one failing channel terminally
// fails and creates exactly one internal failure notice that is marked so it
// can never trigger rule forwarding.
func Test_NotificationService_Forwarding_AllChannelTypes(t *testing.T) {
	t.Parallel()

	notification := testNotification()

	repo := deliveryverify.NewMemNotificationRepo()
	ruleService := mocks.NewRuleService(t)
	channelService := mocks.NewNotificationChannelService(t)
	mailService := mocks.NewMailService(t)
	mattermostService := mocks.NewWebhookService(t)
	teamsService := mocks.NewWebhookService(t)

	mattermostChannel := models.NotificationChannel{
		Id:          "mattermost-channel-id",
		ChannelType: models.ChannelTypeMattermost,
		ChannelName: "Mattermost Channel",
		WebhookUrl:  ptr("https://mattermost.example.com/webhook"),
	}
	teamsChannel := models.NotificationChannel{
		Id:          "teams-channel-id",
		ChannelType: models.ChannelTypeTeams,
		ChannelName: "Teams Channel",
		WebhookUrl:  ptr("https://teams.example.com/webhook"),
	}
	mailChannel := models.NotificationChannel{
		Id:          "mail-channel-id",
		ChannelType: models.ChannelTypeMail,
		ChannelName: "Mail Channel",
	}

	actions := []models.Action{
		{Channel: models.ChannelReference{ID: mattermostChannel.Id, Type: mattermostChannel.ChannelType}},
		{Channel: models.ChannelReference{ID: teamsChannel.Id, Type: teamsChannel.ChannelType}},
		{Channel: models.ChannelReference{ID: mailChannel.Id, Name: mailChannel.ChannelName, Type: mailChannel.ChannelType}, Recipient: "a@example.com"},
	}

	ruleService.EXPECT().ProcessRules(mock.Anything, mock.Anything).Return(actions, nil).Once()
	channelService.EXPECT().
		GetNotificationChannelByIdAndType(mock.Anything, mattermostChannel.Id, models.ChannelTypeMattermost).
		Return(mattermostChannel, nil).Once()
	channelService.EXPECT().
		GetNotificationChannelByIdAndType(mock.Anything, teamsChannel.Id, models.ChannelTypeTeams).
		Return(teamsChannel, nil).Once()
	channelService.EXPECT().
		GetNotificationChannelByIdAndType(mock.Anything, mailChannel.Id, models.ChannelTypeMail).
		Return(mailChannel, nil).Once()

	mmReceived := make(chan struct{}, 1)
	mattermostService.EXPECT().SendMessage(
		*mattermostChannel.WebhookUrl,
		mock.MatchedBy(func(message string) bool {
			return strings.Contains(message, notification.Title) && strings.Contains(message, notification.Detail)
		}),
	).RunAndReturn(func(string, string) error {
		mmReceived <- struct{}{}
		return nil
	}).Once()

	// Teams fails once; with MaxAttempts=1 the delivery terminally fails.
	teamsService.EXPECT().SendMessage(
		*teamsChannel.WebhookUrl,
		mock.MatchedBy(func(message string) bool { return strings.Contains(message, notification.Title) }),
	).Return(assert.AnError).Once()

	mailReceived := make(chan struct{}, 1)
	mailService.EXPECT().SendMail(
		mock.Anything,
		mailChannel,
		"a@example.com",
		mock.MatchedBy(func(subject string) bool { return strings.Contains(subject, notification.Title) }),
		notification.Detail,
	).RunAndReturn(func(context.Context, models.NotificationChannel, string, string, string) error {
		mailReceived <- struct{}{}
		return nil
	}).Once()

	cfg := fastServiceConfig()
	cfg.MaxAttempts = 1
	cfg.ReportInterval = 5 * time.Millisecond

	svc := newTestService(t, repo, ruleService, channelService, mailService, mattermostService, teamsService, cfg)

	_, err := svc.CreateNotification(context.Background(), notification)
	require.NoError(t, err)

	for name, ch := range map[string]chan struct{}{"mattermost": mmReceived, "mail": mailReceived} {
		select {
		case <-ch:
		case <-time.After(3 * time.Second):
			t.Fatalf("timeout waiting for %s forwarding", name)
		}
	}

	require.Eventually(t, func() bool {
		return len(repo.InternalFailureNotices()) == 1
	}, 5*time.Second, 10*time.Millisecond)

	notices := repo.InternalFailureNotices()
	require.Len(t, notices, 1)
	assert.True(t, notices[0].Internal)
	assert.Equal(t, models.OriginInternalDeliveryNoticeClass, notices[0].OriginClass)
	assert.Equal(t, models.OriginInternalServiceName, notices[0].Origin)
	assert.True(t, strings.Contains(notices[0].Title, notification.Title))
}
