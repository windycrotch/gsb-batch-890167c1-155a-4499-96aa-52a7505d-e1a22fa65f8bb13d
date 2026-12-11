package notificationchannelservice

import (
	"context"
	"errors"
	"strings"
	"time"

	"github.com/greenbone/opensight-notification-service/pkg/models"
	"github.com/wneessen/go-mail"
)

var (
	ErrCreateMailClient      = errors.New("failed to create mail client")
	ErrMailServerUnreachable = errors.New("mail server is unreachable")
	ErrCreatingMailMessage   = errors.New("failed to create mail message")
	ErrSendingEmail          = errors.New("failed to send mail")
)

type MailService interface {
	// SendMail sends an HTML email
	SendMail(
		ctx context.Context,
		mailServer models.NotificationChannel,
		receiver string,
		subject string,
		body string,
	) error

	// ConnectionCheck checks connection for host, port and TLS settings
	ConnectionCheck(ctx context.Context, mailServer models.NotificationChannel) error
}

type mailService struct {
}

func NewMailService() MailService {
	return &mailService{}
}

// SendMail sends an email to the given receiver.
// The message has to be in HTML format.
func (m *mailService) SendMail(
	ctx context.Context,
	mailServer models.NotificationChannel,
	receiver string,
	subject string,
	body string,
) error {
	return m.sendMail(ctx, mailServer, receiver, subject, body, "")
}

// SendMailWithIdempotency sends an HTML email with a stable Message-ID and
// X-Notification-Idempotency-Key header derived from the logical delivery
// identity. The same key is used across retries and restarts, so a mail
// gateway or client that deduplicates Message-IDs can suppress a duplicate
// when an acknowledgement was lost.
func (m *mailService) SendMailWithIdempotency(
	ctx context.Context,
	mailServer models.NotificationChannel,
	receiver string,
	subject string,
	body string,
	idempotencyKey string,
) error {
	return m.sendMail(ctx, mailServer, receiver, subject, body, idempotencyKey)
}

func (m *mailService) sendMail(
	ctx context.Context,
	mailServer models.NotificationChannel,
	receiver string,
	subject string,
	body string,
	idempotencyKey string,
) error {
	client, err := m.createClient(mailServer)
	if err != nil {
		return errors.Join(err, ErrCreateMailClient)
	}

	defer func() {
		_ = client.Close()
	}()

	message := mail.NewMsg()
	if err := message.From(*mailServer.SenderEmailAddress); err != nil {
		return errors.Join(err, ErrCreatingMailMessage)
	}
	if err := message.To(receiver); err != nil {
		return errors.Join(err, ErrCreatingMailMessage)
	}
	body = strings.ReplaceAll(body, "\n", "<br>") // Convert newlines to HTML line breaks
	message.Subject(subject)
	message.SetBodyString(mail.TypeTextHTML, body)

	if idempotencyKey != "" {
		// Stable across attempts/restarts for the same delivery identity.
		message.SetMessageIDWithValue(idempotencyKey + "@notification-service.opensight")
		message.SetHeader("X-Notification-Idempotency-Key", idempotencyKey)
	}

	err = client.DialAndSendWithContext(ctx, message)
	if err != nil {
		return errors.Join(err, ErrSendingEmail)
	}

	return nil
}

func (m *mailService) ConnectionCheck(ctx context.Context, mailServer models.NotificationChannel) error {
	client, err := m.createClient(mailServer)
	if err != nil {
		return errors.Join(err, ErrCreateMailClient)
	}

	defer func() {
		_ = client.Close()
	}()

	if err = client.DialWithContext(ctx); err != nil {
		return errors.Join(err, ErrMailServerUnreachable)
	}

	return nil
}

func (m *mailService) createClient(mailServer models.NotificationChannel) (*mail.Client, error) {
	options := []mail.Option{
		mail.WithPort(*mailServer.Port),
		mail.WithTimeout(5 * time.Second),
	}

	if mailServer.IsTlsEnforced != nil && *mailServer.IsTlsEnforced {
		options = append(options, mail.WithSSL())
	}

	if mailServer.IsAuthenticationRequired != nil && *mailServer.IsAuthenticationRequired {
		options = append(options, mail.WithUsername(*mailServer.Username), mail.WithPassword(*mailServer.Password))
	}

	client, err := mail.NewClient(
		*mailServer.Domain,
		options...,
	)
	return client, err
}
