package email

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/feature/dynamodb/attributevalue"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	dynamodbTypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/harryzcy/mailbox/internal/env"
	"github.com/harryzcy/mailbox/internal/model"
	"github.com/harryzcy/mailbox/internal/platform"
	"github.com/harryzcy/mailbox/internal/sendtx"
	"github.com/harryzcy/mailbox/internal/util/format"
)

// SendResult is the API-facing outcome of sending a draft.
type SendResult struct {
	// MessageID is the provider (SES) message id of the sent email.
	MessageID string `json:"MessageID"`
	// Status is sendtx.StatusSent / StatusRecovered / StatusAlreadyCommitted.
	Status string `json:"status,omitempty"`
	// Idempotent is true when the call did not produce a new outbound mail.
	Idempotent bool `json:"idempotent,omitempty"`
	// Recovered is true when the call completed an earlier accepted-but-uncommitted send.
	Recovered bool `json:"recovered,omitempty"`
}

// Send sends a draft with exactly-once outbound semantics.
//
// The orchestration lives in the storage/transport-agnostic
// internal/sendtx state machine; this file adapts it to DynamoDB transactions
// and SES. Concurrent submissions of the same draft race for a conditional
// ledger claim, so only one request calls SES; a failure after SES acceptance
// leaves a durable "committing" record that a later submission reconciles
// without sending again.
func Send(ctx context.Context, client platform.GetAndSendEmailAPI, messageID string) (*SendResult, error) {
	coordinator := sendtx.NewCoordinator(newDynamoSendStore(client), sendtxMailer{client: client})
	result, err := coordinator.Send(ctx, messageID)
	if err != nil {
		return nil, err
	}
	return &SendResult{
		MessageID:  result.MessageID,
		Status:     result.Status,
		Idempotent: result.Idempotent,
		Recovered:  result.Recovered,
	}, nil
}

// sendtxMailer adapts the SES sender used by the legacy send path.
type sendtxMailer struct {
	client platform.GetAndSendEmailAPI
}

func (m sendtxMailer) Send(ctx context.Context, draft *sendtx.Draft) (string, error) {
	input := &Input{
		MessageID:  draft.ID,
		Subject:    draft.Subject,
		From:       draft.From,
		To:         draft.To,
		Cc:         draft.Cc,
		Bcc:        draft.Bcc,
		ReplyTo:    draft.ReplyTo,
		InReplyTo:  draft.InReplyTo,
		References: draft.References,
		Text:       draft.Text,
		HTML:       draft.HTML,
		ThreadID:   draft.ThreadID,
	}
	return sendEmailViaSES(ctx, m.client, input)
}

// dynamoSendStore implements sendtx.Store against the mailbox DynamoDB table.
// All ledger transitions and the final commit use TransactWriteItems so the
// claim/ledger mutations and the email/thread mutation participate in the
// same conditional transaction semantics.
type dynamoSendStore struct {
	client platform.GetAndSendEmailAPI
}

var _ sendtx.Store = (*dynamoSendStore)(nil)

func newDynamoSendStore(client platform.GetAndSendEmailAPI) *dynamoSendStore {
	return &dynamoSendStore{client: client}
}

func messageKey(messageID string) map[string]dynamodbTypes.AttributeValue {
	return map[string]dynamodbTypes.AttributeValue{
		"MessageID": &dynamodbTypes.AttributeValueMemberS{Value: messageID},
	}
}

func stringAV(v string) dynamodbTypes.AttributeValue {
	return &dynamodbTypes.AttributeValueMemberS{Value: v}
}

// ledgerAV is the DynamoDB representation of a send ledger record. Times are
// stored as RFC3339 strings (lexicographically sortable in UTC).
type ledgerAV struct {
	MessageID     string `dynamodbav:"MessageID"`
	DraftID       string `dynamodbav:"DraftID"`
	State         string `dynamodbav:"State"`
	ClaimToken    string `dynamodbav:"ClaimToken"`
	Owner         string `dynamodbav:"Owner"`
	SentMessageID string `dynamodbav:"SentMessageID"`
	CommitToken   string `dynamodbav:"CommitToken"`
	LeaseUntil    string `dynamodbav:"LeaseUntil"`
	CreatedAt     string `dynamodbav:"CreatedAt"`
	UpdatedAt     string `dynamodbav:"UpdatedAt"`
}

func ledgerItemAV(rec *sendtx.LedgerRecord) map[string]dynamodbTypes.AttributeValue {
	item := map[string]dynamodbTypes.AttributeValue{
		"MessageID":  stringAV(sendtx.LedgerKey(rec.DraftID)),
		"DraftID":    stringAV(rec.DraftID),
		"State":      stringAV(string(rec.State)),
		"ClaimToken": stringAV(rec.ClaimToken),
		"Owner":      stringAV(rec.Owner),
		"CreatedAt":  stringAV(rec.CreatedAt.UTC().Format(time.RFC3339)),
		"UpdatedAt":  stringAV(rec.UpdatedAt.UTC().Format(time.RFC3339)),
	}
	if rec.SentMessageID != "" {
		item["SentMessageID"] = stringAV(rec.SentMessageID)
	}
	if rec.CommitToken != "" {
		item["CommitToken"] = stringAV(rec.CommitToken)
		item["LeaseUntil"] = stringAV(rec.LeaseUntil.UTC().Format(time.RFC3339))
	}
	return item
}

func parseLedgerRecord(draftID string, item map[string]dynamodbTypes.AttributeValue) (*sendtx.LedgerRecord, error) {
	var av ledgerAV
	if err := attributevalue.UnmarshalMap(item, &av); err != nil {
		return nil, err
	}
	rec := &sendtx.LedgerRecord{
		DraftID:       draftID,
		State:         sendtx.LedgerState(av.State),
		ClaimToken:    av.ClaimToken,
		Owner:         av.Owner,
		SentMessageID: av.SentMessageID,
		CommitToken:   av.CommitToken,
	}
	if av.CreatedAt != "" {
		if t, err := time.Parse(time.RFC3339, av.CreatedAt); err == nil {
			rec.CreatedAt = t
		}
	}
	if av.UpdatedAt != "" {
		if t, err := time.Parse(time.RFC3339, av.UpdatedAt); err == nil {
			rec.UpdatedAt = t
		}
	}
	if av.LeaseUntil != "" {
		if t, err := time.Parse(time.RFC3339, av.LeaseUntil); err == nil {
			rec.LeaseUntil = t
		}
	}
	return rec, nil
}

// classifyTransactError maps DynamoDB transaction failures to the sendtx
// sentinel errors the coordinator retries or classifies.
func classifyTransactError(err error) error {
	if err == nil {
		return nil
	}
	var throughput *dynamodbTypes.ProvisionedThroughputExceededException
	if errors.As(err, &throughput) {
		return platform.ErrTooManyRequests
	}
	var canceled *dynamodbTypes.TransactionCanceledException
	if errors.As(err, &canceled) {
		for _, reason := range canceled.CancellationReasons {
			switch aws.ToString(reason.Code) {
			case "ConditionalCheckFailed", "TransactionConflict":
				return sendtx.ErrConflict
			}
		}
	}
	return err
}

func (s *dynamoSendStore) GetDraft(ctx context.Context, draftID string) (*sendtx.Draft, error) {
	got, err := Get(ctx, s.client, draftID)
	if err != nil {
		if errors.Is(err, platform.ErrNotFound) {
			return nil, sendtx.ErrNotFound
		}
		return nil, err
	}
	return &sendtx.Draft{
		ID:         got.MessageID,
		Type:       got.Type,
		ThreadID:   got.ThreadID,
		InReplyTo:  got.InReplyTo,
		References: got.References,
		Subject:    got.Subject,
		From:       got.From,
		To:         got.To,
		Cc:         got.Cc,
		Bcc:        got.Bcc,
		ReplyTo:    got.ReplyTo,
		Text:       got.Text,
		HTML:       got.HTML,
	}, nil
}

func (s *dynamoSendStore) GetLedger(ctx context.Context, draftID string) (*sendtx.LedgerRecord, error) {
	resp, err := s.client.GetItem(ctx, &dynamodb.GetItemInput{
		TableName:      aws.String(env.TableName),
		Key:            messageKey(sendtx.LedgerKey(draftID)),
		ConsistentRead: aws.Bool(true),
	})
	if err != nil {
		if errors.As(err, new(*dynamodbTypes.ProvisionedThroughputExceededException)) {
			return nil, platform.ErrTooManyRequests
		}
		return nil, err
	}
	if len(resp.Item) == 0 {
		return nil, nil
	}
	return parseLedgerRecord(draftID, resp.Item)
}

func (s *dynamoSendStore) InsertClaim(ctx context.Context, rec *sendtx.LedgerRecord) error {
	_, err := s.client.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{
		TransactItems: []dynamodbTypes.TransactWriteItem{{
			Put: &dynamodbTypes.Put{
				TableName:           aws.String(env.TableName),
				Item:                ledgerItemAV(rec),
				ConditionExpression: aws.String("attribute_not_exists(MessageID)"),
			},
		}},
	})
	if cerr := classifyTransactError(err); cerr != nil {
		// The only conditional failure here is an existing ledger record.
		if errors.Is(cerr, sendtx.ErrConflict) {
			return sendtx.ErrClaimExists
		}
		return cerr
	}
	return nil
}

func (s *dynamoSendStore) BeginCommit(ctx context.Context, draftID, claimToken, providerID string, now time.Time, leaseTTL time.Duration) error {
	_, err := s.client.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{
		TransactItems: []dynamodbTypes.TransactWriteItem{{
			Update: &dynamodbTypes.Update{
				TableName: aws.String(env.TableName),
				Key:       messageKey(sendtx.LedgerKey(draftID)),
				UpdateExpression: aws.String(
					"SET State = :committing, SentMessageID = :sid, CommitToken = :token, LeaseUntil = :until, UpdatedAt = :now"),
				ConditionExpression: aws.String("State = :claimed AND ClaimToken = :token"),
				ExpressionAttributeValues: map[string]dynamodbTypes.AttributeValue{
					":committing": stringAV(string(sendtx.StateCommitting)),
					":sid":        stringAV(providerID),
					":token":      stringAV(claimToken),
					":until":      stringAV(now.Add(leaseTTL).UTC().Format(time.RFC3339)),
					":now":        stringAV(now.UTC().Format(time.RFC3339)),
					":claimed":    stringAV(string(sendtx.StateClaimed)),
				},
			},
		}},
	})
	return classifyTransactError(err)
}

func (s *dynamoSendStore) AcquireRecoveryLease(ctx context.Context, draftID, token string, now time.Time, leaseTTL time.Duration) (*sendtx.LedgerRecord, error) {
	_, err := s.client.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{
		TransactItems: []dynamodbTypes.TransactWriteItem{{
			Update: &dynamodbTypes.Update{
				TableName: aws.String(env.TableName),
				Key:       messageKey(sendtx.LedgerKey(draftID)),
				UpdateExpression: aws.String(
					"SET CommitToken = :token, LeaseUntil = :until, UpdatedAt = :now"),
				ConditionExpression: aws.String(
					"State = :committing AND (attribute_not_exists(CommitToken) OR CommitToken = :empty OR LeaseUntil <= :now)"),
				ExpressionAttributeValues: map[string]dynamodbTypes.AttributeValue{
					":token": stringAV(token),
					":until": stringAV(now.Add(leaseTTL).UTC().Format(time.RFC3339)),
					":now":   stringAV(now.UTC().Format(time.RFC3339)),
					":empty": stringAV(""),
				},
			},
		}},
	})
	if cerr := classifyTransactError(err); cerr != nil {
		if errors.Is(cerr, sendtx.ErrConflict) {
			return nil, sendtx.ErrLeaseHeld
		}
		return nil, cerr
	}
	return s.GetLedger(ctx, draftID)
}

func (s *dynamoSendStore) ReleaseCommitLease(ctx context.Context, draftID, token string) error {
	_, err := s.client.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{
		TransactItems: []dynamodbTypes.TransactWriteItem{{
			Update: &dynamodbTypes.Update{
				TableName:           aws.String(env.TableName),
				Key:                 messageKey(sendtx.LedgerKey(draftID)),
				UpdateExpression:    aws.String("REMOVE CommitToken, LeaseUntil"),
				ConditionExpression: aws.String("CommitToken = :token"),
				ExpressionAttributeValues: map[string]dynamodbTypes.AttributeValue{
					":token": stringAV(token),
				},
			},
		}},
	})
	return classifyTransactError(err)
}

func (s *dynamoSendStore) DeleteClaim(ctx context.Context, draftID, claimToken string) error {
	_, err := s.client.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{
		TransactItems: []dynamodbTypes.TransactWriteItem{{
			Delete: &dynamodbTypes.Delete{
				TableName:           aws.String(env.TableName),
				Key:                 messageKey(sendtx.LedgerKey(draftID)),
				ConditionExpression: aws.String("State = :claimed AND ClaimToken = :token"),
				ExpressionAttributeValues: map[string]dynamodbTypes.AttributeValue{
					":claimed": stringAV(string(sendtx.StateClaimed)),
					":token":   stringAV(claimToken),
				},
			},
		}},
	})
	return classifyTransactError(err)
}

type threadSnapshotAV struct {
	EmailIDs []string `dynamodbav:"EmailIDs"`
	DraftID  string   `dynamodbav:"DraftID"`
}

func (s *dynamoSendStore) GetThreadSnapshot(ctx context.Context, threadID string) (*sendtx.ThreadSnapshot, error) {
	resp, err := s.client.GetItem(ctx, &dynamodb.GetItemInput{
		TableName:            aws.String(env.TableName),
		Key:                  messageKey(threadID),
		ConsistentRead:       aws.Bool(true),
		ProjectionExpression: aws.String("EmailIDs, DraftID"),
	})
	if err != nil {
		if errors.As(err, new(*dynamodbTypes.ProvisionedThroughputExceededException)) {
			return nil, platform.ErrTooManyRequests
		}
		return nil, err
	}
	if len(resp.Item) == 0 {
		return nil, fmt.Errorf("%w: thread %s", sendtx.ErrNotFound, threadID)
	}
	var av threadSnapshotAV
	if err := attributevalue.UnmarshalMap(resp.Item, &av); err != nil {
		return nil, err
	}
	return &sendtx.ThreadSnapshot{ID: threadID, EmailIDs: av.EmailIDs, DraftID: av.DraftID}, nil
}

// Commit builds and executes the atomic draft→sent transaction. It mirrors the
// proven transaction shape of storeSentEmail (delete draft, put sent mail,
// optimistic thread append, move IsThreadLatest) and additionally advances the
// send ledger to committed in the same transaction.
func (s *dynamoSendStore) Commit(ctx context.Context, plan sendtx.CommitPlan) error {
	items, err := buildSentTransaction(plan)
	if err != nil {
		return err
	}
	_, err = s.client.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{TransactItems: items})
	return classifyTransactError(err)
}

func buildSentTransaction(plan sendtx.CommitPlan) ([]dynamodbTypes.TransactWriteItem, error) {
	draft := plan.Draft
	now := plan.Now

	typeYearMonth, err := format.TypeYearMonth(model.EmailTypeSent, now)
	if err != nil {
		return nil, err
	}
	dateTime := format.DateTime(now)
	input := &Input{
		MessageID:  plan.SentMessageID,
		Subject:    draft.Subject,
		From:       draft.From,
		To:         draft.To,
		Cc:         draft.Cc,
		Bcc:        draft.Bcc,
		ReplyTo:    draft.ReplyTo,
		InReplyTo:  draft.InReplyTo,
		References: draft.References,
		Text:       draft.Text,
		HTML:       draft.HTML,
		ThreadID:   draft.ThreadID,
	}
	sentItem := input.GenerateAttributes(typeYearMonth, dateTime)

	items := []dynamodbTypes.TransactWriteItem{
		{
			Delete: &dynamodbTypes.Delete{
				TableName: aws.String(env.TableName),
				Key:       messageKey(draft.ID),
			},
		},
		{
			Put: &dynamodbTypes.Put{
				TableName: aws.String(env.TableName),
				Item:      sentItem,
			},
		},
		{
			// Ledger terminal state, atomically with the email transition.
			Update: &dynamodbTypes.Update{
				TableName: aws.String(env.TableName),
				Key:       messageKey(sendtx.LedgerKey(draft.ID)),
				UpdateExpression: aws.String(
					"SET State = :committed, SentMessageID = :sid, UpdatedAt = :now REMOVE CommitToken, LeaseUntil"),
				ExpressionAttributeValues: map[string]dynamodbTypes.AttributeValue{
					":committed": stringAV(string(sendtx.StateCommitted)),
					":sid":       stringAV(plan.SentMessageID),
					":now":       stringAV(format.RFC3399(now)),
				},
			},
		},
	}

	if plan.HasThread() {
		sentItem["IsThreadLatest"] = &dynamodbTypes.AttributeValueMemberBOOL{Value: true}

		emailIDs := plan.Thread.EmailIDs
		threadUpdate := &dynamodbTypes.Update{
			TableName: aws.String(env.TableName),
			Key:       messageKey(draft.ThreadID),
			UpdateExpression: aws.String(
				"SET EmailIDs = list_append(EmailIDs, :newMessageID), TimeUpdated = :timeUpdated"),
			ConditionExpression: aws.String("size(EmailIDs) = :emailCount"),
			ExpressionAttributeValues: map[string]dynamodbTypes.AttributeValue{
				":newMessageID": &dynamodbTypes.AttributeValueMemberL{
					Value: []dynamodbTypes.AttributeValue{stringAV(plan.SentMessageID)},
				},
				":emailCount":  &dynamodbTypes.AttributeValueMemberN{Value: strconv.Itoa(len(emailIDs))},
				":timeUpdated": stringAV(format.RFC3399(now)),
			},
		}
		if plan.Thread.DraftID == draft.ID {
			threadUpdate.UpdateExpression = aws.String(
				"REMOVE DraftID SET EmailIDs = list_append(EmailIDs, :newMessageID), TimeUpdated = :timeUpdated")
			threadUpdate.ConditionExpression = aws.String(
				"size(EmailIDs) = :emailCount AND DraftID = :draftID")
			threadUpdate.ExpressionAttributeValues[":draftID"] = stringAV(draft.ID)
		}
		items = append(items, dynamodbTypes.TransactWriteItem{Update: threadUpdate})

		if len(emailIDs) > 0 {
			previousLatest := emailIDs[len(emailIDs)-1]
			items = append(items, dynamodbTypes.TransactWriteItem{
				Update: &dynamodbTypes.Update{
					TableName:        aws.String(env.TableName),
					Key:              messageKey(previousLatest),
					UpdateExpression: aws.String("REMOVE IsThreadLatest"),
				},
			})
		}
	}

	return items, nil
}
