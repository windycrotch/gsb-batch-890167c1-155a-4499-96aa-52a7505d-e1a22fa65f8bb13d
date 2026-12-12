package email

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	dynamodbTypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/aws/aws-sdk-go-v2/service/sesv2"
	"github.com/harryzcy/mailbox/internal/env"
	"github.com/harryzcy/mailbox/internal/sendtx"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func flowS(v string) *dynamodbTypes.AttributeValueMemberS {
	return &dynamodbTypes.AttributeValueMemberS{Value: v}
}

func flowDraftItem(draftID string) map[string]dynamodbTypes.AttributeValue {
	return map[string]dynamodbTypes.AttributeValue{
		"MessageID":     flowS(draftID),
		"TypeYearMonth": flowS("draft#2026-12"),
		"DateTime":      flowS("12-12:10:00:00"),
		"Subject":       flowS("re: subject"),
		"From":          &dynamodbTypes.AttributeValueMemberSS{Value: []string{"sender@example.com"}},
		"To":            &dynamodbTypes.AttributeValueMemberSS{Value: []string{"recipient@example.com"}},
		"ReplyTo":       &dynamodbTypes.AttributeValueMemberSS{Value: []string{"sender@example.com"}},
		"Text":          flowS("reply"),
		"HTML":          flowS("<p>reply</p>"),
		"ThreadID":      flowS("thread-flow"),
		"InReplyTo":     flowS("<prev@example.com>"),
		"References":    flowS("<prev@example.com>"),
	}
}

func flowThreadItem(emailIDs ...string) map[string]dynamodbTypes.AttributeValue {
	values := make([]dynamodbTypes.AttributeValue, 0, len(emailIDs))
	for _, id := range emailIDs {
		values = append(values, flowS(id))
	}
	return map[string]dynamodbTypes.AttributeValue{
		"EmailIDs": &dynamodbTypes.AttributeValueMemberL{Value: values},
		"DraftID":  flowS("draft-flow"),
	}
}

func flowLedgerItem(state, token, sentID, leaseUntil string) map[string]dynamodbTypes.AttributeValue {
	item := map[string]dynamodbTypes.AttributeValue{
		"MessageID":  flowS(sendtx.LedgerKey("draft-flow")),
		"DraftID":    flowS("draft-flow"),
		"State":      flowS(state),
		"ClaimToken": flowS("claim-token"),
		"Owner":      flowS("owner"),
		"UpdatedAt":  flowS("2026-12-12T00:00:00Z"),
		"CreatedAt":  flowS("2026-12-12T00:00:00Z"),
	}
	if sentID != "" {
		item["SentMessageID"] = flowS(sentID)
	}
	if token != "" {
		item["CommitToken"] = flowS(token)
	}
	if leaseUntil != "" {
		item["LeaseUntil"] = flowS(leaseUntil)
	}
	return item
}

func flowKeyID(params *dynamodb.GetItemInput) string {
	return params.Key["MessageID"].(*dynamodbTypes.AttributeValueMemberS).Value
}

// txKind classifies a transaction request for scripted mocks.
func txKind(items []dynamodbTypes.TransactWriteItem) string {
	if len(items) == 1 && items[0].Put != nil {
		if aws.ToString(items[0].Put.ConditionExpression) != "" {
			return "claim"
		}
		return "put"
	}
	if len(items) == 1 && items[0].Update != nil {
		expr := aws.ToString(items[0].Update.UpdateExpression)
		cond := aws.ToString(items[0].Update.ConditionExpression)
		switch {
		case strings.Contains(expr, "State = :committing"):
			return "begin-commit"
		case strings.Contains(cond, "State = :committing"):
			return "acquire-recovery-lease"
		case strings.Contains(expr, "REMOVE CommitToken"):
			return "release-lease"
		}
	}
	for _, item := range items {
		if item.Delete != nil {
			return "commit"
		}
	}
	return "other"
}

// newFlowMock builds a mockSendEmailAPI with routing GetItem and scripted tx.
func newFlowMock(
	getItem func(context.Context, *dynamodb.GetItemInput) (*dynamodb.GetItemOutput, error),
	transact func(context.Context, *dynamodb.TransactWriteItemsInput) (*dynamodb.TransactWriteItemsOutput, error),
	sendEmail func(context.Context, *sesv2.SendEmailInput, ...func(*sesv2.Options)) (*sesv2.SendEmailOutput, error),
) mockSendEmailAPI {
	return mockSendEmailAPI{
		mockGetItem: func(ctx context.Context, params *dynamodb.GetItemInput, _ ...func(*dynamodb.Options)) (*dynamodb.GetItemOutput, error) {
			return getItem(ctx, params)
		},
		mockTransactWriteItem: func(ctx context.Context, params *dynamodb.TransactWriteItemsInput, _ ...func(*dynamodb.Options)) (*dynamodb.TransactWriteItemsOutput, error) {
			return transact(ctx, params)
		},
		mockSendEmail: sendEmail,
	}
}

func TestSend_FullFlowWithLedgerAndTransaction(t *testing.T) {
	env.TableName = "table-send-flow"

	var txKinds []string
	var commitInput *dynamodb.TransactWriteItemsInput
	var sesCalls int

	client := newFlowMock(
		func(_ context.Context, params *dynamodb.GetItemInput) (*dynamodb.GetItemOutput, error) {
			switch flowKeyID(params) {
			case sendtx.LedgerKey("draft-flow"):
				return &dynamodb.GetItemOutput{Item: map[string]dynamodbTypes.AttributeValue{}}, nil
			case "draft-flow":
				return &dynamodb.GetItemOutput{Item: flowDraftItem("draft-flow")}, nil
			case "thread-flow":
				return &dynamodb.GetItemOutput{Item: flowThreadItem("prev1")}, nil
			default:
				return &dynamodb.GetItemOutput{}, nil
			}
		},
		func(_ context.Context, params *dynamodb.TransactWriteItemsInput) (*dynamodb.TransactWriteItemsOutput, error) {
			kind := txKind(params.TransactItems)
			txKinds = append(txKinds, kind)
			if kind == "commit" {
				commitInput = params
			}
			return &dynamodb.TransactWriteItemsOutput{}, nil
		},
		func(_ context.Context, _ *sesv2.SendEmailInput, _ ...func(*sesv2.Options)) (*sesv2.SendEmailOutput, error) {
			sesCalls++
			return &sesv2.SendEmailOutput{MessageId: aws.String("new-ses-id")}, nil
		},
	)

	res, err := Send(context.Background(), client, "draft-flow")
	require.NoError(t, err)
	require.NotNil(t, res)
	assert.Equal(t, "new-ses-id", res.MessageID)
	assert.Equal(t, sendtx.StatusSent, res.Status)
	assert.Equal(t, 1, sesCalls)

	// claim -> begin-commit -> commit (no lease release on success).
	assert.Equal(t, []string{"claim", "begin-commit", "commit"}, txKinds)

	require.NotNil(t, commitInput)
	require.Len(t, commitInput.TransactItems, 5) // delete draft, put sent, ledger, thread, prev latest
	// The ledger is finalized inside the same transaction.
	ledgerUpdate := commitInput.TransactItems[2].Update
	require.NotNil(t, ledgerUpdate)
	assert.Contains(t, aws.ToString(ledgerUpdate.UpdateExpression), "State = :committed")
	// Thread optimistic condition uses the snapshot count (1 prior id).
	threadUpdate := commitInput.TransactItems[3].Update
	require.NotNil(t, threadUpdate)
	assert.Equal(t, "size(EmailIDs) = :emailCount AND DraftID = :draftID",
		aws.ToString(threadUpdate.ConditionExpression))
	assert.Equal(t, "1", threadUpdate.ExpressionAttributeValues[":emailCount"].(*dynamodbTypes.AttributeValueMemberN).Value)
	// The previous latest email loses the marker.
	prevLatestUpdate := commitInput.TransactItems[4].Update
	require.NotNil(t, prevLatestUpdate)
	assert.Equal(t, "prev1", prevLatestUpdate.Key["MessageID"].(*dynamodbTypes.AttributeValueMemberS).Value)
	assert.Equal(t, "REMOVE IsThreadLatest", aws.ToString(prevLatestUpdate.UpdateExpression))
}

func TestSend_ActiveCommitLeaseReturnsConflictWithoutSES(t *testing.T) {
	env.TableName = "table-send-lease"
	sesCalls := 0
	client := newFlowMock(
		func(_ context.Context, params *dynamodb.GetItemInput) (*dynamodb.GetItemOutput, error) {
			if flowKeyID(params) == sendtx.LedgerKey("draft-flow") {
				// Lease valid until far in the future.
				return &dynamodb.GetItemOutput{Item: flowLedgerItem(
					string(sendtx.StateCommitting), "live-token", "ses-in-flight", "2999-01-01T00:00:00Z")}, nil
			}
			return &dynamodb.GetItemOutput{}, nil
		},
		func(_ context.Context, _ *dynamodb.TransactWriteItemsInput) (*dynamodb.TransactWriteItemsOutput, error) {
			t.Fatal("no transaction expected while a lease is active")
			return nil, nil
		},
		func(_ context.Context, _ *sesv2.SendEmailInput, _ ...func(*sesv2.Options)) (*sesv2.SendEmailOutput, error) {
			sesCalls++
			return &sesv2.SendEmailOutput{}, nil
		},
	)

	_, err := Send(context.Background(), client, "draft-flow")
	require.Error(t, err)
	be, ok := sendtx.AsBusinessError(err)
	require.True(t, ok)
	assert.Equal(t, sendtx.CodeSendInProgress, be.Code)
	assert.Equal(t, 409, be.HTTPStatus())
	assert.True(t, be.Retryable)
	assert.Equal(t, "ses-in-flight", be.SentMessageID)
	assert.Equal(t, 0, sesCalls)
}

func TestSend_CommittedLedgerIsIdempotentReplay(t *testing.T) {
	env.TableName = "table-send-replay"
	sesCalls := 0
	client := newFlowMock(
		func(_ context.Context, params *dynamodb.GetItemInput) (*dynamodb.GetItemOutput, error) {
			if flowKeyID(params) == sendtx.LedgerKey("draft-flow") {
				return &dynamodb.GetItemOutput{Item: flowLedgerItem(
					string(sendtx.StateCommitted), "", "ses-done", "")}, nil
			}
			return &dynamodb.GetItemOutput{}, nil
		},
		func(_ context.Context, _ *dynamodb.TransactWriteItemsInput) (*dynamodb.TransactWriteItemsOutput, error) {
			t.Fatal("no transaction expected for committed ledger")
			return nil, nil
		},
		func(_ context.Context, _ *sesv2.SendEmailInput, _ ...func(*sesv2.Options)) (*sesv2.SendEmailOutput, error) {
			sesCalls++
			return &sesv2.SendEmailOutput{}, nil
		},
	)

	res, err := Send(context.Background(), client, "draft-flow")
	require.NoError(t, err)
	assert.Equal(t, "ses-done", res.MessageID)
	assert.Equal(t, sendtx.StatusAlreadyCommitted, res.Status)
	assert.True(t, res.Idempotent)
	assert.Equal(t, 0, sesCalls)
}

func TestSend_MissingDraftAndLedgerReturns404(t *testing.T) {
	env.TableName = "table-send-missing"
	client := newFlowMock(
		func(_ context.Context, _ *dynamodb.GetItemInput) (*dynamodb.GetItemOutput, error) {
			return &dynamodb.GetItemOutput{Item: map[string]dynamodbTypes.AttributeValue{}}, nil
		},
		func(_ context.Context, _ *dynamodb.TransactWriteItemsInput) (*dynamodb.TransactWriteItemsOutput, error) {
			t.Fatal("no transaction expected for missing draft")
			return nil, nil
		},
		func(_ context.Context, _ *sesv2.SendEmailInput, _ ...func(*sesv2.Options)) (*sesv2.SendEmailOutput, error) {
			t.Fatal("SES must not be called")
			return nil, nil
		},
	)

	_, err := Send(context.Background(), client, "draft-gone")
	require.Error(t, err)
	be, ok := sendtx.AsBusinessError(err)
	require.True(t, ok)
	assert.Equal(t, sendtx.CodeDraftNotFound, be.Code)
	assert.Equal(t, 404, be.HTTPStatus())
}

func TestSend_CommitConflictRetriesThenSucceeds(t *testing.T) {
	env.TableName = "table-send-retry"

	threadReads := 0
	commitCalls := 0
	client := newFlowMock(
		func(_ context.Context, params *dynamodb.GetItemInput) (*dynamodb.GetItemOutput, error) {
			switch flowKeyID(params) {
			case sendtx.LedgerKey("draft-flow"):
				return &dynamodb.GetItemOutput{Item: map[string]dynamodbTypes.AttributeValue{}}, nil
			case "draft-flow":
				return &dynamodb.GetItemOutput{Item: flowDraftItem("draft-flow")}, nil
			case "thread-flow":
				threadReads++
				if threadReads == 1 {
					return &dynamodb.GetItemOutput{Item: flowThreadItem("prev1")}, nil
				}
				return &dynamodb.GetItemOutput{Item: flowThreadItem("prev1", "incoming1")}, nil
			default:
				return &dynamodb.GetItemOutput{}, nil
			}
		},
		func(_ context.Context, params *dynamodb.TransactWriteItemsInput) (*dynamodb.TransactWriteItemsOutput, error) {
			if txKind(params.TransactItems) == "commit" {
				commitCalls++
				if commitCalls == 1 {
					return nil, &dynamodbTypes.TransactionCanceledException{
						CancellationReasons: []dynamodbTypes.CancellationReason{
							{Code: aws.String("None")},
							{Code: aws.String("ConditionalCheckFailed")},
						},
					}
				}
			}
			return &dynamodb.TransactWriteItemsOutput{}, nil
		},
		func(_ context.Context, _ *sesv2.SendEmailInput, _ ...func(*sesv2.Options)) (*sesv2.SendEmailOutput, error) {
			return &sesv2.SendEmailOutput{MessageId: aws.String("new-ses-id")}, nil
		},
	)

	res, err := Send(context.Background(), client, "draft-flow")
	require.NoError(t, err)
	assert.Equal(t, sendtx.StatusSent, res.Status)
	assert.Equal(t, 2, commitCalls, "first commit conflicts, second succeeds")
	assert.Equal(t, 2, threadReads, "thread snapshot re-read on retry")
}

func TestSend_CommitOutageClassifiedNonRetryableAndRecoveryReusesID(t *testing.T) {
	env.TableName = "table-send-recovery-wiring"

	phase := 0 // 0 = first attempt (commit fails); 1 = recovery resubmit
	sesCalls := 0
	commitCalls := 0

	releasedLedger := flowLedgerItem(string(sendtx.StateCommitting), "", "new-ses-id", "")

	client := newFlowMock(
		func(_ context.Context, params *dynamodb.GetItemInput) (*dynamodb.GetItemOutput, error) {
			switch flowKeyID(params) {
			case sendtx.LedgerKey("draft-flow"):
				if phase == 0 {
					return &dynamodb.GetItemOutput{Item: map[string]dynamodbTypes.AttributeValue{}}, nil
				}
				return &dynamodb.GetItemOutput{Item: releasedLedger}, nil
			case "draft-flow":
				return &dynamodb.GetItemOutput{Item: flowDraftItem("draft-flow")}, nil
			case "thread-flow":
				return &dynamodb.GetItemOutput{Item: flowThreadItem("prev1")}, nil
			default:
				return &dynamodb.GetItemOutput{}, nil
			}
		},
		func(_ context.Context, params *dynamodb.TransactWriteItemsInput) (*dynamodb.TransactWriteItemsOutput, error) {
			kind := txKind(params.TransactItems)
			if kind == "commit" {
				commitCalls++
				if phase == 0 && commitCalls == 1 {
					return nil, errors.New("simulated transaction outage")
				}
			}
			return &dynamodb.TransactWriteItemsOutput{}, nil
		},
		func(_ context.Context, _ *sesv2.SendEmailInput, _ ...func(*sesv2.Options)) (*sesv2.SendEmailOutput, error) {
			sesCalls++
			if phase == 1 {
				t.Fatal("recovery must not call SES again")
			}
			return &sesv2.SendEmailOutput{MessageId: aws.String("new-ses-id")}, nil
		},
	)

	// First submission: SES accepted, commit fails with a non-conflict outage.
	_, err := Send(context.Background(), client, "draft-flow")
	require.Error(t, err)
	be, ok := sendtx.AsBusinessError(err)
	require.True(t, ok)
	assert.Equal(t, sendtx.CodeSentButNotPersisted, be.Code)
	assert.False(t, be.Retryable)
	assert.Equal(t, "new-ses-id", be.SentMessageID)
	assert.Equal(t, 1, sesCalls)

	// Operator/user resubmits the same draft after the outage clears.
	phase = 1
	res, err := Send(context.Background(), client, "draft-flow")
	require.NoError(t, err)
	assert.Equal(t, sendtx.StatusRecovered, res.Status)
	assert.True(t, res.Recovered)
	assert.Equal(t, "new-ses-id", res.MessageID)
	assert.Equal(t, 1, sesCalls, "no second outbound email")
}

func TestSend_BadDraftIDRejectedBeforeStorage(t *testing.T) {
	client := newFlowMock(
		func(context.Context, *dynamodb.GetItemInput) (*dynamodb.GetItemOutput, error) {
			t.Fatal("GetItem must not be called for a non-draft id")
			return nil, nil
		},
		func(context.Context, *dynamodb.TransactWriteItemsInput) (*dynamodb.TransactWriteItemsOutput, error) {
			t.Fatal("TransactWrite must not be called")
			return nil, nil
		},
		func(context.Context, *sesv2.SendEmailInput, ...func(*sesv2.Options)) (*sesv2.SendEmailOutput, error) {
			t.Fatal("SES must not be called")
			return nil, nil
		},
	)
	_, err := Send(context.Background(), client, "plain-id")
	require.Error(t, err)
	be, ok := sendtx.AsBusinessError(err)
	require.True(t, ok)
	assert.Equal(t, sendtx.CodeInvalidDraftID, be.Code)
	assert.Equal(t, 400, be.HTTPStatus())
}

// Ensure the production coordinator's default retry/backoff budget matches the
// acceptance contract (3 retries, ≤50ms waits).
func TestProductionCoordinatorPolicyBudget(t *testing.T) {
	c := sendtx.NewCoordinator(nil, nil)
	assert.Equal(t, 3, c.Backoff.MaxRetries)
	assert.LessOrEqual(t, c.Backoff.MaxWait, 50*time.Millisecond)
	assert.Equal(t, sendtx.DefaultCommitLeaseTTL, c.CommitLeaseTTL)
}
