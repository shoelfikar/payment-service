package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"

	"github.com/jackc/pgx/v5"
	"google.golang.org/protobuf/proto"

	commonv1 "github.com/shoelfikar/payment-shared/gen/common/v1"
	providerv1 "github.com/shoelfikar/payment-shared/gen/provider/v1"
	"github.com/shoelfikar/payment-shared/kit/events"
	"github.com/shoelfikar/payment-shared/kit/telemetry"

	"github.com/shoelfikar/payment-service/internal/payment"
)

// providerEvent reads a webhook event. The webhook only says which attempt to
// look at. The status and the amount come from the API of the provider.
func (s *service) providerEvent(ctx context.Context, e events.Event) (func(pgx.Tx) error, error) {
	var in providerv1.WebhookReceived
	if err := proto.Unmarshal(e.Value, &in); err != nil {
		return nil, err
	}
	// shortcut: refunds do not exist yet, so nobody asked for this one. Change it
	// together with the refund API.
	if in.GetSubject() != providerv1.WebhookSubject_WEBHOOK_SUBJECT_PAYMENT {
		return nil, fmt.Errorf("no handler for %s", in.GetSubject())
	}
	ctx = telemetry.With(ctx, "reference_id", in.GetReferenceId())
	provider := strings.TrimPrefix(in.GetProvider().String(), "PROVIDER_")
	var paymentID, attemptID, method string
	err := s.db.QueryRow(ctx, `SELECT payment_id, id, method FROM attempts WHERE reference_id = $1 AND provider = $2`, in.GetReferenceId(), provider).
		Scan(&paymentID, &attemptID, &method)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, fmt.Errorf("%s has no attempt with reference %q", provider, in.GetReferenceId())
	}
	if err != nil {
		return nil, err
	}
	ctx = telemetry.With(telemetry.With(ctx, "payment_id", paymentID), "attempt_id", attemptID)
	res, err := s.provider.FindTransactions(ctx, &providerv1.FindTransactionsRequest{
		Provider: in.GetProvider(), Method: commonv1.Method(commonv1.Method_value["METHOD_"+method]), ReferenceId: in.GetReferenceId(),
	})
	if err != nil {
		return nil, err
	}
	answers := toAnswers(res.GetTransactions())
	if len(answers) == 0 {
		return nil, errors.New("the provider sent a webhook but does not know the payment")
	}
	if answers[0].Status == payment.Pending {
		slog.WarnContext(ctx, "a webhook came, but the provider says that the payment is not paid yet")
	}
	return func(tx pgx.Tx) error {
		for _, a := range answers {
			if _, err := s.rules.Record(ctx, tx, in.GetReferenceId(), a); err != nil {
				return err
			}
		}
		return nil
	}, nil
}

// toAnswers turns what a provider knows about one reference into answers. All
// money counts. Without money, a transaction that can still be paid counts more
// than one that ended.
func toAnswers(found []*providerv1.Transaction) []payment.Answer {
	var paid, pending, ended []payment.Answer
	for _, t := range found {
		a, ok := toAnswer(t)
		switch {
		case !ok:
		case a.Status == payment.Paid:
			paid = append(paid, a)
		case a.Status == payment.Pending:
			pending = append(pending, a)
		default:
			ended = append(ended, a)
		}
	}
	for _, list := range [][]payment.Answer{pending, ended} {
		if len(paid) == 0 && len(list) > 0 {
			return list[:1]
		}
	}
	return paid
}

// toAnswer is false for a status that we do not know. It changes nothing.
func toAnswer(t *providerv1.Transaction) (payment.Answer, bool) {
	return payment.Answer{
		Status:        payment.AttemptStatus(strings.TrimPrefix(t.GetStatus().String(), "TRANSACTION_STATUS_")),
		TransactionID: t.GetProviderTransactionId(), AmountIDR: t.GetAmountIdr(), Instruction: t.GetInstruction(),
	}, t.GetStatus() != providerv1.TransactionStatus_TRANSACTION_STATUS_UNSPECIFIED
}
