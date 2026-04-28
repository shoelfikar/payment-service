package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"google.golang.org/protobuf/proto"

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
	ctx = telemetry.With(ctx, "reference_id", in.GetReferenceId())
	provider := strings.TrimPrefix(in.GetProvider().String(), "PROVIDER_")
	switch in.GetSubject() {
	case providerv1.WebhookSubject_WEBHOOK_SUBJECT_PAYMENT:
	case providerv1.WebhookSubject_WEBHOOK_SUBJECT_REFUND:
		return s.refundEvent(ctx, provider, in.GetReferenceId())
	default:
		return nil, fmt.Errorf("no handler for %s", in.GetSubject())
	}
	var paymentID, attemptID, method, traceparent string
	err := s.db.QueryRow(ctx, `SELECT payment_id, a.id, method, traceparent FROM attempts a JOIN payments p ON p.id = payment_id WHERE reference_id = $1 AND provider = $2`, in.GetReferenceId(), provider).
		Scan(&paymentID, &attemptID, &method, &traceparent)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, fmt.Errorf("%s has no attempt with reference %q", provider, in.GetReferenceId())
	}
	if err != nil {
		return nil, err
	}
	ctx = telemetry.With(telemetry.With(ctx, "payment_id", paymentID), "attempt_id", attemptID)
	// Providers do not send our trace back.
	ctx, span := inPaymentTrace(ctx, "check webhook", traceparent)
	defer span.End()
	answers, err := s.find(ctx, provider, method, in.GetReferenceId(), in.GetProviderTransactionId())
	if errors.Is(err, errUnknownStatus) {
		// E38: the lookups go on. Asking again now would only fill the dead letter
		// topic, because DOKU also sends this for a payment that nobody paid (E96).
		slog.WarnContext(ctx, "a webhook changes nothing", "err", err)
		return func(pgx.Tx) error { return nil }, nil
	}
	if err != nil {
		return nil, err
	}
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
	var ends, paid time.Time
	if t.GetExpiresAt() != nil {
		ends = t.GetExpiresAt().AsTime()
	}
	if t.GetPaidAt() != nil {
		paid = t.GetPaidAt().AsTime()
	}
	return payment.Answer{
		Status:        payment.AttemptStatus(strings.TrimPrefix(t.GetStatus().String(), "TRANSACTION_STATUS_")),
		TransactionID: t.GetProviderTransactionId(), AmountIDR: t.GetAmountIdr(), PaidAt: paid, Instruction: t.GetInstruction(), ExpiresAt: ends,
	}, t.GetStatus() != providerv1.TransactionStatus_TRANSACTION_STATUS_UNSPECIFIED
}
