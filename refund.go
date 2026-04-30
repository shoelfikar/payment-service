package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	commonv1 "github.com/shoelfikar/payment-shared/gen/common/v1"
	paymentv1 "github.com/shoelfikar/payment-shared/gen/payment/v1"
	providerv1 "github.com/shoelfikar/payment-shared/gen/provider/v1"
	"github.com/shoelfikar/payment-shared/kit/telemetry"

	"github.com/shoelfikar/payment-service/internal/payment"
)

func (s *service) CreateRefund(ctx context.Context, r *paymentv1.CreateRefundRequest) (*paymentv1.CreateRefundResponse, error) {
	key := payment.Key{MerchantID: r.GetMerchantId(), Key: r.GetIdempotencyKey(), Hash: r.GetRequestHash()}
	return s.refund(ctx, key, r, func() (*payment.Payment, error) { return payment.Get(ctx, s.db, r.GetMerchantId(), r.GetPaymentId()) })
}

func (s *service) AdminCreateRefund(ctx context.Context, r *paymentv1.AdminCreateRefundRequest) (*paymentv1.AdminCreateRefundResponse, error) {
	if r.GetAdminId() == "" {
		return nil, status.Error(codes.InvalidArgument, "the admin is missing")
	}
	// An admin must not meet the keys of a merchant.
	key := payment.Key{MerchantID: "admin:" + r.GetAdminId(), Key: r.GetIdempotencyKey(), Hash: r.GetRequestHash()}
	res, err := s.refund(ctx, key, r, func() (*payment.Payment, error) { return payment.GetAny(ctx, s.db, r.GetPaymentId()) })
	if err != nil {
		return nil, err
	}
	return &paymentv1.AdminCreateRefundResponse{Refund: res.GetRefund(), Replayed: res.GetReplayed()}, nil
}

// refund makes the refund that r asks for, once per key. find returns the payment
// if the caller may see it.
func (s *service) refund(ctx context.Context, key payment.Key, r interface {
	GetAttemptId() string
	GetAmountIdr() int64
}, find func() (*payment.Payment, error)) (*paymentv1.CreateRefundResponse, error) {
	if r.GetAmountIdr() <= 0 {
		return nil, status.Error(codes.InvalidArgument, "the amount must be positive")
	}
	var answer *paymentv1.CreateRefundResponse
	err := pgx.BeginFunc(ctx, s.db, func(tx pgx.Tx) (err error) {
		answer, err = s.rules.RepeatRefund(ctx, tx, key)
		return err
	})
	if err != nil {
		return nil, s.explain(ctx, "", "", err)
	}
	if answer != nil {
		return answer, nil
	}
	p, err := find()
	if err != nil {
		return nil, s.explain(ctx, "", "", err)
	}
	a, err := p.Refundable(r.GetAttemptId())
	if err != nil {
		return nil, s.explain(ctx, "", "", err)
	}
	ctx = telemetry.With(telemetry.With(ctx, "payment_id", p.ID), "attempt_id", a.ID)
	ctx, span := inPaymentTrace(ctx, "refund", p.Traceparent)
	defer span.End()

	answers, providerPaymentID, off, err := s.findRefunds(ctx, a)
	if status.Code(err) == codes.FailedPrecondition {
		return nil, s.explain(ctx, "", "", payment.ErrNotRefundable)
	}
	if err != nil {
		slog.WarnContext(ctx, "cannot read the refunds at the provider", "err", err)
		return nil, refuse(codes.Unavailable, paymentv1.ErrorReason_ERROR_REASON_PROVIDERS_UNAVAILABLE, "the refunds at the provider cannot be read")
	}
	if providerPaymentID == "" {
		return nil, refuse(codes.Aborted, paymentv1.ErrorReason_ERROR_REASON_REFUND_NOT_READY, "the provider has no ID for this payment yet")
	}
	// An earlier refund may have ended, or one that we took for failed may be
	// there after all. This stays stored even if the new refund is refused.
	if err := pgx.BeginFunc(ctx, s.db, func(tx pgx.Tx) error { return s.rules.RecordRefundList(ctx, tx, p.ID, a.ID, answers) }); err != nil {
		return nil, s.explain(ctx, "", "", err)
	}
	if off {
		return nil, refuse(codes.FailedPrecondition, paymentv1.ErrorReason_ERROR_REASON_REFUNDS_OFF, "an admin switched these refunds off")
	}

	var f *payment.Refund
	if err := pgx.BeginFunc(ctx, s.db, func(tx pgx.Tx) (err error) {
		answer, f, err = s.rules.BeginRefund(ctx, tx, key, p.ID, a.ID, r.GetAmountIdr())
		return err
	}); err != nil {
		return nil, s.explain(ctx, "", "", err)
	}
	if answer != nil {
		return answer, nil
	}
	// The caller may hang up now, but the refund must still get its result.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), providerTimeout+storeTimeout)
	defer cancel()
	ctx = telemetry.With(ctx, "refund_id", f.ID)
	result := s.sendRefund(ctx, a, f, providerPaymentID)
	if err := pgx.BeginFunc(ctx, s.db, func(tx pgx.Tx) (err error) {
		answer, err = s.rules.FinishRefund(ctx, tx, key, p.ID, f.ID, result)
		return err
	}); err != nil {
		return nil, s.explain(ctx, "", "", err)
	}
	return answer, nil
}

// sendRefund calls the provider once. Nothing may ever send this refund again.
func (s *service) sendRefund(ctx context.Context, a *payment.Attempt, f *payment.Refund, providerPaymentID string) payment.RefundAnswer {
	ctx, cancel := context.WithTimeout(ctx, providerTimeout)
	defer cancel()
	res, err := s.provider.CreateRefund(ctx, &providerv1.CreateRefundRequest{
		Provider:          commonv1.Provider(commonv1.Provider_value["PROVIDER_"+a.Provider]),
		Method:            commonv1.Method(commonv1.Method_value["METHOD_"+a.Method]),
		ProviderPaymentId: providerPaymentID, ReferenceId: f.ReferenceID, ProviderKey: f.ProviderKey, AmountIdr: f.AmountIDR,
	})
	unknown := payment.RefundAnswer{ReferenceID: f.ReferenceID, Status: payment.RefundUnknown, Code: res.GetProviderCode()}
	if err != nil {
		slog.WarnContext(ctx, "provider-service gave no answer", "err", err)
		return unknown
	}
	switch res.GetOutcome() {
	case providerv1.Outcome_OUTCOME_NOT_SENT, providerv1.Outcome_OUTCOME_REJECTED:
		return payment.RefundAnswer{ReferenceID: f.ReferenceID, Status: payment.RefundFailed, Code: res.GetProviderCode()}
	case providerv1.Outcome_OUTCOME_CONFIRMED:
		if ans, ok := toRefundAnswer(res.GetRefund()); ok && ans.ReferenceID == f.ReferenceID {
			return ans
		}
	}
	return unknown
}

// findRefunds returns what the provider knows about the refunds of an attempt, and
// the ID that a new refund needs. The ID is empty if the provider has none yet,
// and then there is no list either. off means that new refunds are switched off.
func (s *service) findRefunds(ctx context.Context, a *payment.Attempt) (answers []payment.RefundAnswer, providerPaymentID string, off bool, err error) {
	ctx, cancel := context.WithTimeout(ctx, findTimeout)
	defer cancel()
	res, err := s.provider.FindRefunds(ctx, &providerv1.FindRefundsRequest{
		Provider:    commonv1.Provider(commonv1.Provider_value["PROVIDER_"+a.Provider]),
		Method:      commonv1.Method(commonv1.Method_value["METHOD_"+a.Method]),
		ReferenceId: a.ReferenceID, ProviderTransactionId: a.TransactionID,
	})
	for _, f := range res.GetRefunds() {
		// One with a status that we do not know stays in the list. It changes
		// nothing, but the refund is not missing.
		ans, _ := toRefundAnswer(f)
		answers = append(answers, ans)
	}
	return answers, res.GetProviderPaymentId(), res.GetNewRefundsOff(), err
}

// toRefundAnswer is false for a status that we do not know.
func toRefundAnswer(f *providerv1.Refund) (payment.RefundAnswer, bool) {
	return payment.RefundAnswer{
		ReferenceID: f.GetReferenceId(), ProviderRefundID: f.GetProviderRefundId(), AmountIDR: f.GetAmountIdr(),
		Status: payment.RefundStatus(strings.TrimPrefix(f.GetStatus().String(), "REFUND_STATUS_")),
	}, f.GetStatus() != providerv1.RefundStatus_REFUND_STATUS_UNSPECIFIED
}

// refundEvent handles a webhook about a refund. Like for a payment, only the API
// of the provider tells the status.
func (s *service) refundEvent(ctx context.Context, provider, referenceID string) (func(pgx.Tx) error, error) {
	p, a, err := payment.FindRefunded(ctx, s.db, provider, referenceID)
	if errors.Is(err, payment.ErrNotFound) {
		return nil, fmt.Errorf("%s has no refund with reference %q", provider, referenceID)
	}
	if err != nil {
		return nil, err
	}
	ctx = telemetry.With(telemetry.With(ctx, "payment_id", p.ID), "attempt_id", a.ID)
	ctx, span := inPaymentTrace(ctx, "check refund webhook", p.Traceparent)
	defer span.End()
	answers, _, _, err := s.findRefunds(ctx, a)
	if err != nil {
		return nil, err
	}
	if !slices.ContainsFunc(answers, func(ans payment.RefundAnswer) bool { return ans.ReferenceID == referenceID }) {
		return nil, errors.New("the provider sent a webhook but does not list the refund")
	}
	return func(tx pgx.Tx) error { return s.rules.RecordRefundList(ctx, tx, p.ID, a.ID, answers) }, nil
}

// refundLookup reads the refunds at the provider, because the webhook or the
// answer to a refund may be lost.
func (s *service) refundLookup(ctx context.Context, l *payment.RefundLookup) error {
	p, err := payment.GetAny(ctx, s.db, l.PaymentID)
	if err != nil {
		return err
	}
	f := p.Refunds[slices.IndexFunc(p.Refunds, func(f *payment.Refund) bool { return f.ID == l.RefundID })]
	a, err := p.Refundable(f.AttemptID)
	if err != nil {
		return err
	}
	ctx = telemetry.With(telemetry.With(telemetry.With(ctx, "payment_id", p.ID), "attempt_id", a.ID), "refund_id", f.ID)
	var span trace.Span
	if l.Waiting {
		ctx, span = inPaymentTrace(ctx, "refund lookup", p.Traceparent)
	} else {
		ctx, span = otel.Tracer("payment-service").Start(ctx, "refund lookup") // see lookup
	}
	defer span.End()

	if f.Status == payment.RefundSending {
		// The process that sent it is gone. It is never sent again.
		f.Status = payment.RefundUnknown
		if err := pgx.BeginFunc(ctx, s.db, func(tx pgx.Tx) error {
			return s.rules.RecordRefund(ctx, tx, p.ID, payment.RefundAnswer{ReferenceID: f.ReferenceID, Status: f.Status})
		}); err != nil {
			return err
		}
	}
	list, providerPaymentID, _, err := s.findRefunds(ctx, a)
	if err != nil || providerPaymentID == "" {
		// This proves nothing. The next lookup has its time already.
		slog.WarnContext(ctx, "the provider gave no list of refunds to a lookup", "err", err)
		return nil
	}
	now := f.Missing(time.Now())
	if i := slices.IndexFunc(list, func(ans payment.RefundAnswer) bool { return ans.ReferenceID == f.ReferenceID }); i >= 0 {
		now = list[i].Status
	}
	if !l.Waiting && now != f.Status {
		var span trace.Span
		ctx, span = inPaymentTrace(ctx, "refund lookup found a change", p.Traceparent)
		defer span.End()
	}
	ctx, cancel := context.WithTimeout(ctx, storeTimeout) // the list gets old
	defer cancel()
	return pgx.BeginFunc(ctx, s.db, func(tx pgx.Tx) error { return s.rules.RecordRefundList(ctx, tx, p.ID, a.ID, list) })
}

// AdminDecideRefund ends a refund that the provider does not know.
func (s *service) AdminDecideRefund(ctx context.Context, r *paymentv1.AdminDecideRefundRequest) (*paymentv1.AdminDecideRefundResponse, error) {
	d := payment.RefundDecision{AdminID: r.GetAdminId(), Note: strings.TrimSpace(r.GetNote())}
	switch r.GetStatus() {
	case paymentv1.RefundStatus_REFUND_STATUS_SUCCEEDED:
		d.Status = payment.RefundSucceeded
	case paymentv1.RefundStatus_REFUND_STATUS_FAILED:
		d.Status = payment.RefundFailed
	default:
		return nil, status.Error(codes.InvalidArgument, "the status must be SUCCEEDED or FAILED")
	}
	if d.AdminID == "" || d.Note == "" {
		return nil, status.Error(codes.InvalidArgument, "the admin or the note is missing")
	}
	p, err := payment.GetAny(ctx, s.db, r.GetPaymentId()) // it also checks the ID
	if err != nil {
		return nil, s.explain(ctx, "", "", err)
	}
	ctx = telemetry.With(telemetry.With(ctx, "payment_id", p.ID), "refund_id", r.GetRefundId())
	ctx, span := inPaymentTrace(ctx, "admin decides a refund", p.Traceparent)
	defer span.End()
	if err := pgx.BeginFunc(ctx, s.db, func(tx pgx.Tx) (err error) {
		p, err = s.rules.DecideRefund(ctx, tx, p.ID, r.GetRefundId(), d)
		return err
	}); err != nil {
		return nil, s.explain(ctx, "", "", err)
	}
	slog.InfoContext(ctx, "an admin ended a refund", "to", d.Status, "admin_id", d.AdminID)
	return &paymentv1.AdminDecideRefundResponse{Payment: p.Proto()}, nil
}
