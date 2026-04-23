package main

import (
	"context"
	"errors"
	"log/slog"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	commonv1 "github.com/shoelfikar/payment-shared/gen/common/v1"
	paymentv1 "github.com/shoelfikar/payment-shared/gen/payment/v1"
	providerv1 "github.com/shoelfikar/payment-shared/gen/provider/v1"
	"github.com/shoelfikar/payment-shared/kit/telemetry"

	"github.com/shoelfikar/payment-service/internal/payment"
)

// providerTimeout is longer than the 20 seconds that provider-service waits for
// Xendit, and shorter than Rules.SendTimeout.
const (
	providerTimeout = 25 * time.Second
	// waitTimeout is the same for a provider that waits for the customer, where
	// provider-service waits 90 seconds.
	waitTimeout  = 95 * time.Second
	storeTimeout = 5 * time.Second
	// findTimeout is longer than the 5 seconds that provider-service waits for a
	// search.
	findTimeout = 10 * time.Second
)

type service struct {
	paymentv1.UnimplementedPaymentServiceServer
	db       *pgxpool.Pool
	rules    payment.Rules
	provider providerv1.ProviderServiceClient
	// checkoutURL is the address of the payment page without its token.
	checkoutURL string
}

func (s *service) CreatePayment(ctx context.Context, r *paymentv1.CreatePaymentRequest) (*paymentv1.CreatePaymentResponse, error) {
	return s.create(ctx, r, nil)
}

// create makes an attempt at the first provider that is not in failed.
func (s *service) create(ctx context.Context, r *paymentv1.CreatePaymentRequest, failed []commonv1.Provider) (*paymentv1.CreatePaymentResponse, error) {
	key := payment.Key{MerchantID: r.GetMerchantId(), Key: r.GetIdempotencyKey(), Hash: r.GetRequestHash()}
	n := payment.New{
		OrderReference: r.GetOrderReference(), AmountIDR: r.GetAmountIdr(),
		Attempt: payment.NewAttempt{Method: strings.TrimPrefix(r.GetMethod().String(), "METHOD_")},
	}
	var answer *paymentv1.CreatePaymentResponse
	var p *payment.Payment
	for {
		err := pgx.BeginFunc(ctx, s.db, func(tx pgx.Tx) (err error) {
			answer, p, err = s.rules.Begin(ctx, tx, key, n)
			return err
		})
		if errors.Is(err, payment.ErrNoProvider) {
			if n.Attempt.Provider, err = s.choose(ctx, r.GetMethod(), failed); err != nil {
				slog.WarnContext(ctx, "no provider is available", "err", err)
				return nil, refuse(codes.Unavailable, paymentv1.ErrorReason_ERROR_REASON_PROVIDERS_UNAVAILABLE, "no provider is available")
			}
			continue
		}
		if err != nil {
			return nil, s.explain(ctx, key.MerchantID, n.OrderReference, err)
		}
		break
	}
	switch {
	case p == nil:
		return answer, nil
	case answer != nil:
		// The phone is only in memory, so a shutdown ends this. Then a lookup gets
		// the result.
		go func() {
			if _, err := s.finish(context.WithoutCancel(ctx), r, key, p, failed); err != nil {
				slog.WarnContext(ctx, "a create in the background failed", "payment_id", p.ID, "err", err)
			}
		}()
		return answer, nil
	}
	return s.finish(ctx, r, key, p, failed)
}

// finish sends the newest attempt of p. If it did not leave us, the next
// provider gets one.
func (s *service) finish(ctx context.Context, r *paymentv1.CreatePaymentRequest, key payment.Key, p *payment.Payment, failed []commonv1.Provider) (answer *paymentv1.CreatePaymentResponse, err error) {
	a := p.Attempts[len(p.Attempts)-1]
	// The merchant may hang up now, but the attempt must still get its result.
	sending, cancel := context.WithTimeout(context.WithoutCancel(ctx), timeout(a)+storeTimeout)
	defer cancel()
	sending = telemetry.With(telemetry.With(sending, "payment_id", p.ID), "attempt_id", a.ID)
	result := s.send(sending, p, a, r.GetCustomerPhone())
	if err := pgx.BeginFunc(sending, s.db, func(tx pgx.Tx) (err error) {
		answer, err = s.rules.Finish(sending, tx, key, a.ReferenceID, result)
		return err
	}); err != nil {
		return nil, s.explain(sending, key.MerchantID, p.OrderReference, err)
	}
	if answer != nil {
		return answer, nil
	}
	return s.create(ctx, r, append(failed, commonv1.Provider(commonv1.Provider_value["PROVIDER_"+a.Provider])))
}

// timeout is how long a create may take.
func timeout(a *payment.Attempt) time.Duration {
	if a.Waits() {
		return waitTimeout
	}
	return providerTimeout
}

// send calls the provider once. Only a clear answer ends the attempt. The phone
// is for OVO, and we never store it.
func (s *service) send(ctx context.Context, p *payment.Payment, a *payment.Attempt, phone string) payment.Answer {
	ctx, cancel := context.WithTimeout(ctx, timeout(a))
	defer cancel()
	res, err := s.provider.CreateTransaction(ctx, &providerv1.CreateTransactionRequest{
		Provider:    commonv1.Provider(commonv1.Provider_value["PROVIDER_"+a.Provider]),
		Method:      commonv1.Method(commonv1.Method_value["METHOD_"+a.Method]),
		ReferenceId: a.ReferenceID, ProviderKey: a.ProviderKey, AmountIdr: p.AmountIDR, ExpiresAt: timestamppb.New(a.ExpiresAt),
		CustomerPhone: phone,
		// Coming back proves nothing, so the page waits for the provider.
		ReturnUrl: s.checkoutURL + p.CheckoutToken + "/kembali",
	})
	if err != nil {
		slog.WarnContext(ctx, "provider-service gave no answer", "err", err)
		return payment.Answer{Status: payment.Unknown}
	}
	switch res.GetOutcome() {
	case providerv1.Outcome_OUTCOME_NOT_SENT:
		return payment.Answer{Status: payment.NotCreated, Reason: payment.NotSent}
	case providerv1.Outcome_OUTCOME_REJECTED:
		return payment.Answer{Status: payment.NotCreated, Reason: payment.Rejected}
	case providerv1.Outcome_OUTCOME_CONFIRMED:
		if a, ok := toAnswer(res.GetTransaction()); ok {
			return a
		}
	}
	return payment.Answer{Status: payment.Unknown}
}

func (s *service) GetPayment(ctx context.Context, r *paymentv1.GetPaymentRequest) (*paymentv1.GetPaymentResponse, error) {
	p, err := payment.Get(ctx, s.db, r.GetMerchantId(), r.GetPaymentId())
	if err != nil {
		return nil, s.explain(ctx, "", "", err)
	}
	return &paymentv1.GetPaymentResponse{Payment: p.Proto()}, nil
}

func (s *service) GetCheckout(ctx context.Context, r *paymentv1.GetCheckoutRequest) (*paymentv1.GetCheckoutResponse, error) {
	p, err := payment.GetByToken(ctx, s.db, r.GetCheckoutToken())
	if err != nil {
		return nil, s.explain(ctx, "", "", err)
	}
	return &paymentv1.GetCheckoutResponse{Payment: p.Proto()}, nil
}

func (s *service) AdminGetPayment(ctx context.Context, r *paymentv1.AdminGetPaymentRequest) (*paymentv1.AdminGetPaymentResponse, error) {
	p, err := payment.GetAny(ctx, s.db, r.GetPaymentId())
	if err != nil {
		return nil, s.explain(ctx, "", "", err)
	}
	return &paymentv1.AdminGetPaymentResponse{Payment: p.Proto()}, nil
}

func (s *service) AdminListPayments(ctx context.Context, r *paymentv1.AdminListPaymentsRequest) (*paymentv1.AdminListPaymentsResponse, error) {
	f := payment.Filter{After: r.GetAfterId()}
	if v := r.GetStatus(); v != 0 {
		f.Status = payment.Status(strings.TrimPrefix(v.String(), "PAYMENT_STATUS_"))
	}
	if v := r.GetMethod(); v != 0 {
		f.Method = strings.TrimPrefix(v.String(), "METHOD_")
	}
	if v := r.GetProvider(); v != 0 {
		f.Provider = strings.TrimPrefix(v.String(), "PROVIDER_")
	}
	page, more, err := payment.List(ctx, s.db, f, pageSize)
	if err != nil {
		return nil, s.explain(ctx, "", "", err)
	}
	res := &paymentv1.AdminListPaymentsResponse{More: more}
	for _, p := range page {
		res.Payments = append(res.Payments, p.Proto())
	}
	return res, nil
}

// pageSize is part of the description in payment.proto.
const pageSize = 50

// explain turns an error into the gRPC status that gateway-service expects.
func (s *service) explain(ctx context.Context, merchantID, orderReference string, err error) error {
	switch {
	case errors.Is(err, payment.ErrNotFound):
		return status.Error(codes.NotFound, err.Error())
	case errors.Is(err, payment.ErrInProgress):
		return refuse(codes.Aborted, paymentv1.ErrorReason_ERROR_REASON_REQUEST_IN_PROGRESS, err.Error())
	case errors.Is(err, payment.ErrKeyReused):
		return refuse(codes.FailedPrecondition, paymentv1.ErrorReason_ERROR_REASON_IDEMPOTENCY_KEY_REUSED, err.Error())
	case errors.Is(err, payment.ErrNotRefundable):
		return refuse(codes.FailedPrecondition, paymentv1.ErrorReason_ERROR_REASON_NOT_REFUNDABLE, err.Error())
	case errors.Is(err, payment.ErrAttemptIDRequired):
		return refuse(codes.FailedPrecondition, paymentv1.ErrorReason_ERROR_REASON_ATTEMPT_ID_REQUIRED, err.Error())
	case errors.Is(err, payment.ErrRefundInProgress):
		return refuse(codes.Aborted, paymentv1.ErrorReason_ERROR_REASON_REFUND_IN_PROGRESS, err.Error())
	case errors.Is(err, payment.ErrRefundNotInReview):
		return refuse(codes.FailedPrecondition, paymentv1.ErrorReason_ERROR_REASON_REFUND_NOT_IN_REVIEW, err.Error())
	case errors.Is(err, payment.ErrHandledOutside):
		return refuse(codes.FailedPrecondition, paymentv1.ErrorReason_ERROR_REASON_HANDLED_OUTSIDE, err.Error())
	case errors.Is(err, payment.ErrReviewDone):
		return refuse(codes.FailedPrecondition, paymentv1.ErrorReason_ERROR_REASON_REVIEW_DONE, err.Error())
	case errors.Is(err, payment.ErrOrderReferenceUsed):
		var id string
		if err := s.db.QueryRow(ctx, `SELECT id FROM payments WHERE merchant_id = $1 AND order_reference = $2`, merchantID, orderReference).Scan(&id); err != nil {
			return s.explain(ctx, "", "", err)
		}
		return refuse(codes.AlreadyExists, paymentv1.ErrorReason_ERROR_REASON_ORDER_REFERENCE_USED, err.Error(), "payment_id", id)
	}
	if e, ok := errors.AsType[payment.TooLargeError](err); ok {
		return refuse(codes.FailedPrecondition, paymentv1.ErrorReason_ERROR_REASON_REFUND_TOO_LARGE, err.Error(), "refundable_idr", strconv.FormatInt(e.LeftIDR, 10))
	}
	if e, ok := errors.AsType[payment.FullRefundOnlyError](err); ok {
		return refuse(codes.FailedPrecondition, paymentv1.ErrorReason_ERROR_REASON_FULL_REFUND_ONLY, err.Error(), "refundable_idr", strconv.FormatInt(e.LeftIDR, 10))
	}
	slog.ErrorContext(ctx, "database error", "err", err)
	// Postgres answered, and it is not shutting down or out of connections.
	if pg, ok := errors.AsType[*pgconn.PgError](err); ok && !strings.HasPrefix(pg.Code, "57") && !strings.HasPrefix(pg.Code, "53") {
		return status.Error(codes.Internal, "internal error")
	}
	return status.Error(codes.Unavailable, "the database is not available")
}

func refuse(code codes.Code, reason paymentv1.ErrorReason, message string, metadata ...string) error {
	info := &errdetails.ErrorInfo{Reason: reason.String(), Domain: "payment-service"}
	if len(metadata) == 2 {
		info.Metadata = map[string]string{metadata[0]: metadata[1]}
	}
	s, err := status.New(code, message).WithDetails(info)
	if err != nil {
		return status.Error(code, message)
	}
	return s.Err()
}
