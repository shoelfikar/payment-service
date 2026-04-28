package payment

import (
	"bytes"
	"context"
	"errors"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	commonv1 "github.com/shoelfikar/payment-shared/gen/common/v1"
	paymentv1 "github.com/shoelfikar/payment-shared/gen/payment/v1"
	"github.com/shoelfikar/payment-shared/kit/support"
	"github.com/shoelfikar/payment-shared/kit/telemetry"
)

var (
	ErrKeyReused  = errors.New("the idempotency key belongs to another request")
	ErrInProgress = errors.New("the first request is still in progress")
	// ErrNoProvider means that Begin needs a provider for a new attempt.
	ErrNoProvider = errors.New("choose a provider first")
)

// Key is the Idempotency-Key of a request.
type Key struct {
	MerchantID, Key string
	Hash            []byte
}

// Begin decides what a create request does. It returns either the answer, or a
// payment whose newest attempt the caller must send after tx is committed.
// It returns both if the provider first waits for the customer, so that the
// merchant does not wait too. n.Attempt.Provider may be empty, and then Begin
// may return ErrNoProvider.
func (r Rules) Begin(ctx context.Context, tx pgx.Tx, k Key, n New) (answer *paymentv1.CreatePaymentResponse, send *Payment, err error) {
	var paymentID string
	var hash, stored []byte
	err = tx.QueryRow(ctx, `SELECT payment_id, request_hash, answer FROM idempotency_keys WHERE merchant_id = $1 AND key = $2`, k.MerchantID, k.Key).
		Scan(&paymentID, &hash, &stored)
	if errors.Is(err, pgx.ErrNoRows) {
		if n.Attempt.Provider == "" {
			return nil, nil, ErrNoProvider
		}
		n.ID, n.MerchantID, n.Attempt.TTL = uuid.NewV7().String(), k.MerchantID, r.PaymentTTL
		// This waits for an equal request that has not been committed yet.
		tag, err := tx.Exec(ctx, `INSERT INTO idempotency_keys (merchant_id, key, request_hash, payment_id) VALUES ($1, $2, $3, $4) ON CONFLICT DO NOTHING`,
			k.MerchantID, k.Key, k.Hash, n.ID)
		if err != nil {
			return nil, nil, err
		}
		if tag.RowsAffected() == 0 {
			return r.Begin(ctx, tx, k, n)
		}
		if send, err = r.Create(ctx, tx, n); err == nil && send.last().Waits() {
			answer, err = storeAnswer(ctx, tx, k, send)
		}
		return answer, send, err
	}
	if err != nil {
		return nil, nil, err
	}
	// The hash covers the path, so it also differs for the key of a refund.
	if !bytes.Equal(hash, k.Hash) {
		return nil, nil, ErrKeyReused
	}
	if stored != nil {
		answer, err = replay(stored)
		return answer, nil, err
	}

	p, now, err := read(ctx, tx, paymentID, forUpdate)
	if err != nil {
		return nil, nil, err
	}
	switch a := p.last(); {
	case a.Status == Sending && now.Before(a.CreatedAt.Add(r.sendTimeout(a))):
		return nil, nil, ErrInProgress
	case a.Status == Sending:
		// The process that sent it is gone. It may have reached the provider.
		ctx := telemetry.With(telemetry.With(ctx, "payment_id", p.ID), "attempt_id", a.ID)
		if p, err = r.Record(ctx, tx, a.ReferenceID, Answer{Status: Unknown}); err != nil {
			return nil, nil, err
		}
	case a.Reason == NotSent && p.Status == StatusOpen && now.Before(p.ExpiresAt):
		if n.Attempt.Provider == "" {
			return nil, nil, ErrNoProvider
		}
		n.Attempt.TTL = p.ExpiresAt.Sub(now)
		if err = r.add(ctx, tx, p, n.Attempt, now); err == nil && p.last().Waits() {
			answer, err = storeAnswer(ctx, tx, k, p)
		}
		return answer, p, err
	}
	answer, err = storeAnswer(ctx, tx, k, p)
	return answer, nil, err
}

// Finish records what the provider answered and returns the answer for the
// merchant. It returns nil if the attempt was not sent, because then another
// attempt may follow.
func (r Rules) Finish(ctx context.Context, tx pgx.Tx, k Key, referenceID string, ans Answer) (*paymentv1.CreatePaymentResponse, error) {
	p, err := r.Record(ctx, tx, referenceID, ans)
	if err != nil {
		return nil, err
	}
	if a := p.last(); a.Reason == NotSent {
		if a.Waits() {
			// Begin stored an answer too early. Without it, the same key can try again.
			_, err = tx.Exec(ctx, `UPDATE idempotency_keys SET answer = NULL WHERE merchant_id = $1 AND key = $2`, k.MerchantID, k.Key)
		}
		return nil, err
	}
	return storeAnswer(ctx, tx, k, p)
}

// storeAnswer keeps the first answer. If there is one already, it returns that.
func storeAnswer(ctx context.Context, tx pgx.Tx, k Key, p *Payment) (*paymentv1.CreatePaymentResponse, error) {
	answer := p.Proto()
	b, err := proto.Marshal(answer)
	if err != nil {
		return nil, err
	}
	first, b, err := keepAnswer(ctx, tx, k, b)
	if err != nil {
		return nil, err
	}
	if first {
		return &paymentv1.CreatePaymentResponse{Payment: answer}, nil
	}
	return replay(b)
}

// keepAnswer stores the answer if it is the first, and returns the first one.
func keepAnswer(ctx context.Context, tx pgx.Tx, k Key, answer []byte) (first bool, stored []byte, err error) {
	tag, err := tx.Exec(ctx, `UPDATE idempotency_keys SET answer = $3 WHERE merchant_id = $1 AND key = $2 AND answer IS NULL`, k.MerchantID, k.Key, answer)
	if err != nil || tag.RowsAffected() > 0 {
		return true, answer, err
	}
	err = tx.QueryRow(ctx, `SELECT answer FROM idempotency_keys WHERE merchant_id = $1 AND key = $2`, k.MerchantID, k.Key).Scan(&stored)
	return false, stored, err
}

func replay(stored []byte) (*paymentv1.CreatePaymentResponse, error) {
	p := &paymentv1.Payment{}
	return &paymentv1.CreatePaymentResponse{Payment: p, Replayed: true}, proto.Unmarshal(stored, p)
}

// ForgetKeys deletes the keys that are older than age. The order reference
// still prevents a second payment.
func ForgetKeys(ctx context.Context, db *pgxpool.Pool, age time.Duration) error {
	_, err := db.Exec(ctx, `DELETE FROM idempotency_keys WHERE created_at < now() - $1::interval`, age)
	return err
}

func (p *Payment) last() *Attempt { return p.Attempts[len(p.Attempts)-1] }

func (p *Payment) Proto() *paymentv1.Payment {
	out := &paymentv1.Payment{
		Id: p.ID, OrderReference: p.OrderReference, AmountIdr: p.AmountIDR, CheckoutToken: p.CheckoutToken,
		Status:    paymentv1.PaymentStatus(paymentv1.PaymentStatus_value["PAYMENT_STATUS_"+string(p.Status)]),
		CreatedAt: timestamppb.New(p.CreatedAt), ExpiresAt: timestamppb.New(p.ExpiresAt),
	}
	if p.LockedUntil != nil {
		out.LockedUntil = timestamppb.New(*p.LockedUntil)
	}
	for _, a := range p.Attempts {
		attempt := &paymentv1.Attempt{
			Id: a.ID, ReferenceId: a.ReferenceID, Instruction: a.Instruction, ProviderTransactionId: a.TransactionID,
			Method:           commonv1.Method(commonv1.Method_value["METHOD_"+a.Method]),
			Provider:         commonv1.Provider(commonv1.Provider_value["PROVIDER_"+a.Provider]),
			Status:           paymentv1.AttemptStatus(paymentv1.AttemptStatus_value["ATTEMPT_STATUS_"+string(a.Status)]),
			NotCreatedReason: paymentv1.NotCreatedReason(paymentv1.NotCreatedReason_value["NOT_CREATED_REASON_"+string(a.Reason)]),
			CreatedAt:        timestamppb.New(a.CreatedAt), ExpiresAt: timestamppb.New(a.payUntil()),
		}
		if a.UnknownAt != nil {
			attempt.UnknownAt = timestamppb.New(*a.UnknownAt)
		}
		if support.Refunds(attempt.Provider, attempt.Method) && !a.HandledOutside {
			attempt.RefundableIdr, _ = p.left(a)
		}
		out.Attempts = append(out.Attempts, attempt)
	}
	for _, f := range p.Refunds {
		out.Refunds = append(out.Refunds, f.Proto())
	}
	return out
}
