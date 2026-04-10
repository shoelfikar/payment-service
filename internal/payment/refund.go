package payment

import (
	"bytes"
	"cmp"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	paymentv1 "github.com/shoelfikar/payment-shared/gen/payment/v1"
	"github.com/shoelfikar/payment-shared/kit/telemetry"
)

type RefundStatus string

const (
	RefundSending   RefundStatus = "SENDING"
	RefundUnknown   RefundStatus = "UNKNOWN"
	RefundPending   RefundStatus = "PENDING"
	RefundSucceeded RefundStatus = "SUCCEEDED"
	RefundFailed    RefundStatus = "FAILED"
)

// refundMoves lists the statuses that can follow a status. A failed refund can
// still turn up at the provider.
var refundMoves = map[RefundStatus][]RefundStatus{
	RefundSending: {RefundUnknown, RefundPending, RefundSucceeded, RefundFailed},
	RefundUnknown: {RefundPending, RefundSucceeded, RefundFailed},
	RefundPending: {RefundSucceeded, RefundFailed},
	RefundFailed:  {RefundPending, RefundSucceeded},
}

var (
	ErrNotRefundable     = errors.New("nothing here can be refunded")
	ErrAttemptIDRequired = errors.New("several attempts are paid, so choose one")
	ErrRefundInProgress  = errors.New("another refund of the attempt is not finished")
)

// TooLargeError means that a refund is larger than what is left.
type TooLargeError struct{ LeftIDR int64 }

func (e TooLargeError) Error() string { return fmt.Sprintf("only %d can be refunded", e.LeftIDR) }

// Refund gives back money of one paid attempt.
type Refund struct {
	ID, AttemptID            string
	AmountIDR                int64
	Status                   RefundStatus
	ReferenceID, ProviderKey string
	ProviderRefundID         string
	// ProviderCode is the code of the refusal. Some codes prove nothing.
	ProviderCode string
	CreatedAt    time.Time
}

// RefundAnswer is what the API of a provider says about a refund.
type RefundAnswer struct {
	ReferenceID, ProviderRefundID string
	AmountIDR                     int64 // 0 if there was no answer about it
	Status                        RefundStatus
	Code                          string
}

// Refundable returns the attempt whose money goes back. The ID may be empty if
// only one attempt is paid.
func (p *Payment) Refundable(attemptID string) (*Attempt, error) {
	var found *Attempt
	for _, a := range p.Attempts {
		if a.Status != Paid || attemptID != "" && a.ID != attemptID {
			continue
		}
		if found != nil {
			return nil, ErrAttemptIDRequired
		}
		found = a
	}
	if found == nil {
		return nil, ErrNotRefundable
	}
	return found, nil
}

// startRefund adds a refund that is about to be sent.
func (p *Payment) startRefund(f *Refund, now time.Time) error {
	a, err := p.Refundable(f.AttemptID)
	if err != nil {
		return err
	}
	left := a.PaidIDR
	for _, other := range p.Refunds {
		if other.AttemptID != a.ID || other.Status == RefundFailed {
			continue
		}
		if other.Status != RefundSucceeded {
			return ErrRefundInProgress
		}
		left -= other.AmountIDR
	}
	if f.AmountIDR > left {
		return TooLargeError{max(left, 0)}
	}
	f.Status, f.CreatedAt = RefundSending, now
	p.Refunds = append(p.Refunds, f)
	return nil
}

// record applies an answer. It is false if the answer does not fit the status.
func (f *Refund) record(ans RefundAnswer) bool {
	f.ProviderRefundID = cmp.Or(f.ProviderRefundID, ans.ProviderRefundID)
	f.ProviderCode = cmp.Or(f.ProviderCode, ans.Code)
	if ans.Status == f.Status {
		return true
	}
	if !slices.Contains(refundMoves[f.Status], ans.Status) {
		return false
	}
	f.Status = ans.Status
	return true
}

// BeginRefund decides what a refund request does. It returns either the answer,
// or a refund that the caller must send once after tx is committed. Read the
// refunds at the provider before a new one, see RecordRefunds.
func (r Rules) BeginRefund(ctx context.Context, tx pgx.Tx, k Key, paymentID, attemptID string, amountIDR int64) (answer *paymentv1.CreateRefundResponse, send *Refund, err error) {
	f := &Refund{ID: uuid.NewV7().String(), AttemptID: attemptID, AmountIDR: amountIDR, ReferenceID: rand.Text(), ProviderKey: rand.Text()}
	// This waits for an equal request that has not been committed yet.
	tag, err := tx.Exec(ctx, `INSERT INTO idempotency_keys (merchant_id, key, request_hash, payment_id, refund_id) VALUES ($1, $2, $3, $4, $5) ON CONFLICT DO NOTHING`,
		k.MerchantID, k.Key, k.Hash, paymentID, f.ID)
	if err != nil {
		return nil, nil, err
	}
	if tag.RowsAffected() == 0 {
		answer, err = r.RepeatRefund(ctx, tx, k)
		if answer == nil && err == nil {
			err = ErrInProgress // the key was just deleted, so the next try is a new request
		}
		return answer, nil, err
	}
	p, now, err := read(ctx, tx, paymentID, forUpdate)
	if err != nil {
		return nil, nil, err
	}
	if err := p.startRefund(f, now); err != nil {
		return nil, nil, err
	}
	_, err = tx.Exec(ctx, `INSERT INTO refunds (id, attempt_id, amount_idr, status, reference_id, provider_key, provider_refund_id, provider_code, created_at)
		VALUES ($1, $2, $3, $4, $5, $6, '', '', $7)`, f.ID, f.AttemptID, f.AmountIDR, f.Status, f.ReferenceID, f.ProviderKey, f.CreatedAt)
	return nil, f, err
}

// RepeatRefund answers a request whose key is known. It returns nil if the key is
// new.
func (r Rules) RepeatRefund(ctx context.Context, tx pgx.Tx, k Key) (*paymentv1.CreateRefundResponse, error) {
	var paymentID string
	var refundID *string
	var hash, stored []byte
	err := tx.QueryRow(ctx, `SELECT payment_id, refund_id, request_hash, answer FROM idempotency_keys WHERE merchant_id = $1 AND key = $2`, k.MerchantID, k.Key).
		Scan(&paymentID, &refundID, &hash, &stored)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if refundID == nil || !bytes.Equal(hash, k.Hash) {
		return nil, ErrKeyReused
	}
	if stored != nil {
		return replayRefund(stored)
	}
	p, now, err := read(ctx, tx, paymentID, forUpdate)
	if err != nil {
		return nil, err
	}
	i := slices.IndexFunc(p.Refunds, func(f *Refund) bool { return f.ID == *refundID })
	f := p.Refunds[i] // the foreign key says that it is there
	if f.Status == RefundSending {
		if now.Before(f.CreatedAt.Add(r.SendTimeout)) {
			return nil, ErrInProgress
		}
		// The process that sent it is gone. It may have reached the provider, so
		// it is never sent again.
		if err := r.RecordRefunds(ctx, tx, p.ID, RefundAnswer{ReferenceID: f.ReferenceID, Status: RefundUnknown}); err != nil {
			return nil, err
		}
	}
	return storeRefundAnswer(ctx, tx, k, f.ID)
}

// FinishRefund records what the provider answered and returns the answer for the
// merchant.
func (r Rules) FinishRefund(ctx context.Context, tx pgx.Tx, k Key, paymentID, refundID string, ans RefundAnswer) (*paymentv1.CreateRefundResponse, error) {
	if err := r.RecordRefunds(ctx, tx, paymentID, ans); err != nil {
		return nil, err
	}
	return storeRefundAnswer(ctx, tx, k, refundID)
}

// RecordRefunds applies what a provider answered about the refunds of a payment.
func (r Rules) RecordRefunds(ctx context.Context, tx pgx.Tx, paymentID string, answers ...RefundAnswer) error {
	p, _, err := read(ctx, tx, paymentID, forUpdate)
	if err != nil {
		return err
	}
	for _, ans := range answers {
		i := slices.IndexFunc(p.Refunds, func(f *Refund) bool { return f.ReferenceID == ans.ReferenceID })
		if i < 0 {
			// shortcut: a refund that somebody made at the provider does not lower our
			// limit. Xendit refuses what is too much. Count it before DOKU, which does not.
			slog.WarnContext(ctx, "the provider has a refund that is not ours", "provider_refund_id", ans.ProviderRefundID)
			continue
		}
		f := p.Refunds[i]
		ctx := telemetry.With(telemetry.With(ctx, "attempt_id", f.AttemptID), "refund_id", f.ID)
		before := *f
		if !f.record(ans) {
			slog.WarnContext(ctx, "refused a refund status change", "from", f.Status, "to", ans.Status)
		}
		if ans.ProviderRefundID != "" && (ans.ProviderRefundID != f.ProviderRefundID || ans.AmountIDR != f.AmountIDR) {
			slog.ErrorContext(ctx, "the provider refunded something else than we asked for", "provider_refund_id", ans.ProviderRefundID, "amount_idr", ans.AmountIDR)
		}
		if *f == before {
			continue
		}
		if f.Status != before.Status {
			level := slog.LevelInfo
			if before.Status == RefundFailed {
				level = slog.LevelWarn // its amount was free for another refund
			}
			slog.Log(ctx, level, "refund changed", "from", before.Status, "to", f.Status, "code", f.ProviderCode)
		}
		if _, err := tx.Exec(ctx, `UPDATE refunds SET status = $2, provider_refund_id = $3, provider_code = $4 WHERE id = $1`, f.ID, f.Status, f.ProviderRefundID, f.ProviderCode); err != nil {
			return err
		}
	}
	return nil
}

// FindRefunded returns the payment with the refund that has this reference, or
// ErrNotFound.
func FindRefunded(ctx context.Context, db *pgxpool.Pool, provider, referenceID string) (*Payment, *Attempt, error) {
	var paymentID, attemptID string
	err := db.QueryRow(ctx, `SELECT payment_id, a.id FROM refunds f JOIN attempts a ON a.id = attempt_id WHERE f.reference_id = $1 AND provider = $2`, referenceID, provider).Scan(&paymentID, &attemptID)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil, ErrNotFound
	}
	if err != nil {
		return nil, nil, err
	}
	p, err := GetAny(ctx, db, paymentID)
	if err != nil {
		return nil, nil, err
	}
	a, err := p.Refundable(attemptID)
	return p, a, err
}

// storeRefundAnswer keeps the first answer. If there is one already, it returns
// that.
func storeRefundAnswer(ctx context.Context, tx pgx.Tx, k Key, refundID string) (*paymentv1.CreateRefundResponse, error) {
	f, err := scanRefund(tx.QueryRow(ctx, `SELECT `+refundColumns+` FROM refunds WHERE id = $1`, refundID))
	if err != nil {
		return nil, err
	}
	b, err := proto.Marshal(f.Proto())
	if err != nil {
		return nil, err
	}
	first, b, err := keepAnswer(ctx, tx, k, b)
	if err != nil {
		return nil, err
	}
	if first {
		return &paymentv1.CreateRefundResponse{Refund: f.Proto()}, nil
	}
	return replayRefund(b)
}

func replayRefund(stored []byte) (*paymentv1.CreateRefundResponse, error) {
	f := &paymentv1.Refund{}
	return &paymentv1.CreateRefundResponse{Refund: f, Replayed: true}, proto.Unmarshal(stored, f)
}

const refundColumns = "id, attempt_id, amount_idr, status, reference_id, provider_key, provider_refund_id, provider_code, created_at"

func scanRefund(row pgx.Row) (*Refund, error) {
	f := &Refund{}
	return f, row.Scan(&f.ID, &f.AttemptID, &f.AmountIDR, &f.Status, &f.ReferenceID, &f.ProviderKey, &f.ProviderRefundID, &f.ProviderCode, &f.CreatedAt)
}

// readRefunds fills in the refunds of payments that have their attempts.
func readRefunds(ctx context.Context, tx pgx.Tx, payments ...*Payment) error {
	byAttempt := map[string]*Payment{}
	for _, p := range payments {
		for _, a := range p.Attempts {
			byAttempt[a.ID] = p
		}
	}
	rows, _ := tx.Query(ctx, `SELECT `+refundColumns+` FROM refunds WHERE attempt_id = ANY($1) ORDER BY id`, slices.Collect(maps.Keys(byAttempt)))
	refunds, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (*Refund, error) { return scanRefund(row) })
	for _, f := range refunds {
		p := byAttempt[f.AttemptID]
		p.Refunds = append(p.Refunds, f)
	}
	return err
}

func (f *Refund) Proto() *paymentv1.Refund {
	return &paymentv1.Refund{
		Id: f.ID, AttemptId: f.AttemptID, AmountIdr: f.AmountIDR, CreatedAt: timestamppb.New(f.CreatedAt),
		Status: paymentv1.RefundStatus(paymentv1.RefundStatus_value["REFUND_STATUS_"+string(f.Status)]),
	}
}
