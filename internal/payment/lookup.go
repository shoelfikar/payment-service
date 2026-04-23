package payment

import (
	"context"
	"errors"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Lookup is an attempt whose result must be looked up at its provider.
type Lookup struct {
	PaymentID, AttemptID, ReferenceID, Provider, Method string
	// TransactionID is empty until the provider tells it.
	TransactionID string
	Status        AttemptStatus
	ExpiresAt     time.Time
	// Traceparent is the trace that made the payment.
	Traceparent string
	// HasCode is true if the customer can already pay. OVO shows the payment on
	// the phone and never has a code.
	HasCode bool
	// Waiting is true while the customer may still wait for a code. After that,
	// lookups only repeat every minute for a day.
	Waiting bool
}

// ClaimLookup returns the attempt that waits longest, or nil if none is due.
// Pending attempts come last, because most of their customers have a code.
// Record sets the time of the next lookup. If the process dies before that,
// the attempt is due again after a minute.
func ClaimLookup(ctx context.Context, db *pgxpool.Pool) (*Lookup, error) {
	l := &Lookup{}
	err := db.QueryRow(ctx, `UPDATE attempts SET next_lookup_at = clock_timestamp() + interval '1 minute'
		WHERE id = (SELECT id FROM attempts WHERE next_lookup_at <= clock_timestamp() ORDER BY status = 'PENDING', next_lookup_at LIMIT 1 FOR UPDATE SKIP LOCKED)
		RETURNING payment_id, id, reference_id, provider_transaction_id, provider, method, status, expires_at, (SELECT traceparent FROM payments WHERE id = payment_id),
			status = 'PENDING' AND (instruction IS NOT NULL OR method = 'OVO'), created_at > clock_timestamp() - interval '10 minutes'`).
		Scan(&l.PaymentID, &l.AttemptID, &l.ReferenceID, &l.TransactionID, &l.Provider, &l.Method, &l.Status, &l.ExpiresAt, &l.Traceparent, &l.HasCode, &l.Waiting)
	l.Waiting = l.Waiting && !l.HasCode
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	return l, err
}

// nextLookup is nil when nobody has to ask the provider.
func (r Rules) nextLookup(a *Attempt, now time.Time) *time.Time {
	switch a.Status {
	case Sending:
		// By then the process that sent it is gone.
		return new(a.CreatedAt.Add(r.sendTimeout(a)))
	case Unknown:
		// The customer is waiting, so the first lookups come fast.
		for d := time.Second; d < r.ReplaceAfter; d *= 2 {
			if t := a.UnknownAt.Add(d); now.Before(t) {
				return &t
			}
		}
		if t := a.UnknownAt.Add(r.ReplaceAfter); now.Before(t) {
			return &t
		}
	case Pending:
	default:
		return nil
	}
	switch {
	case now.Before(a.ExpiresAt):
		return new(now.Add(time.Minute))
	case now.Before(a.ExpiresAt.Add(r.Grace)):
		return new(now.Add(time.Hour))
	}
	return new(now.Add(24 * time.Hour))
}

// last returns the newest attempt that left us, if the customer still waits for
// its code. An OVO attempt has none: the customer may already see it on the
// phone.
func last(p *Payment, now time.Time) *Attempt {
	if p.Status != StatusOpen || !now.Before(p.ExpiresAt) {
		return nil
	}
	for _, a := range slices.Backward(p.Attempts) {
		if a.Reason == NotSent {
			continue
		}
		if a.Method != ovo && a.Instruction == nil {
			return a
		}
		break
	}
	return nil
}

// lost returns the attempt that needs a replacement, because its result stayed
// unknown for too long, or because the provider has the payment but does not
// tell its code.
func (r Rules) lost(p *Payment, now time.Time) *Attempt {
	a := last(p, now)
	if a != nil && (a.Status == Pending || a.Status == Unknown && !now.Before(a.UnknownAt.Add(r.ReplaceAfter))) {
		return a
	}
	return nil
}

// Resend returns the attempt whose create the caller must send again after tx
// is committed, or nil. Only Midtrans needs it, and only once: a search there
// finds a payment by QRIS without its code, but the same create returns it. The
// search has found the payment, so the first create is over. Both at the same
// time could make two payments.
func (r Rules) Resend(ctx context.Context, tx pgx.Tx, paymentID string) (*Payment, *Attempt, error) {
	p, now, err := read(ctx, tx, paymentID, forUpdate)
	if err != nil {
		return nil, nil, err
	}
	a := last(p, now)
	if a == nil || a.Status != Pending || a.Provider != "MIDTRANS" || a.Method != "QRIS" || a.ResentAt != nil || !now.Before(a.CreatedAt.Add(r.ResendWithin)) {
		return p, nil, nil
	}
	a.ResentAt = &now
	_, err = tx.Exec(ctx, `UPDATE attempts SET resent_at = $2 WHERE id = $1`, a.ID, now)
	return p, a, err
}

// Replace adds an attempt if the last one is lost. The caller must send it
// after tx is committed. It returns nil if nothing is lost. Without a provider
// it returns ErrNoProvider and the method that needs one.
func (r Rules) Replace(ctx context.Context, tx pgx.Tx, paymentID, provider string) (p *Payment, method string, err error) {
	p, now, err := read(ctx, tx, paymentID, forUpdate)
	if err != nil {
		return nil, "", err
	}
	a := r.lost(p, now)
	if a == nil {
		return nil, "", nil
	}
	if provider == "" {
		return nil, a.Method, ErrNoProvider
	}
	return p, a.Method, r.add(ctx, tx, p, NewAttempt{Method: a.Method, Provider: provider, TTL: p.ExpiresAt.Sub(now)}, now)
}
