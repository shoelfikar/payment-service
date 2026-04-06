package payment

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Lookup is an attempt whose result must be looked up at its provider.
type Lookup struct {
	PaymentID, AttemptID, ReferenceID, Provider, Method string
	Status                                              AttemptStatus
	// Traceparent is the trace that made the payment.
	Traceparent string
	// Waiting is true while the customer may still wait for a code. After that,
	// lookups only repeat every minute for a day.
	Waiting bool
}

// ClaimLookup returns the attempt that waits longest, or nil if none is due.
// Pending attempts come last, because their customers already have a code.
// Record sets the time of the next lookup. If the process dies before that,
// the attempt is due again after a minute.
func ClaimLookup(ctx context.Context, db *pgxpool.Pool) (*Lookup, error) {
	l := &Lookup{}
	err := db.QueryRow(ctx, `UPDATE attempts SET next_lookup_at = clock_timestamp() + interval '1 minute'
		WHERE id = (SELECT id FROM attempts WHERE next_lookup_at <= clock_timestamp() ORDER BY status = 'PENDING', next_lookup_at LIMIT 1 FOR UPDATE SKIP LOCKED)
		RETURNING payment_id, id, reference_id, provider, method, status, (SELECT traceparent FROM payments WHERE id = payment_id),
			status <> 'PENDING' AND created_at > clock_timestamp() - interval '10 minutes'`).
		Scan(&l.PaymentID, &l.AttemptID, &l.ReferenceID, &l.Provider, &l.Method, &l.Status, &l.Traceparent, &l.Waiting)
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
		return new(a.CreatedAt.Add(r.SendTimeout))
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

// lost returns the attempt that needs a replacement, because its result stayed
// unknown for too long. Attempts that never left us do not hide it. An OVO
// attempt has none: the customer may already see it on the phone.
func (r Rules) lost(p *Payment, now time.Time) *Attempt {
	for i := len(p.Attempts) - 1; i >= 0; i-- {
		a := p.Attempts[i]
		if a.Reason == NotSent {
			continue
		}
		if a.Status == Unknown && a.Method != ovo && !now.Before(a.UnknownAt.Add(r.ReplaceAfter)) {
			return a
		}
		break
	}
	return nil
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
	if a == nil || p.Status != StatusOpen || !now.Before(p.ExpiresAt) {
		return nil, "", nil
	}
	if provider == "" {
		return nil, a.Method, ErrNoProvider
	}
	return p, a.Method, r.add(ctx, tx, p, NewAttempt{Method: a.Method, Provider: provider, TTL: p.ExpiresAt.Sub(now)}, now)
}
