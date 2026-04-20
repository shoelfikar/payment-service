package payment

import (
	"context"
	"crypto/rand"
	"errors"
	"log/slog"
	"maps"
	"slices"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.opentelemetry.io/otel/propagation"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	commonv1 "github.com/shoelfikar/payment-shared/gen/common/v1"
	paymentv1 "github.com/shoelfikar/payment-shared/gen/payment/v1"
	"github.com/shoelfikar/payment-shared/kit/events"
)

var (
	ErrNotFound           = errors.New("payment not found")
	ErrOrderReferenceUsed = errors.New("order reference already has a payment")
)

// New is a payment that does not exist yet.
type New struct {
	ID, MerchantID, OrderReference string
	AmountIDR                      int64
	Attempt                        NewAttempt
}

// NewAttempt is one try to get a payment paid. TTL is how long the customer can
// pay it at the provider.
type NewAttempt struct {
	Method, Provider string
	TTL              time.Duration
}

// All functions below work inside tx, so a caller can store more with them.
// Call the provider only after tx has been committed.

// Create stores a payment with its first attempt.
func (r Rules) Create(ctx context.Context, tx pgx.Tx, n New) (*Payment, error) {
	now, err := clock(ctx, tx)
	if err != nil {
		return nil, err
	}
	p := &Payment{
		ID: n.ID, MerchantID: n.MerchantID, OrderReference: n.OrderReference, AmountIDR: n.AmountIDR,
		Status: StatusOpen, CheckoutToken: rand.Text(), CreatedAt: now, ExpiresAt: now.Add(r.PaymentTTL),
	}
	header := propagation.MapCarrier{}
	propagation.TraceContext{}.Inject(ctx, header)
	tag, err := tx.Exec(ctx, `INSERT INTO payments (id, merchant_id, order_reference, amount_idr, status, checkout_token, created_at, expires_at, traceparent)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9) ON CONFLICT (merchant_id, order_reference) DO NOTHING`,
		p.ID, p.MerchantID, p.OrderReference, p.AmountIDR, p.Status, p.CheckoutToken, p.CreatedAt, p.ExpiresAt, header["traceparent"])
	if err != nil {
		return nil, err
	}
	if tag.RowsAffected() == 0 {
		return nil, ErrOrderReferenceUsed
	}
	return p, r.add(ctx, tx, p, n.Attempt, now)
}

// AddAttempt stores another attempt, or returns ErrNotOpen, ErrLocked or
// ErrTooManyAttempts.
func (r Rules) AddAttempt(ctx context.Context, tx pgx.Tx, paymentID string, n NewAttempt) (*Payment, error) {
	p, now, err := read(ctx, tx, paymentID, forUpdate)
	if err != nil {
		return nil, err
	}
	return p, r.add(ctx, tx, p, n, now)
}

func (r Rules) add(ctx context.Context, tx pgx.Tx, p *Payment, n NewAttempt, now time.Time) error {
	a := &Attempt{ID: uuid.NewV7().String(), Method: n.Method, Provider: n.Provider, ReferenceID: rand.Text(), ProviderKey: rand.Text(), ExpiresAt: now.Add(n.TTL)}
	if err := r.start(p, a, now); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `INSERT INTO attempts (id, payment_id, number, method, provider, reference_id, provider_key, status, not_created_reason, provider_transaction_id, created_at, expires_at, next_lookup_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, '', '', $9, $10, $11)`,
		a.ID, p.ID, len(p.Attempts), a.Method, a.Provider, a.ReferenceID, a.ProviderKey, a.Status, a.CreatedAt, a.ExpiresAt, a.NextLookup); err != nil {
		return err
	}
	return savePayment(ctx, tx, p)
}

// Record applies what a provider answered about an attempt. An answer that is
// too old for the current status changes nothing. If the money settles the
// payment, the event for the merchant is stored too. The caller puts the IDs of
// the payment and the attempt in ctx for the log.
func (r Rules) Record(ctx context.Context, tx pgx.Tx, referenceID string, ans Answer) (*Payment, error) {
	var paymentID string
	err := tx.QueryRow(ctx, `SELECT payment_id FROM attempts WHERE reference_id = $1`, referenceID).Scan(&paymentID)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	p, now, err := read(ctx, tx, paymentID, forUpdate)
	if err != nil {
		return nil, err
	}
	var a *Attempt
	for _, a = range p.Attempts {
		if a.ReferenceID == referenceID {
			break
		}
	}
	before := *a
	res := r.record(p, a, ans, now)
	a.NextLookup = r.nextLookup(a, now)
	if res.refused {
		slog.WarnContext(ctx, "refused a status change", "from", a.Status, "to", ans.Status, "reason", ans.Reason)
	}
	if a.Status != before.Status {
		slog.InfoContext(ctx, "attempt changed", "from", before.Status, "to", a.Status, "payment", p.Status)
	}
	if *a != before {
		var instruction []byte
		if a.Instruction != nil {
			if instruction, err = protojson.Marshal(a.Instruction); err != nil {
				return nil, err
			}
		}
		if _, err := tx.Exec(ctx, `UPDATE attempts SET status = $2, not_created_reason = $3, provider_transaction_id = $4, instruction = $5, unknown_at = $6, next_lookup_at = $7, expires_at = $8, paid_idr = $9 WHERE id = $1`,
			a.ID, a.Status, a.Reason, a.TransactionID, instruction, a.UnknownAt, a.NextLookup, a.ExpiresAt, a.PaidIDR); err != nil {
			return nil, err
		}
		if err := savePayment(ctx, tx, p); err != nil {
			return nil, err
		}
	}
	if v := res.review; v != nil {
		tag, err := tx.Exec(ctx, `INSERT INTO review_items (id, attempt_id, provider, provider_transaction_id, amount_idr, reason, paid_at, created_at)
			VALUES ($1, $2, $3, $4, $5, $6, $7, $8) ON CONFLICT (provider, provider_transaction_id) DO NOTHING`,
			uuid.NewV7().String(), a.ID, a.Provider, v.TransactionID, v.AmountIDR, v.Reason, v.PaidAt, v.CreatedAt)
		if err != nil {
			return nil, err
		}
		if tag.RowsAffected() > 0 {
			slog.WarnContext(ctx, "money needs a review", "reason", v.Reason)
		}
	}
	if res.settled {
		// The ID is the same for every try, so a payment is never announced twice.
		e := &paymentv1.PaymentEvent{
			EventId: p.ID + ".paid", PaymentId: p.ID, MerchantId: p.MerchantID, OccurredAt: timestamppb.New(now),
			Kind: &paymentv1.PaymentEvent_Paid{Paid: &paymentv1.PaymentPaid{OrderReference: p.OrderReference, AmountIdr: p.AmountIDR}},
		}
		value, err := proto.Marshal(e)
		if err != nil {
			return nil, err
		}
		if err := events.Write(ctx, tx, events.Event{ID: e.EventId, Topic: events.PaymentEvents, Key: p.ID, Value: value}); err != nil {
			return nil, err
		}
	}
	return p, nil
}

// Abandoned returns up to limit payments that Expire would end. Its conditions
// are those of Rules.expire.
func (r Rules) Abandoned(ctx context.Context, db *pgxpool.Pool, limit int) ([]string, error) {
	rows, _ := db.Query(ctx, `SELECT id::text FROM payments WHERE status = 'OPEN' AND expires_at <= clock_timestamp() AND NOT EXISTS (
			SELECT FROM attempts WHERE payment_id = payments.id AND attempts.status IN ('SENDING', 'UNKNOWN', 'PENDING') AND attempts.expires_at + $1::interval > clock_timestamp())
		ORDER BY expires_at LIMIT $2`, r.Grace, limit)
	return pgx.CollectRows(rows, pgx.RowTo[string])
}

// Expire ends the payment if its time is over and no attempt can still be paid.
func (r Rules) Expire(ctx context.Context, tx pgx.Tx, paymentID string) (*Payment, error) {
	p, now, err := read(ctx, tx, paymentID, forUpdate)
	if err != nil {
		return nil, err
	}
	r.expire(p, now)
	return p, savePayment(ctx, tx, p)
}

func savePayment(ctx context.Context, tx pgx.Tx, p *Payment) error {
	_, err := tx.Exec(ctx, `UPDATE payments SET status = $2, locked_until = $3 WHERE id = $1`, p.ID, p.Status, p.LockedUntil)
	return err
}

// Get returns a payment of the merchant.
func Get(ctx context.Context, db *pgxpool.Pool, merchantID, id string) (*Payment, error) {
	p, err := GetAny(ctx, db, id)
	if err == nil && p.MerchantID != merchantID {
		return nil, ErrNotFound
	}
	return p, err
}

// GetAny returns a payment of any merchant.
func GetAny(ctx context.Context, db *pgxpool.Pool, id string) (p *Payment, err error) {
	if _, err := uuid.Parse(id); err != nil {
		return nil, ErrNotFound
	}
	// Both queries see the same moment, so a paid attempt never comes with a
	// payment that is still open.
	err = pgx.BeginTxFunc(ctx, db, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly}, func(tx pgx.Tx) error {
		p, _, err = read(ctx, tx, id, "")
		return err
	})
	return p, err
}

// Filter chooses payments. An empty field matches everything.
type Filter struct {
	Status           Status
	Method, Provider string // one attempt must match both
	After            string // the ID of the last payment of the page before
}

// List returns up to limit payments, newest first, and whether there are more.
func List(ctx context.Context, db *pgxpool.Pool, f Filter, limit int) (page []*Payment, more bool, err error) {
	var after *string
	if f.After != "" {
		if _, err := uuid.Parse(f.After); err != nil {
			return nil, false, ErrNotFound
		}
		after = &f.After
	}
	err = pgx.BeginTxFunc(ctx, db, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly}, func(tx pgx.Tx) error {
		// The IDs are UUIDv7, so their order is that of creation.
		// shortcut: a rare filter reads the whole table. Add an index when the
		// list gets slow.
		rows, _ := tx.Query(ctx, `SELECT `+paymentColumns+` FROM payments
			WHERE ($1 = '' OR status = $1) AND ($2::uuid IS NULL OR id < $2)
				AND (($3 = '' AND $4 = '') OR EXISTS (SELECT FROM attempts WHERE payment_id = payments.id AND ($3 = '' OR method = $3) AND ($4 = '' OR provider = $4)))
			ORDER BY id DESC LIMIT $5`, string(f.Status), after, f.Method, f.Provider, limit+1)
		var err error
		page, err = pgx.CollectRows(rows, func(row pgx.CollectableRow) (*Payment, error) {
			p := &Payment{}
			return p, row.Scan(p.columns()...)
		})
		if err != nil {
			return err
		}
		if more = len(page) > limit; more {
			page = page[:limit]
		}
		return readAttempts(ctx, tx, page...)
	})
	return page, more, err
}

// GetByToken returns the payment of a payment page.
func GetByToken(ctx context.Context, db *pgxpool.Pool, token string) (p *Payment, err error) {
	err = pgx.BeginTxFunc(ctx, db, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly}, func(tx pgx.Tx) error {
		var id string
		err := tx.QueryRow(ctx, `SELECT id FROM payments WHERE checkout_token = $1`, token).Scan(&id)
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrNotFound
		}
		if err != nil {
			return err
		}
		p, _, err = read(ctx, tx, id, "")
		return err
	})
	return p, err
}

// forUpdate makes other transactions wait for this one.
const forUpdate = " FOR UPDATE"

func read(ctx context.Context, tx pgx.Tx, id, lock string) (*Payment, time.Time, error) {
	p := &Payment{}
	err := tx.QueryRow(ctx, `SELECT `+paymentColumns+` FROM payments WHERE id = $1`+lock, id).Scan(p.columns()...)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, time.Time{}, ErrNotFound
	}
	if err != nil {
		return nil, time.Time{}, err
	}
	// These come after the lock, or they could be from before the wait.
	if err := readAttempts(ctx, tx, p); err != nil {
		return nil, time.Time{}, err
	}
	now, err := clock(ctx, tx)
	return p, now, err
}

const paymentColumns = "id, merchant_id, order_reference, amount_idr, status, checkout_token, created_at, expires_at, locked_until, traceparent"

// columns has a place for each of paymentColumns.
func (p *Payment) columns() []any {
	return []any{&p.ID, &p.MerchantID, &p.OrderReference, &p.AmountIDR, &p.Status, &p.CheckoutToken, &p.CreatedAt, &p.ExpiresAt, &p.LockedUntil, &p.Traceparent}
}

// readAttempts fills in the attempts of the payments and their refunds.
func readAttempts(ctx context.Context, tx pgx.Tx, payments ...*Payment) error {
	byID := map[string]*Payment{}
	for _, p := range payments {
		byID[p.ID] = p
	}
	rows, err := tx.Query(ctx, `SELECT payment_id, id, method, provider, reference_id, provider_key, status, not_created_reason, provider_transaction_id, instruction, created_at, expires_at, unknown_at, resent_at, next_lookup_at, paid_idr,
			EXISTS (SELECT FROM review_items r WHERE attempt_id = attempts.id AND r.note <> '' AND r.provider_transaction_id IN (attempts.provider_transaction_id, attempts.reference_id))
		FROM attempts WHERE payment_id = ANY($1) ORDER BY number`, slices.Collect(maps.Keys(byID)))
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		a := &Attempt{}
		var paymentID string
		var instruction []byte
		if err := rows.Scan(&paymentID, &a.ID, &a.Method, &a.Provider, &a.ReferenceID, &a.ProviderKey, &a.Status, &a.Reason, &a.TransactionID, &instruction, &a.CreatedAt, &a.ExpiresAt, &a.UnknownAt, &a.ResentAt, &a.NextLookup, &a.PaidIDR, &a.HandledOutside); err != nil {
			return err
		}
		if instruction != nil {
			a.Instruction = &commonv1.Instruction{}
			if err := protojson.Unmarshal(instruction, a.Instruction); err != nil {
				return err
			}
		}
		byID[paymentID].Attempts = append(byID[paymentID].Attempts, a)
	}
	if err := rows.Err(); err != nil {
		return err
	}
	return readRefunds(ctx, tx, payments...)
}

// clock is the time in Postgres, because the clocks of servers can differ.
func clock(ctx context.Context, tx pgx.Tx) (now time.Time, err error) {
	err = tx.QueryRow(ctx, `SELECT clock_timestamp()`).Scan(&now)
	return now, err
}
