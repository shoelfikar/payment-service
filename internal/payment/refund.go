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

	commonv1 "github.com/shoelfikar/payment-shared/gen/common/v1"
	paymentv1 "github.com/shoelfikar/payment-shared/gen/payment/v1"
	"github.com/shoelfikar/payment-shared/kit/support"
	"github.com/shoelfikar/payment-shared/kit/telemetry"
)

type RefundStatus string

const (
	RefundSending     RefundStatus = "SENDING"
	RefundUnknown     RefundStatus = "UNKNOWN"
	RefundPending     RefundStatus = "PENDING"
	RefundNeedsReview RefundStatus = "NEEDS_REVIEW"
	RefundSucceeded   RefundStatus = "SUCCEEDED"
	RefundFailed      RefundStatus = "FAILED"
)

// refundMoves lists the statuses that can follow a status. A failed refund can
// still turn up at the provider.
var refundMoves = map[RefundStatus][]RefundStatus{
	RefundSending:     {RefundUnknown, RefundPending, RefundSucceeded, RefundFailed},
	RefundUnknown:     {RefundPending, RefundSucceeded, RefundFailed, RefundNeedsReview},
	RefundPending:     {RefundSucceeded, RefundFailed},
	RefundNeedsReview: {RefundPending, RefundSucceeded, RefundFailed},
	RefundFailed:      {RefundPending, RefundSucceeded},
}

// misleading has the refusals that a provider also sends for a refund that it
// made. Only its list tells whether they are true.
var misleading = []string{"REFUND_IN_PROGRESS", "INELIGIBLE_TRANSACTION"}

const (
	// listedAfter is when a refund that exists must be in the list. It is longer
	// than SendTimeout and reading the list together, so an old list cannot tell
	// us that a refund is missing which was sent meanwhile.
	listedAfter = time.Minute
	// reviewAfter is when a refund that the list does not have needs an admin.
	reviewAfter = 24 * time.Hour
)

var (
	ErrNotRefundable     = errors.New("nothing here can be refunded")
	ErrAttemptIDRequired = errors.New("several attempts are paid, so choose one")
	ErrRefundInProgress  = errors.New("another refund of the attempt is not finished")
	ErrRefundNotInReview = errors.New("the refund does not wait for an admin")
	ErrHandledOutside    = errors.New("an admin handled this money outside the system")
)

// TooLargeError means that a refund is larger than what is left.
type TooLargeError struct{ LeftIDR int64 }

func (e TooLargeError) Error() string { return fmt.Sprintf("only %d can be refunded", e.LeftIDR) }

// FullRefundOnlyError means that the provider only returns the whole amount.
type FullRefundOnlyError struct{ LeftIDR int64 }

func (e FullRefundOnlyError) Error() string {
	return fmt.Sprintf("only the whole amount of %d can be refunded", e.LeftIDR)
}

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
	NextLookup   *time.Time // nil when the refund is done
	Decision     *RefundDecision
}

// RefundDecision is how an admin ended a refund.
type RefundDecision struct {
	AdminID, Note string
	Status        RefundStatus
	CreatedAt     time.Time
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

// left returns the money of a paid attempt that did not go back, and whether a
// refund of it is not finished.
func (p *Payment) left(a *Attempt) (amountIDR int64, active bool) {
	amountIDR = a.PaidIDR
	for _, f := range p.Refunds {
		if f.AttemptID == a.ID && f.Status != RefundFailed {
			amountIDR -= f.AmountIDR
			active = active || f.Status != RefundSucceeded
		}
	}
	return max(amountIDR, 0), active
}

// startRefund adds a refund that is about to be sent.
func (p *Payment) startRefund(f *Refund, now time.Time, sendTimeout time.Duration) error {
	a, err := p.Refundable(f.AttemptID)
	if err != nil {
		return err
	}
	left, active := p.left(a)
	switch {
	case a.HandledOutside:
		return ErrHandledOutside
	case active:
		return ErrRefundInProgress
	case f.AmountIDR > left:
		return TooLargeError{left}
	case f.AmountIDR < left && !support.PartialRefunds(
		commonv1.Provider(commonv1.Provider_value["PROVIDER_"+a.Provider]), commonv1.Method(commonv1.Method_value["METHOD_"+a.Method])):
		return FullRefundOnlyError{left}
	}
	f.Status, f.CreatedAt = RefundSending, now
	f.NextLookup = new(now.Add(sendTimeout))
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

// Missing returns the status of a refund that is not in the list of the provider.
func (f *Refund) Missing(now time.Time) RefundStatus {
	age := now.Sub(f.CreatedAt)
	switch {
	case f.Status != RefundUnknown:
	case slices.Contains(misleading, f.ProviderCode) && age >= listedAfter:
		return RefundFailed
	case age >= reviewAfter:
		return RefundNeedsReview
	}
	return f.Status
}

// BeginRefund decides what a refund request does. It returns either the answer,
// or a refund that the caller must send once after tx is committed. Read the
// refunds at the provider before a new one, see RecordRefundList.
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
	if err := p.startRefund(f, now, r.SendTimeout); err != nil {
		return nil, nil, err
	}
	_, err = tx.Exec(ctx, `INSERT INTO refunds (id, attempt_id, amount_idr, status, reference_id, provider_key, provider_refund_id, provider_code, created_at, next_lookup_at)
		VALUES ($1, $2, $3, $4, $5, $6, '', '', $7, $8)`, f.ID, f.AttemptID, f.AmountIDR, f.Status, f.ReferenceID, f.ProviderKey, f.CreatedAt, f.NextLookup)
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
		if err := r.RecordRefund(ctx, tx, p.ID, RefundAnswer{ReferenceID: f.ReferenceID, Status: RefundUnknown}); err != nil {
			return nil, err
		}
	}
	return storeRefundAnswer(ctx, tx, k, f.ID)
}

// FinishRefund records what the provider answered and returns the answer for the
// merchant.
func (r Rules) FinishRefund(ctx context.Context, tx pgx.Tx, k Key, paymentID, refundID string, ans RefundAnswer) (*paymentv1.CreateRefundResponse, error) {
	if err := r.RecordRefund(ctx, tx, paymentID, ans); err != nil {
		return nil, err
	}
	return storeRefundAnswer(ctx, tx, k, refundID)
}

// RecordRefund applies what is known about one refund.
func (r Rules) RecordRefund(ctx context.Context, tx pgx.Tx, paymentID string, ans RefundAnswer) error {
	return r.recordRefunds(ctx, tx, paymentID, "", []RefundAnswer{ans})
}

// RecordRefundList applies the whole list that the provider has for an attempt.
// Refunds that are not in it change too, see Missing, so an incomplete list must
// never get here.
func (r Rules) RecordRefundList(ctx context.Context, tx pgx.Tx, paymentID, attemptID string, list []RefundAnswer) error {
	return r.recordRefunds(ctx, tx, paymentID, attemptID, list)
}

func (r Rules) recordRefunds(ctx context.Context, tx pgx.Tx, paymentID, listed string, answers []RefundAnswer) error {
	p, now, err := read(ctx, tx, paymentID, forUpdate)
	if err != nil {
		return err
	}
	missing := map[*Refund]bool{}
	for _, f := range p.Refunds {
		missing[f] = f.AttemptID == listed
	}
	for _, ans := range answers {
		i := slices.IndexFunc(p.Refunds, func(f *Refund) bool { return f.ReferenceID == ans.ReferenceID })
		if i < 0 {
			// shortcut: a refund that somebody made at the provider does not lower our
			// limit. The providers refuse what is too much, except that DOKU did not for
			// refunds at the same moment. Count it if somebody refunds there by hand.
			slog.WarnContext(ctx, "the provider has a refund that is not ours", "provider_refund_id", ans.ProviderRefundID)
			continue
		}
		f := p.Refunds[i]
		missing[f] = false
		if err := applyRefund(ctx, tx, f, ans, now); err != nil {
			return err
		}
	}
	for _, f := range p.Refunds {
		if status := f.Missing(now); missing[f] && status != f.Status {
			if err := applyRefund(ctx, tx, f, RefundAnswer{Status: status}, now); err != nil {
				return err
			}
		}
	}
	return nil
}

func applyRefund(ctx context.Context, tx pgx.Tx, f *Refund, ans RefundAnswer, now time.Time) error {
	ctx = telemetry.With(telemetry.With(ctx, "attempt_id", f.AttemptID), "refund_id", f.ID)
	before := *f
	if !f.record(ans) {
		slog.WarnContext(ctx, "refused a refund status change", "from", f.Status, "to", ans.Status)
	}
	if ans.ProviderRefundID != "" && (ans.ProviderRefundID != f.ProviderRefundID || ans.AmountIDR != f.AmountIDR) {
		slog.ErrorContext(ctx, "the provider refunded something else than we asked for", "provider_refund_id", ans.ProviderRefundID, "amount_idr", ans.AmountIDR)
	}
	switch {
	case f.Status == RefundSucceeded || f.Status == RefundFailed:
		f.NextLookup = nil
	case f.NextLookup == nil:
		f.NextLookup = &now // it came back
	}
	if *f == before {
		return nil
	}
	if f.Status != before.Status {
		level := slog.LevelInfo
		// An admin must look at it, or its amount was free for another refund.
		if f.Status == RefundNeedsReview || before.Status == RefundFailed {
			level = slog.LevelWarn
		}
		slog.Log(ctx, level, "refund changed", "from", before.Status, "to", f.Status, "code", f.ProviderCode)
	}
	return saveRefund(ctx, tx, f, now)
}

// DecideRefund ends a refund that waits for an admin. It moves no money.
func (r Rules) DecideRefund(ctx context.Context, tx pgx.Tx, paymentID, refundID string, d RefundDecision) (*Payment, error) {
	p, now, err := read(ctx, tx, paymentID, forUpdate)
	if err != nil {
		return nil, err
	}
	i := slices.IndexFunc(p.Refunds, func(f *Refund) bool { return f.ID == refundID })
	if i < 0 {
		return nil, ErrNotFound
	}
	f := p.Refunds[i]
	if f.Status != RefundNeedsReview {
		return nil, ErrRefundNotInReview
	}
	d.CreatedAt = now
	f.Status, f.NextLookup, f.Decision = d.Status, nil, &d
	if _, err := tx.Exec(ctx, `INSERT INTO refund_decisions (refund_id, admin_id, status, note, created_at) VALUES ($1, $2, $3, $4, $5)`, f.ID, d.AdminID, d.Status, d.Note, d.CreatedAt); err != nil {
		return nil, err
	}
	return p, saveRefund(ctx, tx, f, now)
}

func saveRefund(ctx context.Context, tx pgx.Tx, f *Refund, now time.Time) error {
	if _, err := tx.Exec(ctx, `UPDATE refunds SET status = $2, provider_refund_id = $3, provider_code = $4, next_lookup_at = $5 WHERE id = $1`, f.ID, f.Status, f.ProviderRefundID, f.ProviderCode, f.NextLookup); err != nil {
		return err
	}
	return closeRefunded(ctx, tx, f.AttemptID, now)
}

// RefundLookup is a refund whose result must be looked up at its provider.
type RefundLookup struct {
	PaymentID, RefundID string
	Waiting             bool // see Lookup
}

// ClaimRefundLookup returns the refund that waits longest, or nil if none is due.
// The time between two lookups doubles, up to an hour on the first day. If the
// process dies, the refund is due again at that time.
func ClaimRefundLookup(ctx context.Context, db *pgxpool.Pool) (*RefundLookup, error) {
	l := &RefundLookup{}
	err := db.QueryRow(ctx, `UPDATE refunds SET next_lookup_at = clock_timestamp() + greatest(interval '10 seconds',
			least(clock_timestamp() - created_at, CASE WHEN created_at > clock_timestamp() - $1::interval THEN interval '1 hour' ELSE interval '1 day' END))
		WHERE id = (SELECT id FROM refunds WHERE next_lookup_at <= clock_timestamp() ORDER BY next_lookup_at LIMIT 1 FOR UPDATE SKIP LOCKED)
		RETURNING id, (SELECT payment_id FROM attempts WHERE id = attempt_id), created_at > clock_timestamp() - interval '10 minutes'`, reviewAfter).
		Scan(&l.RefundID, &l.PaymentID, &l.Waiting)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	return l, err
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
	f, err := scanRefund(tx.QueryRow(ctx, selectRefunds+` WHERE f.id = $1`, refundID))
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

const selectRefunds = `SELECT f.id, attempt_id, amount_idr, f.status, reference_id, provider_key, provider_refund_id, provider_code, f.created_at, next_lookup_at,
	admin_id, d.status, note, d.created_at FROM refunds f LEFT JOIN refund_decisions d ON refund_id = f.id`

func scanRefund(row pgx.Row) (*Refund, error) {
	f := &Refund{}
	var admin, status, note *string
	var decided *time.Time
	err := row.Scan(&f.ID, &f.AttemptID, &f.AmountIDR, &f.Status, &f.ReferenceID, &f.ProviderKey, &f.ProviderRefundID, &f.ProviderCode, &f.CreatedAt, &f.NextLookup, &admin, &status, &note, &decided)
	if err == nil && admin != nil {
		f.Decision = &RefundDecision{AdminID: *admin, Status: RefundStatus(*status), Note: *note, CreatedAt: *decided}
	}
	return f, err
}

// readRefunds fills in the refunds of payments that have their attempts.
func readRefunds(ctx context.Context, tx pgx.Tx, payments ...*Payment) error {
	byAttempt := map[string]*Payment{}
	for _, p := range payments {
		for _, a := range p.Attempts {
			byAttempt[a.ID] = p
		}
	}
	rows, _ := tx.Query(ctx, selectRefunds+` WHERE attempt_id = ANY($1) ORDER BY f.id`, slices.Collect(maps.Keys(byAttempt)))
	refunds, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (*Refund, error) { return scanRefund(row) })
	for _, f := range refunds {
		p := byAttempt[f.AttemptID]
		p.Refunds = append(p.Refunds, f)
	}
	return err
}

func (f *Refund) Proto() *paymentv1.Refund {
	out := &paymentv1.Refund{
		Id: f.ID, AttemptId: f.AttemptID, AmountIdr: f.AmountIDR, CreatedAt: timestamppb.New(f.CreatedAt), Status: f.Status.proto(),
		ReferenceId: f.ReferenceID, ProviderRefundId: f.ProviderRefundID, ProviderCode: f.ProviderCode,
	}
	if d := f.Decision; d != nil {
		out.Decision = &paymentv1.RefundDecision{AdminId: d.AdminID, Status: d.Status.proto(), Note: d.Note, DecidedAt: timestamppb.New(d.CreatedAt)}
	}
	return out
}

func (s RefundStatus) proto() paymentv1.RefundStatus {
	return paymentv1.RefundStatus(paymentv1.RefundStatus_value["REFUND_STATUS_"+string(s)])
}
