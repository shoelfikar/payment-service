package payment

import (
	"context"
	"errors"
	"log/slog"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/protobuf/types/known/timestamppb"

	commonv1 "github.com/shoelfikar/payment-shared/gen/common/v1"
	paymentv1 "github.com/shoelfikar/payment-shared/gen/payment/v1"
)

// Review is money that did not settle its payment.
type Review struct {
	ID, PaymentID, OrderReference string
	AttemptID, Method, Provider   string
	TransactionID                 string // our reference_id if the provider told none
	AmountIDR                     int64
	Reason                        string
	Status                        string
	PaidAt, CreatedAt             time.Time
	DoneAt                        *time.Time
	AdminID, Note                 string // empty if a full refund ended it
}

const (
	extraPayment = "EXTRA_PAYMENT"
	wrongAmount  = "WRONG_AMOUNT"
)

// ErrReviewDone means that nobody has to look at the money any more.
var ErrReviewDone = errors.New("the review is done already")

const reviewQuery = `SELECT r.id, payment_id, order_reference, attempt_id, method, r.provider, r.provider_transaction_id, r.amount_idr, reason, r.status, paid_at, r.created_at, done_at, admin_id, note
	FROM review_items r JOIN attempts a ON a.id = attempt_id JOIN payments p ON p.id = payment_id `

func scanReview(row pgx.CollectableRow) (*Review, error) {
	v := &Review{}
	return v, row.Scan(&v.ID, &v.PaymentID, &v.OrderReference, &v.AttemptID, &v.Method, &v.Provider, &v.TransactionID, &v.AmountIDR, &v.Reason, &v.Status, &v.PaidAt, &v.CreatedAt, &v.DoneAt, &v.AdminID, &v.Note)
}

// ListReviews returns up to limit reviews, newest first, and whether there are
// more. An empty status matches both, and after is the ID of the last review of
// the page before.
func ListReviews(ctx context.Context, db *pgxpool.Pool, status, after string, limit int) (page []*Review, more bool, err error) {
	var last *string
	if after != "" {
		if _, err := uuid.Parse(after); err != nil {
			return nil, false, ErrNotFound
		}
		last = &after
	}
	rows, _ := db.Query(ctx, reviewQuery+`WHERE ($1 = '' OR r.status = $1) AND ($2::uuid IS NULL OR r.id < $2) ORDER BY r.id DESC LIMIT $3`, status, last, limit+1)
	page, err = pgx.CollectRows(rows, scanReview)
	if more = len(page) > limit; more {
		page = page[:limit]
	}
	return page, more, err
}

// GetReview returns one review.
func GetReview(ctx context.Context, db *pgxpool.Pool, id string) (*Review, error) {
	if _, err := uuid.Parse(id); err != nil {
		return nil, ErrNotFound
	}
	rows, _ := db.Query(ctx, reviewQuery+`WHERE r.id = $1`, id)
	v, err := pgx.CollectExactlyOneRow(rows, scanReview)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	}
	return v, err
}

// CloseReview ends a review that exists, because an admin handled the money
// outside this system. It moves no money.
func CloseReview(ctx context.Context, db *pgxpool.Pool, id, adminID, note string) error {
	tag, err := db.Exec(ctx, `UPDATE review_items SET status = 'DONE', done_at = clock_timestamp(), admin_id = $2, note = $3 WHERE id = $1 AND status = 'OPEN'`, id, adminID, note)
	if err == nil && tag.RowsAffected() == 0 {
		return ErrReviewDone
	}
	return err
}

// closeRefunded ends the review of the money of an attempt when all of it went
// back. Another transaction with the same reference stays, because our refunds
// do not return that money.
func closeRefunded(ctx context.Context, tx pgx.Tx, attemptID string, now time.Time) error {
	tag, err := tx.Exec(ctx, `UPDATE review_items r SET status = 'DONE', done_at = $2 FROM attempts a
		WHERE a.id = $1 AND r.attempt_id = a.id AND r.status = 'OPEN' AND r.provider_transaction_id IN (a.provider_transaction_id, a.reference_id)
			AND (SELECT sum(amount_idr) FROM refunds WHERE attempt_id = a.id AND status = 'SUCCEEDED') >= r.amount_idr`, attemptID, now)
	if err == nil && tag.RowsAffected() > 0 {
		slog.InfoContext(ctx, "a full refund ended a review")
	}
	return err
}

// Proto returns the review as gateway-service gets it.
func (v *Review) Proto() *paymentv1.Review {
	out := &paymentv1.Review{
		Id: v.ID, PaymentId: v.PaymentID, OrderReference: v.OrderReference, AttemptId: v.AttemptID,
		Method:                commonv1.Method(commonv1.Method_value["METHOD_"+v.Method]),
		Provider:              commonv1.Provider(commonv1.Provider_value["PROVIDER_"+v.Provider]),
		ProviderTransactionId: v.TransactionID, AmountIdr: v.AmountIDR,
		Reason: paymentv1.ReviewReason(paymentv1.ReviewReason_value["REVIEW_REASON_"+v.Reason]),
		PaidAt: timestamppb.New(v.PaidAt), CreatedAt: timestamppb.New(v.CreatedAt),
		Status:  paymentv1.ReviewStatus(paymentv1.ReviewStatus_value["REVIEW_STATUS_"+v.Status]),
		AdminId: v.AdminID, Note: v.Note,
	}
	if v.DoneAt != nil {
		out.DoneAt = timestamppb.New(*v.DoneAt)
	}
	return out
}
