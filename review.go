package main

import (
	"context"
	"log/slog"
	"strings"

	"github.com/jackc/pgx/v5"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	paymentv1 "github.com/shoelfikar/payment-shared/gen/payment/v1"
	"github.com/shoelfikar/payment-shared/kit/telemetry"

	"github.com/shoelfikar/payment-service/internal/payment"
)

func (s *service) AdminListReviews(ctx context.Context, r *paymentv1.AdminListReviewsRequest) (*paymentv1.AdminListReviewsResponse, error) {
	want := ""
	if v := r.GetStatus(); v != 0 {
		want = strings.TrimPrefix(v.String(), "REVIEW_STATUS_")
	}
	page, more, err := payment.ListReviews(ctx, s.db, want, r.GetAfterId(), pageSize)
	if err != nil {
		return nil, s.explain(ctx, "", "", err)
	}
	res := &paymentv1.AdminListReviewsResponse{More: more}
	for _, v := range page {
		res.Reviews = append(res.Reviews, v.Proto())
	}
	return res, nil
}

// AdminCloseReview ends a review whose money an admin handled elsewhere.
func (s *service) AdminCloseReview(ctx context.Context, r *paymentv1.AdminCloseReviewRequest) (*paymentv1.AdminCloseReviewResponse, error) {
	note := strings.TrimSpace(r.GetNote())
	if r.GetAdminId() == "" || note == "" {
		return nil, status.Error(codes.InvalidArgument, "the admin or the note is missing")
	}
	v, err := payment.GetReview(ctx, s.db, r.GetReviewId()) // it also checks the ID
	if err != nil {
		return nil, s.explain(ctx, "", "", err)
	}
	ctx = telemetry.With(telemetry.With(ctx, "payment_id", v.PaymentID), "attempt_id", v.AttemptID)
	if err := pgx.BeginFunc(ctx, s.db, func(tx pgx.Tx) error { return payment.CloseReview(ctx, tx, v, r.GetAdminId(), note) }); err != nil {
		return nil, s.explain(ctx, "", "", err)
	}
	slog.InfoContext(ctx, "an admin ended a review", "review_id", v.ID, "admin_id", r.GetAdminId())
	if v, err = payment.GetReview(ctx, s.db, v.ID); err != nil {
		return nil, s.explain(ctx, "", "", err)
	}
	return &paymentv1.AdminCloseReviewResponse{Review: v.Proto()}, nil
}
