package main

import (
	"context"
	"crypto/rand"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	commonv1 "github.com/shoelfikar/payment-shared/gen/common/v1"
	paymentv1 "github.com/shoelfikar/payment-shared/gen/payment/v1"
	providerv1 "github.com/shoelfikar/payment-shared/gen/provider/v1"
	"github.com/shoelfikar/payment-shared/kit/events"

	"github.com/shoelfikar/payment-service/internal/payment"
)

func TestReviews(t *testing.T) {
	const (
		open       = paymentv1.ReviewStatus_REVIEW_STATUS_OPEN
		done       = paymentv1.ReviewStatus_REVIEW_STATUS_DONE
		extra      = paymentv1.ReviewReason_REVIEW_REASON_EXTRA_PAYMENT
		wrong      = paymentv1.ReviewReason_REVIEW_REASON_WRONG_AMOUNT
		isDone     = paymentv1.ErrorReason_ERROR_REASON_REVIEW_DONE
		inProgress = paymentv1.ErrorReason_ERROR_REASON_REFUND_IN_PROGRESS
		outside    = paymentv1.ErrorReason_ERROR_REASON_HANDLED_OUTSIDE
	)
	k := lookupTest{testDB(t)}
	paidAt := time.Date(2026, 12, 28, 1, 2, 3, 0, time.UTC)

	// reviews returns those of one payment, oldest first.
	reviews := func(t *testing.T, s *service, id string) (out []*paymentv1.Review) {
		t.Helper()
		res, err := s.AdminListReviews(t.Context(), &paymentv1.AdminListReviewsRequest{})
		if err != nil {
			t.Fatal(err)
		}
		for _, v := range slices.Backward(res.GetReviews()) {
			if v.GetPaymentId() == id {
				out = append(out, v)
			}
		}
		return out
	}
	want := func(t *testing.T, s *service, id string, want ...paymentv1.ReviewStatus) {
		t.Helper()
		var got []paymentv1.ReviewStatus
		for _, v := range reviews(t, s, id) {
			got = append(got, v.GetStatus())
			if (v.GetStatus() == done) != (v.GetDoneAt() != nil) {
				t.Errorf("%s with done_at %v", v.GetStatus(), v.GetDoneAt())
			}
		}
		if !slices.Equal(got, want) {
			t.Errorf("reviews %v, want %v", got, want)
		}
	}
	webhook := func(ctx context.Context, s *service, reference string) error {
		value, err := proto.Marshal(&providerv1.WebhookReceived{EventId: rand.Text(), Provider: commonv1.Provider_PROVIDER_XENDIT, ReferenceId: reference, Subject: providerv1.WebhookSubject_WEBHOOK_SUBJECT_PAYMENT})
		if err != nil {
			return err
		}
		apply, err := s.providerEvent(ctx, events.Event{Value: value})
		if err != nil {
			return err
		}
		return pgx.BeginFunc(ctx, k.pool, apply)
	}
	refund := func(t *testing.T, s *service, id, attempt string, amount int64) *paymentv1.Refund {
		t.Helper()
		key := rand.Text()
		res, err := s.CreateRefund(t.Context(), &paymentv1.CreateRefundRequest{MerchantId: "m1", IdempotencyKey: key, RequestHash: []byte(key), PaymentId: id, AttemptId: attempt, AmountIdr: amount})
		if err != nil {
			t.Fatal(err)
		}
		return res.GetRefund()
	}
	// twice returns a payment whose first create got lost. Both attempts were
	// paid, and the webhooks came at the same moment.
	twice := func(t *testing.T, name string, b *bank) (s *service, id string) {
		t.Helper()
		s, p := k.setup(t, outcome(providerv1.Outcome_OUTCOME_AMBIGUOUS), confirmed)
		p.find, p.bank = k.nothing, b
		id = k.order(t, s, "review-"+name)
		k.advance(t, id, 11*time.Second)
		k.due(t, s)
		k.check(t, id, "OPEN", "UNKNOWN", "PENDING+")
		rows, _ := k.pool.Query(t.Context(), `SELECT reference_id FROM attempts WHERE payment_id = $1`, id)
		references, err := pgx.CollectRows(rows, pgx.RowTo[string])
		if err != nil {
			t.Fatal(err)
		}
		p.known = map[string][]*providerv1.Transaction{}
		for _, r := range references {
			tx := transaction("pr-"+r, isPaid, 10_000)
			tx.PaidAt = timestamppb.New(paidAt)
			p.known[r] = []*providerv1.Transaction{tx}
		}
		var wg sync.WaitGroup
		for _, r := range slices.Concat(references, references) {
			wg.Go(func() {
				if err := webhook(t.Context(), s, r); err != nil {
					t.Error(err)
				}
			})
		}
		wg.Wait()
		return s, id
	}

	t.Run("E62 two paid attempts", func(t *testing.T) {
		for round := range 10 {
			s, id := twice(t, fmt.Sprintf("two-%d", round), &bank{})
			p, err := payment.GetAny(t.Context(), k.pool, id)
			if err != nil {
				t.Fatal(err)
			}
			var announced int
			if err := k.pool.QueryRow(t.Context(), `SELECT count(*) FROM outbox WHERE key = $1`, id).Scan(&announced); err != nil {
				t.Fatal(err)
			}
			if p.Status != payment.StatusPaid || announced != 1 || p.Attempts[0].Status != payment.Paid || p.Attempts[1].Status != payment.Paid {
				t.Errorf("payment %s with %v, announced %d times", p.Status, k.attempts(t, id), announced)
			}
			got := reviews(t, s, id)
			if len(got) != 1 {
				t.Fatalf("got %v", got)
			}
			i := slices.IndexFunc(p.Attempts, func(a *payment.Attempt) bool { return a.ID == got[0].GetAttemptId() })
			if i < 0 || got[0].GetId() == "" || time.Since(got[0].GetCreatedAt().AsTime()) > time.Minute {
				t.Fatalf("got %v", got[0])
			}
			if w := (&paymentv1.Review{
				Id: got[0].GetId(), PaymentId: id, OrderReference: p.OrderReference, AttemptId: p.Attempts[i].ID, Method: commonv1.Method_METHOD_QRIS, Provider: commonv1.Provider_PROVIDER_XENDIT,
				ProviderTransactionId: p.Attempts[i].TransactionID, AmountIdr: 10_000, RefundableIdr: 10_000, Reason: extra, Status: open, PaidAt: timestamppb.New(paidAt), CreatedAt: got[0].GetCreatedAt(),
			}); !proto.Equal(got[0], w) {
				t.Errorf("got %v, want %v", got[0], w)
			}
		}
	})

	t.Run("REV-2 only a full refund of that money ends it", func(t *testing.T) {
		b := &bank{status: refundSucceeded}
		s, id := twice(t, "refunds", b)
		p, err := payment.GetAny(t.Context(), k.pool, id)
		if err != nil {
			t.Fatal(err)
		}
		attempt := reviews(t, s, id)[0].GetAttemptId()
		other := p.Attempts[0].ID
		if other == attempt {
			other = p.Attempts[1].ID
		}
		refund(t, s, id, other, 10_000) // the money that settled the payment
		want(t, s, id, open)
		refund(t, s, id, attempt, 6000)
		want(t, s, id, open)
		b.status = refundFailed
		refund(t, s, id, attempt, 4000)
		want(t, s, id, open)
		b.status = refundPending
		refund(t, s, id, attempt, 4000)
		want(t, s, id, open)
		b.mu.Lock()
		b.list[len(b.list)-1].Status = refundSucceeded
		b.mu.Unlock()
		k.advance(t, id, 30*time.Second)
		k.dueRefunds(t, s)
		want(t, s, id, done)
		if v := reviews(t, s, id)[0]; v.GetAdminId() != "" || v.GetNote() != "" || time.Since(v.GetDoneAt().AsTime()) > time.Minute {
			t.Errorf("got %v", v)
		}
	})

	t.Run("REV-2 an admin says that the refund worked", func(t *testing.T) {
		for to, status := range map[paymentv1.RefundStatus]paymentv1.ReviewStatus{paymentv1.RefundStatus_REFUND_STATUS_SUCCEEDED: done, paymentv1.RefundStatus_REFUND_STATUS_FAILED: open} {
			s, id := twice(t, "decided-"+to.String(), &bank{err: context.DeadlineExceeded, refuse: true})
			f := refund(t, s, id, reviews(t, s, id)[0].GetAttemptId(), 10_000)
			k.advance(t, id, 24*time.Hour)
			k.dueRefunds(t, s)
			want(t, s, id, open)
			if _, err := s.AdminDecideRefund(t.Context(), &paymentv1.AdminDecideRefundRequest{PaymentId: id, RefundId: f.GetId(), Status: to, Note: "x", AdminId: "admin1"}); err != nil {
				t.Fatal(err)
			}
			want(t, s, id, status)
		}
	})

	t.Run("E37 a second transaction with the same reference", func(t *testing.T) {
		s, p := k.setup(t, confirmed)
		p.bank = &bank{status: refundSucceeded}
		id := k.order(t, s, "review-same")
		pay(t, k, s, id, "pr-same-1", 10_000)
		pay(t, k, s, id, "pr-same-2", 10_000)
		pay(t, k, s, id, "pr-same-3", 9000)
		pay(t, k, s, id, "pr-same-2", 10_000)
		want(t, s, id, open, open)
		refund(t, s, id, "", 10_000) // it returns the first transaction
		want(t, s, id, open, open)
		if v := reviews(t, s, id); v[0].GetProviderTransactionId() != "pr-same-2" || v[1].GetAmountIdr() != 9000 {
			t.Errorf("got %v", v)
		}
	})

	t.Run("E63 the wrong amount", func(t *testing.T) {
		s, p := k.setup(t, confirmed)
		p.bank = &bank{status: refundSucceeded}
		id := k.order(t, s, "review-wrong")
		pay(t, k, s, id, "", 9000) // an answer without the ID
		v := reviews(t, s, id)
		if len(v) != 1 || v[0].GetReason() != wrong || time.Since(v[0].GetPaidAt().AsTime()) > time.Minute {
			t.Fatalf("got %v", v)
		}
		pay(t, k, s, id, "pr-1", 9000) // the ID that the create got
		k.check(t, id, "OPEN", "PAID+")
		want(t, s, id, open)
		refund(t, s, id, "", 9000)
		want(t, s, id, done)
	})

	closing := func(id string) *paymentv1.AdminCloseReviewRequest {
		return &paymentv1.AdminCloseReviewRequest{ReviewId: id, Note: " sent back by bank transfer ", AdminId: "admin1"}
	}

	t.Run("REV-3 one admin ends it", func(t *testing.T) {
		s, p := k.setup(t, confirmed)
		p.bank = &bank{status: refundSucceeded}
		id := k.order(t, s, "review-close")
		pay(t, k, s, id, "pr-close", 9000)
		review := reviews(t, s, id)[0]

		for name, tt := range map[string]struct {
			change func(*paymentv1.AdminCloseReviewRequest)
			want   codes.Code
		}{
			"no note":        {func(r *paymentv1.AdminCloseReviewRequest) { r.Note = " \n" }, codes.InvalidArgument},
			"no admin":       {func(r *paymentv1.AdminCloseReviewRequest) { r.AdminId = "" }, codes.InvalidArgument},
			"a bad ID":       {func(r *paymentv1.AdminCloseReviewRequest) { r.ReviewId = "x" }, codes.NotFound},
			"another ID":     {func(r *paymentv1.AdminCloseReviewRequest) { r.ReviewId = id }, codes.NotFound},
			"without any ID": {func(r *paymentv1.AdminCloseReviewRequest) { r.ReviewId = "" }, codes.NotFound},
		} {
			r := closing(review.GetId())
			tt.change(r)
			if _, err := s.AdminCloseReview(t.Context(), r); status.Code(err) != tt.want {
				t.Errorf("%s: got %v", name, err)
			}
		}
		want(t, s, id, open)

		var wins atomic.Int32
		var wg sync.WaitGroup
		for range 5 {
			wg.Go(func() {
				res, err := s.AdminCloseReview(t.Context(), closing(review.GetId()))
				if err != nil {
					if _, why, _ := reason(err); why != isDone.String() {
						t.Error(err)
					}
					return
				}
				wins.Add(1)
				v := res.GetReview()
				w := proto.CloneOf(review)
				w.Status, w.AdminId, w.Note, w.DoneAt, w.RefundableIdr = done, "admin1", "sent back by bank transfer", v.GetDoneAt(), 0
				if !proto.Equal(v, w) || time.Since(v.GetDoneAt().AsTime()) > time.Minute {
					t.Errorf("got %v, want %v", v, w)
				}
			})
		}
		wg.Wait()
		if wins.Load() != 1 {
			t.Errorf("%d admins ended it", wins.Load())
		}
		before := reviews(t, s, id)[0]
		_, err := s.AdminCloseReview(t.Context(), closing(review.GetId()))
		wantRefused(t, err, codes.FailedPrecondition, isDone)
		// The same money again changes nothing that the admin wrote.
		pay(t, k, s, id, "pr-close", 9000)
		if got := reviews(t, s, id); len(got) != 1 || !proto.Equal(got[0], before) {
			t.Errorf("got %v, want %v", got, before)
		}
	})

	try := func(ctx context.Context, s *service, id, attempt, key string, amount int64) error {
		_, err := s.CreateRefund(ctx, &paymentv1.CreateRefundRequest{MerchantId: "m1", IdempotencyKey: id + key, RequestHash: []byte(key), PaymentId: id, AttemptId: attempt, AmountIdr: amount})
		return err
	}
	// refundable returns what an admin can still refund, for the review and for
	// its attempt.
	refundable := func(t *testing.T, s *service, id string) (review, attempt int64, refunding bool) {
		t.Helper()
		v := reviews(t, s, id)[0]
		p, err := payment.GetAny(t.Context(), k.pool, id)
		if err != nil {
			t.Fatal(err)
		}
		for _, a := range p.Proto().GetAttempts() {
			if a.GetId() == v.GetAttemptId() {
				attempt = a.GetRefundableIdr()
			}
		}
		return v.GetRefundableIdr(), attempt, v.GetRefundInProgress()
	}
	check := func(t *testing.T, s *service, id string, wantReview, wantAttempt int64, wantRefunding bool) {
		t.Helper()
		if v, a, r := refundable(t, s, id); v != wantReview || a != wantAttempt || r != wantRefunding {
			t.Errorf("refundable: review %d, attempt %d, in progress %v", v, a, r)
		}
	}

	t.Run("REV-3 not while a refund of that money runs", func(t *testing.T) {
		b := &bank{status: refundPending}
		s, id := twice(t, "running", b)
		v := reviews(t, s, id)[0]
		check(t, s, id, 10_000, 10_000, false)
		refund(t, s, id, v.GetAttemptId(), 4000)
		check(t, s, id, 6000, 6000, true)
		_, err := s.AdminCloseReview(t.Context(), closing(v.GetId()))
		wantRefused(t, err, codes.Aborted, inProgress)
		want(t, s, id, open)
		b.settle(refundSucceeded)
		k.advance(t, id, 30*time.Second)
		k.dueRefunds(t, s)
		check(t, s, id, 6000, 6000, false)
		// The admin handles the rest of it.
		if _, err := s.AdminCloseReview(t.Context(), closing(v.GetId())); err != nil {
			t.Fatal(err)
		}
		check(t, s, id, 0, 0, false)
	})

	t.Run("REV-3 a refund of other money does not stop it", func(t *testing.T) {
		s, id := twice(t, "other", &bank{status: refundPending})
		v := reviews(t, s, id)[0]
		p, err := payment.GetAny(t.Context(), k.pool, id)
		if err != nil {
			t.Fatal(err)
		}
		for _, a := range p.Attempts {
			if a.ID != v.GetAttemptId() {
				refund(t, s, id, a.ID, 10_000)
			}
		}
		if _, err := s.AdminCloseReview(t.Context(), closing(v.GetId())); err != nil {
			t.Error(err)
		}

		// A second transaction of the attempt that is being refunded.
		s, f := k.setup(t, confirmed)
		f.bank = &bank{status: refundPending}
		id = k.order(t, s, "review-other-same")
		pay(t, k, s, id, "pr-other-1", 10_000)
		pay(t, k, s, id, "pr-other-2", 10_000)
		check(t, s, id, 0, 10_000, false)
		refund(t, s, id, "", 3000)
		check(t, s, id, 0, 7000, false)
		if _, err := s.AdminCloseReview(t.Context(), closing(reviews(t, s, id)[0].GetId())); err != nil {
			t.Error(err)
		}
		// That was not the money of a refund, so the rest can still go back.
		check(t, s, id, 0, 7000, false)
		f.bank.settle(refundSucceeded)
		refund(t, s, id, "", 7000)
	})

	t.Run("REF-1 no refund after an admin handled the money", func(t *testing.T) {
		b := &bank{status: refundSucceeded}
		s, id := twice(t, "outside", b)
		v := reviews(t, s, id)[0]
		if err := try(t.Context(), s, id, v.GetAttemptId(), "first", 1000); err != nil {
			t.Fatal(err)
		}
		if _, err := s.AdminCloseReview(t.Context(), closing(v.GetId())); err != nil {
			t.Fatal(err)
		}
		wantRefused(t, try(t.Context(), s, id, v.GetAttemptId(), "second", 1000), codes.FailedPrecondition, outside)
		_, err := s.AdminCreateRefund(t.Context(), &paymentv1.AdminCreateRefundRequest{AdminId: "admin1", IdempotencyKey: id, RequestHash: []byte("x"), PaymentId: id, AttemptId: v.GetAttemptId(), AmountIdr: 1000})
		wantRefused(t, err, codes.FailedPrecondition, outside)
		// The stored answer to an earlier refund stays the same.
		if err := try(t.Context(), s, id, v.GetAttemptId(), "first", 1000); err != nil {
			t.Error(err)
		}
		if b.returned() != 1000 || b.sent != 1 {
			t.Errorf("returned %d with %d requests", b.returned(), b.sent)
		}
		// The money that settled the payment is not affected.
		p, err := payment.GetAny(t.Context(), k.pool, id)
		if err != nil {
			t.Fatal(err)
		}
		for _, a := range p.Attempts {
			if a.ID != v.GetAttemptId() {
				refund(t, s, id, a.ID, 10_000)
			}
		}
	})

	t.Run("an admin and a refund at the same moment", func(t *testing.T) {
		var closed, refunded int
		for round := range 12 {
			b := &bank{status: refundPending, delay: 20 * time.Millisecond}
			s, id := twice(t, fmt.Sprintf("race-%d", round), b)
			v := reviews(t, s, id)[0]
			var wg sync.WaitGroup
			var closeErr, refundErr error
			wg.Go(func() {
				time.Sleep(time.Duration(round) * time.Millisecond)
				_, closeErr = s.AdminCloseReview(t.Context(), closing(v.GetId()))
			})
			wg.Go(func() { refundErr = try(t.Context(), s, id, v.GetAttemptId(), "race", 10_000) })
			wg.Wait()
			switch {
			case closeErr == nil && refundErr != nil:
				closed++
				wantRefused(t, refundErr, codes.FailedPrecondition, outside)
			case closeErr != nil && refundErr == nil:
				refunded++
				wantRefused(t, closeErr, codes.Aborted, inProgress)
			default:
				t.Errorf("round %d: close %v, refund %v", round, closeErr, refundErr)
			}
			if (b.returned() > 0) != (refundErr == nil) {
				t.Errorf("round %d: returned %d after %v", round, b.returned(), refundErr)
			}
		}
		t.Logf("%d closed, %d refunded", closed, refunded)
	})

	t.Run("an admin waits for a refund that is not committed", func(t *testing.T) {
		s, id := twice(t, "wait", &bank{})
		v := reviews(t, s, id)[0]
		tx, err := k.pool.Begin(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback(context.WithoutCancel(t.Context())) //nolint:errcheck // fails after the commit
		if _, _, err := s.rules.BeginRefund(t.Context(), tx, payment.Key{MerchantID: "m1", Key: id, Hash: []byte("x")}, id, v.GetAttemptId(), 1000); err != nil {
			t.Fatal(err)
		}
		result := make(chan error, 1)
		go func() {
			_, err := s.AdminCloseReview(t.Context(), closing(v.GetId()))
			result <- err
		}()
		select {
		case err := <-result:
			t.Fatalf("did not wait: %v", err)
		case <-time.After(300 * time.Millisecond):
		}
		if err := tx.Commit(t.Context()); err != nil {
			t.Fatal(err)
		}
		wantRefused(t, <-result, codes.Aborted, inProgress)
	})

	t.Run("a refund waits for an admin that is not committed", func(t *testing.T) {
		b := &bank{}
		s, id := twice(t, "wait-refund", b)
		v, err := payment.GetReview(t.Context(), k.pool, reviews(t, s, id)[0].GetId())
		if err != nil {
			t.Fatal(err)
		}
		tx, err := k.pool.Begin(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback(context.WithoutCancel(t.Context())) //nolint:errcheck // fails after the commit
		if err := payment.CloseReview(t.Context(), tx, v, "admin1", "x"); err != nil {
			t.Fatal(err)
		}
		result := make(chan error, 1)
		go func() { result <- try(t.Context(), s, id, v.AttemptID, "x", 1000) }()
		select {
		case err := <-result:
			t.Fatalf("did not wait: %v", err)
		case <-time.After(300 * time.Millisecond):
		}
		if err := tx.Commit(t.Context()); err != nil {
			t.Fatal(err)
		}
		wantRefused(t, <-result, codes.FailedPrecondition, outside)
		if b.sent != 0 {
			t.Errorf("%d sent", b.sent)
		}
	})

	t.Run("a virtual account has no refunds", func(t *testing.T) {
		s, p := k.setup(t, confirmed)
		p.bank = &bank{}
		id := k.order(t, s, "review-va")
		if _, err := k.pool.Exec(t.Context(), `UPDATE attempts SET method = 'VA' WHERE payment_id = $1`, id); err != nil {
			t.Fatal(err)
		}
		pay(t, k, s, id, "pr-va", 9000)
		check(t, s, id, 0, 0, false)
	})

	t.Run("pages", func(t *testing.T) {
		s, _ := k.setup(t, confirmed)
		id := k.order(t, s, "review-pages")
		for i := range pageSize + 2 {
			pay(t, k, s, id, fmt.Sprintf("pr-page-%d", i), 9000) // the first has the wrong amount, the others are extra
		}
		list := func(r *paymentv1.AdminListReviewsRequest) (names string, res *paymentv1.AdminListReviewsResponse) {
			t.Helper()
			res, err := s.AdminListReviews(t.Context(), r)
			if err != nil {
				t.Fatal(err)
			}
			var all []string
			for _, v := range res.GetReviews() {
				all = append(all, strings.TrimPrefix(v.GetProviderTransactionId(), "pr-page-"))
			}
			return strings.Join(all, " "), res
		}
		first, res := list(&paymentv1.AdminListReviewsRequest{Status: open})
		if len(res.GetReviews()) != pageSize || !strings.HasPrefix(first, "51 50 49 ") || !res.GetMore() {
			t.Errorf("first page: got %s, more %v", first, res.GetMore())
		}
		last := res.GetReviews()[pageSize-1].GetId()
		if rest, _ := list(&paymentv1.AdminListReviewsRequest{Status: open, AfterId: last}); !strings.HasPrefix(rest+" ", "1 0 ") {
			t.Errorf("next page: got %s", rest)
		}
		if _, err := s.AdminCloseReview(t.Context(), closing(last)); err != nil {
			t.Fatal(err)
		}
		if got, _ := list(&paymentv1.AdminListReviewsRequest{Status: done}); !strings.HasPrefix(got+" ", "2 ") {
			t.Errorf("done: got %s", got)
		}
		if got, res := list(&paymentv1.AdminListReviewsRequest{Status: open}); !strings.HasSuffix(got, " 3 1") || !res.GetMore() {
			t.Errorf("open: got %s", got)
		}
		if _, err := s.AdminListReviews(t.Context(), &paymentv1.AdminListReviewsRequest{AfterId: "x"}); status.Code(err) != codes.NotFound {
			t.Errorf("got %v", err)
		}
	})

	t.Run("without a database", func(t *testing.T) {
		s := &service{db: unreachable(t)}
		if _, err := s.AdminListReviews(t.Context(), &paymentv1.AdminListReviewsRequest{}); status.Code(err) != codes.Unavailable {
			t.Errorf("list: got %v", err)
		}
		if _, err := s.AdminCloseReview(t.Context(), closing("00000000-0000-0000-0000-000000000000")); status.Code(err) != codes.Unavailable {
			t.Errorf("close: got %v", err)
		}
	})
}
