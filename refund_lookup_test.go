package main

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	paymentv1 "github.com/shoelfikar/payment-shared/gen/payment/v1"
	providerv1 "github.com/shoelfikar/payment-shared/gen/provider/v1"

	"github.com/shoelfikar/payment-service/internal/payment"
)

// dueRefunds does all lookups of refunds whose time has come.
func (k lookupTest) dueRefunds(t *testing.T, s *service) (n int) {
	t.Helper()
	for {
		l, err := payment.ClaimRefundLookup(t.Context(), k.pool)
		if err != nil {
			t.Fatal(err)
		}
		if l == nil {
			return n
		}
		if n++; n > 20 {
			t.Fatal("the same lookup is always due")
		}
		if err := s.refundLookup(t.Context(), l); err != nil {
			t.Fatal(err)
		}
	}
}

func TestRefundLookups(t *testing.T) {
	const (
		inProgress  = paymentv1.ErrorReason_ERROR_REASON_REFUND_IN_PROGRESS
		notInReview = paymentv1.ErrorReason_ERROR_REASON_REFUND_NOT_IN_REVIEW
		succeeded   = paymentv1.RefundStatus_REFUND_STATUS_SUCCEEDED
		failed      = paymentv1.RefundStatus_REFUND_STATUS_FAILED
	)
	k := lookupTest{testDB(t)}
	ask := func(id, key string, amount int64) *paymentv1.CreateRefundRequest {
		return &paymentv1.CreateRefundRequest{MerchantId: "m1", IdempotencyKey: id + key, RequestHash: fmt.Appendf(nil, "%s %d", id, amount), PaymentId: id, AmountIdr: amount}
	}
	// begin returns a paid payment of 10000, and a refund of 6000 that the bank
	// answers as told.
	begin := func(t *testing.T, name string, b *bank) (s *service, id, refund string) {
		t.Helper()
		s, p := k.setup(t, confirmed)
		p.bank = b
		id = k.order(t, s, "refund-lookup-"+name)
		pay(t, k, s, id, "pr-lookup-"+name, 10_000)
		res, err := s.CreateRefund(t.Context(), ask(id, "1", 6000))
		if err != nil {
			t.Fatal(err)
		}
		return s, id, res.GetRefund().GetId()
	}
	lost := func() *bank { return &bank{err: status.Error(codes.DeadlineExceeded, "")} }
	// never is a refund that did not reach the provider, but nobody knows it.
	never := func() *bank { return &bank{err: status.Error(codes.DeadlineExceeded, ""), refuse: true} }
	refused := func(code string) *bank {
		return &bank{answer: &providerv1.CreateRefundResponse{Outcome: providerv1.Outcome_OUTCOME_AMBIGUOUS, ProviderCode: code}, refuse: true}
	}
	works := func(b *bank) { b.answer, b.err, b.refuse = nil, nil, false }
	want := func(t *testing.T, id string, want ...string) {
		t.Helper()
		p, err := payment.GetAny(t.Context(), k.pool, id)
		if err != nil {
			t.Fatal(err)
		}
		var got []string
		for _, f := range p.Refunds {
			got = append(got, string(f.Status))
			if done := f.Status == payment.RefundSucceeded || f.Status == payment.RefundFailed; done != (f.NextLookup == nil) {
				t.Errorf("%s has its next lookup at %v", f.Status, f.NextLookup)
			}
		}
		if !slices.Equal(got, want) {
			t.Errorf("refunds %v, want %v", got, want)
		}
	}
	after := func(t *testing.T, s *service, id string, d time.Duration) {
		t.Helper()
		k.advance(t, id, d)
		if k.dueRefunds(t, s) == 0 {
			t.Errorf("no lookup after %v more", d)
		}
	}
	decide := func(s *service, id, refund string, to paymentv1.RefundStatus) (*paymentv1.Payment, error) {
		res, err := s.AdminDecideRefund(t.Context(), &paymentv1.AdminDecideRefundRequest{PaymentId: id, RefundId: refund, Status: to, Note: " seen at the provider ", AdminId: "admin1"})
		return res.GetPayment(), err
	}

	t.Run("REF-5 and REF-8 without a webhook", func(t *testing.T) {
		b := lost()
		s, id, _ := begin(t, "lost", b)
		if n := k.dueRefunds(t, s); n != 0 {
			t.Errorf("%d lookups at once", n)
		}
		want(t, id, "UNKNOWN")
		after(t, s, id, 30*time.Second)
		want(t, id, "PENDING")
		b.settle(refundSucceeded)
		after(t, s, id, time.Minute)
		want(t, id, "SUCCEEDED")
		k.advance(t, id, 48*time.Hour)
		if n := k.dueRefunds(t, s); n != 0 || b.sent != 1 {
			t.Errorf("%d lookups of a refund that is done, sent %d times", n, b.sent)
		}
	})

	t.Run("a pending refund that fails", func(t *testing.T) {
		b := &bank{}
		s, id, _ := begin(t, "fails", b)
		b.settle(refundFailed)
		after(t, s, id, 30*time.Second)
		want(t, id, "FAILED")
	})

	for _, code := range []string{"INELIGIBLE_TRANSACTION", "REFUND_IN_PROGRESS"} {
		t.Run("REF-6 "+code, func(t *testing.T) {
			b := refused(code)
			s, id, _ := begin(t, "refused-"+code, b)
			after(t, s, id, 30*time.Second)
			want(t, id, "UNKNOWN") // too early to trust the list
			works(b)
			_, err := s.CreateRefund(t.Context(), ask(id, "2", 6000))
			wantRefused(t, err, codes.Aborted, inProgress)
			after(t, s, id, 31*time.Second)
			want(t, id, "FAILED")
			if _, err := s.CreateRefund(t.Context(), ask(id, "2", 6000)); err != nil || b.sent != 2 {
				t.Errorf("got %v, sent %d", err, b.sent)
			}
			want(t, id, "FAILED", "PENDING")
		})
	}

	t.Run("E75 refused but in the list", func(t *testing.T) {
		b := refused("INELIGIBLE_TRANSACTION")
		b.refuse = false
		s, id, _ := begin(t, "refused-made", b)
		after(t, s, id, 2*time.Minute)
		want(t, id, "PENDING")
		// The provider knows it, so a list without it proves nothing any more.
		b.hidden = true
		after(t, s, id, 30*time.Hour)
		want(t, id, "PENDING")
	})

	t.Run("the list of another attempt says nothing", func(t *testing.T) {
		s, id, _ := begin(t, "other-attempt", refused("INELIGIBLE_TRANSACTION"))
		k.advance(t, id, 30*time.Hour)
		if err := pgx.BeginFunc(t.Context(), k.pool, func(tx pgx.Tx) error {
			return s.rules.RecordRefundList(t.Context(), tx, id, uuid.New().String(), nil)
		}); err != nil {
			t.Fatal(err)
		}
		want(t, id, "UNKNOWN")
	})

	t.Run("a new refund uses what the list says about the old one", func(t *testing.T) {
		b := refused("INELIGIBLE_TRANSACTION")
		s, id, _ := begin(t, "refused-new", b)
		works(b)
		k.advance(t, id, time.Minute)
		if _, err := s.CreateRefund(t.Context(), ask(id, "2", 6000)); err != nil {
			t.Fatal(err)
		}
		want(t, id, "FAILED", "PENDING")
	})

	t.Run("REF-7 and REF-9", func(t *testing.T) {
		for _, tt := range []struct {
			to    paymentv1.RefundStatus
			left  int64
			first string
		}{{failed, 10_000, "FAILED"}, {succeeded, 4000, "SUCCEEDED"}} {
			b := never()
			s, id, refund := begin(t, "never-"+tt.first, b)
			after(t, s, id, 23*time.Hour+50*time.Minute)
			want(t, id, "UNKNOWN")
			_, err := decide(s, id, refund, tt.to)
			wantRefused(t, err, codes.FailedPrecondition, notInReview)
			works(b)
			after(t, s, id, time.Hour)
			want(t, id, "NEEDS_REVIEW")
			_, err = s.CreateRefund(t.Context(), ask(id, "2", 1))
			wantRefused(t, err, codes.Aborted, inProgress)

			p, err := decide(s, id, refund, tt.to)
			if err != nil {
				t.Fatal(err)
			}
			f := p.GetRefunds()[0]
			if d := f.GetDecision(); f.GetStatus() != tt.to || d.GetAdminId() != "admin1" || d.GetNote() != "seen at the provider" || d.GetStatus() != tt.to || time.Since(d.GetDecidedAt().AsTime()) > time.Minute {
				t.Errorf("got %v", f)
			}
			if got, err := s.AdminGetPayment(t.Context(), &paymentv1.AdminGetPaymentRequest{PaymentId: id}); err != nil || got.GetPayment().GetRefunds()[0].GetDecision().GetNote() != "seen at the provider" {
				t.Errorf("stored %v, %v", got, err)
			}
			want(t, id, tt.first)
			_, err = decide(s, id, refund, tt.to) // a double click
			wantRefused(t, err, codes.FailedPrecondition, notInReview)

			_, err = s.CreateRefund(t.Context(), ask(id, "3", tt.left+1))
			wantRefused(t, err, codes.FailedPrecondition, paymentv1.ErrorReason_ERROR_REASON_REFUND_TOO_LARGE)
			if _, err := s.CreateRefund(t.Context(), ask(id, "4", tt.left)); err != nil || b.sent != 2 {
				t.Errorf("got %v, sent %d", err, b.sent)
			}
		}
	})

	t.Run("REF-10 it turns up before the admin decides", func(t *testing.T) {
		b := lost()
		b.hidden = true
		s, id, refund := begin(t, "turns-up", b)
		after(t, s, id, 24*time.Hour)
		want(t, id, "NEEDS_REVIEW")
		b.hidden = false
		after(t, s, id, 24*time.Hour)
		want(t, id, "PENDING")
		_, err := decide(s, id, refund, failed)
		wantRefused(t, err, codes.FailedPrecondition, notInReview)
	})

	t.Run("REF-11 it turns up after the admin gave up", func(t *testing.T) {
		b := lost()
		b.hidden = true
		s, id, refund := begin(t, "too-late", b)
		after(t, s, id, 24*time.Hour)
		if _, err := decide(s, id, refund, failed); err != nil {
			t.Fatal(err)
		}
		b.hidden = false
		_, err := s.CreateRefund(t.Context(), ask(id, "2", 6000))
		wantRefused(t, err, codes.Aborted, inProgress)
		want(t, id, "PENDING")
		b.settle(refundSucceeded)
		if n := k.dueRefunds(t, s); n != 1 {
			t.Errorf("%d lookups", n)
		}
		want(t, id, "SUCCEEDED")
		if b.returned() != 6000 || b.sent != 1 {
			t.Errorf("returned %d, sent %d", b.returned(), b.sent)
		}
	})

	for name, broken := range map[string]func(*bank){
		"E80 no list":           func(b *bank) { b.down = status.Error(codes.Aborted, "xendit is down") },
		"E81 no payment ID yet": func(b *bank) { b.noID = true },
	} {
		t.Run(name, func(t *testing.T) {
			for _, b := range []*bank{never(), refused("INELIGIBLE_TRANSACTION")} {
				s, id, _ := begin(t, "broken-"+uuid.New().String(), b)
				broken(b)
				after(t, s, id, 30*time.Hour)
				want(t, id, "UNKNOWN")
			}
		})
	}

	t.Run("a status that we do not know is not missing", func(t *testing.T) {
		b := lost()
		s, id, _ := begin(t, "odd", b)
		b.settle(providerv1.RefundStatus_REFUND_STATUS_UNSPECIFIED)
		after(t, s, id, 30*time.Hour)
		want(t, id, "UNKNOWN")
	})

	t.Run("E70 the process died", func(t *testing.T) {
		s, p := k.setup(t, confirmed)
		p.bank = &bank{}
		id := k.order(t, s, "refund-lookup-died")
		pay(t, k, s, id, "pr-lookup-died", 10_000)
		stored, err := payment.GetAny(t.Context(), k.pool, id)
		if err != nil {
			t.Fatal(err)
		}
		if err := pgx.BeginFunc(t.Context(), k.pool, func(tx pgx.Tx) error {
			_, _, err := s.rules.BeginRefund(t.Context(), tx, payment.Key{MerchantID: "m1", Key: id, Hash: []byte("1")}, id, stored.Attempts[0].ID, 3000)
			return err
		}); err != nil {
			t.Fatal(err)
		}
		if n := k.dueRefunds(t, s); n != 0 {
			t.Error("looked up while it is being sent")
		}
		p.bank.down = status.Error(codes.Aborted, "xendit is down")
		after(t, s, id, 30*time.Second)
		want(t, id, "UNKNOWN") // also without a list
		p.bank.down = nil
		after(t, s, id, 24*time.Hour)
		want(t, id, "NEEDS_REVIEW")
		if p.bank.sent != 0 {
			t.Error("it was sent")
		}
	})

	t.Run("the time between two lookups grows", func(t *testing.T) {
		s, id, refund := begin(t, "times", never())
		for _, tt := range []struct{ age, next time.Duration }{
			{30 * time.Second, 30 * time.Second}, {5 * time.Minute, 5 * time.Minute}, {3 * time.Hour, time.Hour}, {23 * time.Hour, time.Hour}, {25 * time.Hour, 24 * time.Hour}, {90 * 24 * time.Hour, 24 * time.Hour},
		} {
			if _, err := k.pool.Exec(t.Context(), `UPDATE refunds SET created_at = now() - $2::interval, next_lookup_at = now() WHERE id = $1`, refund, tt.age); err != nil {
				t.Fatal(err)
			}
			if n := k.dueRefunds(t, s); n != 1 {
				t.Errorf("after %v: %d lookups", tt.age, n)
			}
			p, err := payment.GetAny(t.Context(), k.pool, id)
			if err != nil {
				t.Fatal(err)
			}
			if next := time.Until(*p.Refunds[0].NextLookup); next < tt.next-5*time.Second || next > tt.next+5*time.Second {
				t.Errorf("after %v the next lookup is in %v, want %v", tt.age, next, tt.next)
			}
		}
	})

	t.Run("bad decisions", func(t *testing.T) {
		_, other, _ := begin(t, "bad-other", never())
		s, id, refund := begin(t, "bad", never())
		after(t, s, id, 24*time.Hour)
		good := func() *paymentv1.AdminDecideRefundRequest {
			return &paymentv1.AdminDecideRefundRequest{PaymentId: id, RefundId: refund, Status: failed, Note: "x", AdminId: "admin1"}
		}
		for name, tt := range map[string]struct {
			change func(*paymentv1.AdminDecideRefundRequest)
			want   codes.Code
		}{
			"no note":         {func(r *paymentv1.AdminDecideRefundRequest) { r.Note = " \n" }, codes.InvalidArgument},
			"no admin":        {func(r *paymentv1.AdminDecideRefundRequest) { r.AdminId = "" }, codes.InvalidArgument},
			"no status":       {func(r *paymentv1.AdminDecideRefundRequest) { r.Status = 0 }, codes.InvalidArgument},
			"pending":         {func(r *paymentv1.AdminDecideRefundRequest) { r.Status = paymentv1.RefundStatus_REFUND_STATUS_PENDING }, codes.InvalidArgument},
			"no payment":      {func(r *paymentv1.AdminDecideRefundRequest) { r.PaymentId = "x" }, codes.NotFound},
			"other payment":   {func(r *paymentv1.AdminDecideRefundRequest) { r.PaymentId = other }, codes.NotFound},
			"no such refund":  {func(r *paymentv1.AdminDecideRefundRequest) { r.RefundId = "x" }, codes.NotFound},
			"an empty refund": {func(r *paymentv1.AdminDecideRefundRequest) { r.RefundId = "" }, codes.NotFound},
		} {
			r := good()
			tt.change(r)
			if _, err := s.AdminDecideRefund(t.Context(), r); status.Code(err) != tt.want {
				t.Errorf("%s: got %v", name, err)
			}
		}
		want(t, id, "NEEDS_REVIEW")
		if _, err := (&service{db: unreachable(t)}).AdminDecideRefund(t.Context(), good()); status.Code(err) != codes.Unavailable {
			t.Errorf("without a database: got %v", err)
		}
	})

	t.Run("two admins at the same time", func(t *testing.T) {
		s, id, refund := begin(t, "admins", never())
		after(t, s, id, 24*time.Hour)
		var wg sync.WaitGroup
		errs := make([]error, 10)
		for i := range errs {
			wg.Go(func() { _, errs[i] = decide(s, id, refund, []paymentv1.RefundStatus{succeeded, failed}[i%2]) })
		}
		wg.Wait()
		won := -1
		for i, err := range errs {
			if err == nil && won < 0 {
				won = i
				continue
			}
			wantRefused(t, err, codes.FailedPrecondition, notInReview)
		}
		p, err := payment.GetAny(t.Context(), k.pool, id)
		if err != nil || won < 0 {
			t.Fatal(won, err)
		}
		if f := p.Refunds[0]; f.Status != []payment.RefundStatus{payment.RefundSucceeded, payment.RefundFailed}[won%2] || f.Decision.Status != f.Status {
			t.Errorf("got %s, decided %s", f.Status, f.Decision.Status)
		}
	})

	t.Run("a lookup finds it while the admin decides", func(t *testing.T) {
		b := lost()
		b.hidden = true
		s, id, refund := begin(t, "crossing", b)
		after(t, s, id, 24*time.Hour)
		tx, err := k.pool.Begin(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback(context.WithoutCancel(t.Context()))
		if err := s.rules.RecordRefund(t.Context(), tx, id, payment.RefundAnswer{ReferenceID: b.list[0].GetReferenceId(), Status: payment.RefundPending}); err != nil {
			t.Fatal(err)
		}
		done := make(chan error, 1)
		go func() {
			_, err := decide(s, id, refund, failed)
			done <- err
		}()
		for range 500 {
			var waits bool
			if err := k.pool.QueryRow(t.Context(), `SELECT EXISTS (SELECT FROM pg_stat_activity WHERE datname = current_database() AND wait_event_type = 'Lock')`).Scan(&waits); err != nil {
				t.Fatal(err)
			}
			if waits {
				break
			}
			time.Sleep(10 * time.Millisecond)
		}
		if err := tx.Commit(t.Context()); err != nil {
			t.Fatal(err)
		}
		wantRefused(t, <-done, codes.FailedPrecondition, notInReview)
		want(t, id, "PENDING")
	})

	t.Run("the worker does it by itself", func(t *testing.T) {
		b := lost()
		s, id, _ := begin(t, "worker", b)
		b.settle(refundSucceeded)
		k.advance(t, id, 30*time.Second)
		ctx, stop := context.WithCancel(t.Context())
		var wg sync.WaitGroup
		for range 3 {
			wg.Go(func() { _ = s.lookups(ctx) })
		}
		for range 200 {
			if p, err := payment.GetAny(t.Context(), k.pool, id); err != nil || strings.HasPrefix(string(p.Refunds[0].Status), "SUCC") {
				break
			}
			time.Sleep(20 * time.Millisecond)
		}
		stop()
		wg.Wait()
		want(t, id, "SUCCEEDED")
	})
}
