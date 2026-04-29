package main

import (
	"cmp"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io/fs"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/fstest"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	commonv1 "github.com/shoelfikar/payment-shared/gen/common/v1"
	paymentv1 "github.com/shoelfikar/payment-shared/gen/payment/v1"
	providerv1 "github.com/shoelfikar/payment-shared/gen/provider/v1"
	"github.com/shoelfikar/payment-shared/kit/db"
	"github.com/shoelfikar/payment-shared/kit/events"

	"github.com/shoelfikar/payment-service/internal/payment"
)

const (
	refundPending   = providerv1.RefundStatus_REFUND_STATUS_PENDING
	refundSucceeded = providerv1.RefundStatus_REFUND_STATUS_SUCCEEDED
	refundFailed    = providerv1.RefundStatus_REFUND_STATUS_FAILED
)

// bank keeps the refunds of one payment. Like Xendit, it returns the money again
// for a reference that it knows.
type bank struct {
	mu   sync.Mutex
	list []*providerv1.Refund
	// status is that of a new refund.
	status providerv1.RefundStatus
	// answer replaces the answer to a create, but not its effect.
	answer *providerv1.CreateRefundResponse
	err    error // of a create
	refuse bool  // a create makes nothing
	hidden bool  // the list is empty
	noID   bool
	off    bool  // new refunds are switched off
	down   error // of the list
	delay  time.Duration
	sent   int
	key    string // of the last create
}

func (b *bank) find(r *providerv1.FindRefundsRequest) (*providerv1.FindRefundsResponse, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if m := r.GetMethod(); m == commonv1.Method_METHOD_VA {
		return nil, status.Error(codes.FailedPrecondition, "no refunds")
	}
	if r.GetProvider() == commonv1.Provider_PROVIDER_UNSPECIFIED || r.GetReferenceId() == "" || !strings.HasPrefix(r.GetProviderTransactionId(), "pr-") {
		return nil, status.Errorf(codes.InvalidArgument, "bad request: %v", r)
	}
	if b.down != nil {
		return nil, b.down
	}
	if b.noID {
		return &providerv1.FindRefundsResponse{}, nil
	}
	out := &providerv1.FindRefundsResponse{ProviderPaymentId: "py-1", NewRefundsOff: b.off}
	if !b.hidden {
		out.Refunds = proto.CloneOf(&providerv1.FindRefundsResponse{Refunds: b.list}).GetRefunds()
	}
	return out, nil
}

func (b *bank) create(r *providerv1.CreateRefundRequest) (*providerv1.CreateRefundResponse, error) {
	time.Sleep(b.delay)
	b.mu.Lock()
	defer b.mu.Unlock()
	b.sent++
	b.key = r.GetProviderKey()
	if r.GetProviderPaymentId() != "py-1" || r.GetReferenceId() == "" || r.GetProviderKey() == "" || r.GetAmountIdr() <= 0 {
		return nil, status.Errorf(codes.InvalidArgument, "bad request: %v", r)
	}
	made := &providerv1.Refund{ProviderRefundId: "rfd-" + rand.Text(), ReferenceId: r.GetReferenceId(), AmountIdr: r.GetAmountIdr(), Status: cmp.Or(b.status, refundPending)}
	if !b.refuse {
		b.list = append(b.list, made)
	}
	if b.answer != nil || b.err != nil {
		return b.answer, b.err
	}
	return &providerv1.CreateRefundResponse{Outcome: providerv1.Outcome_OUTCOME_CONFIRMED, Refund: proto.CloneOf(made)}, nil
}

// settle gives every refund a status.
func (b *bank) settle(s providerv1.RefundStatus) {
	b.mu.Lock()
	defer b.mu.Unlock()
	for _, r := range b.list {
		r.Status = s
	}
}

func (b *bank) returned() (sum int64) {
	b.mu.Lock()
	defer b.mu.Unlock()
	for _, r := range b.list {
		if r.GetStatus() != refundFailed {
			sum += r.GetAmountIdr()
		}
	}
	return sum
}

func TestRefunds(t *testing.T) {
	k := lookupTest{testDB(t)}
	const (
		inProgress = paymentv1.ErrorReason_ERROR_REASON_REFUND_IN_PROGRESS
		tooLarge   = paymentv1.ErrorReason_ERROR_REASON_REFUND_TOO_LARGE
		cannot     = paymentv1.ErrorReason_ERROR_REASON_NOT_REFUNDABLE
	)
	// paid returns a paid payment, and the bank that has its money.
	paid := func(t *testing.T, name string, amount int64) (*service, *bank, string) {
		t.Helper()
		s, p := k.setup(t, confirmed)
		p.bank = &bank{}
		id := k.order(t, s, "refund-"+name)
		pay(t, k, s, id, "pr-"+name, amount)
		return s, p.bank, id
	}
	ask := func(id, key string, amount int64) *paymentv1.CreateRefundRequest {
		return &paymentv1.CreateRefundRequest{MerchantId: "m1", IdempotencyKey: id + key, RequestHash: fmt.Appendf(nil, "%s %d", id, amount), PaymentId: id, AmountIdr: amount}
	}
	refunds := func(t *testing.T, id string) (got []string) {
		t.Helper()
		p, err := payment.GetAny(t.Context(), k.pool, id)
		if err != nil {
			t.Fatal(err)
		}
		for _, f := range p.Proto().GetRefunds() {
			got = append(got, fmt.Sprintf("%s %d", strings.TrimPrefix(f.GetStatus().String(), "REFUND_STATUS_"), f.GetAmountIdr()))
		}
		return got
	}
	want := func(t *testing.T, id string, want ...string) {
		t.Helper()
		if got := refunds(t, id); !slices.Equal(got, want) {
			t.Errorf("refunds %v, want %v", got, want)
		}
	}
	keys := func(t *testing.T, id string) (n int) {
		t.Helper()
		if err := k.pool.QueryRow(t.Context(), `SELECT count(*) FROM idempotency_keys WHERE payment_id = $1 AND refund_id IS NOT NULL`, id).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}

	t.Run("in parts until nothing is left", func(t *testing.T) {
		s, b, id := paid(t, "parts", 10_000)
		b.status = refundSucceeded
		for i, amount := range []int64{3000, 6999, 1} {
			res, err := s.CreateRefund(t.Context(), ask(id, fmt.Sprint(i), amount))
			if err != nil || res.GetReplayed() || res.GetRefund().GetStatus() != paymentv1.RefundStatus_REFUND_STATUS_SUCCEEDED || res.GetRefund().GetAmountIdr() != amount || res.GetRefund().GetAttemptId() == "" {
				t.Fatalf("got %v, %v", res, err)
			}
			_, err = s.CreateRefund(t.Context(), ask(id, "more", 10_000))
			wantRefused(t, err, codes.FailedPrecondition, tooLarge)
			if left := metadata(err)["refundable_idr"]; left != []string{"7000", "1", "0"}[i] {
				t.Errorf("left %s", left)
			}
		}
		want(t, id, "SUCCEEDED 3000", "SUCCEEDED 6999", "SUCCEEDED 1")
		if b.returned() != 10_000 || b.sent != 3 || keys(t, id) != 3 {
			t.Errorf("returned %d with %d requests and %d keys", b.returned(), b.sent, keys(t, id))
		}
		k.check(t, id, "PAID", "PAID+")
	})

	t.Run("made by admins", func(t *testing.T) {
		s, b, id := paid(t, "admin", 10_000)
		b.status, b.delay = refundSucceeded, 50*time.Millisecond
		by := func(admin, key string, amount int64) *paymentv1.AdminCreateRefundRequest {
			return &paymentv1.AdminCreateRefundRequest{AdminId: admin, IdempotencyKey: id + key, RequestHash: fmt.Appendf(nil, "%s %d", id, amount), PaymentId: id, AmountIdr: amount}
		}
		if _, err := s.AdminCreateRefund(t.Context(), by("", "", 1000)); status.Code(err) != codes.InvalidArgument {
			t.Errorf("without an admin: got %v", err)
		}

		// A double click sends the same form twice.
		var wg sync.WaitGroup
		made := make([]*paymentv1.AdminCreateRefundResponse, 5)
		for i := range made {
			wg.Go(func() {
				res, err := s.AdminCreateRefund(t.Context(), by("admin1", "", 1000))
				if code, _, _ := reason(err); err != nil && code != codes.Aborted { // the first one is on its way
					t.Error(err)
				}
				made[i] = res
			})
		}
		wg.Wait()
		again, err := s.AdminCreateRefund(t.Context(), by("admin1", "", 1000))
		if err != nil || !again.GetReplayed() || again.GetRefund().GetStatus() != paymentv1.RefundStatus_REFUND_STATUS_SUCCEEDED {
			t.Fatalf("got %v, %v", again, err)
		}
		for _, res := range made {
			if res != nil && res.GetRefund().GetId() != again.GetRefund().GetId() {
				t.Errorf("got %v and %v", res, again)
			}
		}
		if b.sent != 1 {
			t.Errorf("%d sent", b.sent)
		}
		_, err = s.AdminCreateRefund(t.Context(), by("admin1", "", 2000))
		wantRefused(t, err, codes.FailedPrecondition, paymentv1.ErrorReason_ERROR_REASON_IDEMPOTENCY_KEY_REUSED)

		// The same key of another admin, and of the merchant, is another refund.
		if res, err := s.AdminCreateRefund(t.Context(), by("admin2", "", 1000)); err != nil || res.GetReplayed() {
			t.Errorf("got %v, %v", res, err)
		}
		if res, err := s.CreateRefund(t.Context(), ask(id, "", 1000)); err != nil || res.GetReplayed() {
			t.Errorf("got %v, %v", res, err)
		}
		want(t, id, "SUCCEEDED 1000", "SUCCEEDED 1000", "SUCCEEDED 1000")
		other := by("admin1", "missing", 1000)
		other.PaymentId = "x"
		if _, err := s.AdminCreateRefund(t.Context(), other); status.Code(err) != codes.NotFound {
			t.Errorf("got %v", err)
		}
	})

	t.Run("everything at once", func(t *testing.T) {
		s, b, id := paid(t, "full", 10_000)
		if _, err := s.CreateRefund(t.Context(), ask(id, "", 10_000)); err != nil || b.returned() != 10_000 {
			t.Errorf("got %v, returned %d", err, b.returned())
		}
		want(t, id, "PENDING 10000")
	})

	t.Run("E82 different refunds at the same time", func(t *testing.T) {
		s, b, id := paid(t, "race", 10_000)
		b.delay = 300 * time.Millisecond
		var wg sync.WaitGroup
		var mu sync.Mutex
		made := 0
		for i := range 8 {
			wg.Go(func() {
				_, err := s.CreateRefund(t.Context(), ask(id, fmt.Sprint(i), 4000))
				mu.Lock()
				defer mu.Unlock()
				if code, why, _ := reason(err); err == nil {
					made++
				} else if code != codes.Aborted || why != inProgress.String() {
					t.Error(err)
				}
			})
		}
		wg.Wait()
		if made != 1 || b.sent != 1 || keys(t, id) != 1 {
			t.Errorf("%d made, %d sent, %d keys", made, b.sent, keys(t, id))
		}
		// The refusal is not stored, so the same key works later.
		b.settle(refundSucceeded)
		for i := range 8 {
			if _, err := s.CreateRefund(t.Context(), ask(id, fmt.Sprint(i), 4000)); err != nil {
				wantRefused(t, err, codes.FailedPrecondition, tooLarge)
			}
			b.settle(refundSucceeded)
		}
		if b.returned() != 8000 || b.sent != 2 {
			t.Errorf("returned %d with %d requests", b.returned(), b.sent)
		}
	})

	t.Run("E82 a refund waits for one that is not committed", func(t *testing.T) {
		s, _, id := paid(t, "lock", 10_000)
		p, err := payment.GetAny(t.Context(), k.pool, id)
		if err != nil {
			t.Fatal(err)
		}
		begin := func(tx pgx.Tx, key string) error {
			_, _, err := s.rules.BeginRefund(t.Context(), tx, payment.Key{MerchantID: "m1", Key: id + key, Hash: []byte(key)}, id, p.Attempts[0].ID, 3000)
			return err
		}
		second := make(chan error, 1)
		if err := pgx.BeginFunc(t.Context(), k.pool, func(tx pgx.Tx) error {
			if err := begin(tx, "1"); err != nil {
				return err
			}
			go func() {
				second <- pgx.BeginFunc(t.Context(), k.pool, func(tx pgx.Tx) error { return begin(tx, "2") })
			}()
			time.Sleep(300 * time.Millisecond)
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		if err := <-second; !errors.Is(err, payment.ErrRefundInProgress) {
			t.Errorf("got %v", err)
		}
	})

	t.Run("E73 one key many times", func(t *testing.T) {
		s, b, id := paid(t, "repeat", 10_000)
		b.delay = 300 * time.Millisecond
		var wg sync.WaitGroup
		for range 8 {
			wg.Go(func() {
				if _, err := s.CreateRefund(t.Context(), ask(id, "", 3000)); err != nil {
					if _, why, _ := reason(err); why != paymentv1.ErrorReason_ERROR_REASON_REQUEST_IN_PROGRESS.String() && why != inProgress.String() {
						t.Error(err)
					}
				}
			})
		}
		wg.Wait()
		b.settle(refundSucceeded)
		first, err := s.CreateRefund(t.Context(), ask(id, "", 3000))
		if err != nil || !first.GetReplayed() || first.GetRefund().GetStatus() != paymentv1.RefundStatus_REFUND_STATUS_PENDING {
			t.Fatalf("got %v, %v", first, err)
		}
		if b.sent != 1 || b.returned() != 3000 {
			t.Errorf("returned %d with %d requests", b.returned(), b.sent)
		}
		other := ask(id, "", 3000)
		other.RequestHash = []byte("other")
		_, err = s.CreateRefund(t.Context(), other)
		wantRefused(t, err, codes.FailedPrecondition, paymentv1.ErrorReason_ERROR_REASON_IDEMPOTENCY_KEY_REUSED)
	})

	t.Run("E83 a conflict at DOKU", func(t *testing.T) {
		s, b, id := paid(t, "conflict", 10_000)
		if _, err := k.pool.Exec(t.Context(), `UPDATE attempts SET method = 'DANA', provider = 'DOKU' WHERE payment_id = $1`, id); err != nil {
			t.Fatal(err)
		}
		b.status, b.answer = refundSucceeded, &providerv1.CreateRefundResponse{Outcome: providerv1.Outcome_OUTCOME_AMBIGUOUS, ProviderCode: "4095815"}
		if res, err := s.CreateRefund(t.Context(), ask(id, "", 3000)); err != nil || res.GetRefund().GetStatus() != paymentv1.RefundStatus_REFUND_STATUS_UNKNOWN {
			t.Fatalf("got %v, %v", res, err)
		}
		// DOKU can return the money again for another key (E84).
		var key string
		if err := k.pool.QueryRow(t.Context(), `SELECT r.provider_key FROM refunds r JOIN attempts a ON a.id = attempt_id WHERE payment_id = $1`, id).Scan(&key); err != nil || key != b.key {
			t.Errorf("sent the key %q, stored %q, %v", b.key, key, err)
		}
		// It proves nothing, so the refund only fails if an admin says so.
		b.hidden = true
		if _, err := k.pool.Exec(t.Context(), `UPDATE refunds SET created_at = created_at - interval '23 hours' WHERE provider_key = $1`, key); err != nil {
			t.Fatal(err)
		}
		_, err := s.CreateRefund(t.Context(), ask(id, "next", 3000))
		wantRefused(t, err, codes.Aborted, inProgress)
		want(t, id, "UNKNOWN 3000")
		b.hidden, b.answer = false, nil
		if _, err := s.CreateRefund(t.Context(), ask(id, "next", 7000)); err != nil {
			t.Error(err)
		}
		want(t, id, "SUCCEEDED 3000", "SUCCEEDED 7000")
		if b.sent != 2 || b.returned() != 10_000 {
			t.Errorf("returned %d with %d requests", b.returned(), b.sent)
		}
	})

	t.Run("a key of the payment", func(t *testing.T) {
		s, b, id := paid(t, "shared", 10_000)
		r := ask(id, "", 3000)
		r.IdempotencyKey, r.RequestHash = "key-lookup-refund-shared", []byte("hash-lookup-refund-shared")
		_, err := s.CreateRefund(t.Context(), r)
		wantRefused(t, err, codes.FailedPrecondition, paymentv1.ErrorReason_ERROR_REASON_IDEMPOTENCY_KEY_REUSED)
		if b.sent != 0 {
			t.Error("sent")
		}
	})

	for name, tt := range map[string]struct {
		answer *providerv1.CreateRefundResponse
		err    error
		made   bool
		want   string
	}{
		"E72 lost answer":          {err: status.Error(codes.DeadlineExceeded, ""), made: true, want: "UNKNOWN"},
		"E72 lost request":         {err: status.Error(codes.Unavailable, ""), want: "UNKNOWN"},
		"E72 unclear":              {answer: &providerv1.CreateRefundResponse{Outcome: providerv1.Outcome_OUTCOME_AMBIGUOUS}, made: true, want: "UNKNOWN"},
		"E75 misleading refusal":   {answer: &providerv1.CreateRefundResponse{Outcome: providerv1.Outcome_OUTCOME_AMBIGUOUS, ProviderCode: "INELIGIBLE_TRANSACTION"}, want: "UNKNOWN"},
		"no outcome":               {answer: &providerv1.CreateRefundResponse{}, want: "UNKNOWN"},
		"confirmed another refund": {answer: &providerv1.CreateRefundResponse{Outcome: providerv1.Outcome_OUTCOME_CONFIRMED, Refund: &providerv1.Refund{ReferenceId: "x", Status: refundSucceeded}}, want: "UNKNOWN"},
		"confirmed without status": {answer: &providerv1.CreateRefundResponse{Outcome: providerv1.Outcome_OUTCOME_CONFIRMED}, want: "UNKNOWN"},
		"E71 not sent":             {answer: &providerv1.CreateRefundResponse{Outcome: providerv1.Outcome_OUTCOME_NOT_SENT}, want: "FAILED"},
		"E76 refused":              {answer: &providerv1.CreateRefundResponse{Outcome: providerv1.Outcome_OUTCOME_REJECTED, ProviderCode: "REFUND_AMOUNT_EXCEEDED"}, want: "FAILED"},
		"E79 refused but made":     {answer: &providerv1.CreateRefundResponse{Outcome: providerv1.Outcome_OUTCOME_REJECTED}, made: true, want: "FAILED"},
	} {
		t.Run(name, func(t *testing.T) {
			s, b, id := paid(t, "result-"+rand.Text(), 10_000)
			b.answer, b.err, b.refuse = tt.answer, tt.err, !tt.made
			res, err := s.CreateRefund(t.Context(), ask(id, "", 6000))
			if err != nil || res.GetRefund().GetStatus().String() != "REFUND_STATUS_"+tt.want {
				t.Fatalf("got %v, %v", res, err)
			}
			var code string
			if err := k.pool.QueryRow(t.Context(), `SELECT provider_code FROM refunds WHERE id = $1`, res.GetRefund().GetId()).Scan(&code); err != nil || code != tt.answer.GetProviderCode() {
				t.Errorf("code %q, %v", code, err)
			}
			// The same key never sends it again.
			if again, err := s.CreateRefund(t.Context(), ask(id, "", 6000)); err != nil || !again.GetReplayed() || !proto.Equal(again.GetRefund(), res.GetRefund()) || b.sent != 1 {
				t.Errorf("got %v, %v after %d requests", again, err, b.sent)
			}
			b.answer, b.err, b.refuse = nil, nil, false
			_, err = s.CreateRefund(t.Context(), ask(id, "second", 6000))
			switch {
			case tt.made: // the list of the provider has it, so it still counts
				wantRefused(t, err, codes.Aborted, inProgress)
				want(t, id, "PENDING 6000")
				b.settle(refundSucceeded)
				_, err = s.CreateRefund(t.Context(), ask(id, "second", 6000))
				wantRefused(t, err, codes.FailedPrecondition, tooLarge)
				want(t, id, "SUCCEEDED 6000")
			case tt.want == "UNKNOWN": // see TestRefundLookups
				wantRefused(t, err, codes.Aborted, inProgress)
				want(t, id, "UNKNOWN 6000")
			case err != nil:
				t.Error(err)
			default:
				want(t, id, "FAILED 6000", "PENDING 6000")
			}
			if b.returned() > 6000 {
				t.Errorf("returned %d", b.returned())
			}
		})
	}

	t.Run("a refund that fails later frees its amount", func(t *testing.T) {
		s, b, id := paid(t, "fails", 10_000)
		if _, err := s.CreateRefund(t.Context(), ask(id, "1", 10_000)); err != nil {
			t.Fatal(err)
		}
		b.settle(refundFailed)
		if _, err := s.CreateRefund(t.Context(), ask(id, "2", 10_000)); err != nil {
			t.Fatal(err)
		}
		want(t, id, "FAILED 10000", "PENDING 10000")
	})

	t.Run("not stored", func(t *testing.T) {
		s, b, id := paid(t, "nothing", 10_000)
		b.down = status.Error(codes.Aborted, "xendit is down")
		_, err := s.CreateRefund(t.Context(), ask(id, "", 3000)) // E80
		wantRefused(t, err, codes.Unavailable, paymentv1.ErrorReason_ERROR_REASON_PROVIDERS_UNAVAILABLE)
		b.down, b.noID = nil, true
		_, err = s.CreateRefund(t.Context(), ask(id, "", 3000)) // E81
		wantRefused(t, err, codes.Aborted, paymentv1.ErrorReason_ERROR_REASON_REFUND_NOT_READY)
		b.noID = false
		r := ask(id, "", 3000)
		r.MerchantId = "m2"
		if _, err := s.CreateRefund(t.Context(), r); status.Code(err) != codes.NotFound {
			t.Errorf("another merchant: got %v", err)
		}
		for _, bad := range []string{"", "x", uuid.NewV7().String()} {
			if _, err := s.CreateRefund(t.Context(), ask(bad, "", 3000)); status.Code(err) != codes.NotFound {
				t.Errorf("payment %q: got %v", bad, err)
			}
		}
		for _, amount := range []int64{0, -1} {
			if _, err := s.CreateRefund(t.Context(), ask(id, "", amount)); status.Code(err) != codes.InvalidArgument {
				t.Errorf("%d: got %v", amount, err)
			}
		}
		r = ask(id, "", 3000)
		r.AttemptId = "x"
		_, err = s.CreateRefund(t.Context(), r)
		wantRefused(t, err, codes.FailedPrecondition, cannot)
		if b.sent != 0 || keys(t, id) != 0 || len(refunds(t, id)) != 0 {
			t.Errorf("%d sent, %d keys, %v", b.sent, keys(t, id), refunds(t, id))
		}
		if _, err := s.CreateRefund(t.Context(), ask(id, "", 3000)); err != nil {
			t.Errorf("the same key later: %v", err)
		}
		(&service{db: unreachable(t)}).wantDown(t, ask(id, "", 3000))
	})

	t.Run("not paid", func(t *testing.T) {
		s, p := k.setup(t, confirmed)
		p.bank = &bank{}
		_, err := s.CreateRefund(t.Context(), ask(k.order(t, s, "refund-unpaid"), "", 3000))
		wantRefused(t, err, codes.FailedPrecondition, cannot)
	})

	t.Run("E77 a method without refunds", func(t *testing.T) {
		s, b, id := paid(t, "va", 10_000)
		if _, err := k.pool.Exec(t.Context(), `UPDATE attempts SET method = 'VA' WHERE payment_id = $1`, id); err != nil {
			t.Fatal(err)
		}
		_, err := s.CreateRefund(t.Context(), ask(id, "", 3000))
		wantRefused(t, err, codes.FailedPrecondition, cannot)
		if b.sent != 0 || keys(t, id) != 0 {
			t.Error("stored or sent")
		}
	})

	t.Run("new refunds are switched off", func(t *testing.T) {
		s, b, id := paid(t, "off", 10_000)
		first, err := s.CreateRefund(t.Context(), ask(id, "first", 3000))
		if err != nil {
			t.Fatal(err)
		}
		b.off = true
		b.settle(refundSucceeded)
		_, err = s.CreateRefund(t.Context(), ask(id, "second", 3000))
		wantRefused(t, err, codes.FailedPrecondition, paymentv1.ErrorReason_ERROR_REASON_REFUNDS_OFF)
		if b.sent != 1 || keys(t, id) != 1 {
			t.Error("stored or sent")
		}
		// The one from before still gets its result, and its key still its answer.
		want(t, id, "SUCCEEDED 3000")
		if again, err := s.CreateRefund(t.Context(), ask(id, "first", 3000)); err != nil || !again.GetReplayed() || again.GetRefund().GetId() != first.GetRefund().GetId() {
			t.Errorf("the same key: %v, %v", again, err)
		}
		b.off = false
		if _, err := s.CreateRefund(t.Context(), ask(id, "second", 3000)); err != nil || b.sent != 2 {
			t.Errorf("switched on again: %v", err)
		}
	})

	t.Run("a method that is only refunded in full", func(t *testing.T) {
		s, b, id := paid(t, "in-full", 10_000)
		b.status = refundSucceeded
		if _, err := k.pool.Exec(t.Context(), `UPDATE attempts SET method = 'SHOPEEPAY', provider = 'MIDTRANS' WHERE payment_id = $1`, id); err != nil {
			t.Fatal(err)
		}
		_, err := s.CreateRefund(t.Context(), ask(id, "part", 9999))
		wantRefused(t, err, codes.FailedPrecondition, paymentv1.ErrorReason_ERROR_REASON_FULL_REFUND_ONLY)
		if left := metadata(err)["refundable_idr"]; left != "10000" || b.sent != 0 || keys(t, id) != 0 {
			t.Errorf("stored or sent, and %s left", left)
		}
		_, err = s.CreateRefund(t.Context(), ask(id, "more", 10_001))
		wantRefused(t, err, codes.FailedPrecondition, tooLarge)
		if _, err := s.CreateRefund(t.Context(), ask(id, "all", 10_000)); err != nil || b.returned() != 10_000 {
			t.Errorf("got %v", err)
		}
		_, err = s.CreateRefund(t.Context(), ask(id, "again", 1))
		wantRefused(t, err, codes.FailedPrecondition, tooLarge)
	})

	t.Run("the limit is what came in, not what was asked", func(t *testing.T) {
		s, b, id := paid(t, "less", 9000)
		k.check(t, id, "OPEN", "PAID+")
		_, err := s.CreateRefund(t.Context(), ask(id, "", 9001))
		wantRefused(t, err, codes.FailedPrecondition, tooLarge)
		if _, err := s.CreateRefund(t.Context(), ask(id, "", 9000)); err != nil || b.returned() != 9000 {
			t.Errorf("got %v", err)
		}
	})

	t.Run("two paid attempts", func(t *testing.T) {
		s, b, id := paid(t, "two", 10_000)
		b.status = refundSucceeded
		var second string
		if err := k.pool.QueryRow(t.Context(), `INSERT INTO attempts (id, payment_id, number, method, provider, reference_id, provider_key, status, not_created_reason, provider_transaction_id, created_at, expires_at, paid_idr)
			SELECT $2, payment_id, 2, method, provider, 'two-2', 'two-2', status, '', 'pr-two-2', created_at, expires_at, paid_idr FROM attempts WHERE payment_id = $1 RETURNING id::text`, id, uuid.NewV7().String()).Scan(&second); err != nil {
			t.Fatal(err)
		}
		_, err := s.CreateRefund(t.Context(), ask(id, "1", 10_000))
		wantRefused(t, err, codes.FailedPrecondition, paymentv1.ErrorReason_ERROR_REASON_ATTEMPT_ID_REQUIRED)
		// Each has its own limit.
		p, _ := payment.GetAny(t.Context(), k.pool, id)
		for i, a := range p.Attempts {
			r := ask(id, fmt.Sprint(i), 10_000)
			r.AttemptId = a.ID
			if res, err := s.CreateRefund(t.Context(), r); err != nil || res.GetRefund().GetAttemptId() != a.ID {
				t.Errorf("attempt %d: got %v, %v", i, res, err)
			}
		}
		want(t, id, "SUCCEEDED 10000", "SUCCEEDED 10000")
	})

	t.Run("E70 the process died", func(t *testing.T) {
		s, b, id := paid(t, "died", 10_000)
		key := payment.Key{MerchantID: "m1", Key: id, Hash: ask(id, "", 3000).GetRequestHash()}
		p, err := payment.GetAny(t.Context(), k.pool, id)
		if err != nil {
			t.Fatal(err)
		}
		if err := pgx.BeginFunc(t.Context(), k.pool, func(tx pgx.Tx) error {
			_, _, err := s.rules.BeginRefund(t.Context(), tx, key, id, p.Attempts[0].ID, 3000)
			return err
		}); err != nil {
			t.Fatal(err)
		}
		_, err = s.CreateRefund(t.Context(), ask(id, "", 3000))
		wantRefused(t, err, codes.Aborted, paymentv1.ErrorReason_ERROR_REASON_REQUEST_IN_PROGRESS)
		if _, err := k.pool.Exec(t.Context(), `UPDATE refunds SET created_at = created_at - interval '1 minute' WHERE attempt_id = $1`, p.Attempts[0].ID); err != nil {
			t.Fatal(err)
		}
		for i := range 2 {
			res, err := s.CreateRefund(t.Context(), ask(id, "", 3000))
			if err != nil || res.GetRefund().GetStatus() != paymentv1.RefundStatus_REFUND_STATUS_UNKNOWN || res.GetReplayed() != (i > 0) {
				t.Fatalf("got %v, %v", res, err)
			}
		}
		_, err = s.CreateRefund(t.Context(), ask(id, "other", 3000))
		wantRefused(t, err, codes.Aborted, inProgress)
		if b.sent != 0 {
			t.Error("it was sent")
		}
	})

	t.Run("webhook", func(t *testing.T) {
		s, b, id := paid(t, "webhook", 10_000)
		if _, err := s.CreateRefund(t.Context(), ask(id, "", 3000)); err != nil {
			t.Fatal(err)
		}
		reference := b.list[0].GetReferenceId()
		receive := func(reference string) error {
			value, err := proto.Marshal(&providerv1.WebhookReceived{EventId: "refund.1", Provider: commonv1.Provider_PROVIDER_XENDIT, ReferenceId: reference, Subject: providerv1.WebhookSubject_WEBHOOK_SUBJECT_REFUND})
			if err != nil {
				t.Fatal(err)
			}
			apply, err := s.providerEvent(t.Context(), events.Event{ID: "refund.1", Topic: events.ProviderEvents, Value: value})
			if err != nil {
				return err
			}
			return pgx.BeginFunc(t.Context(), k.pool, apply)
		}
		// Only the list counts, not that a webhook came.
		if err := receive(reference); err != nil {
			t.Fatal(err)
		}
		want(t, id, "PENDING 3000")
		if err := receive("nobody"); err == nil {
			t.Error("a refund that is not ours was accepted")
		}
		b.hidden = true
		if err := receive(reference); err == nil {
			t.Error("a refund that is not in the list was accepted")
		}
		b.hidden = false
		for _, s := range []providerv1.RefundStatus{refundSucceeded, refundPending, refundFailed} {
			b.settle(s)
			if err := receive(reference); err != nil {
				t.Fatal(err)
			}
			want(t, id, "SUCCEEDED 3000") // nothing takes it back
		}
	})
}

func (s *service) wantDown(t *testing.T, r *paymentv1.CreateRefundRequest) {
	t.Helper()
	if _, err := s.CreateRefund(t.Context(), r); status.Code(err) != codes.Unavailable {
		t.Errorf("without a database: got %v", err)
	}
}

func metadata(err error) map[string]string {
	for _, d := range status.Convert(err).Details() {
		if info, ok := d.(*errdetails.ErrorInfo); ok {
			return info.GetMetadata()
		}
	}
	return nil
}

// pay records money for the only attempt of a payment.
func pay(t *testing.T, k lookupTest, s *service, id, transactionID string, amount int64) {
	t.Helper()
	var reference string
	if err := k.pool.QueryRow(t.Context(), `SELECT reference_id FROM attempts WHERE payment_id = $1`, id).Scan(&reference); err != nil {
		t.Fatal(err)
	}
	if err := pgx.BeginFunc(t.Context(), k.pool, func(tx pgx.Tx) error {
		_, err := s.rules.Record(t.Context(), tx, reference, payment.Answer{Status: payment.Paid, TransactionID: transactionID, AmountIDR: amount})
		return err
	}); err != nil {
		t.Fatal(err)
	}
}

// upgrade fills a database that has only the migrations before one, and then
// runs the rest.
func upgrade(t *testing.T, pool *pgxpool.Pool, from, data string) *pgxpool.Pool {
	t.Helper()
	name := "before_" + from
	if _, err := pool.Exec(t.Context(), `CREATE DATABASE `+name); err != nil {
		t.Fatal(err)
	}
	config := pool.Config().ConnConfig
	t.Setenv("DATABASE_URL", fmt.Sprintf("postgres://%s:%s@%s:%d/%s?sslmode=disable", config.User, config.Password, config.Host, config.Port, name))
	before := fstest.MapFS{}
	names, err := fs.Glob(migrations, "migrations/*.sql")
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range names {
		if name < "migrations/"+from {
			b, err := fs.ReadFile(migrations, name)
			if err != nil {
				t.Fatal(err)
			}
			before[name] = &fstest.MapFile{Data: b}
		}
	}
	old, err := db.Open(t.Context(), before)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := old.Exec(t.Context(), data); err != nil {
		t.Fatal(err)
	}
	old.Close()
	now, err := db.Open(context.WithoutCancel(t.Context()), migrations)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(now.Close)
	return now
}

// Rows that are older than a column get a value that fits.
func TestOldRows(t *testing.T) {
	pool := testDB(t)
	const payments = `
		INSERT INTO payments (id, merchant_id, order_reference, amount_idr, status, checkout_token, created_at, expires_at) VALUES ('00000000-0000-0000-0000-000000000001', 'm1', 'o1', 10000, 'PAID', 't1', now(), now());
		INSERT INTO attempts (id, payment_id, number, method, provider, reference_id, provider_key, status, not_created_reason, provider_transaction_id, created_at, expires_at)
			SELECT ('00000000-0000-0000-0000-00000000000' || n)::uuid, '00000000-0000-0000-0000-000000000001', n, 'QRIS', 'XENDIT', 'ref' || n, 'key' || n, s, '', 'pr-' || n, now(), now()
			FROM (VALUES (1, 'PAID'), (2, 'PAID'), (3, 'FAILED')) v (n, s);`

	t.Run("a paid attempt gets its limit", func(t *testing.T) {
		now := upgrade(t, pool, "00009", payments+`
			INSERT INTO review_items (id, attempt_id, provider, provider_transaction_id, amount_idr, reason, created_at) VALUES
				('00000000-0000-0000-0000-000000000001', '00000000-0000-0000-0000-000000000001', 'XENDIT', 'pr-second', 5, 'EXTRA_PAYMENT', now()),
				('00000000-0000-0000-0000-000000000002', '00000000-0000-0000-0000-000000000002', 'XENDIT', 'pr-2', 9000, 'WRONG_AMOUNT', now())`)
		rows, _ := now.Query(t.Context(), `SELECT paid_idr FROM attempts ORDER BY number`)
		if got, err := pgx.CollectRows(rows, pgx.RowTo[int64]); err != nil || !slices.Equal(got, []int64{10_000, 9000, 0}) {
			t.Errorf("got %v, %v", got, err)
		}
	})

	t.Run("a refund that is not done is looked up", func(t *testing.T) {
		now := upgrade(t, pool, "00010", payments+`
			INSERT INTO refunds (id, attempt_id, amount_idr, status, reference_id, provider_key, provider_refund_id, provider_code, created_at)
				SELECT ('00000000-0000-0000-0000-00000000000' || n)::uuid, '00000000-0000-0000-0000-000000000001', 1, s, 'refund' || n, 'refundkey' || n, '', '', now()
				FROM (VALUES (1, 'SUCCEEDED'), (2, 'FAILED'), (3, 'PENDING')) v (n, s)`)
		l, err := payment.ClaimRefundLookup(t.Context(), now)
		if err != nil || l == nil || !strings.HasSuffix(l.RefundID, "3") {
			t.Errorf("got %v, %v", l, err)
		}
		if l, err := payment.ClaimRefundLookup(t.Context(), now); err != nil || l != nil {
			t.Errorf("also got %v, %v", l, err)
		}
	})

	t.Run("a review whose money went back is done", func(t *testing.T) {
		now := upgrade(t, pool, "00011", payments+`
			UPDATE attempts SET paid_idr = 10000 WHERE number < 3;
			INSERT INTO review_items (id, attempt_id, provider, provider_transaction_id, amount_idr, reason, created_at)
				SELECT ('00000000-0000-0000-0000-00000000000' || n)::uuid, ('00000000-0000-0000-0000-00000000000' || attempt)::uuid, 'XENDIT', tx, 10000, 'EXTRA_PAYMENT', '2026-12-28'
				FROM (VALUES (1, 1, 'pr-1'), (2, 1, 'pr-second'), (3, 2, 'ref2')) v (n, attempt, tx);
			INSERT INTO refunds (id, attempt_id, amount_idr, status, reference_id, provider_key, provider_refund_id, provider_code, created_at)
				SELECT ('00000000-0000-0000-0000-00000000000' || n)::uuid, ('00000000-0000-0000-0000-00000000000' || attempt)::uuid, amount, s, 'refund' || n, 'refundkey' || n, '', '', now()
				FROM (VALUES (1, 1, 4000, 'SUCCEEDED'), (2, 1, 6000, 'SUCCEEDED'), (3, 2, 4000, 'SUCCEEDED'), (4, 2, 6000, 'FAILED')) v (n, attempt, amount, s)`)
		rows, _ := now.Query(t.Context(), `SELECT status FROM review_items WHERE paid_at = created_at ORDER BY id`)
		if got, err := pgx.CollectRows(rows, pgx.RowTo[string]); err != nil || !slices.Equal(got, []string{"DONE", "OPEN", "OPEN"}) {
			t.Errorf("got %v, %v", got, err)
		}
	})
}
