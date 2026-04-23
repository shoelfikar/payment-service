package main

import (
	"context"
	"errors"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	commonv1 "github.com/shoelfikar/payment-shared/gen/common/v1"
	paymentv1 "github.com/shoelfikar/payment-shared/gen/payment/v1"
	providerv1 "github.com/shoelfikar/payment-shared/gen/provider/v1"

	"github.com/shoelfikar/payment-service/internal/payment"
)

// DOKU answers a create by OVO only after the customer did something.
func TestWaitingForCustomer(t *testing.T) {
	const phone = "+6281298765432"
	k := lookupTest{testDB(t)}
	if r := payment.DefaultRules; r.WaitTimeout <= waitTimeout+storeTimeout {
		t.Errorf("a lookup starts after %s, before the create ends", r.WaitTimeout)
	}
	confirmed := func(s txStatus) createFunc {
		return func(context.Context) (*providerv1.CreateTransactionResponse, error) {
			return &providerv1.CreateTransactionResponse{Outcome: providerv1.Outcome_OUTCOME_CONFIRMED, Transaction: transaction("ref", s, 10_000)}, nil
		}
	}
	is := func(s txStatus) findFunc {
		return func() ([]*providerv1.Transaction, error) {
			return []*providerv1.Transaction{transaction("ref", s, 10_000)}, nil
		}
	}
	ambiguous, notSent := outcome(providerv1.Outcome_OUTCOME_AMBIGUOUS), outcome(providerv1.Outcome_OUTCOME_NOT_SENT)
	order := func(name string) *paymentv1.CreatePaymentRequest {
		r := request("waiting-" + name)
		r.Method, r.CustomerPhone = commonv1.Method_METHOD_OVO, phone
		return r
	}
	setup := func(t *testing.T, creates ...createFunc) (*service, *provider) {
		s, p := k.setup(t, creates...)
		p.method, p.find = commonv1.Method_METHOD_OVO, k.nothing
		p.first.Store(int32(commonv1.Provider_PROVIDER_DOKU))
		return s, p
	}
	// held answers as create says, but only after release.
	held := func(t *testing.T, create createFunc) (_ createFunc, release func()) {
		ready := make(chan struct{})
		return func(ctx context.Context) (*providerv1.CreateTransactionResponse, error) {
			if end, _ := ctx.Deadline(); time.Until(end) < 91*time.Second {
				t.Errorf("it only waits %s", time.Until(end))
			}
			<-ready
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			return create(ctx)
		}, func() { close(ready) }
	}
	ask := func(t *testing.T, s *service, r *paymentv1.CreatePaymentRequest) *paymentv1.CreatePaymentResponse {
		t.Helper()
		// The merchant hangs up as soon as there is an answer.
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		res, err := s.CreatePayment(ctx, r)
		if err != nil {
			t.Fatal(err)
		}
		return res
	}
	// becomes waits for the background.
	becomes := func(t *testing.T, id string, want ...string) {
		t.Helper()
		for end := time.Now().Add(5 * time.Second); time.Now().Before(end); time.Sleep(10 * time.Millisecond) {
			if got := k.attempts(t, id); got[0] == want[0] && len(got) == len(want) && got[len(got)-1] == want[len(want)-1] {
				return
			}
		}
		t.Fatalf("got %v, want %v", k.attempts(t, id), want)
	}
	locked := func(t *testing.T, s *service, id string) bool {
		t.Helper()
		res, err := s.GetPayment(t.Context(), &paymentv1.GetPaymentRequest{MerchantId: "m1", PaymentId: id})
		if err != nil {
			t.Fatal(err)
		}
		return res.GetPayment().GetLockedUntil() != nil
	}

	for name, tt := range map[string]struct {
		create          createFunc
		payment, status string
		locked          bool
	}{
		"paid":             {confirmed(isPaid), "PAID", "PAID", true},
		"E53 refused":      {confirmed(isFailed), "OPEN", "FAILED", false},
		"E28 code 68":      {ambiguous, "OPEN", "UNKNOWN", true},
		"E17 a bad create": {outcome(providerv1.Outcome_OUTCOME_REJECTED), "OPEN", "NOT_CREATED", false},
		"no provider-service": {func(context.Context) (*providerv1.CreateTransactionResponse, error) { return nil, errors.New("gone") },
			"OPEN", "UNKNOWN", true},
	} {
		t.Run(name, func(t *testing.T) {
			create, release := held(t, tt.create)
			s, p := setup(t, create)
			first := ask(t, s, order(name))
			made := first.GetPayment()
			if a := made.GetAttempts(); first.GetReplayed() || len(a) != 1 || a[0].GetStatus() != paymentv1.AttemptStatus_ATTEMPT_STATUS_SENDING || made.GetLockedUntil() == nil || made.GetCheckoutToken() == "" {
				t.Errorf("got %v", first)
			}
			same := func() {
				t.Helper()
				if res := ask(t, s, order(name)); !res.GetReplayed() || !proto.Equal(res.GetPayment(), made) {
					t.Errorf("the same request got %v", res)
				}
			}
			same()
			k.check(t, made.GetId(), "OPEN", "SENDING")
			release()
			becomes(t, made.GetId(), tt.status)
			k.check(t, made.GetId(), tt.payment, tt.status)
			same()
			if got := locked(t, s, made.GetId()); got != tt.locked {
				t.Errorf("locked: %v", got)
			}
			if n := p.creates.Load(); n != 1 || p.phone.Load() != phone {
				t.Errorf("%d creates, phone %v", n, p.phone.Load())
			}
		})
	}

	t.Run("E10 the next provider takes over", func(t *testing.T) {
		s, p := setup(t, notSent, confirmed(isPending))
		p.second.Store(int32(commonv1.Provider_PROVIDER_XENDIT))
		id := ask(t, s, order("next")).GetPayment().GetId()
		becomes(t, id, "NOT_CREATED", "PENDING")
		if got := commonv1.Provider(p.sent.Load().GetProvider()); got != commonv1.Provider_PROVIDER_XENDIT || p.phone.Load() != phone {
			t.Errorf("%s got phone %v", got, p.phone.Load())
		}
		if res := ask(t, s, order("next")); !res.GetReplayed() || len(res.GetPayment().GetAttempts()) != 2 || p.creates.Load() != 2 {
			t.Errorf("got %v after %d creates", res, p.creates.Load())
		}
	})

	t.Run("E12 the merchant can try again", func(t *testing.T) {
		create, release := held(t, confirmed(isPaid))
		s, p := setup(t, notSent, create)
		id := ask(t, s, order("again")).GetPayment().GetId()
		becomes(t, id, "NOT_CREATED")
		if locked(t, s, id) {
			t.Error("nobody was asked to pay, but the payment is locked")
		}
		res := ask(t, s, order("again"))
		if a := res.GetPayment().GetAttempts(); res.GetReplayed() || res.GetPayment().GetId() != id || len(a) != 2 || a[1].GetStatus() != paymentv1.AttemptStatus_ATTEMPT_STATUS_SENDING {
			t.Errorf("got %v", res)
		}
		if again := ask(t, s, order("again")); !again.GetReplayed() || !proto.Equal(again.GetPayment(), res.GetPayment()) {
			t.Errorf("the same request got %v", again)
		}
		release()
		becomes(t, id, "NOT_CREATED", "PAID")
		k.check(t, id, "PAID", "NOT_CREATED", "PAID")
		if p.creates.Load() != 2 {
			t.Errorf("%d creates", p.creates.Load())
		}
	})

	t.Run("E05 the process dies", func(t *testing.T) {
		create, release := held(t, ambiguous)
		s, p := setup(t, create)
		id := ask(t, s, order("dies")).GetPayment().GetId()
		k.advance(t, id, 105*time.Second)
		if n := k.due(t, s); n != 0 {
			t.Errorf("%d lookups while the customer can still answer", n)
		}
		k.advance(t, id, 5*time.Second)
		k.due(t, s)
		k.check(t, id, "OPEN", "UNKNOWN")
		p.find = is(isPaid)
		k.advance(t, id, time.Second)
		k.due(t, s)
		k.check(t, id, "PAID", "PAID")
		release() // too late to change anything
		time.Sleep(200 * time.Millisecond)
		k.check(t, id, "PAID", "PAID")
	})

	t.Run("E55 code 68 until the end", func(t *testing.T) {
		s, p := setup(t, ambiguous)
		p.find = is(isUnknown)
		id := ask(t, s, order("68")).GetPayment().GetId()
		becomes(t, id, "UNKNOWN")
		k.advance(t, id, 47*time.Hour)
		k.due(t, s)
		k.check(t, id, "OPEN", "UNKNOWN")
		k.advance(t, id, 2*time.Hour)
		k.due(t, s)
		if err := s.expireAbandoned(t.Context()); err != nil {
			t.Error(err)
		}
		k.check(t, id, "EXPIRED", "EXPIRED")
	})

	t.Run("E38 another provider until the end", func(t *testing.T) {
		s, p := setup(t, ambiguous)
		p.first.Store(int32(commonv1.Provider_PROVIDER_XENDIT))
		p.find = is(isUnknown)
		made := ask(t, s, order("38")).GetPayment()
		if a := made.GetAttempts(); a[0].GetStatus() != paymentv1.AttemptStatus_ATTEMPT_STATUS_UNKNOWN {
			t.Errorf("the answer came before the one of Xendit: %v", a)
		}
		id := made.GetId()
		k.advance(t, id, 49*time.Hour)
		k.due(t, s)
		if got := k.attempts(t, id); got[0] != "UNKNOWN" {
			t.Errorf("got %v", got)
		}
	})
	k.hasNo(t, phone[3:])
}
