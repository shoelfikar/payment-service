package main

import (
	"context"
	"errors"
	"testing"

	"github.com/jackc/pgx/v5"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	commonv1 "github.com/shoelfikar/payment-shared/gen/common/v1"
	paymentv1 "github.com/shoelfikar/payment-shared/gen/payment/v1"
	providerv1 "github.com/shoelfikar/payment-shared/gen/provider/v1"
	"github.com/shoelfikar/payment-shared/kit/events"

	"github.com/shoelfikar/payment-service/internal/payment"
)

type txStatus = providerv1.TransactionStatus

const (
	isPending = providerv1.TransactionStatus_TRANSACTION_STATUS_PENDING
	isPaid    = providerv1.TransactionStatus_TRANSACTION_STATUS_PAID
	isFailed  = providerv1.TransactionStatus_TRANSACTION_STATUS_FAILED
	isExpired = providerv1.TransactionStatus_TRANSACTION_STATUS_EXPIRED
	isUnknown = providerv1.TransactionStatus_TRANSACTION_STATUS_UNSPECIFIED
)

func transaction(id string, s txStatus, amount int64) *providerv1.Transaction {
	return &providerv1.Transaction{ProviderTransactionId: id, Status: s, AmountIdr: amount}
}

func TestProviderEvents(t *testing.T) {
	pool := testDB(t)
	// order creates a payment and returns it with the reference of its attempt.
	order := func(t *testing.T, s *service, name string) (id, reference string) {
		t.Helper()
		res, err := s.CreatePayment(t.Context(), request(name))
		if err != nil {
			t.Fatal(err)
		}
		id = res.GetPayment().GetId()
		if err := pool.QueryRow(t.Context(), `SELECT reference_id FROM attempts WHERE payment_id = $1`, id).Scan(&reference); err != nil {
			t.Fatal(err)
		}
		return id, reference
	}
	event := func(reference string, change ...func(*providerv1.WebhookReceived)) events.Event {
		in := &providerv1.WebhookReceived{EventId: "webhook.1", Provider: commonv1.Provider_PROVIDER_XENDIT, ReferenceId: reference, Subject: providerv1.WebhookSubject_WEBHOOK_SUBJECT_PAYMENT}
		for _, c := range change {
			c(in)
		}
		value, err := proto.Marshal(in)
		if err != nil {
			t.Fatal(err)
		}
		return events.Event{ID: in.GetEventId(), Topic: events.ProviderEvents, Key: reference, Value: value}
	}
	// receive does what kit/events does with an event.
	receive := func(ctx context.Context, s *service, e events.Event) error {
		apply, err := s.providerEvent(ctx, e)
		if err != nil {
			return err
		}
		return pgx.BeginFunc(ctx, pool, apply)
	}
	check := func(t *testing.T, id, wantPayment, wantAttempt string, paidEvents, reviews int) {
		t.Helper()
		var p, a string
		var e, r int
		if err := pool.QueryRow(t.Context(), `SELECT p.status, a.status, (SELECT count(*) FROM outbox WHERE key = p.id::text), (SELECT count(*) FROM review_items WHERE attempt_id = a.id)
			FROM payments p JOIN attempts a ON a.payment_id = p.id WHERE p.id = $1`, id).Scan(&p, &a, &e, &r); err != nil {
			t.Fatal(err)
		}
		if p != wantPayment || a != wantAttempt || e != paidEvents || r != reviews {
			t.Errorf("payment %s, attempt %s, %d events, %d reviews; want %s, %s, %d, %d", p, a, e, r, wantPayment, wantAttempt, paidEvents, reviews)
		}
	}
	finds := func(found ...*providerv1.Transaction) func() ([]*providerv1.Transaction, error) {
		return func() ([]*providerv1.Transaction, error) { return found, nil }
	}

	for name, c := range map[string]struct {
		found            []*providerv1.Transaction
		payment, attempt string
		events, reviews  int
	}{
		"paid":                          {[]*providerv1.Transaction{transaction("pr-1", isPaid, 10_000)}, "PAID", "PAID", 1, 0},
		"E49 not paid at the provider":  {[]*providerv1.Transaction{transaction("pr-1", isPending, 10_000)}, "OPEN", "PENDING", 0, 0},
		"expired":                       {[]*providerv1.Transaction{transaction("pr-1", isExpired, 10_000)}, "OPEN", "EXPIRED", 0, 0},
		"E38 and E96 unknown status":    {[]*providerv1.Transaction{transaction("pr-1", isUnknown, 10_000)}, "OPEN", "PENDING", 0, 0},
		"E96 only one is unknown":       {[]*providerv1.Transaction{transaction("pr-0", isUnknown, 10_000), transaction("pr-1", isPaid, 10_000)}, "PAID", "PAID", 1, 0},
		"failed":                        {[]*providerv1.Transaction{transaction("pr-1", isFailed, 10_000)}, "OPEN", "FAILED", 0, 0},
		"E63 another amount":            {[]*providerv1.Transaction{transaction("wa-1", isPaid, 9_000)}, "OPEN", "PAID", 0, 1},
		"paid twice at the provider":    {[]*providerv1.Transaction{transaction("two-1", isPaid, 10_000), transaction("two-2", isPaid, 10_000)}, "PAID", "PAID", 1, 1},
		"one ended and one can be paid": {[]*providerv1.Transaction{transaction("pr-0", isExpired, 10_000), transaction("pr-1", isPending, 10_000)}, "OPEN", "PENDING", 0, 0},
		"one ended and one is paid":     {[]*providerv1.Transaction{transaction("pr-0", isExpired, 10_000), transaction("pr-1", isPaid, 10_000)}, "PAID", "PAID", 1, 0},
	} {
		t.Run(name, func(t *testing.T) {
			p := &provider{create: confirmed, find: finds(c.found...)}
			s := &service{db: pool, rules: payment.DefaultRules, provider: client{p}}
			id, reference := order(t, s, "event-"+name)
			// E45: the same event and another webhook change nothing more.
			for range 3 {
				if err := receive(t.Context(), s, event(reference)); err != nil {
					t.Fatal(err)
				}
			}
			check(t, id, c.payment, c.attempt, c.events, c.reviews)
			got, err := s.GetPayment(t.Context(), &paymentv1.GetPaymentRequest{MerchantId: "m1", PaymentId: id})
			if err != nil || got.GetPayment().GetStatus().String() != "PAYMENT_STATUS_"+c.payment {
				t.Errorf("GetPayment = %v, %v", got, err)
			}
		})
	}

	t.Run("E46 an old answer does not undo a payment", func(t *testing.T) {
		p := &provider{create: confirmed, find: finds(transaction("pr-1", isPaid, 10_000))}
		s := &service{db: pool, rules: payment.DefaultRules, provider: client{p}}
		id, reference := order(t, s, "late")
		for _, st := range []txStatus{isPaid, isPending, isExpired} {
			p.find = finds(transaction("pr-1", st, 10_000))
			if err := receive(t.Context(), s, event(reference)); err != nil {
				t.Fatal(err)
			}
		}
		check(t, id, "PAID", "PAID", 1, 0)
	})

	t.Run("E47 the webhook comes before the answer to the create", func(t *testing.T) {
		p := &provider{find: finds(transaction("pr-1", isPaid, 10_000))}
		s := &service{db: pool, rules: payment.DefaultRules, provider: client{p}}
		p.create = func(ctx context.Context) (*providerv1.CreateTransactionResponse, error) {
			var reference string
			if err := pool.QueryRow(ctx, `SELECT reference_id FROM attempts WHERE status = 'SENDING'`).Scan(&reference); err != nil {
				return nil, err
			}
			if err := receive(ctx, s, event(reference)); err != nil {
				t.Error(err)
			}
			return confirmed(ctx)
		}
		id, _ := order(t, s, "early")
		check(t, id, "PAID", "PAID", 1, 0)
	})

	// Midtrans only finds the first payment by its reference.
	t.Run("E37 the webhook names another payment of the reference", func(t *testing.T) {
		first, second := transaction("mt-1", isPaid, 10_000), transaction("mt-2", isPaid, 10_000)
		p := &provider{create: confirmed}
		s := &service{db: pool, rules: payment.DefaultRules, provider: client{p}}
		id, reference := order(t, s, "names")
		for _, c := range []struct {
			transaction string
			found       []*providerv1.Transaction
		}{{"mt-1", []*providerv1.Transaction{first}}, {"mt-2", []*providerv1.Transaction{first, second}}} {
			p.find = finds(c.found...)
			if err := receive(t.Context(), s, event(reference, func(w *providerv1.WebhookReceived) { w.ProviderTransactionId = c.transaction })); err != nil {
				t.Fatal(err)
			}
			if got := p.wanted.Load(); got != c.transaction {
				t.Errorf("searched for %q, want %q", got, c.transaction)
			}
		}
		check(t, id, "PAID", "PAID", 1, 1)
	})

	t.Run("a webhook solves an unknown attempt", func(t *testing.T) {
		p := &provider{create: outcome(providerv1.Outcome_OUTCOME_AMBIGUOUS), find: finds(transaction("pr-1", isPaid, 10_000))}
		s := &service{db: pool, rules: payment.DefaultRules, provider: client{p}}
		id, reference := order(t, s, "unknown")
		check(t, id, "OPEN", "UNKNOWN", 0, 0)
		if err := receive(t.Context(), s, event(reference)); err != nil {
			t.Fatal(err)
		}
		check(t, id, "PAID", "PAID", 1, 0)
	})

	t.Run("events that change nothing", func(t *testing.T) {
		p := &provider{create: confirmed, find: finds(transaction("pr-1", isPaid, 10_000))}
		s := &service{db: pool, rules: payment.DefaultRules, provider: client{p}}
		id, reference := order(t, s, "nothing")
		broken := event(reference)
		broken.Value = []byte("\xff")
		for name, e := range map[string]events.Event{
			"E48 unknown reference": event("nobody"),
			"E48 another provider":  event(reference, func(w *providerv1.WebhookReceived) { w.Provider = commonv1.Provider_PROVIDER_DOKU }),
			"a refund":              event(reference, func(w *providerv1.WebhookReceived) { w.Subject = providerv1.WebhookSubject_WEBHOOK_SUBJECT_REFUND }),
			"E92 broken":            broken,
		} {
			// Unavailable would stop the queue, and nil would hide the event.
			if err := receive(t.Context(), s, e); err == nil || status.Code(err) == codes.Unavailable {
				t.Errorf("%s: got %v", name, err)
			}
		}
		if n := p.finds.Load(); n != 0 {
			t.Errorf("the provider was asked %d times", n)
		}
		for name, find := range map[string]func() ([]*providerv1.Transaction, error){
			"an empty answer":        finds(),
			"E50 the provider fails": func() ([]*providerv1.Transaction, error) { return nil, status.Error(codes.Aborted, "xendit is down") },
		} {
			p.find = find
			if err := receive(t.Context(), s, event(reference)); err == nil || status.Code(err) == codes.Unavailable {
				t.Errorf("%s: got %v", name, err)
			}
		}
		// E95: kit/events waits when it sees this code.
		p.find = func() ([]*providerv1.Transaction, error) {
			return nil, status.Error(codes.Unavailable, "provider-service is down")
		}
		if err := receive(t.Context(), s, event(reference)); status.Code(err) != codes.Unavailable {
			t.Errorf("provider-service is down: got %v", err)
		}
		check(t, id, "OPEN", "PENDING", 0, 0)
	})

	t.Run("E60 nothing is left of a change that fails", func(t *testing.T) {
		p := &provider{create: confirmed, find: finds(transaction("pr-1", isPaid, 10_000))}
		s := &service{db: pool, rules: payment.DefaultRules, provider: client{p}}
		id, reference := order(t, s, "crash")
		apply, err := s.providerEvent(t.Context(), event(reference))
		if err != nil {
			t.Fatal(err)
		}
		crash := errors.New("crash")
		if err := pgx.BeginFunc(t.Context(), pool, func(tx pgx.Tx) error { return errors.Join(apply(tx), crash) }); !errors.Is(err, crash) {
			t.Fatal(err)
		}
		check(t, id, "OPEN", "PENDING", 0, 0)
		if err := receive(t.Context(), s, event(reference)); err != nil {
			t.Fatal(err)
		}
		check(t, id, "PAID", "PAID", 1, 0)
	})

	t.Run("an answer that cannot be stored is an error", func(t *testing.T) {
		p := &provider{create: confirmed, find: finds(transaction("pr-1", isPaid, 10_000))}
		s := &service{db: pool, rules: payment.DefaultRules, provider: client{p}}
		_, reference := order(t, s, "gone")
		apply, err := s.providerEvent(t.Context(), event(reference))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := pool.Exec(t.Context(), `UPDATE attempts SET reference_id = 'other' WHERE reference_id = $1`, reference); err != nil {
			t.Fatal(err)
		}
		// Without an error, kit/events would count the event as done.
		if err := pgx.BeginFunc(t.Context(), pool, apply); !errors.Is(err, payment.ErrNotFound) {
			t.Errorf("got %v", err)
		}
	})
}
