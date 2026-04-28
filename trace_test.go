package main

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"google.golang.org/protobuf/proto"

	commonv1 "github.com/shoelfikar/payment-shared/gen/common/v1"
	paymentv1 "github.com/shoelfikar/payment-shared/gen/payment/v1"
	providerv1 "github.com/shoelfikar/payment-shared/gen/provider/v1"
	"github.com/shoelfikar/payment-shared/kit/events"
)

// One payment has one trace, although its lookups and webhooks come later.
func TestPaymentTrace(t *testing.T) {
	k := lookupTest{testDB(t)}
	spans := tracetest.NewSpanRecorder()
	before := otel.GetTracerProvider()
	otel.SetTracerProvider(trace.NewTracerProvider(trace.WithSpanProcessor(spans)))
	t.Cleanup(func() { otel.SetTracerProvider(before) })
	tracer := otel.Tracer("test")
	lost := outcome(providerv1.Outcome_OUTCOME_AMBIGUOUS)

	// create returns the payment and the trace of its request.
	create := func(t *testing.T, s *service, name string) (id, traceID string) {
		t.Helper()
		ctx, span := tracer.Start(t.Context(), "request")
		defer span.End()
		res, err := s.CreatePayment(ctx, request("trace-"+name))
		if err != nil {
			t.Fatal(err)
		}
		return res.GetPayment().GetId(), span.SpanContext().TraceID().String()
	}
	// ended returns the finished spans with this name, and forgets all spans.
	ended := func(name string) (found []trace.ReadOnlySpan) {
		found = slices.DeleteFunc(spans.Ended(), func(s trace.ReadOnlySpan) bool { return s.Name() != name })
		spans.Reset()
		return found
	}
	// announced is the trace that the event for the merchant continues.
	announced := func(t *testing.T, id string) string {
		t.Helper()
		var parent string
		if err := k.pool.QueryRow(t.Context(), `SELECT split_part(traceparent, '-', 2) FROM outbox WHERE key = $1`, id).Scan(&parent); err != nil {
			t.Fatal(err)
		}
		return parent
	}
	// webhook handles one, inside the trace of the webhook.
	webhook := func(t *testing.T, s *service, id string) (traceID string) {
		t.Helper()
		in := &providerv1.WebhookReceived{EventId: "webhook." + id, Provider: commonv1.Provider_PROVIDER_XENDIT, Subject: providerv1.WebhookSubject_WEBHOOK_SUBJECT_PAYMENT}
		if err := k.pool.QueryRow(t.Context(), `SELECT reference_id FROM attempts WHERE payment_id = $1 ORDER BY number LIMIT 1`, id).Scan(&in.ReferenceId); err != nil {
			t.Fatal(err)
		}
		value, err := proto.Marshal(in)
		if err != nil {
			t.Fatal(err)
		}
		ctx, span := tracer.Start(t.Context(), "webhook")
		defer span.End()
		apply, err := s.providerEvent(ctx, events.Event{ID: in.EventId, Topic: events.ProviderEvents, Value: value})
		if err != nil {
			t.Fatal(err)
		}
		if err := pgx.BeginFunc(ctx, k.pool, apply); err != nil {
			t.Fatal(err)
		}
		return span.SpanContext().TraceID().String()
	}

	t.Run("a lost answer, a lookup and a webhook", func(t *testing.T) {
		s, p := k.setup(t, lost)
		id, want := create(t, s, "lost")
		p.find = k.finds(isPending)
		k.advance(t, id, 2*time.Second)
		if n := k.due(t, s); n != 1 {
			t.Fatalf("%d lookups", n)
		}
		if got := ended("lookup"); len(got) != 1 || got[0].SpanContext().TraceID().String() != want {
			t.Errorf("the lookup is not in the trace of the payment: %v", got)
		}
		p.find = k.finds(isPaid)
		from := webhook(t, s, id)
		k.check(t, id, "PAID", k.attempts(t, id)...)
		if got := announced(t, id); got != want || got == from {
			t.Errorf("the merchant is told in trace %s, want %s", got, want)
		}
		both := spans.Ended()
		check := slices.IndexFunc(both, func(s trace.ReadOnlySpan) bool { return s.Name() == "check webhook" })
		hook := slices.IndexFunc(both, func(s trace.ReadOnlySpan) bool { return s.Name() == "webhook" })
		if check < 0 || hook < 0 {
			t.Fatalf("spans %v", both)
		}
		for _, c := range []struct {
			span trace.ReadOnlySpan
			to   string
		}{{both[check], from}, {both[hook], want}} {
			if l := c.span.Links(); len(l) != 1 || l[0].SpanContext.TraceID().String() != c.to {
				t.Errorf("%s has links %v, want trace %s", c.span.Name(), l, c.to)
			}
		}
	})

	t.Run("the replacement of a lost attempt", func(t *testing.T) {
		var replaced string
		s, p := k.setup(t, lost, func(ctx context.Context) (*providerv1.CreateTransactionResponse, error) {
			_, span := tracer.Start(ctx, "second create")
			defer span.End()
			replaced = span.SpanContext().TraceID().String()
			return confirmed(ctx)
		})
		id, want := create(t, s, "replaced")
		p.find = k.nothing
		k.advance(t, id, 11*time.Second)
		k.due(t, s)
		if replaced != want {
			t.Errorf("the second create is in trace %q, want %s", replaced, want)
		}
	})

	t.Run("routine lookups stay out until one finds the money", func(t *testing.T) {
		s, p := k.setup(t, confirmed)
		id, want := create(t, s, "routine")
		p.find = k.finds(isPending)
		spans.Reset()
		k.advance(t, id, 2*time.Minute)
		k.due(t, s)
		all := spans.Ended()
		if len(all) == 0 || slices.ContainsFunc(all, func(s trace.ReadOnlySpan) bool { return s.SpanContext().TraceID().String() == want }) {
			t.Errorf("a routine lookup is in the trace of the payment: %v", all)
		}
		p.find = k.finds(isPaid)
		k.advance(t, id, 2*time.Minute)
		k.due(t, s)
		if got := announced(t, id); got != want {
			t.Errorf("the merchant is told in trace %s, want %s", got, want)
		}
	})

	t.Run("an attempt that stays unknown", func(t *testing.T) {
		s, p := k.setup(t, lost, confirmed)
		id, want := create(t, s, "old")
		p.find = k.fails
		k.advance(t, id, 11*time.Minute)
		spans.Reset()
		k.due(t, s)
		if got := ended("lookup"); len(got) == 0 || got[0].SpanContext().TraceID().String() == want {
			t.Errorf("a late lookup is in the trace of the payment: %v", got)
		}
	})

	t.Run("a payment from before the column", func(t *testing.T) {
		s, p := k.setup(t, confirmed)
		id, _ := create(t, s, "before")
		if _, err := k.pool.Exec(t.Context(), `UPDATE payments SET traceparent = '' WHERE id = $1`, id); err != nil {
			t.Fatal(err)
		}
		p.find = k.finds(isPaid)
		if from := webhook(t, s, id); announced(t, id) != from {
			t.Error("the event is not in the trace of the webhook")
		}
	})

	t.Run("a refund", func(t *testing.T) {
		s, p := k.setup(t, confirmed)
		p.bank = &bank{}
		id, want := create(t, s, "refund")
		pay(t, k, s, id, "pr-trace", 10_000)
		spans.Reset()
		ctx, span := tracer.Start(t.Context(), "refund request")
		defer span.End()
		if _, err := s.CreateRefund(ctx, &paymentv1.CreateRefundRequest{MerchantId: "m1", IdempotencyKey: id, RequestHash: []byte("1"), PaymentId: id, AmountIdr: 1}); err != nil {
			t.Fatal(err)
		}
		if got := ended("refund"); len(got) != 1 || got[0].SpanContext().TraceID().String() != want {
			t.Errorf("the refund is not in the trace of the payment: %v", got)
		}
		// Late lookups are in it only if they find something.
		k.advance(t, id, time.Hour)
		k.dueRefunds(t, s)
		if got := ended("refund lookup"); len(got) != 1 || got[0].SpanContext().TraceID().String() == want {
			t.Errorf("a routine lookup is in the trace of the payment: %v", got)
		}
		p.bank.settle(refundSucceeded)
		k.advance(t, id, 2*time.Hour)
		k.dueRefunds(t, s)
		if got := ended("refund lookup found a change"); len(got) != 1 || got[0].SpanContext().TraceID().String() != want {
			t.Errorf("the change is not in the trace of the payment: %v", got)
		}
	})
}
