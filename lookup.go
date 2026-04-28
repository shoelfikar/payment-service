package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/trace"

	commonv1 "github.com/shoelfikar/payment-shared/gen/common/v1"
	providerv1 "github.com/shoelfikar/payment-shared/gen/provider/v1"
	"github.com/shoelfikar/payment-shared/kit/telemetry"

	"github.com/shoelfikar/payment-service/internal/payment"
)

const (
	maxLookups = 16 // at the same time
	lookupIdle = 250 * time.Millisecond
)

// lookups asks the providers about unknown attempts and refunds until ctx ends.
// Every instance may run it.
func (s *service) lookups(ctx context.Context) error {
	var wg sync.WaitGroup
	defer wg.Wait()
	wg.Go(func() { poll(ctx, s.db, payment.ClaimRefundLookup, s.refundLookup) })
	poll(ctx, s.db, payment.ClaimLookup, s.lookup)
	return nil
}

// poll handles what claim returns, several at the same time. It ends with ctx.
func poll[T any](ctx context.Context, db *pgxpool.Pool, claim func(context.Context, *pgxpool.Pool) (*T, error), handle func(context.Context, *T) error) {
	var wg sync.WaitGroup
	defer wg.Wait()
	slots := make(chan struct{}, maxLookups)
	for {
		wait := time.Duration(0)
		slots <- struct{}{}
		l, err := claim(ctx, db)
		if err == nil && l != nil {
			wg.Go(func() {
				defer func() { <-slots }()
				if err := handle(ctx, l); err != nil && ctx.Err() == nil {
					slog.ErrorContext(ctx, "lookup failed", "lookup", *l, "err", err)
				}
			})
		} else {
			<-slots
			wait = lookupIdle
			if err != nil && ctx.Err() == nil {
				slog.ErrorContext(ctx, "cannot read the lookups", "err", err)
				wait = time.Second
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(wait):
		}
	}
}

// expirePayments ends abandoned payments until ctx ends. Every instance may run
// it.
func (s *service) expirePayments(ctx context.Context) {
	for {
		if err := s.expireAbandoned(ctx); err != nil && ctx.Err() == nil {
			slog.ErrorContext(ctx, "cannot expire payments", "err", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(time.Minute):
		}
	}
}

func (s *service) expireAbandoned(ctx context.Context) error {
	const batch = 100
	for {
		ids, err := s.rules.Abandoned(ctx, s.db, batch)
		if err != nil {
			return err
		}
		var failed error
		for _, id := range ids {
			var p *payment.Payment
			if err := pgx.BeginFunc(ctx, s.db, func(tx pgx.Tx) (err error) {
				if p, err = s.rules.Expire(ctx, tx, id); err == nil && p.Status == payment.StatusOpen {
					err = errors.New("it is still open")
				}
				return err
			}); err != nil {
				// One broken payment must not stop the others.
				failed = errors.Join(failed, fmt.Errorf("payment %s: %w", id, err))
				continue
			}
			slog.InfoContext(ctx, "abandoned payment ended", "payment_id", id, "payment", p.Status)
		}
		if failed != nil || len(ids) < batch {
			return failed
		}
	}
}

func (s *service) lookup(ctx context.Context, l *payment.Lookup) error {
	var span trace.Span
	if l.Waiting {
		ctx, span = inPaymentTrace(ctx, "lookup", l.Traceparent)
	} else {
		// A day of routine lookups would bury the trace of the payment.
		ctx, span = otel.Tracer("payment-service").Start(ctx, "lookup")
	}
	defer span.End()
	ctx = telemetry.With(ctx, "payment_id", l.PaymentID)
	if err := s.lookupOne(telemetry.With(ctx, "attempt_id", l.AttemptID), l); err != nil {
		return err
	}
	if l.HasCode {
		return nil
	}
	if done, err := s.resend(ctx, l.PaymentID); done || err != nil {
		return err
	}
	return s.replace(ctx, l.PaymentID)
}

// resend gets the code of a payment that a search found without it. It returns
// false if the customer still needs another attempt.
func (s *service) resend(ctx context.Context, paymentID string) (bool, error) {
	var p *payment.Payment
	var a *payment.Attempt
	if err := pgx.BeginFunc(ctx, s.db, func(tx pgx.Tx) (err error) {
		p, a, err = s.rules.Resend(ctx, tx, paymentID)
		return err
	}); err != nil || a == nil {
		return false, err
	}
	// A shutdown must not cut off the result. This ends before the next lookup of
	// the attempt, which would replace it.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), providerTimeout+storeTimeout)
	defer cancel()
	ctx = telemetry.With(ctx, "attempt_id", a.ID)
	result := s.send(ctx, p, a, "")
	if result.TransactionID == "" || result.TransactionID != a.TransactionID {
		slog.WarnContext(ctx, "the code of a found payment is lost", "answer", result.Status, "other_payment", result.TransactionID != "")
		return false, nil
	}
	slog.InfoContext(ctx, "sent the create again to get the code")
	return true, pgx.BeginFunc(ctx, s.db, func(tx pgx.Tx) error {
		_, err := s.rules.Record(ctx, tx, a.ReferenceID, result)
		return err
	})
}

// lookupOne stores what the provider knows about one attempt.
func (s *service) lookupOne(ctx context.Context, l *payment.Lookup) error {
	// An error proves nothing, and neither does an attempt without an answer.
	answers := []payment.Answer{{Status: payment.Unknown}}
	if l.Status == payment.Pending {
		answers[0].Status = payment.Pending
	}
	if l.Status != payment.Sending {
		found, err := s.find(ctx, l.Provider, l.Method, l.ReferenceID, l.TransactionID)
		switch {
		case errors.Is(err, errUnknownStatus) && l.Method == "OVO" && l.Provider == "DOKU" && time.Since(l.ExpiresAt) > s.rules.Grace:
			// DOKU never tells more about code 68 (E55).
			answers[0].Status = payment.Expired
		case err != nil:
			slog.WarnContext(ctx, "the provider gave no answer to a lookup", "err", err)
		case len(found) == 0:
			answers = []payment.Answer{{Status: payment.NotCreated, Reason: payment.NotFound}}
		default:
			answers = found
			if !l.Waiting && found[0].Status != l.Status {
				var span trace.Span
				ctx, span = inPaymentTrace(ctx, "lookup found a change", l.Traceparent)
				defer span.End()
			}
		}
	}
	return pgx.BeginFunc(ctx, s.db, func(tx pgx.Tx) error {
		for _, a := range answers {
			if _, err := s.rules.Record(ctx, tx, l.ReferenceID, a); err != nil {
				return err
			}
		}
		return nil
	})
}

var errUnknownStatus = errors.New("the provider has a status that we do not know")

// find returns what the provider knows about a reference. An empty result means
// that the provider does not know it.
func (s *service) find(ctx context.Context, provider, method, referenceID, transactionID string) ([]payment.Answer, error) {
	ctx, cancel := context.WithTimeout(ctx, findTimeout)
	defer cancel()
	res, err := s.provider.FindTransactions(ctx, &providerv1.FindTransactionsRequest{
		Provider: commonv1.Provider(commonv1.Provider_value["PROVIDER_"+provider]), Method: commonv1.Method(commonv1.Method_value["METHOD_"+method]), ReferenceId: referenceID,
		ProviderTransactionId: transactionID,
	})
	if err != nil {
		return nil, err
	}
	answers := toAnswers(res.GetTransactions())
	if len(answers) == 0 && len(res.GetTransactions()) > 0 {
		return nil, errUnknownStatus
	}
	return answers, nil
}

// replace gives the customer another attempt if the last one is lost. The old
// attempt stays, because it may still turn out to be paid.
func (s *service) replace(ctx context.Context, paymentID string) error {
	provider := ""
	for {
		var p *payment.Payment
		var method string
		err := pgx.BeginFunc(ctx, s.db, func(tx pgx.Tx) (err error) {
			p, method, err = s.rules.Replace(ctx, tx, paymentID, provider)
			return err
		})
		switch {
		case errors.Is(err, payment.ErrNoProvider):
			if provider, err = s.choose(ctx, commonv1.Method(commonv1.Method_value["METHOD_"+method]), nil); err != nil {
				slog.WarnContext(ctx, "no provider for a replacement, the next lookup tries again", "err", err)
				return nil
			}
			continue
		case errors.Is(err, payment.ErrTooManyAttempts):
			slog.WarnContext(ctx, "a lost attempt gets no replacement", "err", err)
			return nil
		case err != nil || p == nil:
			return err
		}

		a := p.Attempts[len(p.Attempts)-1]
		// A shutdown must not cut off the result.
		ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), providerTimeout+storeTimeout)
		defer cancel()
		ctx = telemetry.With(ctx, "attempt_id", a.ID)
		slog.InfoContext(ctx, "this attempt replaces a lost one")
		result := s.send(ctx, p, a, "") // OVO, which needs a phone, is never replaced
		return pgx.BeginFunc(ctx, s.db, func(tx pgx.Tx) error {
			_, err := s.rules.Record(ctx, tx, a.ReferenceID, result)
			return err
		})
	}
}

// choose asks provider-service which provider comes next.
func (s *service) choose(ctx context.Context, m commonv1.Method, failed []commonv1.Provider) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, findTimeout)
	defer cancel()
	chosen, err := s.provider.SelectProvider(ctx, &providerv1.SelectProviderRequest{Method: m, Exclude: failed})
	return strings.TrimPrefix(chosen.GetProvider().String(), "PROVIDER_"), err
}
