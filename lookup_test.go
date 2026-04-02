package main

import (
	"context"
	"crypto/rand"
	"slices"
	"sync"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	commonv1 "github.com/shoelfikar/payment-shared/gen/common/v1"
	providerv1 "github.com/shoelfikar/payment-shared/gen/provider/v1"

	"github.com/shoelfikar/payment-service/internal/payment"
)

type createFunc = func(context.Context) (*providerv1.CreateTransactionResponse, error)

func TestLookups(t *testing.T) {
	pool := testDB(t)
	ambiguous := outcome(providerv1.Outcome_OUTCOME_AMBIGUOUS)
	// setup makes a service whose provider answers the creates one by one. The
	// last function also answers all later ones.
	setup := func(t *testing.T, creates ...createFunc) (*service, *provider) {
		t.Helper()
		// Attempts of earlier tests must not reach this provider.
		if _, err := pool.Exec(t.Context(), `UPDATE attempts SET next_lookup_at = '2100-01-01' WHERE next_lookup_at IS NOT NULL`); err != nil {
			t.Fatal(err)
		}
		p := &provider{}
		p.create = func(ctx context.Context) (*providerv1.CreateTransactionResponse, error) {
			return creates[min(int(p.creates.Load()), len(creates))-1](ctx)
		}
		return &service{db: pool, rules: payment.DefaultRules, provider: client{p}}, p
	}
	order := func(t *testing.T, s *service, name string) string {
		t.Helper()
		res, err := s.CreatePayment(t.Context(), request("lookup-"+name))
		if err != nil {
			t.Fatal(err)
		}
		return res.GetPayment().GetId()
	}
	advance := func(t *testing.T, id string, d time.Duration) {
		t.Helper()
		for _, q := range []string{
			`UPDATE payments SET created_at = created_at - $2::interval, expires_at = expires_at - $2::interval WHERE id = $1`,
			`UPDATE attempts SET created_at = created_at - $2::interval, expires_at = expires_at - $2::interval, unknown_at = unknown_at - $2::interval, next_lookup_at = next_lookup_at - $2::interval WHERE payment_id = $1`,
		} {
			if _, err := pool.Exec(t.Context(), q, id, d); err != nil {
				t.Fatal(err)
			}
		}
	}
	// due does all lookups whose time has come.
	due := func(t *testing.T, s *service) (n int) {
		t.Helper()
		for {
			l, err := payment.ClaimLookup(t.Context(), pool)
			if err != nil {
				t.Fatal(err)
			}
			if l == nil {
				return n
			}
			if n++; n > 20 {
				t.Fatal("the same lookup is always due")
			}
			if err := s.lookup(t.Context(), l); err != nil {
				t.Fatal(err)
			}
		}
	}
	// check compares the attempts, oldest first. "+" means that there is a code
	// to show.
	check := func(t *testing.T, id, wantPayment string, want ...string) {
		t.Helper()
		var got string
		if err := pool.QueryRow(t.Context(), `SELECT status FROM payments WHERE id = $1`, id).Scan(&got); err != nil {
			t.Fatal(err)
		}
		rows, _ := pool.Query(t.Context(), `SELECT status || CASE WHEN instruction IS NULL THEN '' ELSE '+' END FROM attempts WHERE payment_id = $1 ORDER BY number`, id)
		attempts, err := pgx.CollectRows(rows, pgx.RowTo[string])
		if err != nil {
			t.Fatal(err)
		}
		if got != wantPayment || !slices.Equal(attempts, want) {
			t.Errorf("payment %s with %v, want %s with %v", got, attempts, wantPayment, want)
		}
	}
	nothing := func() ([]*providerv1.Transaction, error) { return nil, nil }
	fails := func() ([]*providerv1.Transaction, error) { return nil, status.Error(codes.Aborted, "xendit is down") }
	finds := func(s txStatus) func() ([]*providerv1.Transaction, error) {
		return func() ([]*providerv1.Transaction, error) {
			tx := transaction("pr-"+rand.Text(), s, 10_000)
			tx.Instruction = &commonv1.Instruction{Kind: &commonv1.Instruction_QrString{QrString: "found"}}
			return []*providerv1.Transaction{tx}, nil
		}
	}

	t.Run("E13 the found code is shown and nothing is created again", func(t *testing.T) {
		s, p := setup(t, ambiguous)
		p.find = nothing
		id := order(t, s, "found")
		if n := due(t, s); n != 0 {
			t.Errorf("%d lookups in the first second", n)
		}
		advance(t, id, time.Second)
		due(t, s) // E30: still nothing
		check(t, id, "OPEN", "UNKNOWN")
		p.find = finds(isPending)
		advance(t, id, time.Second)
		due(t, s)
		advance(t, id, time.Hour)
		if n := due(t, s); n != 0 {
			t.Errorf("%d lookups after it was found", n)
		}
		check(t, id, "OPEN", "PENDING+")
		var qr string
		if err := pool.QueryRow(t.Context(), `SELECT instruction->>'qrString' FROM attempts WHERE payment_id = $1`, id).Scan(&qr); err != nil || qr != "found" {
			t.Errorf("code %q, %v", qr, err)
		}
		if n := p.creates.Load(); n != 1 {
			t.Errorf("%d creates", n)
		}
	})

	for name, find := range map[string]func() ([]*providerv1.Transaction, error){
		"E31 nothing is found": nothing,
		"E33 the lookup fails": fails,
		"E38 unknown status":   finds(isUnknown),
	} {
		t.Run(name, func(t *testing.T) {
			s, p := setup(t, ambiguous, confirmed)
			p.find = find
			id := order(t, s, name)
			advance(t, id, 9900*time.Millisecond)
			due(t, s)
			check(t, id, "OPEN", "UNKNOWN")
			advance(t, id, 200*time.Millisecond)
			due(t, s)
			check(t, id, "OPEN", "UNKNOWN", "PENDING+")
			// The old attempt is still looked up, but gets only one replacement.
			before := p.finds.Load()
			for range 3 {
				advance(t, id, time.Minute)
				due(t, s)
			}
			if n := p.finds.Load() - before; n != 3 {
				t.Errorf("%d lookups in 3 minutes", n)
			}
			check(t, id, "OPEN", "UNKNOWN", "PENDING+")
			// The customer paid the old code after all.
			p.find = finds(isPaid)
			advance(t, id, time.Minute)
			due(t, s)
			check(t, id, "PAID", "PAID", "PENDING+")
			if n := p.creates.Load(); n != 2 {
				t.Errorf("%d creates", n)
			}
		})
	}

	t.Run("E34 only an empty answer closes an attempt", func(t *testing.T) {
		for name, c := range map[string]struct {
			find func() ([]*providerv1.Transaction, error)
			want string
		}{"empty": {nothing, "NOT_CREATED"}, "error": {fails, "UNKNOWN"}, "unknown status": {finds(isUnknown), "UNKNOWN"}} {
			s, p := setup(t, ambiguous)
			p.find = c.find
			id := order(t, s, "close-"+name)
			advance(t, id, 47*time.Hour)
			due(t, s)
			check(t, id, "OPEN", "UNKNOWN") // and no replacement, because the payment is over
			advance(t, id, 90*time.Minute)
			due(t, s)
			check(t, id, "OPEN", c.want)
		}
	})

	t.Run("E32 OVO gets no replacement", func(t *testing.T) {
		s, p := setup(t, ambiguous)
		p.find = nothing
		var made *payment.Payment
		if err := pgx.BeginFunc(t.Context(), pool, func(tx pgx.Tx) (err error) {
			made, err = s.rules.Create(t.Context(), tx, payment.New{ID: uuid.NewV7().String(), MerchantID: "m1", OrderReference: "lookup-ovo", AmountIDR: 10_000,
				Attempt: payment.NewAttempt{Method: "OVO", Provider: "XENDIT", TTL: time.Hour}})
			return err
		}); err != nil {
			t.Fatal(err)
		}
		advance(t, made.ID, 31*time.Second)
		due(t, s)
		advance(t, made.ID, 11*time.Second)
		due(t, s)
		check(t, made.ID, "OPEN", "UNKNOWN")
		if p.finds.Load() == 0 || p.creates.Load() != 0 {
			t.Errorf("%d lookups, %d creates", p.finds.Load(), p.creates.Load())
		}
	})

	t.Run("E04 and E05 the process died", func(t *testing.T) {
		for name, c := range map[string]struct {
			find func() ([]*providerv1.Transaction, error)
			want []string
		}{"never sent": {nothing, []string{"UNKNOWN", "PENDING+"}}, "sent": {finds(isPending), []string{"PENDING+"}}} {
			s, p := setup(t, confirmed)
			p.find = c.find
			var made *payment.Payment
			if err := pgx.BeginFunc(t.Context(), pool, func(tx pgx.Tx) (err error) {
				made, err = s.rules.Create(t.Context(), tx, payment.New{ID: uuid.NewV7().String(), MerchantID: "m1", OrderReference: "lookup-died-" + name, AmountIDR: 10_000,
					Attempt: payment.NewAttempt{Method: "QRIS", Provider: "XENDIT", TTL: 24 * time.Hour}})
				return err
			}); err != nil {
				t.Fatal(err)
			}
			advance(t, made.ID, 29*time.Second)
			due(t, s)
			check(t, made.ID, "OPEN", "SENDING")
			advance(t, made.ID, 2*time.Second)
			due(t, s)
			check(t, made.ID, "OPEN", "UNKNOWN")
			if n := p.finds.Load(); n != 0 {
				t.Errorf("%s: %d lookups too early", name, n)
			}
			advance(t, made.ID, 11*time.Second)
			due(t, s)
			check(t, made.ID, "OPEN", c.want...)
		}
	})

	t.Run("a replacement waits for a provider", func(t *testing.T) {
		s, p := setup(t, ambiguous, outcome(providerv1.Outcome_OUTCOME_NOT_SENT), confirmed)
		p.find = fails
		id := order(t, s, "gone")
		p.gone.Store(true)
		advance(t, id, 11*time.Second)
		due(t, s)
		check(t, id, "OPEN", "UNKNOWN")
		p.gone.Store(false)
		for _, want := range [][]string{{"UNKNOWN", "NOT_CREATED"}, {"UNKNOWN", "NOT_CREATED", "PENDING+"}, {"UNKNOWN", "NOT_CREATED", "PENDING+"}} {
			advance(t, id, time.Minute)
			due(t, s)
			check(t, id, "OPEN", want...)
		}
	})

	t.Run("lost replacements are limited", func(t *testing.T) {
		s, p := setup(t, ambiguous)
		p.find = nothing
		id := order(t, s, "limit")
		for range 10 {
			advance(t, id, time.Minute)
			due(t, s)
		}
		check(t, id, "OPEN", "UNKNOWN", "UNKNOWN", "UNKNOWN", "UNKNOWN", "UNKNOWN")
	})

	t.Run("a paid payment gets no replacement", func(t *testing.T) {
		s, p := setup(t, ambiguous)
		p.find = nothing
		id := order(t, s, "paid")
		if _, err := pool.Exec(t.Context(), `UPDATE payments SET status = 'PAID' WHERE id = $1`, id); err != nil {
			t.Fatal(err)
		}
		advance(t, id, 11*time.Second)
		due(t, s)
		check(t, id, "PAID", "UNKNOWN")
	})

	t.Run("E90 many workers make one replacement", func(t *testing.T) {
		s, p := setup(t, ambiguous, confirmed)
		p.find = nothing
		s.rules.ReplaceAfter = 3 * time.Second
		start := time.Now()
		id := order(t, s, "workers")
		ctx, stop := context.WithCancel(t.Context())
		var wg sync.WaitGroup
		for range 8 {
			wg.Go(func() {
				if err := s.lookups(ctx); err != nil {
					t.Error(err)
				}
			})
		}
		for p.creates.Load() < 2 && time.Since(start) < 20*time.Second {
			time.Sleep(20 * time.Millisecond)
		}
		took := time.Since(start)
		// More lookups of the same payment, all at once.
		for range 5 {
			if _, err := pool.Exec(t.Context(), `UPDATE attempts SET next_lookup_at = now() WHERE payment_id = $1 AND status = 'UNKNOWN'`, id); err != nil {
				t.Fatal(err)
			}
			time.Sleep(300 * time.Millisecond)
		}
		stop()
		wg.Wait()
		check(t, id, "OPEN", "UNKNOWN", "PENDING+")
		if n := p.finds.Load(); took < 3*time.Second || took > 6*time.Second || n < 8 || n > 9 {
			t.Errorf("replaced after %v, %d lookups", took, n)
		}
	})

	t.Run("two workers replace at the same moment", func(t *testing.T) {
		s, p := setup(t, ambiguous, confirmed)
		p.find = nothing
		id := order(t, s, "race")
		advance(t, id, 11*time.Second)
		l, err := payment.ClaimLookup(t.Context(), pool)
		if err != nil || l == nil {
			t.Fatal(l, err)
		}
		var wg sync.WaitGroup
		for range 10 {
			wg.Go(func() {
				if err := s.lookup(t.Context(), l); err != nil {
					t.Error(err)
				}
			})
		}
		wg.Wait()
		check(t, id, "OPEN", "UNKNOWN", "PENDING+")
		if n := p.creates.Load(); n != 2 {
			t.Errorf("%d creates", n)
		}
	})

	t.Run("a dead worker gives its lookup back", func(t *testing.T) {
		s, _ := setup(t, ambiguous)
		id := order(t, s, "lease")
		advance(t, id, time.Second)
		for _, want := range []bool{true, false} {
			if l, err := payment.ClaimLookup(t.Context(), pool); err != nil || (l != nil) != want {
				t.Errorf("claimed %v, %v", l, err)
			}
		}
		advance(t, id, time.Minute)
		if l, err := payment.ClaimLookup(t.Context(), pool); err != nil || l == nil || l.PaymentID != id {
			t.Errorf("claimed %v, %v", l, err)
		}
	})
}
