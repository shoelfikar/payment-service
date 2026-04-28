package main

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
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

type createFunc = func(context.Context) (*providerv1.CreateTransactionResponse, error)

type findFunc = func() ([]*providerv1.Transaction, error)

// lookupTest helps the tests of lookups and of ended payments.
type lookupTest struct{ pool *pgxpool.Pool }

// setup makes a service whose provider answers the creates one by one. The
// last function also answers all later ones.
func (k lookupTest) setup(t *testing.T, creates ...createFunc) (*service, *provider) {
	t.Helper()
	// Attempts and refunds of earlier tests must not reach this provider.
	for _, table := range []string{"attempts", "refunds"} {
		if _, err := k.pool.Exec(t.Context(), `UPDATE `+table+` SET next_lookup_at = '2100-01-01' WHERE next_lookup_at IS NOT NULL`); err != nil {
			t.Fatal(err)
		}
	}
	p := &provider{}
	p.create = func(ctx context.Context) (*providerv1.CreateTransactionResponse, error) {
		return creates[min(int(p.creates.Load()), len(creates))-1](ctx)
	}
	return &service{db: k.pool, rules: payment.DefaultRules, provider: client{p}, checkoutURL: checkoutURL}, p
}

func (k lookupTest) order(t *testing.T, s *service, name string) string {
	t.Helper()
	res, err := s.CreatePayment(t.Context(), request("lookup-"+name))
	if err != nil {
		t.Fatal(err)
	}
	return res.GetPayment().GetId()
}

func (k lookupTest) advance(t *testing.T, id string, d time.Duration) {
	t.Helper()
	for _, q := range []string{
		`UPDATE payments SET created_at = created_at - $2::interval, expires_at = expires_at - $2::interval, locked_until = locked_until - $2::interval WHERE id = $1`,
		`UPDATE attempts SET created_at = created_at - $2::interval, expires_at = expires_at - $2::interval, unknown_at = unknown_at - $2::interval, next_lookup_at = next_lookup_at - $2::interval WHERE payment_id = $1`,
		`UPDATE refunds SET created_at = created_at - $2::interval, next_lookup_at = next_lookup_at - $2::interval WHERE attempt_id IN (SELECT id FROM attempts WHERE payment_id = $1)`,
	} {
		if _, err := k.pool.Exec(t.Context(), q, id, d); err != nil {
			t.Fatal(err)
		}
	}
}

// due does all lookups whose time has come.
func (k lookupTest) due(t *testing.T, s *service) (n int) {
	t.Helper()
	for {
		l, err := payment.ClaimLookup(t.Context(), k.pool)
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

// attempts returns the attempts of a payment, oldest first. "+" means that there
// is a code to show.
func (k lookupTest) attempts(t *testing.T, id string) []string {
	t.Helper()
	rows, _ := k.pool.Query(t.Context(), `SELECT status || CASE WHEN instruction IS NULL THEN '' ELSE '+' END FROM attempts WHERE payment_id = $1 ORDER BY number`, id)
	attempts, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		t.Fatal(err)
	}
	return attempts
}

func (k lookupTest) check(t *testing.T, id, wantPayment string, want ...string) {
	t.Helper()
	var got string
	if err := k.pool.QueryRow(t.Context(), `SELECT status FROM payments WHERE id = $1`, id).Scan(&got); err != nil {
		t.Fatal(err)
	}
	if attempts := k.attempts(t, id); got != wantPayment || !slices.Equal(attempts, want) {
		t.Errorf("payment %s with %v, want %s with %v", got, attempts, wantPayment, want)
	}
}

func (k lookupTest) nothing() ([]*providerv1.Transaction, error) { return nil, nil }

func (k lookupTest) fails() ([]*providerv1.Transaction, error) {
	return nil, status.Error(codes.Aborted, "xendit is down")
}

func (k lookupTest) finds(s txStatus) findFunc {
	return func() ([]*providerv1.Transaction, error) {
		tx := transaction("pr-"+rand.Text(), s, 10_000)
		tx.Instruction = &commonv1.Instruction{Kind: &commonv1.Instruction_QrString{QrString: "found"}}
		return []*providerv1.Transaction{tx}, nil
	}
}

// A lookup searches with the transaction ID from the create, and without one
// after an ambiguous create, which gave none.
func TestLookupSendsTransactionID(t *testing.T) {
	k := lookupTest{testDB(t)}
	paid := func(tx string) func() ([]*providerv1.Transaction, error) {
		return func() ([]*providerv1.Transaction, error) {
			return []*providerv1.Transaction{transaction(tx, isPaid, 10_000)}, nil
		}
	}

	t.Run("the create gave an ID", func(t *testing.T) {
		s, p := k.setup(t, confirmed)
		p.find = paid("pr-1")
		id := k.order(t, s, "known-id")
		k.advance(t, id, 2*time.Minute)
		k.due(t, s)
		if got := p.wanted.Load(); got != "pr-1" {
			t.Errorf("searched for %q, want %q", got, "pr-1")
		}
		k.check(t, id, "PAID", "PAID+")
	})

	t.Run("the create was ambiguous", func(t *testing.T) {
		s, p := k.setup(t, outcome(providerv1.Outcome_OUTCOME_AMBIGUOUS))
		p.find = paid("pr-2")
		id := k.order(t, s, "no-id")
		k.advance(t, id, time.Second)
		k.due(t, s)
		if got := p.wanted.Load(); got != "" {
			t.Errorf("searched for %q, want none", got)
		}
		k.check(t, id, "PAID", "PAID")
	})
}

// The answer with the number is lost, so only the lookup can bring it.
func TestLostVirtualAccount(t *testing.T) {
	k := lookupTest{testDB(t)}
	s, p := k.setup(t, outcome(providerv1.Outcome_OUTCOME_AMBIGUOUS))
	p.method = commonv1.Method_METHOD_VA
	want := &commonv1.Instruction{Kind: &commonv1.Instruction_VirtualAccount{VirtualAccount: &commonv1.VirtualAccount{Bank: "BCA", Number: "0381659999781254"}}}
	p.find = func() ([]*providerv1.Transaction, error) {
		tx := transaction("pr-va", providerv1.TransactionStatus_TRANSACTION_STATUS_PENDING, 10_000)
		tx.Instruction = want
		return []*providerv1.Transaction{tx}, nil
	}
	r := request("lost-va")
	r.Method = commonv1.Method_METHOD_VA
	res, err := s.CreatePayment(t.Context(), r)
	if err != nil {
		t.Fatal(err)
	}
	k.advance(t, res.GetPayment().GetId(), time.Second)
	k.due(t, s)
	page, err := s.GetCheckout(t.Context(), &paymentv1.GetCheckoutRequest{CheckoutToken: res.GetPayment().GetCheckoutToken()})
	if err != nil || len(page.GetPayment().GetAttempts()) != 1 {
		t.Fatalf("got %v, %v", page, err)
	}
	if a := page.GetPayment().GetAttempts()[0]; a.GetMethod() != commonv1.Method_METHOD_VA || !proto.Equal(a.GetInstruction(), want) || p.creates.Load() != 1 {
		t.Errorf("got %v after %d creates", a, p.creates.Load())
	}
}

func TestLostWallet(t *testing.T) {
	const pending, expired = providerv1.TransactionStatus_TRANSACTION_STATUS_PENDING, providerv1.TransactionStatus_TRANSACTION_STATUS_EXPIRED
	k := lookupTest{testDB(t)}
	s, p := k.setup(t, outcome(providerv1.Outcome_OUTCOME_AMBIGUOUS))
	p.method = commonv1.Method_METHOD_SHOPEEPAY
	want := &commonv1.Instruction{Kind: &commonv1.Instruction_RedirectUrl{RedirectUrl: "https://wallet"}}
	ends, now := time.Now().Add(30*time.Minute).Truncate(time.Microsecond), pending
	p.find = func() ([]*providerv1.Transaction, error) {
		tx := transaction("pr-wallet", now, 10_000)
		tx.Instruction, tx.ExpiresAt = want, timestamppb.New(ends)
		return []*providerv1.Transaction{tx}, nil
	}
	r := request("lost-wallet")
	r.Method = p.method
	res, err := s.CreatePayment(t.Context(), r)
	if err != nil {
		t.Fatal(err)
	}
	made := res.GetPayment()
	if got := p.returns.Load(); got != checkoutURL+made.GetCheckoutToken()+"/kembali" {
		t.Errorf("the wallet returns to %v", got)
	}
	last := func() *paymentv1.Attempt {
		t.Helper()
		page, err := s.GetCheckout(t.Context(), &paymentv1.GetCheckoutRequest{CheckoutToken: made.GetCheckoutToken()})
		if err != nil || len(page.GetPayment().GetAttempts()) != 1 || page.GetPayment().GetStatus() != paymentv1.PaymentStatus_PAYMENT_STATUS_OPEN {
			t.Fatalf("got %v, %v", page, err)
		}
		return page.GetPayment().GetAttempts()[0]
	}
	k.advance(t, made.GetId(), time.Second)
	k.due(t, s)
	a := last()
	if !proto.Equal(a.GetInstruction(), want) || !a.GetExpiresAt().AsTime().Equal(ends) || p.creates.Load() != 1 {
		t.Errorf("got %v after %d creates", a, p.creates.Load())
	}
	// Nobody used the link. The payment stays open, and nothing replaces it.
	now = expired
	k.advance(t, made.GetId(), time.Hour)
	k.due(t, s)
	if a := last(); a.GetStatus() != paymentv1.AttemptStatus_ATTEMPT_STATUS_EXPIRED || p.creates.Load() != 1 {
		t.Errorf("got %v after %d creates", a, p.creates.Load())
	}
}

// A search at Midtrans finds a payment by QRIS without its code.
func TestLostCode(t *testing.T) {
	k := lookupTest{testDB(t)}
	const qris, wallet = commonv1.Method_METHOD_QRIS, commonv1.Method_METHOD_DANA
	const midtrans, doku = commonv1.Provider_PROVIDER_MIDTRANS, commonv1.Provider_PROVIDER_DOKU
	ambiguous := outcome(providerv1.Outcome_OUTCOME_AMBIGUOUS)
	found := func(s txStatus) findFunc {
		return func() ([]*providerv1.Transaction, error) {
			return []*providerv1.Transaction{transaction("pr-1", s, 10_000)}, nil
		}
	}
	answers := func(id, code string) createFunc {
		return func(context.Context) (*providerv1.CreateTransactionResponse, error) {
			tx := transaction(id, isPending, 10_000)
			tx.Instruction = &commonv1.Instruction{Kind: &commonv1.Instruction_QrString{QrString: code}}
			return &providerv1.CreateTransactionResponse{Outcome: providerv1.Outcome_OUTCOME_CONFIRMED, Transaction: tx}, nil
		}
	}
	start := func(t *testing.T, name string, by commonv1.Provider, m commonv1.Method, creates ...createFunc) (*service, *provider, string) {
		t.Helper()
		s, p := k.setup(t, append([]createFunc{ambiguous}, creates...)...)
		p.method, p.find = m, k.nothing
		p.first.Store(int32(by))
		r := request("code-" + name)
		r.Method = m
		res, err := s.CreatePayment(t.Context(), r)
		if err != nil {
			t.Fatal(err)
		}
		return s, p, res.GetPayment().GetId()
	}

	t.Run("E35 the same create returns the code", func(t *testing.T) {
		s, p, id := start(t, "again", midtrans, qris, func(ctx context.Context) (*providerv1.CreateTransactionResponse, error) {
			// Without this, a process that dies here would send it once more.
			var stored bool
			if err := k.pool.QueryRow(ctx, `SELECT resent_at IS NOT NULL FROM attempts WHERE provider_transaction_id = 'pr-1' ORDER BY created_at DESC LIMIT 1`).Scan(&stored); err != nil || !stored {
				t.Errorf("stored before the request: %v, %v", stored, err)
			}
			return answers("pr-1", "same")(ctx)
		})
		first := p.sent.Load()
		p.find = found(isPending)
		k.advance(t, id, time.Second)
		k.due(t, s)
		k.check(t, id, "OPEN", "PENDING+")
		again := p.sent.Load()
		if again == first || again.GetReferenceId() != first.GetReferenceId() || again.GetProviderKey() != first.GetProviderKey() || again.GetProvider() != midtrans {
			t.Errorf("sent %v, then %v", first, again)
		}
		for range 3 {
			k.advance(t, id, time.Minute)
			k.due(t, s)
		}
		k.check(t, id, "OPEN", "PENDING+")
		if n := p.creates.Load(); n != 2 {
			t.Errorf("%d creates", n)
		}
	})

	for name, c := range map[string]struct {
		by     commonv1.Provider
		method commonv1.Method
		wait   time.Duration
		second createFunc
		resent bool
	}{
		"E36 the answer is unclear":     {midtrans, qris, time.Second, ambiguous, true},
		"E36 it is refused":             {midtrans, qris, time.Second, outcome(providerv1.Outcome_OUTCOME_REJECTED), true},
		"E36 it is never sent":          {midtrans, qris, time.Second, outcome(providerv1.Outcome_OUTCOME_NOT_SENT), true},
		"E36 it makes another payment":  {midtrans, qris, time.Second, answers("pr-2", "other"), true},
		"E36 the key is 5 minutes old":  {midtrans, qris, 5 * time.Minute, nil, false},
		"the link of a wallet at DOKU":  {doku, wallet, time.Second, nil, false},
		"another provider without code": {commonv1.Provider_PROVIDER_XENDIT, qris, time.Second, nil, false},
	} {
		t.Run(name, func(t *testing.T) {
			creates := []createFunc{answers("pr-3", "new")}
			if c.resent {
				creates = append([]createFunc{c.second}, creates...)
			}
			s, p, id := start(t, name, c.by, c.method, creates...)
			first := p.sent.Load()
			p.find = found(isPending)
			k.advance(t, id, c.wait)
			k.due(t, s)
			k.check(t, id, "OPEN", "PENDING", "PENDING+")
			if n := int(p.creates.Load()); n != 1+len(creates) {
				t.Errorf("%d creates", n)
			}
			if last := p.sent.Load(); last.GetReferenceId() == first.GetReferenceId() || last.GetProviderKey() == first.GetProviderKey() {
				t.Error("the new attempt has the reference or the key of the old one")
			}
			// The old one can still get paid.
			p.find = found(isPaid)
			k.advance(t, id, 2*time.Minute)
			k.due(t, s)
			if got := k.attempts(t, id)[0]; got != "PAID" {
				t.Errorf("the old attempt is %s", got)
			}
		})
	}

	// The customer may have both links, for example if the answer came after we
	// stopped waiting for it.
	for name, order := range map[string][2]int{"the old link first": {0, 1}, "the new link first": {1, 0}} {
		t.Run("both links of a wallet at DOKU get paid, "+name, func(t *testing.T) {
			s, p, id := start(t, name, doku, wallet, answers("pr-new", "new"))
			references := []string{p.sent.Load().GetReferenceId()}
			p.known = map[string][]*providerv1.Transaction{references[0]: {transaction("pr-old", isPending, 10_000)}}
			k.advance(t, id, time.Second)
			k.due(t, s)
			k.check(t, id, "OPEN", "PENDING", "PENDING+")
			references = append(references, p.sent.Load().GetReferenceId())
			p.known[references[1]] = []*providerv1.Transaction{transaction("pr-new", isPending, 10_000)}
			for _, i := range order {
				p.known[references[i]] = []*providerv1.Transaction{transaction([]string{"pr-old", "pr-new"}[i], isPaid, 10_000)}
				k.advance(t, id, 2*time.Minute)
				k.due(t, s)
			}
			k.check(t, id, "PAID", "PAID", "PAID+")
			var events int
			var review string
			if err := k.pool.QueryRow(t.Context(), `SELECT (SELECT count(*) FROM outbox WHERE key = $1),
				(SELECT string_agg(a.number || ' ' || r.amount_idr || ' ' || r.reason, ',') FROM review_items r JOIN attempts a ON a.id = r.attempt_id WHERE a.payment_id::text = $1)`, id).Scan(&events, &review); err != nil {
				t.Fatal(err)
			}
			if want := fmt.Sprintf("%d 10000 EXTRA_PAYMENT", order[1]+1); events != 1 || review != want || p.creates.Load() != 2 {
				t.Errorf("%d events, review %q, want %q, %d creates", events, review, want, p.creates.Load())
			}
		})
	}

	t.Run("a process that died does not send it again", func(t *testing.T) {
		s, p, id := start(t, "died", midtrans, qris, answers("pr-3", "new"))
		p.find = found(isPending)
		if _, err := k.pool.Exec(t.Context(), `UPDATE attempts SET resent_at = now() WHERE payment_id = $1`, id); err != nil {
			t.Fatal(err)
		}
		k.advance(t, id, time.Second)
		k.due(t, s)
		k.check(t, id, "OPEN", "PENDING", "PENDING+")
		if n := p.creates.Load(); n != 2 {
			t.Errorf("%d creates", n)
		}
	})

	t.Run("a process that died before it", func(t *testing.T) {
		s, p, id := start(t, "before", midtrans, qris, answers("pr-1", "same"))
		p.find = found(isPending)
		if _, err := k.pool.Exec(t.Context(), `UPDATE attempts SET status = 'PENDING', provider_transaction_id = 'pr-1' WHERE payment_id = $1`, id); err != nil {
			t.Fatal(err)
		}
		k.advance(t, id, time.Minute)
		k.due(t, s)
		k.check(t, id, "OPEN", "PENDING+")
	})

	t.Run("a search that finds the money sends nothing", func(t *testing.T) {
		s, p, id := start(t, "paid", midtrans, qris, answers("pr-1", "same"))
		p.find = found(isPaid)
		k.advance(t, id, time.Second)
		k.due(t, s)
		k.check(t, id, "PAID", "PAID")
		if n := p.creates.Load(); n != 1 {
			t.Errorf("%d creates", n)
		}
	})

	t.Run("a newer attempt has a code", func(t *testing.T) {
		s, p, id := start(t, "newer", midtrans, qris, answers("pr-3", "new"))
		k.advance(t, id, 11*time.Second)
		k.due(t, s)
		p.find = found(isPending)
		k.advance(t, id, time.Minute)
		k.due(t, s)
		k.check(t, id, "OPEN", "PENDING", "PENDING+")
		if n := p.creates.Load(); n != 2 {
			t.Errorf("%d creates", n)
		}
	})
}

func TestOVOLock(t *testing.T) {
	const phone = "+6281234567890"
	k := lookupTest{testDB(t)}
	confirmed := func(context.Context) (*providerv1.CreateTransactionResponse, error) {
		return &providerv1.CreateTransactionResponse{Outcome: providerv1.Outcome_OUTCOME_CONFIRMED, Transaction: transaction("pr-ovo", isPending, 10_000)}, nil
	}
	ambiguous := outcome(providerv1.Outcome_OUTCOME_AMBIGUOUS)
	is := func(s txStatus) findFunc {
		return func() ([]*providerv1.Transaction, error) {
			return []*providerv1.Transaction{transaction("pr-ovo", s, 10_000)}, nil
		}
	}
	// locked tries every method, and keeps none of the attempts.
	locked := func(t *testing.T, s *service, id string, want error) {
		t.Helper()
		for _, method := range []string{"QRIS", "VA", "OVO", "DANA", "SHOPEEPAY"} {
			tx, err := k.pool.Begin(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			_, err = s.rules.AddAttempt(t.Context(), tx, id, payment.NewAttempt{Method: method, Provider: "XENDIT", TTL: time.Hour})
			if !errors.Is(err, want) {
				t.Errorf("%s: got %v, want %v", method, err, want)
			}
			if err := tx.Rollback(t.Context()); err != nil {
				t.Fatal(err)
			}
		}
	}
	for name, tt := range map[string]struct {
		create createFunc
		find   findFunc
		status string // of the attempt after the lookup
		want   error  // for a new attempt after the lookup
	}{
		"waits for the customer":     {confirmed, is(isPending), "PENDING", payment.ErrLocked},
		"the customer refuses":       {confirmed, is(isFailed), "FAILED", nil},
		"the customer does nothing":  {confirmed, is(isExpired), "EXPIRED", nil},
		"lost":                       {ambiguous, is(isPending), "PENDING", payment.ErrLocked},
		"lost and refused":           {ambiguous, is(isFailed), "FAILED", nil},
		"lost and expired":           {ambiguous, is(isExpired), "EXPIRED", nil},
		"E32 lost and nothing found": {ambiguous, k.nothing, "UNKNOWN", payment.ErrLocked},
		"E33 the lookup fails":       {ambiguous, k.fails, "UNKNOWN", payment.ErrLocked},
		"E38 unknown status":         {ambiguous, is(isUnknown), "UNKNOWN", payment.ErrLocked},
	} {
		t.Run(name, func(t *testing.T) {
			s, p := k.setup(t, tt.create)
			p.method, p.find = commonv1.Method_METHOD_OVO, tt.find
			r := request("ovo-" + name)
			r.Method, r.CustomerPhone = p.method, phone
			res, err := s.CreatePayment(t.Context(), r)
			if err != nil {
				t.Fatal(err)
			}
			made := res.GetPayment()
			if lock := made.GetLockedUntil().AsTime().Sub(made.GetCreatedAt().AsTime()); lock != 17*time.Minute || p.phone.Load() != phone {
				t.Errorf("locked for %v, sent phone %v", lock, p.phone.Load())
			}
			locked(t, s, made.GetId(), payment.ErrLocked)
			k.advance(t, made.GetId(), 16*time.Minute)
			k.due(t, s)
			k.check(t, made.GetId(), "OPEN", tt.status)
			locked(t, s, made.GetId(), tt.want)
			k.advance(t, made.GetId(), time.Minute)
			locked(t, s, made.GetId(), nil)
			// The end of the lock does not end the attempt.
			p.find = is(isPaid)
			k.advance(t, made.GetId(), time.Hour)
			k.due(t, s)
			if tt.want != nil {
				k.check(t, made.GetId(), "PAID", "PAID")
			}
			if n := p.creates.Load(); n != 1 {
				t.Errorf("%d creates", n)
			}
		})
	}
	k.hasNo(t, "81234567890")
}

// hasNo checks that a phone is not stored, because we never need it again.
func (k lookupTest) hasNo(t *testing.T, phone string) {
	t.Helper()
	for _, table := range []string{"payments", "attempts", "idempotency_keys", "outbox"} {
		var kept bool
		if err := k.pool.QueryRow(t.Context(), `SELECT EXISTS (SELECT FROM `+table+` r WHERE r::text LIKE '%' || $1 || '%')`, phone).Scan(&kept); err != nil || kept {
			t.Errorf("%s has the phone: %v, %v", table, kept, err)
		}
	}
}

func TestLookups(t *testing.T) {
	pool := testDB(t)
	k := lookupTest{pool}
	setup, order, advance, due, check := k.setup, k.order, k.advance, k.due, k.check
	nothing, fails, finds := k.nothing, k.fails, k.finds
	ambiguous := outcome(providerv1.Outcome_OUTCOME_AMBIGUOUS)
	// parkPending stops the lookups of the replacement, so a test sees only
	// those of the lost attempt.
	parkPending := func(t *testing.T, id string) {
		t.Helper()
		if _, err := pool.Exec(t.Context(), `UPDATE attempts SET next_lookup_at = '2100-01-01' WHERE payment_id = $1 AND status = 'PENDING'`, id); err != nil {
			t.Fatal(err)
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
		check(t, id, "OPEN", "PENDING+")
		var qr string
		if err := pool.QueryRow(t.Context(), `SELECT instruction->>'qrString' FROM attempts WHERE payment_id = $1`, id).Scan(&qr); err != nil || qr != "found" {
			t.Errorf("code %q, %v", qr, err)
		}
		if n := p.creates.Load(); n != 1 {
			t.Errorf("%d creates", n)
		}
	})

	t.Run("a new provider order only changes new attempts", func(t *testing.T) {
		s, p := setup(t, ambiguous)
		p.find = finds(isPending)
		old := order(t, s, "before")
		p.first.Store(int32(commonv1.Provider_PROVIDER_MIDTRANS))
		next := order(t, s, "after")
		for id, want := range map[string]commonv1.Provider{old: commonv1.Provider_PROVIDER_XENDIT, next: commonv1.Provider_PROVIDER_MIDTRANS} {
			advance(t, id, time.Second)
			due(t, s)
			if got := commonv1.Provider(p.asked.Load()); got != want {
				t.Errorf("searched at %s, want %s", got, want)
			}
			var stored string
			if err := pool.QueryRow(t.Context(), `SELECT string_agg(provider, ',') FROM attempts WHERE payment_id = $1`, id).Scan(&stored); err != nil || "PROVIDER_"+stored != want.String() {
				t.Errorf("stored %s, %v", stored, err)
			}
		}
	})

	for name, find := range map[string]findFunc{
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
			parkPending(t, id)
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
			find findFunc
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
			find findFunc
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

// TestClosing moves the time of the database instead of waiting.
func TestClosing(t *testing.T) {
	pool := testDB(t)
	k := lookupTest{pool}
	expire := func(t *testing.T, s *service) {
		t.Helper()
		if err := s.expireAbandoned(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	// paidEvents counts what the merchant is told.
	paidEvents := func(t *testing.T, id string, want int) {
		t.Helper()
		var n int
		if err := pool.QueryRow(t.Context(), `SELECT count(*) FROM outbox WHERE key = $1`, id).Scan(&n); err != nil || n != want {
			t.Errorf("%d events, want %d, %v", n, want, err)
		}
	}
	webhook := func(t *testing.T, s *service, id string) {
		t.Helper()
		in := &providerv1.WebhookReceived{EventId: "late." + id, Provider: commonv1.Provider_PROVIDER_XENDIT, Subject: providerv1.WebhookSubject_WEBHOOK_SUBJECT_PAYMENT}
		if err := pool.QueryRow(t.Context(), `SELECT reference_id FROM attempts WHERE payment_id = $1 ORDER BY number LIMIT 1`, id).Scan(&in.ReferenceId); err != nil {
			t.Fatal(err)
		}
		value, err := proto.Marshal(in)
		if err != nil {
			t.Fatal(err)
		}
		apply, err := s.providerEvent(t.Context(), events.Event{Value: value})
		if err != nil {
			t.Fatal(err)
		}
		if err := pgx.BeginFunc(t.Context(), pool, apply); err != nil {
			t.Fatal(err)
		}
	}

	t.Run("E51 a lost webhook loses no money", func(t *testing.T) {
		s, p := k.setup(t, confirmed)
		p.find = k.finds(isPending)
		id := k.order(t, s, "no webhook")
		k.advance(t, id, 59*time.Second)
		if n := k.due(t, s); n != 0 {
			t.Errorf("%d lookups in the first minute", n)
		}
		k.advance(t, id, time.Second)
		if n := k.due(t, s); n != 1 {
			t.Errorf("%d lookups after a minute", n)
		}
		k.check(t, id, "OPEN", "PENDING+")
		p.find = k.finds(isPaid)
		k.advance(t, id, time.Minute)
		k.due(t, s)
		k.check(t, id, "PAID", "PAID+")
		paidEvents(t, id, 1)
		k.advance(t, id, 100*time.Hour)
		if n := k.due(t, s); n != 0 {
			t.Errorf("%d lookups after it was paid", n)
		}
	})

	t.Run("a pending attempt survives a lookup without a result", func(t *testing.T) {
		s, p := k.setup(t, confirmed)
		id := k.order(t, s, "survives")
		for _, find := range []findFunc{k.fails, k.nothing, k.finds(isUnknown)} {
			p.find = find
			k.advance(t, id, time.Minute)
			if n := k.due(t, s); n != 1 {
				t.Errorf("%d lookups", n)
			}
			k.check(t, id, "OPEN", "PENDING+")
		}
		if n := p.creates.Load(); n != 1 {
			t.Errorf("%d creates", n)
		}
	})

	t.Run("E39 the provider ends an attempt", func(t *testing.T) {
		s, p := k.setup(t, confirmed)
		p.find = k.finds(isPending)
		id := k.order(t, s, "ended")
		k.advance(t, id, 24*time.Hour-time.Second)
		k.due(t, s)
		expire(t, s)
		k.check(t, id, "OPEN", "PENDING+")
		// Its time is over, but the provider still waits for the money.
		k.advance(t, id, time.Minute)
		k.due(t, s)
		expire(t, s)
		k.check(t, id, "OPEN", "PENDING+")
		p.find = k.finds(isExpired)
		k.advance(t, id, time.Hour)
		k.due(t, s)
		k.check(t, id, "OPEN", "EXPIRED+")
		expire(t, s)
		k.check(t, id, "EXPIRED", "EXPIRED+")
		paidEvents(t, id, 0)
	})

	// What every kind of last attempt means for a payment without money.
	for name, c := range map[string]struct {
		create       createFunc
		find         findFunc
		day, twoDays string // the payment after 24 and after 48 hours
		attempt      string // the first attempt after 48 hours
	}{
		"never sent":     {create: outcome(providerv1.Outcome_OUTCOME_NOT_SENT), find: k.nothing, day: "EXPIRED", twoDays: "EXPIRED", attempt: "NOT_CREATED"},
		"rejected":       {create: outcome(providerv1.Outcome_OUTCOME_REJECTED), find: k.nothing, day: "EXPIRED", twoDays: "EXPIRED", attempt: "NOT_CREATED"},
		"failed":         {create: confirmed, find: k.finds(isFailed), day: "EXPIRED", twoDays: "EXPIRED", attempt: "FAILED+"},
		"expired":        {create: confirmed, find: k.finds(isExpired), day: "EXPIRED", twoDays: "EXPIRED", attempt: "EXPIRED+"},
		"pending":        {create: confirmed, find: k.finds(isPending), day: "OPEN", twoDays: "EXPIRED", attempt: "PENDING+"},
		"provider down":  {create: confirmed, find: k.fails, day: "OPEN", twoDays: "EXPIRED", attempt: "PENDING+"},
		"nothing found":  {create: outcome(providerv1.Outcome_OUTCOME_AMBIGUOUS), find: k.nothing, day: "OPEN", twoDays: "EXPIRED", attempt: "NOT_CREATED"},
		"search is down": {create: outcome(providerv1.Outcome_OUTCOME_AMBIGUOUS), find: k.fails, day: "OPEN", twoDays: "EXPIRED", attempt: "UNKNOWN"},
	} {
		for _, late := range []string{"lookup", "webhook"} {
			t.Run("E64 money comes after the end: "+name+", "+late, func(t *testing.T) {
				s, p := k.setup(t, c.create)
				p.find = c.find
				orderName := "late " + name + late
				if _, err := s.CreatePayment(t.Context(), request("lookup-"+orderName)); err != nil && name != "never sent" {
					t.Fatal(err)
				}
				var id string
				if err := pool.QueryRow(t.Context(), `SELECT id FROM payments WHERE order_reference = $1`, "lookup-"+orderName).Scan(&id); err != nil {
					t.Fatal(err)
				}
				k.advance(t, id, 24*time.Hour-time.Second)
				expire(t, s)
				k.check(t, id, "OPEN", k.attempts(t, id)...)
				k.advance(t, id, time.Second)
				k.due(t, s)
				expire(t, s)
				k.check(t, id, c.day, k.attempts(t, id)...)
				k.advance(t, id, 24*time.Hour-2*time.Second)
				expire(t, s)
				k.check(t, id, c.day, k.attempts(t, id)...)
				// The last lookup of the day before may be up to an hour ago.
				k.advance(t, id, time.Hour+2*time.Second)
				k.due(t, s)
				expire(t, s)
				k.check(t, id, c.twoDays, c.attempt)
				paidEvents(t, id, 0)
				creates := p.creates.Load()
				if _, err := s.CreatePayment(t.Context(), request("lookup-"+orderName)); err != nil || p.creates.Load() != creates {
					t.Errorf("a repeated request made %d creates, %v", p.creates.Load()-creates, err)
				}

				p.find = k.finds(isPaid)
				if late == "webhook" {
					webhook(t, s, id)
				} else {
					k.advance(t, id, 24*time.Hour)
					k.due(t, s)
					if c.attempt != "PENDING+" && c.attempt != "UNKNOWN" {
						k.check(t, id, "EXPIRED", c.attempt) // nobody asks any more
						return
					}
				}
				if got := k.attempts(t, id); got[0] != "PAID" && got[0] != "PAID+" {
					t.Errorf("attempts %v", got)
				}
				k.check(t, id, "PAID", k.attempts(t, id)...)
				paidEvents(t, id, 1)
				expire(t, s)
				k.check(t, id, "PAID", k.attempts(t, id)...)
			})
		}
	}

	t.Run("one waiting attempt keeps the payment open", func(t *testing.T) {
		s, p := k.setup(t, outcome(providerv1.Outcome_OUTCOME_AMBIGUOUS), confirmed)
		p.find = k.fails
		id := k.order(t, s, "two attempts")
		k.advance(t, id, 11*time.Second)
		k.due(t, s)
		if _, err := pool.Exec(t.Context(), `UPDATE attempts SET status = 'EXPIRED', next_lookup_at = NULL WHERE payment_id = $1 AND number = 2`, id); err != nil {
			t.Fatal(err)
		}
		k.advance(t, id, 47*time.Hour)
		expire(t, s)
		k.check(t, id, "OPEN", "UNKNOWN", "EXPIRED+")
		k.advance(t, id, time.Hour)
		expire(t, s)
		k.check(t, id, "EXPIRED", "UNKNOWN", "EXPIRED+")
	})

	t.Run("unknown attempts come before pending ones", func(t *testing.T) {
		s, p := k.setup(t, confirmed, outcome(providerv1.Outcome_OUTCOME_AMBIGUOUS))
		p.find = k.fails
		pending := k.order(t, s, "waits")
		k.advance(t, pending, time.Hour)
		unknown := k.order(t, s, "hurries")
		k.advance(t, unknown, time.Second)
		for _, want := range []string{unknown, pending} {
			if l, err := payment.ClaimLookup(t.Context(), pool); err != nil || l == nil || l.PaymentID != want {
				t.Errorf("claimed %+v, %v", l, err)
			}
		}
	})

	t.Run("many payments and many workers", func(t *testing.T) {
		s, _ := k.setup(t, confirmed)
		if _, err := pool.Exec(t.Context(), `INSERT INTO payments (id, merchant_id, order_reference, amount_idr, status, checkout_token, created_at, expires_at)
			SELECT gen_random_uuid(), 'many', n::text, 10000, 'OPEN', 'many-' || n, now() - interval '25 hours', now() - interval '1 hour' FROM generate_series(1, 250) n`); err != nil {
			t.Fatal(err)
		}
		var wg sync.WaitGroup
		for range 4 {
			wg.Go(func() {
				if err := s.expireAbandoned(t.Context()); err != nil {
					t.Error(err)
				}
			})
		}
		wg.Wait()
		var open int
		if err := pool.QueryRow(t.Context(), `SELECT count(*) FROM payments WHERE merchant_id = 'many' AND status <> 'EXPIRED'`).Scan(&open); err != nil || open != 0 {
			t.Errorf("%d are not expired, %v", open, err)
		}
	})
}
