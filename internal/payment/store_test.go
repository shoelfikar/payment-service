package payment

import (
	"context"
	"errors"
	"fmt"
	"os"
	"slices"
	"sync"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/postgres"
	"google.golang.org/protobuf/proto"
	"pgregory.net/rapid"

	commonv1 "github.com/shoelfikar/payment-shared/gen/common/v1"
	paymentv1 "github.com/shoelfikar/payment-shared/gen/payment/v1"
	"github.com/shoelfikar/payment-shared/kit/db"
)

var instructionQR = commonv1.Instruction{Kind: &commonv1.Instruction_QrString{QrString: "00020101"}}

// TestStore needs Docker. It is skipped only if there is none and DOCKER_HOST
// does not ask for one.
func TestStore(t *testing.T) {
	if os.Getenv("DOCKER_HOST") == "" {
		testcontainers.SkipIfProviderIsNotHealthy(t)
	}
	c, err := postgres.Run(t.Context(), "postgres:17.5-alpine", postgres.BasicWaitStrategies(), testcontainers.WithCmdArgs("-c", "fsync=off"))
	testcontainers.CleanupContainer(t, c)
	if err != nil {
		t.Fatal(err)
	}
	url, err := c.ConnectionString(t.Context(), "sslmode=disable")
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("DATABASE_URL", url+"&pool_max_conns=20")
	pool, err := db.Open(t.Context(), os.DirFS("../.."))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)

	t.Run("random events", func(t *testing.T) {
		// Each event takes several round trips, so this runs fewer orders than
		// TestRandomEvents.
		orders(t, 25)
		n := 0
		rapid.Check(t, func(rt *rapid.T) {
			n++
			randomEvents(rt, &stored{t: t, pool: pool, order: fmt.Sprintf("random-%d", n)})
		})
	})
	t.Run("create", func(t *testing.T) { create(t, pool) })
	t.Run("at the same time", func(t *testing.T) { sameTime(t, pool) })
}

// stored is the state machine in Postgres.
type stored struct {
	t     *testing.T
	pool  *pgxpool.Pool
	order string
	id    string
	refs  []string
}

func (s *stored) tx(f func(tx pgx.Tx) (*Payment, error)) (p *Payment, err error) {
	err = pgx.BeginFunc(context.Background(), s.pool, func(tx pgx.Tx) error {
		p, err = f(tx)
		return err
	})
	return p, err
}

func (s *stored) start(method string, ttl time.Duration) error {
	n := NewAttempt{Method: method, Provider: "XENDIT", TTL: ttl}
	p, err := s.tx(func(tx pgx.Tx) (*Payment, error) {
		if s.id == "" {
			return DefaultRules.Create(context.Background(), tx, New{ID: uuid.NewV7().String(), MerchantID: "m1", OrderReference: s.order, AmountIDR: amount, Attempt: n})
		}
		return DefaultRules.AddAttempt(context.Background(), tx, s.id, n)
	})
	if err == nil {
		s.id = p.ID
		s.refs = append(s.refs, p.Attempts[len(p.Attempts)-1].ReferenceID)
	}
	return err
}

func (s *stored) record(i int, ans Answer) {
	// The database knows a transaction only once, also across payments.
	if ans.TransactionID != "" {
		ans.TransactionID = s.id + ans.TransactionID
	}
	if _, err := s.tx(func(tx pgx.Tx) (*Payment, error) {
		return DefaultRules.Record(context.Background(), tx, s.refs[i], ans)
	}); err != nil {
		s.t.Fatal(err)
	}
}

func (s *stored) expire() {
	if _, err := s.tx(func(tx pgx.Tx) (*Payment, error) { return DefaultRules.Expire(context.Background(), tx, s.id) }); err != nil {
		s.t.Fatal(err)
	}
}

// advance moves the payment back instead of the clock forward.
func (s *stored) advance(d time.Duration) {
	for _, q := range []string{
		"UPDATE payments SET created_at = created_at - $2::interval, expires_at = expires_at - $2::interval, locked_until = locked_until - $2::interval WHERE id = $1",
		"UPDATE attempts SET created_at = created_at - $2::interval, expires_at = expires_at - $2::interval, unknown_at = unknown_at - $2::interval, next_lookup_at = next_lookup_at - $2::interval WHERE payment_id = $1",
	} {
		if _, err := s.pool.Exec(context.Background(), q, s.id, d); err != nil {
			s.t.Fatal(err)
		}
	}
}

func (s *stored) load() (*Payment, []string, int) {
	if s.id == "" {
		return &Payment{Status: StatusOpen}, nil, 0
	}
	p, err := s.tx(func(tx pgx.Tx) (*Payment, error) {
		p, _, err := read(context.Background(), tx, s.id, forUpdate)
		return p, err
	})
	if err != nil {
		s.t.Fatal(err)
	}
	rows, _ := s.pool.Query(context.Background(), "SELECT replace(review_items.provider_transaction_id, $1, '') FROM review_items JOIN attempts ON attempts.id = attempt_id WHERE payment_id = $1::text::uuid", s.id)
	reviews, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		s.t.Fatal(err)
	}
	var events int
	if err := s.pool.QueryRow(context.Background(), "SELECT count(*) FROM outbox WHERE key = $1", s.id).Scan(&events); err != nil {
		s.t.Fatal(err)
	}
	return p, reviews, events
}

func create(t *testing.T, pool *pgxpool.Pool) {
	s := &stored{t: t, pool: pool, order: "create"}
	if err := s.start("QRIS", time.Hour); err != nil {
		t.Fatal(err)
	}
	if err := (&stored{t: t, pool: pool, order: "create"}).start("QRIS", time.Hour); !errors.Is(err, ErrOrderReferenceUsed) {
		t.Errorf("second payment for an order: got %v", err)
	}
	if _, err := s.tx(func(tx pgx.Tx) (*Payment, error) {
		return DefaultRules.Record(t.Context(), tx, "no such reference", Answer{Status: Paid})
	}); !errors.Is(err, ErrNotFound) {
		t.Errorf("unknown reference: got %v", err)
	}

	s.record(0, Answer{Status: Pending, TransactionID: "tx1", Instruction: &instructionQR})
	p, _, _ := s.load()
	if a := p.Attempts[0]; !proto.Equal(a.Instruction, &instructionQR) || a.TransactionID != s.id+"tx1" || a.ProviderKey == "" || a.ProviderKey == a.ReferenceID {
		t.Errorf("stored attempt: %+v", a)
	}
	s.record(0, Answer{Status: Paid, TransactionID: "tx1", AmountIDR: amount})
	var value []byte
	if err := pool.QueryRow(t.Context(), "SELECT value FROM outbox WHERE key = $1 AND topic = 'payment.events.v1'", s.id).Scan(&value); err != nil {
		t.Fatal(err)
	}
	var e paymentv1.PaymentEvent
	if err := proto.Unmarshal(value, &e); err != nil {
		t.Fatal(err)
	}
	if e.GetPaymentId() != s.id || e.GetMerchantId() != "m1" || e.GetPaid().GetOrderReference() != "create" || e.GetPaid().GetAmountIdr() != amount || time.Since(e.GetOccurredAt().AsTime()).Abs() > time.Hour {
		t.Errorf("event: %v", &e)
	}
}

// sameTime lets several workers change one payment.
func sameTime(t *testing.T, pool *pgxpool.Pool) {
	together := func(n int, f func(i int)) {
		var wg sync.WaitGroup
		for i := range n {
			wg.Go(func() { f(i) })
		}
		wg.Wait()
	}
	for round := range 20 {
		s := &stored{t: t, pool: pool, order: fmt.Sprintf("same-%d", round)}
		for range 3 {
			if err := s.start("QRIS", time.Hour); err != nil {
				t.Fatal(err)
			}
		}
		// Only one of these may get in, because it locks the payment.
		errs := make([]error, 5)
		together(len(errs), func(i int) {
			errs[i] = (&stored{t: t, pool: pool, id: s.id}).start("OVO", time.Hour)
		})
		locked := 0
		for _, err := range errs {
			if errors.Is(err, ErrLocked) {
				locked++
			}
		}
		if locked != 4 {
			t.Errorf("round %d: %v", round, errs)
		}
		// All three attempts are paid, and each answer comes twice.
		together(6, func(i int) {
			s.record(i%3, Answer{Status: Paid, AmountIDR: amount, TransactionID: fmt.Sprintf("tx%d", i%3)})
		})
		p, reviews, events := s.load()
		paid := slices.IndexFunc(p.Attempts, func(a *Attempt) bool { return a.Status != Paid })
		if p.Status != StatusPaid || events != 1 || len(reviews) != 2 || paid != 3 {
			t.Errorf("round %d: payment %s, %d events, reviews %v", round, p.Status, events, reviews)
		}
	}
}
