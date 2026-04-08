package payment

import (
	"flag"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"pgregory.net/rapid"
)

// machine is the state machine in memory or in Postgres. Both must follow the
// same rules.
type machine interface {
	start(method string, ttl time.Duration) error
	record(attempt int, ans Answer)
	expire()
	advance(d time.Duration)
	// load returns the payment, the IDs in review and the number of events.
	load() (p *Payment, reviews []string, events int)
}

// allowed is the table of docs/STATE-MACHINE.md in payment-platform. It is
// written out here, so a mistake in moves does not hide itself.
var allowed = strings.Fields(`
	SENDING>PENDING SENDING>NOT_CREATED SENDING>UNKNOWN SENDING>PAID SENDING>FAILED SENDING>EXPIRED
	UNKNOWN>PENDING UNKNOWN>PAID UNKNOWN>FAILED UNKNOWN>EXPIRED UNKNOWN>NOT_CREATED
	PENDING>PAID PENDING>FAILED PENDING>EXPIRED
	FAILED>PAID EXPIRED>PAID NOT_CREATED>PAID`)

const amount = 10_000

// randomEvents sends events in a random order and checks what must always hold.
func randomEvents(t *rapid.T, m machine) {
	var now time.Duration // since the payment was created
	type sent struct {
		method   string
		at, ends time.Duration
		closed   bool // failed, expired or not created at some point
	}
	var attempts []sent
	money := map[string]bool{} // each transaction that a provider called paid
	settledBy := ""

	start := func(t *rapid.T) {
		before, _, _ := m.load()
		a := sent{method: rapid.SampledFrom([]string{"QRIS", "OVO"}).Draw(t, "method"), at: now}
		ttl := time.Duration(rapid.IntRange(1, 48).Draw(t, "ttl")) * time.Hour
		a.ends = now + ttl
		err := m.start(a.method, ttl)

		sent := 0
		for _, a := range before.Attempts {
			if a.Reason != NotSent {
				sent++
			}
		}
		var want error
		if n := len(attempts); before.Status != StatusOpen || now >= 24*time.Hour {
			want = ErrNotOpen
		} else if n > 0 && attempts[n-1].method == "OVO" && now < attempts[n-1].at+17*time.Minute && !attempts[n-1].closed {
			want = ErrLocked
		} else if sent >= 5 { // money for an attempt that was "not sent" makes it six
			want = ErrTooManyAttempts
		}
		if err != want {
			t.Fatalf("start after %v: got %v, want %v", now, err, want)
		}
		if err == nil {
			attempts = append(attempts, a)
		}
	}
	start(t)

	t.Repeat(map[string]func(*rapid.T){
		"start": start,
		"answer": func(t *rapid.T) {
			i := rapid.IntRange(0, len(attempts)-1).Draw(t, "attempt")
			ans := Answer{
				Status:    rapid.SampledFrom([]AttemptStatus{Sending, Unknown, Pending, Paid, Paid, Failed, Expired, NotCreated, "NEW_AT_PROVIDER"}).Draw(t, "status"),
				AmountIDR: rapid.SampledFrom([]int64{amount, amount, amount, amount - 1}).Draw(t, "amount"),
			}
			if ans.Status == NotCreated {
				ans.Reason = rapid.SampledFrom([]Reason{NotSent, Rejected, NotFound}).Draw(t, "reason")
			}
			ans.TransactionID = fmt.Sprintf("tx-%d-%d", i, rapid.IntRange(1, 2).Draw(t, "transaction"))
			before, _, _ := m.load()
			m.record(i, ans)
			after, _, _ := m.load()

			from, to := before.Attempts[i].Status, after.Attempts[i].Status
			want := from
			if slices.Contains(allowed, string(from+">"+ans.Status)) {
				want = ans.Status
			}
			if want == NotCreated {
				tooEarly := now < attempts[i].ends+24*time.Hour // an empty search proves nothing yet
				if from == Sending && ans.Reason == NotFound || from == Unknown && (ans.Reason == Rejected || ans.Reason == NotFound && tooEarly) {
					want = from
				}
			}
			if to != want {
				t.Fatalf("%s became %s after the answer %s %s, want %s", from, to, ans.Status, ans.Reason, want)
			}
			if to == Failed || to == Expired || to == NotCreated {
				attempts[i].closed = true
			}
			if ans.Status == Paid {
				if from != Paid && before.Status != StatusPaid && ans.AmountIDR == amount {
					settledBy = ans.TransactionID
				}
				money[ans.TransactionID] = true
			}
		},
		"wait": func(t *rapid.T) {
			d := time.Duration(rapid.SampledFrom([]int{1, 10, 16, 18, 60, 12 * 60, 25 * 60}).Draw(t, "minutes")) * time.Minute
			m.advance(d)
			now += d
		},
		"expire": func(t *rapid.T) {
			before, _, _ := m.load()
			m.expire()
			after, _, _ := m.load()
			waiting := false
			for i, a := range before.Attempts {
				waiting = waiting || slices.Contains([]AttemptStatus{Sending, Unknown, Pending}, a.Status) && now < attempts[i].ends+24*time.Hour
			}
			want := before.Status
			if want == StatusOpen && now >= 24*time.Hour && !waiting {
				want = StatusExpired
			}
			if after.Status != want {
				t.Fatalf("%s became %s after %v, want %s", before.Status, after.Status, now, want)
			}
		},
		"": check(m, &settledBy, money),
	})

	// An open payment always ends, even if no provider answers any more.
	m.advance(100 * time.Hour)
	m.expire()
	if p, _, _ := m.load(); p.Status == StatusOpen {
		t.Fatalf("payment is still open: %+v", p)
	}
}

// check runs after every event.
func check(m machine, settledBy *string, money map[string]bool) func(*rapid.T) {
	last := &Payment{}
	return func(t *rapid.T) {
		p, reviews, events := m.load()
		for i, a := range last.Attempts {
			if b := p.Attempts[i]; a.Status != b.Status && !slices.Contains(allowed, string(a.Status+">"+b.Status)) {
				t.Fatalf("attempt went from %s to %s", a.Status, b.Status)
			}
		}
		if last.Status == StatusPaid && p.Status != StatusPaid || last.Status == StatusExpired && p.Status == StatusOpen {
			t.Fatalf("payment went from %s to %s", last.Status, p.Status)
		}
		last = p
		if (p.Status == StatusPaid) != (*settledBy != "") {
			t.Fatalf("payment is %s, but was settled by %q", p.Status, *settledBy)
		}
		if want := map[bool]int{true: 1}[p.Status == StatusPaid]; events != want {
			t.Fatalf("payment is %s and has %d events", p.Status, events)
		}
		// Money either settles the payment or waits for an admin, never both.
		var want []string
		for id := range money {
			if id != *settledBy {
				want = append(want, id)
			}
		}
		slices.Sort(want)
		slices.Sort(reviews)
		if !slices.Equal(want, reviews) {
			t.Fatalf("in review: %v, want %v (settled by %q)", reviews, want, *settledBy)
		}
		for _, a := range p.Attempts {
			if (a.Status == NotCreated) != (a.Reason != "") {
				t.Fatalf("attempt is %s with reason %q", a.Status, a.Reason)
			}
		}
	}
}

type memory struct {
	p       *Payment
	now     time.Time
	reviews []string
	events  int
}

func newMemory() *memory {
	now := time.Now()
	return &memory{now: now, p: &Payment{Status: StatusOpen, AmountIDR: amount, ExpiresAt: now.Add(24 * time.Hour)}}
}

func (m *memory) start(method string, ttl time.Duration) error {
	return DefaultRules.start(m.p, &Attempt{Method: method, ExpiresAt: m.now.Add(ttl)}, m.now)
}

func (m *memory) record(i int, ans Answer) {
	res := DefaultRules.record(m.p, m.p.Attempts[i], ans, m.now)
	if res.settled {
		m.events++
	}
	if res.review != nil && !slices.Contains(m.reviews, res.review.TransactionID) {
		m.reviews = append(m.reviews, res.review.TransactionID)
	}
}

func (m *memory) expire()                 { DefaultRules.expire(m.p, m.now) }
func (m *memory) advance(d time.Duration) { m.now = m.now.Add(d) }

func (m *memory) load() (*Payment, []string, int) {
	p := *m.p
	p.Attempts = nil
	for _, a := range m.p.Attempts {
		p.Attempts = append(p.Attempts, new(*a))
	}
	return &p, slices.Clone(m.reviews), m.events
}

// orders sets how many random orders rapid tries. Its default of 100 misses
// mistakes that need a rare order.
func orders(t *testing.T, n int) {
	f := flag.Lookup("rapid.checks")
	old := f.Value.String()
	t.Cleanup(func() { _ = f.Value.Set(old) })
	if err := f.Value.Set(strconv.Itoa(n)); err != nil {
		t.Fatal(err)
	}
}

func TestRandomEvents(t *testing.T) {
	orders(t, 10_000)
	rapid.Check(t, func(t *rapid.T) { randomEvents(t, newMemory()) })
}

// Some rules are too rare for random events, or are not about the status.
func TestRecord(t *testing.T) {
	setup := func(methods ...string) *memory {
		m := newMemory()
		for _, method := range methods {
			if err := m.start(method, time.Hour); err != nil {
				t.Fatal(err)
			}
			m.advance(20 * time.Minute)
		}
		return m
	}
	t.Run("an old OVO attempt does not open the lock of a new one", func(t *testing.T) {
		m := setup("OVO")
		if err := m.start("OVO", time.Hour); err != nil {
			t.Fatal(err)
		}
		m.record(0, Answer{Status: Expired})
		if err := m.start("QRIS", time.Hour); err != ErrLocked {
			t.Errorf("got %v", err)
		}
		m.record(1, Answer{Status: Failed})
		if err := m.start("QRIS", time.Hour); err != nil {
			t.Errorf("got %v", err)
		}
	})
	t.Run("a transaction ID that comes later is the same money", func(t *testing.T) {
		m := setup("QRIS")
		for _, id := range []string{"", "", "tx1", "", "tx1"} {
			m.record(0, Answer{Status: Paid, AmountIDR: amount, TransactionID: id})
		}
		if len(m.reviews) != 0 || m.p.Attempts[0].TransactionID != "tx1" {
			t.Errorf("reviews %v, transaction %q", m.reviews, m.p.Attempts[0].TransactionID)
		}
	})
	t.Run("money without an ID is reviewed under our reference", func(t *testing.T) {
		m := setup("QRIS")
		m.p.Attempts[0].ReferenceID = "ref1"
		m.record(0, Answer{Status: Paid, AmountIDR: 1})
		if !slices.Equal(m.reviews, []string{"ref1"}) {
			t.Errorf("reviews %v", m.reviews)
		}
	})
	t.Run("the paid transaction replaces the created one", func(t *testing.T) {
		m := setup("VA")
		m.record(0, Answer{Status: Pending, TransactionID: "tx1"})
		m.record(0, Answer{Status: Paid, AmountIDR: amount, TransactionID: "tx2"})
		if id := m.p.Attempts[0].TransactionID; id != "tx2" {
			t.Errorf("transaction %q", id)
		}
	})
	t.Run("an attempt ends with its link, but never later than planned", func(t *testing.T) {
		m := setup("SHOPEEPAY")
		a := m.p.Attempts[0]
		planned := a.ExpiresAt
		for _, tt := range []struct{ told, want time.Time }{{time.Time{}, planned}, {planned.Add(time.Hour), planned}, {planned.Add(-time.Minute), planned.Add(-time.Minute)}, {planned, planned.Add(-time.Minute)}} {
			if m.record(0, Answer{Status: Pending, ExpiresAt: tt.told}); !a.ExpiresAt.Equal(tt.want) {
				t.Errorf("told %v: got %v, want %v", tt.told, a.ExpiresAt, tt.want)
			}
		}
	})
	t.Run("a late create answer keeps the payment data", func(t *testing.T) {
		m := setup("QRIS")
		qr := &instructionQR
		for _, ans := range []Answer{{Status: Unknown}, {Status: Pending, TransactionID: "tx1"}, {Status: Pending, TransactionID: "tx1", Instruction: qr}, {Status: Pending}} {
			m.record(0, ans)
		}
		if a := m.p.Attempts[0]; a.Status != Pending || a.Instruction != qr || a.TransactionID != "tx1" {
			t.Errorf("got %+v", a)
		}
	})
}
