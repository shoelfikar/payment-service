// Package payment holds the state machine of payments and their attempts.
package payment

import (
	"cmp"
	"errors"
	"slices"
	"time"

	commonv1 "github.com/shoelfikar/payment-shared/gen/common/v1"
)

// The names in this file are the enum names of payment-shared without their
// prefix. The database stores them too.

type Status string

const (
	StatusOpen    Status = "OPEN"
	StatusPaid    Status = "PAID"
	StatusExpired Status = "EXPIRED"
)

type AttemptStatus string

const (
	Sending    AttemptStatus = "SENDING"
	Unknown    AttemptStatus = "UNKNOWN"
	Pending    AttemptStatus = "PENDING"
	Paid       AttemptStatus = "PAID"
	Failed     AttemptStatus = "FAILED"
	Expired    AttemptStatus = "EXPIRED"
	NotCreated AttemptStatus = "NOT_CREATED"
)

// Reason says why an attempt is NotCreated.
type Reason string

const (
	NotSent  Reason = "NOT_SENT"
	Rejected Reason = "REJECTED"
	NotFound Reason = "NOT_FOUND"
)

const ovo = "OVO"

// Waits is true if the provider answers the create only after the customer did
// something on the phone, or after about 70 seconds.
func (a *Attempt) Waits() bool { return a.Method == ovo && a.Provider == "DOKU" }

// ovoTimes is how long OVO asks the customer on the phone. Nobody can change it.
// The time of DOKU is measured.
// https://docs.xendit.co/docs/ovo
// https://docs.midtrans.com/reference/ewallet-ovo
var ovoTimes = map[string]time.Duration{"XENDIT": 15 * time.Minute, "MIDTRANS": 65 * time.Second, "DOKU": 70 * time.Second}

// payUntil is when the customer can no longer pay. Only Midtrans tells that for
// OVO. ExpiresAt stays as it is, because lookups get rare after it, and money
// that OVO reports late must still show soon.
func (a *Attempt) payUntil() time.Time {
	if d, ok := ovoTimes[a.Provider]; ok && a.Method == ovo {
		if end := a.CreatedAt.Add(d); end.Before(a.ExpiresAt) {
			return end
		}
	}
	return a.ExpiresAt
}

var (
	ErrNotOpen         = errors.New("payment is not open")
	ErrLocked          = errors.New("an OVO attempt locks the payment")
	ErrTooManyAttempts = errors.New("payment has too many attempts")
)

type Payment struct {
	ID, MerchantID, OrderReference string
	AmountIDR                      int64
	Status                         Status
	CheckoutToken                  string
	CreatedAt, ExpiresAt           time.Time
	// LockedUntil is nil when no OVO attempt blocks new attempts.
	LockedUntil *time.Time
	// Attempts and Refunds have the oldest one first.
	Attempts []*Attempt
	Refunds  []*Refund
	// Traceparent is the trace that made the payment.
	Traceparent string
}

type Attempt struct {
	ID, Method, Provider     string
	ReferenceID, ProviderKey string
	Status                   AttemptStatus
	Reason                   Reason
	TransactionID            string
	PaidIDR                  int64 // what came in for TransactionID
	Instruction              *commonv1.Instruction
	CreatedAt, ExpiresAt     time.Time
	UnknownAt                *time.Time // when it became Unknown
	ResentAt                 *time.Time // when its create was sent again
	NextLookup               *time.Time
	// HandledOutside is true if an admin ended the review of this money without a
	// refund.
	HandledOutside bool
}

// Answer is what the API of a provider says about an attempt.
type Answer struct {
	Status AttemptStatus
	Reason Reason // for NotCreated
	// TransactionID may be empty. One attempt can be paid more than once, and
	// then each payment has its own ID.
	TransactionID string
	AmountIDR     int64     // for Paid
	PaidAt        time.Time // zero if the provider does not tell
	Instruction   *commonv1.Instruction
	ExpiresAt     time.Time // zero if the provider does not tell
}

// Rules has the limits of the state machine.
type Rules struct {
	PaymentTTL  time.Duration
	OVOLock     time.Duration
	MaxAttempts int
	// Grace is how long after its end an attempt can still turn out to be paid.
	Grace time.Duration
	// SendTimeout is when an attempt without an answer counts as unknown. It must
	// be longer than any call to a provider.
	SendTimeout time.Duration
	// WaitTimeout is the same for an attempt that waits for the customer.
	WaitTimeout time.Duration
	// ReplaceAfter is how long a result may stay unknown before the customer
	// gets another attempt.
	ReplaceAfter time.Duration
	// ResendWithin is how long after the first create Midtrans still knows its
	// key. After that, the same create is refused.
	ResendWithin time.Duration
}

// DefaultRules has starting values. Only the first and last come from the PRD
// as they are. The OVO lock is 15 minutes and a margin.
var DefaultRules = Rules{PaymentTTL: 24 * time.Hour, OVOLock: 17 * time.Minute, MaxAttempts: 5, Grace: 24 * time.Hour, SendTimeout: 30 * time.Second, WaitTimeout: 110 * time.Second, ReplaceAfter: 10 * time.Second, ResendWithin: 5 * time.Minute}

// moves lists the statuses that can follow a status. Paid is not in it, because
// it can follow all of them: money that arrives is never refused.
var moves = map[AttemptStatus][]AttemptStatus{
	Sending: {Unknown, Pending, Failed, Expired, NotCreated},
	Unknown: {Pending, Failed, Expired, NotCreated},
	Pending: {Failed, Expired},
}

func (r Rules) sendTimeout(a *Attempt) time.Duration {
	if a.Waits() {
		return r.WaitTimeout
	}
	return r.SendTimeout
}

// start adds an attempt that is about to be sent.
func (r Rules) start(p *Payment, a *Attempt, now time.Time) error {
	// Attempts that never left us do not count. Otherwise a merchant who repeats
	// a request while a provider is down would lose the order.
	sent := 0
	for _, a := range p.Attempts {
		if a.Reason != NotSent {
			sent++
		}
	}
	switch {
	case p.Status != StatusOpen || !now.Before(p.ExpiresAt):
		return ErrNotOpen
	case p.LockedUntil != nil && now.Before(*p.LockedUntil):
		return ErrLocked
	case sent >= r.MaxAttempts:
		return ErrTooManyAttempts
	}
	a.Status, a.CreatedAt = Sending, now
	a.NextLookup = r.nextLookup(a, now)
	p.Attempts = append(p.Attempts, a)
	if a.Method == ovo {
		p.LockedUntil = new(now.Add(r.OVOLock))
	}
	return nil
}

// result is what record did besides changing the payment.
type result struct {
	settled bool    // the payment became paid just now
	review  *Review // may be known already
	refused bool    // the answer does not fit the current status
}

// record applies an answer about a, which is an attempt of p.
func (r Rules) record(p *Payment, a *Attempt, ans Answer, now time.Time) result {
	if ans.Status == Paid {
		return r.recordPaid(p, a, ans, now)
	}
	// A late answer can still bring what an earlier one left out.
	a.TransactionID = cmp.Or(a.TransactionID, ans.TransactionID)
	a.Instruction = cmp.Or(a.Instruction, ans.Instruction)
	// A wallet link ends earlier than we asked for.
	if !ans.ExpiresAt.IsZero() && ans.ExpiresAt.Before(a.ExpiresAt) {
		a.ExpiresAt = ans.ExpiresAt
	}
	if ans.Status == a.Status {
		return result{}
	}
	if !slices.Contains(moves[a.Status], ans.Status) {
		return result{refused: true}
	}
	if ans.Status == NotCreated {
		switch {
		case ans.Reason == NotSent:
		case ans.Reason == Rejected && a.Status == Sending:
		case ans.Reason == NotFound && a.Status == Unknown:
			// A search finds nothing while the create is still on its way.
			if now.Before(a.ExpiresAt.Add(r.Grace)) {
				return result{}
			}
		default:
			return result{refused: true}
		}
		a.Reason = ans.Reason
	}
	a.Status = ans.Status
	if a.Status == Unknown {
		a.UnknownAt = &now
	}
	// Only the newest attempt can own the lock, because a lock stops new ones.
	if a.Method == ovo && a == p.Attempts[len(p.Attempts)-1] && slices.Contains([]AttemptStatus{Failed, Expired, NotCreated}, a.Status) {
		p.LockedUntil = nil
	}
	return result{}
}

func (r Rules) recordPaid(p *Payment, a *Attempt, ans Answer, now time.Time) result {
	review := func(reason string) result {
		return result{review: &Review{TransactionID: cmp.Or(ans.TransactionID, a.ReferenceID), AmountIDR: ans.AmountIDR, Reason: reason, PaidAt: cmp.Or(ans.PaidAt, now), CreatedAt: now}}
	}
	if a.Status == Paid {
		known := a.TransactionID
		a.TransactionID = cmp.Or(known, ans.TransactionID)
		if known == "" || ans.TransactionID == "" || ans.TransactionID == known {
			return result{} // the same money again
		}
		return review(extraPayment)
	}
	a.Status, a.Reason, a.PaidIDR = Paid, "", ans.AmountIDR
	// A refund needs the transaction that was paid, not the one that was made.
	a.TransactionID = cmp.Or(ans.TransactionID, a.TransactionID)
	if p.Status == StatusPaid {
		return review(extraPayment)
	}
	if ans.AmountIDR != p.AmountIDR {
		return review(wrongAmount)
	}
	p.Status = StatusPaid
	return result{settled: true}
}

// expire ends a payment that nobody can be expected to pay any more.
func (r Rules) expire(p *Payment, now time.Time) {
	if p.Status != StatusOpen || now.Before(p.ExpiresAt) {
		return
	}
	for _, a := range p.Attempts {
		waiting := slices.Contains([]AttemptStatus{Sending, Unknown, Pending}, a.Status)
		if waiting && now.Before(a.ExpiresAt.Add(r.Grace)) {
			return
		}
	}
	p.Status = StatusExpired
}
