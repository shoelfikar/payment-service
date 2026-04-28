package payment

import (
	"errors"
	"testing"
	"time"

	"pgregory.net/rapid"
)

// Random answers in a random order never let more money out than came in.
func TestRandomRefunds(t *testing.T) {
	statuses := []RefundStatus{RefundUnknown, RefundPending, RefundNeedsReview, RefundSucceeded, RefundFailed}
	rapid.Check(t, func(t *rapid.T) {
		p := &Payment{Attempts: []*Attempt{{ID: "a", Provider: "XENDIT", Method: "QRIS", Status: Paid, PaidIDR: 10}, {ID: "b", Provider: "MIDTRANS", Method: "SHOPEEPAY", Status: Paid, PaidIDR: 5}, {ID: "c", Status: Failed}}}
		held := func(attempt string) (sum int64, active int) {
			for _, f := range p.Refunds {
				if f.AttemptID == attempt && f.Status != RefundFailed {
					sum += f.AmountIDR
					if f.Status != RefundSucceeded {
						active++
					}
				}
			}
			return sum, active
		}
		lied := false // a refund that had failed came back
		for range rapid.IntRange(1, 30).Draw(t, "steps") {
			if len(p.Refunds) == 0 || rapid.Bool().Draw(t, "new") {
				f := &Refund{AttemptID: rapid.SampledFrom([]string{"a", "b", "c", ""}).Draw(t, "attempt"), AmountIDR: rapid.Int64Range(1, 11).Draw(t, "amount")}
				before, active := held(f.AttemptID)
				err := p.startRefund(f, time.Now(), time.Second)
				if tooLarge, ok := errors.AsType[TooLargeError](err); ok && tooLarge.LeftIDR < 0 {
					t.Fatalf("%d left", tooLarge.LeftIDR)
				}
				if err == nil && (active > 0 || before+f.AmountIDR > map[string]int64{"a": 10, "b": 5}[f.AttemptID]) {
					t.Fatalf("allowed %d with %d held and %d active", f.AmountIDR, before, active)
				}
				if err == nil && f.AttemptID == "b" && f.AmountIDR != 5 {
					t.Fatalf("allowed %d where only everything goes back", f.AmountIDR)
				}
				if err != nil && f.AttemptID == "b" && before == 0 && f.AmountIDR == 5 {
					t.Fatalf("refused everything: %v", err)
				}
				if err != nil && active == 0 && !lied && f.AttemptID == "a" && before+f.AmountIDR <= 10 {
					t.Fatalf("refused %d with %d held: %v", f.AmountIDR, before, err)
				}
				continue
			}
			f := rapid.SampledFrom(p.Refunds).Draw(t, "refund")
			from, to := f.Status, rapid.SampledFrom(statuses).Draw(t, "status")
			changed := f.record(RefundAnswer{Status: to})
			lied = lied || from == RefundFailed && f.Status != RefundFailed
			if !changed && f.Status != from || changed && f.Status != to || from == RefundSucceeded && f.Status != from || f.Status == RefundSending && from != f.Status {
				t.Fatalf("%s after %s became %s", from, to, f.Status)
			}
		}
	})
}

// REF-11 can bring back an old refund after a newer one succeeded.
func TestLeft(t *testing.T) {
	a := &Attempt{ID: "a", PaidIDR: 10_000}
	p := &Payment{Attempts: []*Attempt{a}, Refunds: []*Refund{
		{AttemptID: "a", AmountIDR: 1000, Status: RefundPending}, {AttemptID: "a", AmountIDR: 2000, Status: RefundSucceeded},
		{AttemptID: "a", AmountIDR: 4000, Status: RefundFailed}, {AttemptID: "b", AmountIDR: 5000, Status: RefundPending},
	}}
	if left, active := p.left(a); left != 7000 || !active {
		t.Errorf("got %d, %v", left, active)
	}
	p.Refunds[0].Status = RefundSucceeded
	if left, active := p.left(a); left != 7000 || active {
		t.Errorf("all done: got %d, %v", left, active)
	}
	p.Refunds[0].AmountIDR = 9000
	if left, _ := p.left(a); left != 0 {
		t.Errorf("too much went back: got %d", left)
	}
}
