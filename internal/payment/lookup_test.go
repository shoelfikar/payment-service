package payment

import (
	"slices"
	"testing"
	"time"
)

// The times come from "Setelah UNKNOWN" in docs/STATE-MACHINE.md.
func TestLookupTimes(t *testing.T) {
	start := time.Now()
	times := func(a *Attempt, n int) (got []time.Duration) {
		now := start
		for range n {
			next := DefaultRules.nextLookup(a, now)
			if next == nil {
				return got
			}
			got = append(got, next.Sub(start))
			now = *next
		}
		return got
	}
	m := time.Minute
	unknown := &Attempt{Status: Unknown, UnknownAt: &start, ExpiresAt: start.Add(3 * m)}
	want := []time.Duration{1 * time.Second, 2 * time.Second, 4 * time.Second, 8 * time.Second, 10 * time.Second, m + 10*time.Second, 2*m + 10*time.Second, 3*m + 10*time.Second, time.Hour + 3*m + 10*time.Second}
	if got := times(unknown, len(want)); !slices.Equal(got, want) {
		t.Errorf("unknown: %v, want %v", got, want)
	}
	// A slow lookup skips the times that have passed.
	if got := DefaultRules.nextLookup(unknown, start.Add(5*time.Second)).Sub(start); got != 8*time.Second {
		t.Errorf("after 5 seconds: %v", got)
	}
	if got := DefaultRules.nextLookup(unknown, start.Add(25*time.Hour)).Sub(start); got != 49*time.Hour {
		t.Errorf("a day after the end: %v", got)
	}
	if got := times(&Attempt{Status: Sending, CreatedAt: start}, 1); !slices.Equal(got, []time.Duration{30 * time.Second}) {
		t.Errorf("sending: %v", got)
	}
	if got := times(&Attempt{Status: Sending, CreatedAt: start, Method: "OVO", Provider: "DOKU"}, 1); !slices.Equal(got, []time.Duration{110 * time.Second}) {
		t.Errorf("sending to OVO at DOKU: %v", got)
	}
	pending := &Attempt{Status: Pending, CreatedAt: start, ExpiresAt: start.Add(2*m + time.Second)}
	want = []time.Duration{m, 2 * m, 3 * m, time.Hour + 3*m}
	if got := times(pending, len(want)); !slices.Equal(got, want) {
		t.Errorf("pending: %v, want %v", got, want)
	}
	if got := DefaultRules.nextLookup(pending, start.Add(25*time.Hour)).Sub(start); got != 49*time.Hour {
		t.Errorf("pending a day after the end: %v", got)
	}
	for _, s := range []AttemptStatus{Paid, Failed, Expired, NotCreated} {
		if got := times(&Attempt{Status: s, CreatedAt: start, UnknownAt: &start}, 1); got != nil {
			t.Errorf("%s: %v", s, got)
		}
	}
}
