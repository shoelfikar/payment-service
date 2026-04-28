package payment

import (
	"testing"
	"time"
)

// The phone stops asking long before the payment ends, and only Midtrans tells
// when.
func TestOVOEnd(t *testing.T) {
	start := time.Now().UTC()
	for name, tt := range map[string]struct {
		method, provider string
		stored, want     time.Duration
	}{
		"Xendit":               {"OVO", "XENDIT", 24 * time.Hour, 15 * time.Minute},
		"Midtrans":             {"OVO", "MIDTRANS", 24 * time.Hour, 65 * time.Second},
		"DOKU":                 {"OVO", "DOKU", 24 * time.Hour, 70 * time.Second},
		"the payment is short": {"OVO", "XENDIT", time.Minute, time.Minute},
		"another method":       {"QRIS", "DOKU", 24 * time.Hour, 24 * time.Hour},
	} {
		a := &Attempt{Method: tt.method, Provider: tt.provider, Status: Sending, CreatedAt: start, ExpiresAt: start.Add(tt.stored)}
		got := (&Payment{Attempts: []*Attempt{a}}).Proto().GetAttempts()[0].GetExpiresAt().AsTime()
		if !got.Equal(start.Add(tt.want)) {
			t.Errorf("%s: ends after %s, want %s", name, got.Sub(start), tt.want)
		}
		// Lookups get rare after the stored end, and late money must still show.
		if !a.ExpiresAt.Equal(start.Add(tt.stored)) {
			t.Errorf("%s: the stored end changed", name)
		}
	}
}
