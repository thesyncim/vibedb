package planner

import "testing"

func TestPlanFingerprintCachedZeroAlloc(t *testing.T) {
	p := &Plan{
		fingerprint: planDigest{
			high: 0x0123456789abcdef,
			low:  0xfedcba9876543210,
		},
	}
	p.fingerprintText = p.formatFingerprint()
	want := "0123456789abcdeffedcba9876543210"
	if got := p.Fingerprint(); got != want {
		t.Fatalf("Fingerprint() = %q, want %q", got, want)
	}
	allocs := testing.AllocsPerRun(500, func() {
		if got := p.Fingerprint(); got != want {
			t.Fatalf("Fingerprint() = %q, want %q", got, want)
		}
	})
	if allocs != 0 {
		t.Fatalf("Plan.Fingerprint() allocs/op = %.1f, want 0", allocs)
	}
}
