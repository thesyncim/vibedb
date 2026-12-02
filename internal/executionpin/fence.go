package executionpin

import "github.com/thesyncim/vibedb/internal/hlc"

// ValidateSideEffectFence proves that expected is still the exact active
// controller certificate at a linearizable ledger-home read position, and
// that its lease is live on the replicated commit clock observed at that same
// cut. Callers must perform this check immediately before every externally
// visible side effect. The replicated clock, not a local clock, decides lease
// liveness; the controller epoch carried by every pin-guarded command is what
// refuses a holder whose lease was taken over after this check.
func ValidateSideEffectFence(
	expected LeaseCertificate,
	current Record,
	observedApplied uint64,
	observedClock hlc.Timestamp,
) error {
	if !expected.Valid() || !current.Valid() || current.Status != StatusActive ||
		current.PrepareTerminalDigest != (Digest{}) ||
		observedApplied < current.LeaseApplied ||
		!LeaseLive(observedClock, current.LeaseExpiry) {
		return ErrCorrupt
	}
	actual, ok := current.LeaseCertificate()
	if !ok || actual != expected {
		return ErrCorrupt
	}
	return nil
}
