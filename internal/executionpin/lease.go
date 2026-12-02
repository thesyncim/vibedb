package executionpin

import "github.com/thesyncim/vibedb/internal/hlc"

// MaxLeaseTermNanos bounds how far past the applying entry's replicated
// commit clock a command may set a lease expiry. It is a protocol constant,
// not a liveness timeout: a holder chooses its own shorter term, and apply
// refuses a request that would claim more than this.
const MaxLeaseTermNanos = uint64(60_000_000_000)

// LeaseLive reports whether a lease with expiry is still live at clock, a
// commit-clock value of the pin's ledger-home group. Liveness ends when the
// clock's wall component reaches the expiry; the logical component never
// extends a lease.
func LeaseLive(clock hlc.Timestamp, expiry uint64) bool {
	return clock.WallTime >= 0 && expiry != 0 && uint64(clock.WallTime) < expiry
}

// admitLeaseExpiry reports whether next is a lease expiry an entry applying at
// clock may grant: strictly after the clock and at most MaxLeaseTermNanos
// past it.
func admitLeaseExpiry(clock hlc.Timestamp, next uint64) bool {
	if clock.IsEmpty() || clock.WallTime < 0 {
		return false
	}
	wall := uint64(clock.WallTime)
	return next > wall && next-wall <= MaxLeaseTermNanos
}
