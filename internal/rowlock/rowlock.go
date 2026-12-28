// Package rowlock defines the row-lock rules shared by transaction participants
// and the shard leader. Strength and WaitMode are single-byte wire fields.
package rowlock

import "time"

// Strength orders SQL row locks from weakest to strongest.
type Strength uint8

const (
	None        Strength = 0 // No strength on release, renew or verify.
	KeyShare    Strength = 1
	Share       Strength = 2
	NoKeyUpdate Strength = 3
	Update      Strength = 4
)

// Valid reports whether s is an acquisition strength.
func (s Strength) Valid() bool { return s >= KeyShare && s <= Update }

// IsExclusive reports whether s occupies the slot's single writer position.
func (s Strength) IsExclusive() bool { return s == NoKeyUpdate || s == Update }

// ConflictsWith reports whether another owner requesting the given strength
// must wait for s. The masks keep both lookups bounded for validated wire bytes.
func (s Strength) ConflictsWith(requested Strength) bool {
	return conflicts[s&7]&(1<<(requested&7)) != 0
}

// Each row holds the bits for the conflicting PostgreSQL row-level locks.
var conflicts = [8]uint8{
	KeyShare:    1 << Update,
	Share:       1<<NoKeyUpdate | 1<<Update,
	NoKeyUpdate: 1<<Share | 1<<NoKeyUpdate | 1<<Update,
	Update:      1<<KeyShare | 1<<Share | 1<<NoKeyUpdate | 1<<Update,
}

// WaitMode selects how to handle a conflicting lock.
type WaitMode uint8

const (
	Block      WaitMode = 0
	NoWait     WaitMode = 1
	SkipLocked WaitMode = 2
)

func (w WaitMode) Valid() bool { return w <= SkipLocked }

// DefaultLeaseTTL applies when the coordinator supplies no lease duration.
const DefaultLeaseTTL = 30 * time.Second

func LeaseTTL(ttl time.Duration) time.Duration {
	if ttl <= 0 {
		return DefaultLeaseTTL
	}
	return ttl
}

// BitmapBytes returns the space needed for one bit per request key.
func BitmapBytes(keys int) int { return (keys + 7) / 8 }

// SetAcquired marks request index i in a pre-sized, low-bit-first bitmap.
func SetAcquired(bitmap []byte, i int) { bitmap[i>>3] |= 1 << uint(i&7) }

// Acquired reports whether i was acquired or verified. Results for inactive
// owners may omit the bitmap even when the request contained keys.
func Acquired(bitmap []byte, keys, i int) bool {
	return i >= 0 && i < keys && i>>3 < len(bitmap) && bitmap[i>>3]&(1<<uint(i&7)) != 0
}
