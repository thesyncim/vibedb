package durable

import "github.com/thesyncim/vibedb/internal/storeio"

// installExactRootRecoveryFloor installs the floor retained by the complete
// exact-root bank set. A zero floor is never accepted: treating it as an
// unbounded allocator permission would make a missing bank look safe.
func (c *Table) installExactRootRecoveryFloor(floor uint64) error {
	if c == nil || floor == 0 {
		return storeio.ErrInvalidWrite
	}
	for {
		current := c.exactRootRecoveryFloor.Load()
		if current == floor {
			return nil
		}
		if current != 0 && floor < current {
			return storeio.ErrRootVectorSequence
		}
		if c.exactRootRecoveryFloor.CompareAndSwap(current, floor) {
			return nil
		}
	}
}

// installExactRootRecoveryFloorAndFileEnd atomically advances the minimum
// exact-root generation floor and records the maximum FileEnd across all
// still-selectable exact-root banks. A zero floor or zero maxFileEnd is never
// accepted. When maxFileEnd grows, the higher FileEnd protection is published
// before the generation floor advances; when maxFileEnd shrinks, the generation
// floor advances first so ftruncate can never outpace the floor.
func (c *Table) installExactRootRecoveryFloorAndFileEnd(floor, maxFileEnd uint64) error {
	if c == nil || floor == 0 || maxFileEnd == 0 {
		return storeio.ErrInvalidWrite
	}
	if current := c.exactRootRecoveryFloor.Load(); current != 0 && floor < current {
		return storeio.ErrRootVectorSequence
	}
	if maxFileEnd > c.exactRootProtectedFileEnd.Load() {
		c.exactRootProtectedFileEnd.Store(maxFileEnd)
	}
	if err := c.installExactRootRecoveryFloor(floor); err != nil {
		return err
	}
	c.exactRootProtectedFileEnd.Store(maxFileEnd)
	return nil
}

// clearExactRootRecoveryFloor returns a table to its ordinary local
// committer/readers fence. This is only used when an exact-root owner is
// explicitly detached; ordinary opens never clear a selected floor.
func (c *Table) clearExactRootRecoveryFloor() {
	if c != nil {
		c.exactRootRecoveryFloor.Store(0)
		c.exactRootProtectedFileEnd.Store(0)
	}
}

// exactRootTailReclaimEnabled reports whether tail trimming and ftruncate may
// run under the current exact-root recovery configuration. When an exact-root
// floor is installed without a known protected FileEnd, it fails closed.
func (c *Table) exactRootTailReclaimEnabled() bool {
	if c == nil {
		return false
	}
	if c.exactRootRecoveryFloor.Load() == 0 {
		return true
	}
	return c.exactRootProtectedFileEnd.Load() != 0
}

// safeTruncateFileEnd returns the lowest byte offset to which c.file may be
// ftruncated without invalidating either physical superblock slot or any
// selectable exact-root checkpoint bank. Returns (0, false) if exact-root
// protection is installed without a known FileEnd bound.
func (c *Table) safeTruncateFileEnd(maxDurable uint64) (uint64, bool) {
	if c == nil || maxDurable == 0 {
		return 0, false
	}
	if c.exactRootRecoveryFloor.Load() == 0 {
		return maxDurable, true
	}
	protected := c.exactRootProtectedFileEnd.Load()
	if protected == 0 {
		return 0, false
	}
	return max(maxDurable, protected), true
}

// effectiveRecoveryFloor centralizes the strict generation fence used by all
// allocator and physical-release paths. An extent retired at or above this
// floor may still be named by a reader, a direct-read epoch, the ordinary
// fallback root, or any selectable exact-root bank.
func (c *Table) effectiveRecoveryFloor(current uint64) uint64 {
	if c == nil || current == 0 {
		return 0
	}
	floor := current
	if c.committer != nil {
		if fallback := c.committer.FallbackGeneration(); fallback != 0 && fallback < floor {
			floor = fallback
		}
	}
	if exact := c.exactRootRecoveryFloor.Load(); exact != 0 && exact < floor {
		floor = exact
	}
	return min(floor, c.readerFloor(current))
}

// readerFloor protects process-local state. Recovery roots retain disk
// extents independently and cannot refer to Go objects after reopen.
func (c *Table) readerFloor(current uint64) uint64 {
	floor := current
	if c.leases != nil {
		if reader := c.leases.Minimum(current); reader < floor {
			floor = reader
		}
	}
	if c.readEpochs != nil {
		if reader := c.readEpochs.Minimum(current); reader < floor {
			floor = reader
		}
	}
	if reader := c.rcuEpochs.Minimum(current); reader < floor {
		floor = reader
	}
	return floor
}

// exactRootRecoveryFloorForTest exposes the installed floor to package tests
// without making it a detached public authority.
