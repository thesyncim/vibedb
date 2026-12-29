package storeio

import "github.com/thesyncim/vibekit/freeext"

// FreeExtentIndex is a caller-backed 64-way max-length hierarchy over an
// offset-ordered FreeExtent slice providing exact lowest-offset first-fit
// allocation with zero heap allocations.
type FreeExtentIndex = freeext.FreeExtentIndex

// FreeExtentIndexCapacity returns the number of uint64 elements required to
// index extentCount extents.
func FreeExtentIndexCapacity(extentCount int) int {
	return freeext.FreeExtentIndexCapacity(extentCount)
}
