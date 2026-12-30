package storeio

import (
	"fmt"

	"github.com/thesyncim/vibekit/freeext"
	"github.com/thesyncim/vibekit/holepunch"
)

// FreeExtent is one page-aligned physical range retired by a copy-on-write
// publication. RetiredGeneration is the last Store generation that may reach
// it; reuse additionally waits for every read lease and protected recovery
// root to advance beyond that generation.
//
// Coalescing two adjacent extents keeps the greater RetiredGeneration, never
// the lesser: the merged range is reachable from every generation either input
// was reachable from, so taking the minimum would advertise the older half for
// reuse while a recovery root could still dereference the newer one.
type FreeExtent = holepunch.Extent

func validateFreeExtent(extent FreeExtent, pageSize uint32, fileEnd uint64) error {
	quantum := uint64(pageSize)
	layout, err := MutableStoreLayout(pageSize)
	if err != nil {
		return err
	}
	if extent.Length == 0 || extent.Offset < layout.DataStart ||
		extent.Offset%quantum != 0 || extent.Length%quantum != 0 ||
		extent.Offset > maxSuperblockFileOffset || extent.Length > fileEnd || extent.Offset > fileEnd-extent.Length ||
		extent.RetiredGeneration == 0 {
		return fmt.Errorf("%w: invalid free extent", ErrInvalidWrite)
	}
	return nil
}

// FreeExtentIndex is a caller-backed 64-way max-length hierarchy over an
// offset-ordered FreeExtent slice providing exact lowest-offset first-fit
// allocation with zero heap allocations.
type FreeExtentIndex = freeext.FreeExtentIndex

// FreeExtentIndexCapacity returns the number of uint64 elements required to
// index extentCount extents.
func FreeExtentIndexCapacity(extentCount int) int {
	return freeext.FreeExtentIndexCapacity(extentCount)
}
