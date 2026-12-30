package durable

import (
	"github.com/thesyncim/vibedb/pkg/storeio"
)

// fileStoreTransactionExtentBytes converts a descriptor ceiling into a
// physical-byte ceiling by assigning the widest independently possible extent
// classes first. Maximum extents cover overflow, primary leaves, and exact
// pages. One global catalog root is 64 KiB. Each independently dirty primary
// bucket can then own four 8 KiB routing parents. Remaining free-log and state
// metadata are PageSize. Sharing or reusable placement can only reduce the
// resulting append span.
func fileStoreTransactionExtentBytes(
	totalPages, maximumExtentPages, routingParentPages, pageSize, maxPageSize int,
) uint64 {
	remaining := max(0, totalPages)
	take := func(want int) int {
		got := min(max(0, want), remaining)
		remaining -= got
		return got
	}
	root := take(1)
	maximum := take(maximumExtentPages)
	routing := take(routingParentPages)
	bytes := fileStoreSaturatingByteProduct(maximum, maxPageSize)
	bytes = fileStoreSaturatingByteAdd(bytes,
		fileStoreSaturatingByteProduct(root, storeio.GlobalTabletCatalogRootBytes))
	bytes = fileStoreSaturatingByteAdd(bytes,
		fileStoreSaturatingByteProduct(routing, storeio.GlobalTabletCatalogNodeBytes))
	return fileStoreSaturatingByteAdd(bytes,
		fileStoreSaturatingByteProduct(remaining, pageSize))
}

// fileStoreTransactionResidentBytes charges maximum-size dirty frames only for
// page classes that can actually retain that width; every other descriptor is
// a base-page metadata frame. Unlike persisted extent accounting, this excludes
// alignment and routing-parent padding that never enters the resident cache.
func fileStoreTransactionResidentBytes(
	totalPages, maximumPages, pageSize, maxPageSize int,
) uint64 {
	maximum := min(max(0, maximumPages), max(0, totalPages))
	return fileStoreSaturatingByteAdd(
		fileStoreSaturatingByteProduct(maximum, maxPageSize),
		fileStoreSaturatingByteProduct(
			max(0, totalPages-maximum), pageSize,
		),
	)
}

// projectOverlayPointFields projects ONLY whereKey and projKeys directly from
// a compact/canonical JSON object stored in the unified row overlay in one
// single pass, never rendering or re-parsing untouched fields.
//
// Pure-value scalars (Missing, Null, Bool, Int64) are decoded by value with
// zero aliasing and zero copying. String/Raw slices are copied into a
// per-scratch reusable buffer before returning so callers never alias
// overlay.arena past epoch Exit.
func projectOverlayPointFields(
	doc []byte,
	whereKey string,
	projKeys []string,
	dst []PointFieldValue,
	sc *PointFieldScratch,
) (whereVal PointFieldValue, whereFound, allValueOnly, supported bool) {
	whereVal, whereFound, spans, supported := projectOverlayPointFieldsWithSpans(
		doc, 0, whereKey, projKeys, dst, sc,
	)
	if !supported {
		return PointFieldValue{}, false, false, false
	}
	allValueOnly = true
	if whereFound && whereKey != "" && (whereVal.Kind == PointFieldString || whereVal.Kind == PointFieldRaw) {
		allValueOnly = false
	}
	if allValueOnly && whereFound {
		for i := range projKeys {
			if dst[i].Kind == PointFieldString || dst[i].Kind == PointFieldRaw {
				allValueOnly = false
				break
			}
		}
	}
	_ = spans
	return whereVal, whereFound, allValueOnly, true
}
