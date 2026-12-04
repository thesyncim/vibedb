package durable

import (
	"errors"

	"github.com/thesyncim/vibedb/internal/nodemem"
)

// residentShareFor selects the node page-cache share a collection's resident
// budget is granted from: the explicit Options.ResidentShare, else the
// process ledger's page-cache share when a serving node installed one, else
// none (an embedded library keeps its configured ResidentBytes unchanged).
func residentShareFor(options Options) *nodemem.Share {
	if options.ResidentShare != nil {
		return options.ResidentShare
	}
	if ledger := nodemem.Installed(); ledger != nil {
		return ledger.PageCache
	}
	return nil
}

// reserveResidentAndNormalize normalizes options with a resident budget
// granted from the node page-cache share. The preferred budget is the
// configured (or default) ResidentBytes. When the share cannot grant it, the
// collection gets the largest budget the share can grant down to its
// read-cache minimum (residentCacheMinimum): the smallest budget that preserves
// all accepted single-document and batch transactions (and keeps the primary
// unified overlay active when configured). A smaller grant shrinks excess read
// cache frames and the overlay fold trigger window without rejecting any
// transaction the collection accepts. The minimum is always granted, even past
// the share: that excess is recorded as a page-cache grant past the share,
// never an open failure. Everything above the minimum stays within the share.
//
// The returned grant must be released to share once the collection's cache
// is closed, or immediately when construction fails.
func reserveResidentAndNormalize(
	options Options,
	normalize func(Options) (normalizedFileStoreOptions, error),
) (normalizedFileStoreOptions, *nodemem.Share, int64, error) {
	normalized, err := normalize(options)
	share := residentShareFor(options)
	if err != nil || share == nil {
		return normalized, nil, 0, err
	}
	want := normalized.ResidentBytes
	minimum := residentCacheMinimum(options, normalized, normalize)
	grant, err := share.ReserveAtLeast(want, minimum)
	if err != nil {
		return normalizedFileStoreOptions{}, nil, 0, err
	}
	if grant == want {
		return normalized, share, grant, nil
	}
	options.ResidentBytes = grant
	shrunk, err := normalize(options)
	if err != nil || !sameAcceptedTransactionGeometry(shrunk, normalized) {
		share.Release(grant)
		if err == nil {
			err = errors.New("vibedb: shrunk resident budget changed the collection's transaction geometry")
		}
		return normalizedFileStoreOptions{}, nil, 0, err
	}
	return shrunk, share, grant, nil
}

// residentCacheMinimum is the smallest resident budget, in whole pages, whose
// normalized transaction geometry accepts the same transactions as preferred,
// found by bisection between the exact dirty-transaction residency and the
// preferred budget. Larger budgets only add read-cache frames (and overlay
// dirty headroom), so the predicate is monotone. It runs once per collection
// open.
func residentCacheMinimum(
	options Options,
	preferred normalizedFileStoreOptions,
	normalize func(Options) (normalizedFileStoreOptions, error),
) int64 {
	step := int64(max(preferred.PageSize, 1))
	high := preferred.ResidentBytes
	low := int64(0)
	probe := options
	probe.ResidentBytes = 1
	var capacity *ResidentCapacityError
	if _, err := normalize(probe); errors.As(err, &capacity) && int64(capacity.Required) <= high {
		low = int64(capacity.Required) - 1
	}
	fits := func(budget int64) bool {
		probe.ResidentBytes = budget
		candidate, err := normalize(probe)
		return err == nil && sameAcceptedTransactionGeometry(candidate, preferred) &&
			budget-int64(candidate.primaryUnifiedOverlayBytes) >= int64(candidate.MaxPageSize)
	}
	// Invariant: fits(high); low is known not to fit (or is the floor).
	for high-low > step {
		mid := low + (high-low)/2
		mid -= mid % step
		if mid <= low {
			mid = low + step
		}
		if mid >= high {
			break
		}
		if fits(mid) {
			high = mid
		} else {
			low = mid
		}
	}
	return high
}

// sameAcceptedTransactionGeometry reports whether candidate accepts every
// single-document and batch transaction that preferred accepts. For
// non-overlay collections it requires full equality (sameTransactionGeometry).
// For overlay-backed SQL tables, the overlay fold window
// (primaryUnifiedOverlayDirtyBytes) and excess read-cache frames may shrink to
// fit the node page-cache share while preserving single-document transaction
// bounds, free-folding limits, and an active primary overlay arena (at least
// 1 MiB when preferred has >= 1 MiB).
func sameAcceptedTransactionGeometry(candidate, preferred normalizedFileStoreOptions) bool {
	if preferred.primaryUnifiedOverlayBuckets == 0 {
		return sameTransactionGeometry(candidate, preferred)
	}
	minOverlayBytes := min(preferred.primaryUnifiedOverlayBytes, 1<<20)
	return candidate.singleDocumentTransactionPages == preferred.singleDocumentTransactionPages &&
		candidate.singleDocumentTransactionBytes == preferred.singleDocumentTransactionBytes &&
		candidate.singleDocumentTransactionPhysicalBytes == preferred.singleDocumentTransactionPhysicalBytes &&
		candidate.singleDocumentFreeFoldLimit == preferred.singleDocumentFreeFoldLimit &&
		candidate.freeFoldLimit == preferred.freeFoldLimit &&
		candidate.primaryUnifiedOverlayParentBytes == preferred.primaryUnifiedOverlayParentBytes &&
		candidate.primaryUnifiedOverlayBuckets > 0 &&
		candidate.primaryUnifiedOverlayBytes >= minOverlayBytes &&
		candidate.primaryUnifiedOverlayDirtyBytes >= uint64(preferred.PageSize)+uint64(preferred.primaryUnifiedOverlayParentBytes) &&
		candidate.maxTransactionPages >= candidate.singleDocumentTransactionPages &&
		candidate.BufferCount > candidate.maxTransactionPages &&
		candidate.MaxRetiredExtents >= candidate.maxTransactionPages
}

// sameTransactionGeometry reports whether two normalizations of one
// collection accept exactly the same transactions: every bound the committer,
// overlay, and free-space folding derive from the resident budget is equal.
func sameTransactionGeometry(a, b normalizedFileStoreOptions) bool {
	return a.maxTransactionPages == b.maxTransactionPages &&
		a.maxTransactionBytes == b.maxTransactionBytes &&
		a.maxTransactionPhysicalBytes == b.maxTransactionPhysicalBytes &&
		a.singleDocumentTransactionPages == b.singleDocumentTransactionPages &&
		a.singleDocumentTransactionBytes == b.singleDocumentTransactionBytes &&
		a.singleDocumentTransactionPhysicalBytes == b.singleDocumentTransactionPhysicalBytes &&
		a.singleDocumentFreeFoldLimit == b.singleDocumentFreeFoldLimit &&
		a.freeFoldLimit == b.freeFoldLimit &&
		a.BufferCount == b.BufferCount &&
		a.MaxRetiredExtents == b.MaxRetiredExtents &&
		a.primaryUnifiedOverlayBytes == b.primaryUnifiedOverlayBytes &&
		a.primaryUnifiedOverlayBuckets == b.primaryUnifiedOverlayBuckets &&
		a.primaryUnifiedOverlayDirtyBytes == b.primaryUnifiedOverlayDirtyBytes &&
		a.primaryUnifiedOverlayParentBytes == b.primaryUnifiedOverlayParentBytes
}

// releaseResidentShare returns the collection's page-cache grant. It runs
// once, after the page cache has released its arena.
func (c *Collection) releaseResidentShare() {
	if c.residentShare != nil {
		c.residentShare.Release(c.residentGrant)
		c.residentShare, c.residentGrant = nil, 0
	}
}
