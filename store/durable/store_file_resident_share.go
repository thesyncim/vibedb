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
// read-cache minimum (residentCacheMinimum): the smallest budget whose whole
// transaction geometry (page and byte bounds, overlay arena and dirty-bucket
// window, buffer count, free folding) is identical to the preferred
// budget's. A smaller grant therefore shrinks only the read cache; it never
// changes which transactions the collection accepts. The minimum is always
// granted, even past the share: that excess is recorded as a page-cache
// grant past the share, never an open failure. Everything above the minimum stays
// within the share.
//
// Grants are fixed for the collection's lifetime: a collection opened while
// the share is full gets its minimum even though earlier collections keep
// their full budget. Open caches are not shrunk to rebalance.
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
	if err != nil || !sameTransactionGeometry(shrunk, normalized) {
		share.Release(grant)
		if err == nil {
			err = errors.New("vibedb: shrunk resident budget changed the collection's transaction geometry")
		}
		return normalizedFileStoreOptions{}, nil, 0, err
	}
	return shrunk, share, grant, nil
}

// residentCacheMinimum is the smallest resident budget, in whole pages, whose
// normalized transaction geometry equals preferred's, found by bisection
// between the exact dirty-transaction residency and the preferred budget.
// Larger budgets only add read-cache frames, so the predicate is monotone.
// It runs once per collection open.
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
		return err == nil && sameTransactionGeometry(candidate, preferred) &&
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
