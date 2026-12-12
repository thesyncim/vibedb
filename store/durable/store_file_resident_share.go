package durable

import (
	"errors"
	"math"
	"sync"

	"github.com/thesyncim/vibedb/internal/nodemem"
)

const residentBudgetGrowQuantum = int64(256 << 10)

type residentHolder struct {
	floor        int64
	initialGrant int64
	overhead     int64
}

var (
	residentHoldersMu sync.Mutex
	residentHolders   = make(map[*nodemem.Share]map[*Collection]*residentHolder)
)

// residentGrantFloor returns the minimum page-cache share grant c must retain
// so its dirty-transaction residency (and any fixed primary overlay arena)
// stays accounted for on share even after clean read pages are evicted.
func (c *Collection) residentGrantFloor() int64 {
	if c == nil {
		return 0
	}
	var floor int64
	if c.options.primaryUnifiedOverlayBuckets == 0 {
		floor = max(int64(c.options.maxTransactionBytes), int64(c.options.MaxPageSize))
	} else {
		minOverlayDirty := int64(c.options.PageSize) + int64(c.options.primaryUnifiedOverlayParentBytes)
		cacheMin := max(int64(c.options.singleDocumentTransactionBytes), int64(c.options.MaxPageSize), minOverlayDirty)
		floor = int64(c.options.primaryUnifiedOverlayBytes) + cacheMin
	}
	if pageSize := int64(c.options.PageSize); pageSize > 0 {
		if rem := floor % pageSize; rem != 0 {
			floor += pageSize - rem
		}
	}
	return max(floor, 0)
}

func (c *Collection) currentResidentGrant() int64 {
	if c == nil {
		return 0
	}
	residentHoldersMu.Lock()
	grant := c.residentGrant
	residentHoldersMu.Unlock()
	return grant
}

// registerResidentHolder tracks c under its page-cache share and binds the
// share's clean-page reclaimer so memory-watermark trips and tight peer opens
// can reclaim clean resident RSS and release excess page-cache share grants
// across all open collections.
func (c *Collection) registerResidentHolder() {
	if c == nil || c.residentShare == nil {
		return
	}
	share := c.residentShare
	floor := min(c.residentGrantFloor(), c.residentGrant)
	var cacheCap int64
	if c.cache != nil {
		cacheCap = c.cache.ActiveBudgetBytes()
	}
	overhead := max(c.residentGrant-int64(c.options.primaryUnifiedOverlayBytes)-cacheCap, 0)
	residentHoldersMu.Lock()
	set := residentHolders[share]
	if set == nil {
		set = make(map[*Collection]*residentHolder)
		residentHolders[share] = set
		share.SetReclaimer(func(target int64) int64 {
			return ReclaimCleanPageCaches(share, target)
		})
	}
	set[c] = &residentHolder{
		floor:        floor,
		initialGrant: c.residentGrant,
		overhead:     overhead,
	}
	residentHoldersMu.Unlock()
	if c.cache != nil {
		c.cache.SetActiveBudgetGrower(func(minBytes, maxBytes int64, force bool) int64 {
			return c.growResidentBudget(share, minBytes, maxBytes, force)
		})
	}
}

// growResidentBudget re-acquires page-cache share quota before c.cache grows
// active reservations past a ceiling lowered by ReclaimCleanPageCaches. Non-
// forced calls (read misses) only grow when share has headroom within its
// limit; forced calls (dirty transactions whose active frames exceed a shrunk
// floor) charge via ReserveAtLeast so valid transactions are never refused and
// share accounting remains exact.
func (c *Collection) growResidentBudget(
	share *nodemem.Share, minBytes, maxBytes int64, force bool,
) int64 {
	if c == nil || share == nil || c.cache == nil || minBytes <= 0 {
		return 0
	}
	pageSize := int64(max(c.options.PageSize, 1))
	if rem := minBytes % pageSize; rem != 0 {
		minBytes += pageSize - rem
	}
	overlayBytes := int64(c.options.primaryUnifiedOverlayBytes)
	residentHoldersMu.Lock()
	defer residentHoldersMu.Unlock()
	holder, ok := residentHolders[share][c]
	if !ok || c.residentShare != share {
		return 0
	}
	maxGrow := holder.initialGrant - c.residentGrant
	if maxBytes > 0 && maxBytes < maxGrow {
		maxGrow = maxBytes
	}
	maxGrow -= maxGrow % pageSize
	if maxGrow < minBytes {
		return 0
	}
	var got int64
	if force {
		reserved, err := share.ReserveAtLeast(minBytes, minBytes)
		if err != nil || reserved <= 0 {
			return 0
		}
		got = reserved
	} else {
		rem := share.Limit() - share.Used()
		if rem < minBytes {
			return 0
		}
		want := min(maxGrow, min(rem, max(minBytes, residentBudgetGrowQuantum)))
		want -= want % pageSize
		if want < minBytes {
			want = minBytes
		}
		if share.TryReserve(want) {
			got = want
		} else if share.Limit()-share.Used() >= minBytes && share.TryReserve(minBytes) {
			got = minBytes
		} else {
			return 0
		}
	}
	targetCacheBudget := c.residentGrant + got - overlayBytes - holder.overhead
	actualCacheBudget, active := c.cache.GrowActiveBudget(targetCacheBudget)
	if !active {
		share.Release(got)
		return 0
	}
	actualGrant := min(overlayBytes+holder.overhead+actualCacheBudget, c.residentGrant+got)
	if actualGrant <= c.residentGrant {
		share.Release(got)
		return 0
	}
	delta := actualGrant - c.residentGrant
	if excess := got - delta; excess > 0 {
		share.Release(excess)
	}
	c.residentGrant = actualGrant
	return delta
}

// ReclaimCleanPageCaches evicts clean, unpinned pages from open collections
// registered on share until targetBytes have been released back to the OS,
// releasing each collection's evicted clean-page capacity from c.residentGrant
// and share.Used() down to its minimum residency floor so subsequent opens and
// share reservations observe the reclaimed quota.
func ReclaimCleanPageCaches(share *nodemem.Share, targetBytes int64) int64 {
	if share == nil || targetBytes <= 0 {
		return 0
	}
	type reclaimPeer struct {
		c        *Collection
		headroom int64
	}
	residentHoldersMu.Lock()
	set := residentHolders[share]
	if len(set) == 0 {
		residentHoldersMu.Unlock()
		return 0
	}
	withHeadroom := make([]reclaimPeer, 0, len(set))
	atFloor := make([]reclaimPeer, 0)
	for c, holder := range set {
		headroom := max(c.residentGrant-holder.floor, 0)
		peer := reclaimPeer{c: c, headroom: headroom}
		if headroom > 0 {
			withHeadroom = append(withHeadroom, peer)
		} else {
			atFloor = append(atFloor, peer)
		}
	}
	residentHoldersMu.Unlock()

	var totalEvicted, totalReleased int64
	// Pass 1: reclaim from collections with grant headroom above their minimum
	// floor first so share.Used() drops alongside OS RSS.
	for _, peer := range withHeadroom {
		if totalReleased >= targetBytes {
			break
		}
		if peer.c.cache == nil {
			continue
		}
		evicted := peer.c.cache.ReclaimClean(targetBytes - totalReleased)
		if evicted <= 0 {
			continue
		}
		totalEvicted += evicted
		overlayBytes := int64(peer.c.options.primaryUnifiedOverlayBytes)
		residentHoldersMu.Lock()
		if holder, ok := residentHolders[share][peer.c]; ok {
			floor := min(holder.floor, peer.c.residentGrant)
			if headroom := peer.c.residentGrant - floor; headroom > 0 {
				wantRelease := min(evicted, headroom)
				wantGrant := peer.c.residentGrant - wantRelease
				wantCacheBudget := max(wantGrant-overlayBytes-holder.overhead, 0)
				if actualCacheBudget, active := peer.c.cache.ShrinkActiveBudget(wantCacheBudget); active {
					actualGrant := min(max(overlayBytes+holder.overhead+actualCacheBudget, floor), peer.c.residentGrant)
					if release := peer.c.residentGrant - actualGrant; release > 0 {
						peer.c.residentGrant = actualGrant
						share.Release(release)
						totalReleased += release
					}
				}
			}
		}
		residentHoldersMu.Unlock()
	}

	// Pass 2: if the OS RSS reclaim target is still unmet, evict clean pages
	// from collections already at their minimum floor without shrinking their
	// grant below that floor.
	for _, peer := range atFloor {
		if totalEvicted >= targetBytes {
			break
		}
		if peer.c.cache == nil {
			continue
		}
		totalEvicted += peer.c.cache.ReclaimClean(targetBytes - totalEvicted)
	}
	return totalEvicted
}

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
	if remaining := share.Limit() - share.Used(); remaining < want {
		need := want - remaining
		if remaining < 0 && want > math.MaxInt64+remaining {
			need = math.MaxInt64
		}
		ReclaimCleanPageCaches(share, need)
	}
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

// releaseResidentShare returns the collection's remaining page-cache grant. It
// runs once, after the page cache has released its arena.
func (c *Collection) releaseResidentShare() {
	residentHoldersMu.Lock()
	share := c.residentShare
	grant := c.residentGrant
	if share != nil {
		if set := residentHolders[share]; set != nil {
			delete(set, c)
			if len(set) == 0 {
				delete(residentHolders, share)
			}
		}
		c.residentShare, c.residentGrant = nil, 0
	}
	residentHoldersMu.Unlock()
	if share != nil {
		share.Release(grant)
	}
}
