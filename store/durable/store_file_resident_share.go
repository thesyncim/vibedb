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
		return &ledger.PageCache
	}
	return nil
}

// reserveResidentAndNormalize normalizes options with a resident budget
// granted from the node page-cache share. The preferred budget is the
// configured (or default) ResidentBytes. When the share cannot grant it, the
// collection gets the largest budget the share can grant down to the exact
// dirty-transaction minimum of its geometry (ResidentCapacityError.Required
// of the smallest budget), and is normalized again at that size: every
// derived geometry (overlay arena, dirty-bucket window) shrinks with it.
// Below the minimum the open fails with *nodemem.PageCacheShareError. It
// never exceeds the share.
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
	minimum := want
	probe := options
	probe.ResidentBytes = 1
	var capacity *ResidentCapacityError
	if _, probeErr := normalize(probe); errors.As(probeErr, &capacity) &&
		capacity.Required <= uint64(want) {
		minimum = int64(capacity.Required)
	}
	grant, err := share.ReserveUpTo(want, minimum)
	if err != nil {
		return normalizedFileStoreOptions{}, nil, 0, err
	}
	if grant == want {
		return normalized, share, grant, nil
	}
	options.ResidentBytes = grant
	normalized, err = normalize(options)
	if err != nil {
		share.Release(grant)
		return normalizedFileStoreOptions{}, nil, 0, err
	}
	return normalized, share, grant, nil
}

// releaseResidentShare returns the collection's page-cache grant. It runs
// once, after the page cache has released its arena.
func (c *Collection) releaseResidentShare() {
	if c.residentShare != nil {
		c.residentShare.Release(c.residentGrant)
		c.residentShare, c.residentGrant = nil, 0
	}
}
