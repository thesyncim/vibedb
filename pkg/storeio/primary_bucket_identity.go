package storeio

import "github.com/thesyncim/vibecodec/primaryleaf"

const (
	TabletLocalIdentityTabletBits  = primaryleaf.TabletLocalIdentityTabletBits
	TabletLocalIdentityLocalBits   = primaryleaf.TabletLocalIdentityLocalBits
	TabletLocalIdentityLocalCount  = primaryleaf.TabletLocalIdentityLocalCount
	TabletLocalIdentityTabletCount = primaryleaf.TabletLocalIdentityTabletCount
	TabletLocalIdentityBucketCount = primaryleaf.TabletLocalIdentityBucketCount

	// PrimaryBucketIDLimit is the first value outside the durable 30-bit
	// primary-leaf identity namespace. The upper bits identify a tablet and
	// the lower bits identify a stable leaf inside that tablet.
	PrimaryBucketIDLimit = primaryleaf.PrimaryBucketIDLimit

	// The hybrid primary owns one collision-free logical-ID namespace. Fixed
	// identities make a BucketID, TabletID, anchor coordinate, or catalog node
	// independently reconstructible without storing another uint64 in every
	// routing row. Dynamically allocated overflow, index, free, and catalog
	// pages start only after the complete fixed namespace.
	PrimaryLeafLogicalIDBase  = primaryleaf.PrimaryLeafLogicalIDBase
	PrimaryLeafLogicalIDLimit = primaryleaf.PrimaryLeafLogicalIDLimit

	PrimaryAnchorLogicalIDBase  = primaryleaf.PrimaryAnchorLogicalIDBase
	PrimaryAnchorLogicalIDLimit = primaryleaf.PrimaryAnchorLogicalIDLimit

	PrimaryTabletRootLogicalIDBase  = primaryleaf.PrimaryTabletRootLogicalIDBase
	PrimaryTabletRootLogicalIDLimit = primaryleaf.PrimaryTabletRootLogicalIDLimit

	PrimaryLocatorLogicalIDBase  = primaryleaf.PrimaryLocatorLogicalIDBase
	PrimaryLocatorLogicalIDLimit = primaryleaf.PrimaryLocatorLogicalIDLimit

	PrimaryCatalogLeafLogicalIDBase  = primaryleaf.PrimaryCatalogLeafLogicalIDBase
	PrimaryCatalogLeafLogicalIDLimit = primaryleaf.PrimaryCatalogLeafLogicalIDLimit

	PrimaryCatalogBranchLogicalIDBase  = primaryleaf.PrimaryCatalogBranchLogicalIDBase
	PrimaryCatalogBranchLogicalIDLimit = primaryleaf.PrimaryCatalogBranchLogicalIDLimit

	PrimaryCatalogRootLogicalID = primaryleaf.PrimaryCatalogRootLogicalID

	PrimaryTabletRouteLogicalIDBase  = primaryleaf.PrimaryTabletRouteLogicalIDBase
	PrimaryTabletRouteLogicalIDLimit = primaryleaf.PrimaryTabletRouteLogicalIDLimit

	PrimaryFirstDynamicLogicalID = primaryleaf.PrimaryFirstDynamicLogicalID
)

// BucketID is the stable 30-bit identity carried by secondary posting tiles.
// It is logical: copy-on-write may move the leaf without changing this value.
type BucketID = primaryleaf.BucketID

// BucketZone is the compact leaf summary carried by a primary router handle.
// Its interpretation belongs to the ordered-leaf layer.
type BucketZone = primaryleaf.BucketZone

// MakeTabletLocalIdentityBucket combines an 18-bit tablet and 12-bit local
// identity. The largest valid pair produces the largest 30-bit BucketID.
func MakeTabletLocalIdentityBucket(
	tabletID uint32, localID uint32,
) (uint32, bool) {
	return primaryleaf.MakeTabletLocalIdentityBucket(tabletID, localID)
}

func SplitTabletLocalIdentityBucket(
	bucketID uint32,
) (tabletID uint32, localID uint16, ok bool) {
	return primaryleaf.SplitTabletLocalIdentityBucket(bucketID)
}
