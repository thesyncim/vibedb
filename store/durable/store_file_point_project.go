package durable

import (
	"fmt"

	"github.com/thesyncim/vibedb/internal/storeio"
)

// PointFieldKind identifies a scalar value decoded directly from a compact
// primary leaf stream without rendering the document to JSON.
type PointFieldKind = storeio.CompactPointKind

const (
	PointFieldMissing = storeio.CompactPointMissing
	PointFieldNull    = storeio.CompactPointNull
	PointFieldBool    = storeio.CompactPointBool
	PointFieldInt64   = storeio.CompactPointInt64
	PointFieldString  = storeio.CompactPointString
	PointFieldRaw     = storeio.CompactPointRaw
)

// PointFieldValue holds one projected scalar value owned by PointFieldScratch.
type PointFieldValue = storeio.CompactPointValue

// PointFieldScratch caches template metadata and owns reusable decode storage
// across repeated ProjectPointFields calls.
type PointFieldScratch = storeio.CompactPointScratch

// ProjectPointFields looks up keyBytes and decodes ONLY whereKey and projKeys
// directly from the compact primary leaf's column streams without rendering
// untouched columns to JSON. Returns supported=false on any condition that
// requires the full AppendRaw path (dirty overlay, overflow, columnar leaf,
// multi-shape/union leaf, or router transition).
func (c *Table) ProjectPointFields(
	keyBytes []byte,
	whereKey string,
	projKeys []string,
	dst []PointFieldValue,
	sc *PointFieldScratch,
) (whereVal PointFieldValue, found, supported bool, err error) {
	if c == nil {
		return PointFieldValue{}, false, false, ErrClosed
	}
	if len(keyBytes) == 0 || len(keyBytes) > storeio.CommonPrimaryLeafMaxKeyBytes {
		return PointFieldValue{}, false, true, nil
	}
	var state *fileStoreState
	var generation uint64
	var exit func()
	if !c.packedLogicalCutEnabled() {
		s, epoch, ok := c.enterPhysicalReadEpoch()
		if !ok {
			return PointFieldValue{}, false, false, nil
		}
		state, generation, exit = s, s.root.Generation, epoch.Exit
	} else {
		v, epoch, ok := c.enterPackedReadEpoch()
		if !ok {
			return PointFieldValue{}, false, false, nil
		}
		state, generation, exit = v.state, v.generation, epoch.Exit
	}
	if state == nil || state.root.PrimaryRoot == (storeio.PageRef{}) {
		exit()
		return PointFieldValue{}, false, true, nil
	}
	router := c.primaryRouter.Load()
	if router == nil || router.Generation() != generation {
		exit()
		return PointFieldValue{}, false, false, nil
	}
	route, ok := router.Route(keyBytes)
	if !ok {
		exit()
		return PointFieldValue{}, false, false, fmt.Errorf(
			"%w: resident primary route",
			storeio.ErrSegmentedTabletRouterCorrupt,
		)
	}
	if router.Generation() != generation || route.Ref.Generation > generation {
		exit()
		return PointFieldValue{}, false, false, nil
	}
	if _, disposition, _ := c.overlayAt(state.root.Generation).lookup(
		route.Bucket, route.Hash, keyBytes, generation,
	); disposition == primaryUnifiedOverlayDeleted {
		exit()
		return PointFieldValue{}, false, true, nil
	} else if disposition == primaryUnifiedOverlayValue {
		exit()
		return PointFieldValue{}, false, false, nil
	}
	leafLease, err := router.AcquireLeaf(c.cache, route)
	if err != nil {
		exit()
		return PointFieldValue{}, false, false, nil
	}
	if storeio.PrimaryLeafClassPayload(leafLease.Payload()) == storeio.CommonPrimaryLeafColumnar {
		leafLease.Release()
		exit()
		return PointFieldValue{}, false, false, nil
	}
	stripe, ok := leafLease.CompactPrimaryStripe(state.root.StoreID, route.Bucket)
	if !ok {
		leafLease.Release()
		exit()
		return PointFieldValue{}, false, false, fmt.Errorf(
			"%w: compact primary leaf",
			storeio.ErrCommonPrimaryLeafCorrupt,
		)
	}
	rank, keyFound := stripe.FindKeyPointScratch(keyBytes, sc)
	if !keyFound {
		leafLease.Release()
		exit()
		return PointFieldValue{}, false, true, nil
	}
	if _, overflow := stripe.OverflowRef(rank); overflow {
		leafLease.Release()
		exit()
		return PointFieldValue{}, false, false, nil
	}
	whereVal, whereFound, projOK := stripe.ProjectPointFields(rank, whereKey, projKeys, dst, sc)
	leafLease.Release()
	exit()
	if !projOK {
		return PointFieldValue{}, false, false, nil
	}
	if !whereFound {
		return PointFieldValue{}, false, true, nil
	}
	return whereVal, true, true, nil
}
