package storeio

import (
	"bytes"
	"errors"
	"fmt"
)

// ColumnarPrimaryGraphStreamBuilder stages an ordered sequence of pre-encoded
// "VCSB" columnar primary leaves into a PrimaryGraphBuildSink (used by online
// compaction) without decoding or re-encoding column vectors.
type ColumnarPrimaryGraphStreamBuilder struct {
	sink              PrimaryGraphBuildSink
	catalog           *PrimaryGraphCatalogFolder
	tabletID          uint32
	localID           uint32
	leaves            []primaryBuiltLeaf
	routerLeaves      []SegmentedTabletRouterLeaf
	fenceArena        []byte
	keyArena          []byte
	priorTabletMax    [CommonPrimaryLeafMaxKeyBytes]byte
	priorTabletMaxLen int
	lastKey           [CommonPrimaryLeafMaxKeyBytes]byte
	lastKeyLen        int
	rows              uint64
	finished          bool
}

// NewColumnarPrimaryGraphStreamBuilder creates a streaming primary-graph builder
// for "VCSB" columnar leaves writing into sink.
func NewColumnarPrimaryGraphStreamBuilder(sink PrimaryGraphBuildSink) (*ColumnarPrimaryGraphStreamBuilder, error) {
	catalog, err := NewPrimaryGraphCatalogFolder(sink)
	if err != nil {
		return nil, err
	}
	return &ColumnarPrimaryGraphStreamBuilder{
		sink:         sink,
		catalog:      catalog,
		leaves:       make([]primaryBuiltLeaf, 0, min(64, TabletLocalIdentityLocalCount)),
		routerLeaves: make([]SegmentedTabletRouterLeaf, 0, min(64, TabletLocalIdentityLocalCount)),
		fenceArena:   make([]byte, 0, 4096),
		keyArena:     make([]byte, 0, 4096),
	}, nil
}

// StageRawLeaf copies a validated "VCSB" primary leaf page into the target
// build sink, re-stamping its LogicalID and Generation and resealing CRC32C.
// Leaves must be staged in strictly ascending primary-key order with rows > 0.
func (b *ColumnarPrimaryGraphStreamBuilder) StageRawLeaf(
	srcPage []byte,
	firstKey, lastKey []byte,
	rows uint64,
) error {
	if b == nil || b.finished || rows == 0 ||
		len(firstKey) == 0 || len(lastKey) == 0 ||
		len(firstKey) > CommonPrimaryLeafMaxKeyBytes ||
		len(lastKey) > CommonPrimaryLeafMaxKeyBytes ||
		bytes.Compare(firstKey, lastKey) > 0 {
		return fmt.Errorf("%w: columnar stream leaf bounds", ErrInvalidWrite)
	}
	if b.rows > 0 && bytes.Compare(b.lastKey[:b.lastKeyLen], firstKey) >= 0 {
		return fmt.Errorf("%w: columnar stream leaf order", ErrInvalidWrite)
	}
	if PrimaryLeafClass(srcPage) != CommonPrimaryLeafColumnar {
		return fmt.Errorf("%w: non-columnar leaf in columnar stream", ErrInvalidWrite)
	}
	header, _, err := OpenPage(srcPage)
	if err != nil {
		return err
	}
	if header.Kind != PagePrimaryLeaf || int(header.PageSize) != len(srcPage) {
		return fmt.Errorf("%w: columnar stream page header", ErrInvalidWrite)
	}
	var nextFence []byte
	if len(b.leaves) > 0 {
		if int(b.localID) >= TabletLocalIdentityLocalCount {
			if err := b.flushTablet(); err != nil {
				return err
			}
		} else {
			var fenceScratch [CommonPrimaryLeafMaxKeyBytes]byte
			var fenceErr error
			nextFence, fenceErr = ShortestPrimaryFence(
				fenceScratch[:len(firstKey)], b.lastKey[:b.lastKeyLen], firstKey,
			)
			if fenceErr != nil {
				return fenceErr
			}
			b.routerLeaves = append(b.routerLeaves, SegmentedTabletRouterLeaf{
				LocalID: uint16(b.localID),
				Fence:   nextFence,
			})
			_, pageCount, planErr := PlanSegmentedTabletRouterAnchors(b.routerLeaves)
			b.routerLeaves = b.routerLeaves[:len(b.routerLeaves)-1]
			if errors.Is(planErr, ErrSegmentedTabletRouterNoSpace) ||
				(planErr == nil && (pageCount == 0 || pageCount > SegmentedTabletRouterMaxPages)) {
				if err := b.flushTablet(); err != nil {
					return err
				}
				nextFence = nil
			} else if planErr != nil {
				return planErr
			}
		}
	}
	bucketU, ok := MakeTabletLocalIdentityBucket(b.tabletID, b.localID)
	if !ok {
		return fmt.Errorf("%w: columnar stream bucket", ErrInvalidWrite)
	}
	bucket := BucketID(bucketU)
	logicalID, ok := CommonPrimaryLeafLogicalID(bucket)
	if !ok {
		return fmt.Errorf("%w: columnar stream logical id", ErrInvalidWrite)
	}
	txPage, err := b.sink.AllocatePage(PagePrimaryLeaf, uint32(len(srcPage)), logicalID)
	if err != nil {
		return err
	}
	if err := RestampColumnarPrimaryLeafPage(txPage.Bytes(), srcPage, b.sink.BuildGeneration(), bucket); err != nil {
		return err
	}
	if err := txPage.Stage(); err != nil {
		return err
	}
	var copiedFence []byte
	if len(nextFence) > 0 {
		start := len(b.fenceArena)
		b.fenceArena = append(b.fenceArena, nextFence...)
		copiedFence = b.fenceArena[start:len(b.fenceArena):len(b.fenceArena)]
	}
	firstCopy := b.copyKey(firstKey)
	lastCopy := b.copyKey(lastKey)
	b.leaves = append(b.leaves, primaryBuiltLeaf{
		firstKey: firstCopy,
		lastKey:  lastCopy,
		ref:      txPage.Ref(),
	})
	b.routerLeaves = append(b.routerLeaves, SegmentedTabletRouterLeaf{
		LocalID: uint16(b.localID),
		Fence:   copiedFence,
	})
	b.lastKeyLen = copy(b.lastKey[:], lastKey)
	b.rows += rows
	b.localID++
	if int(b.localID) == TabletLocalIdentityLocalCount {
		if err := b.flushTablet(); err != nil {
			return err
		}
	}
	return nil
}

func (b *ColumnarPrimaryGraphStreamBuilder) copyKey(key []byte) []byte {
	start := len(b.keyArena)
	b.keyArena = append(b.keyArena, key...)
	return b.keyArena[start:len(b.keyArena):len(b.keyArena)]
}

func (b *ColumnarPrimaryGraphStreamBuilder) flushTablet() error {
	if len(b.leaves) == 0 {
		return nil
	}
	child, err := stagePrimaryTabletWindow(
		b.sink, b.tabletID, b.leaves,
		b.priorTabletMax[:b.priorTabletMaxLen],
	)
	if err != nil {
		return err
	}
	if err := b.catalog.AddTablet(child); err != nil {
		return err
	}
	last := b.leaves[len(b.leaves)-1].lastKey
	b.priorTabletMaxLen = copy(b.priorTabletMax[:], last)
	b.tabletID++
	b.localID = 0
	b.leaves = b.leaves[:0]
	b.routerLeaves = b.routerLeaves[:0]
	b.fenceArena = b.fenceArena[:0]
	b.keyArena = b.keyArena[:0]
	return nil
}

// Finish flushes the final tablet and returns the new PrimaryRoot (either a
// direct PagePrimaryLeaf for a single-leaf store or a GlobalTabletCatalog root).
func (b *ColumnarPrimaryGraphStreamBuilder) Finish() (PageRef, error) {
	if b == nil || b.finished || b.rows == 0 {
		return PageRef{}, ErrBatchState
	}
	b.finished = true
	if b.tabletID == 0 && len(b.leaves) == 1 &&
		b.leaves[0].ref.Length <= DirectPrimaryLeafMaxBytes {
		return b.leaves[0].ref, nil
	}
	if err := b.flushTablet(); err != nil {
		return PageRef{}, err
	}
	return b.catalog.Finish()
}
