package durable

import (
	"fmt"

	"github.com/thesyncim/vibedb/internal/storeio"
)

// RawStreamFrameKind identifies the zero-transcode raw leaf layout yielded by
// VisitRawColumnStreams.
type RawStreamFrameKind uint8

const (
	// RawFrameSingle carries a single-shape, overflow-free, non-union leaf
	// suitable for colwire.AppendPassthroughBatch.
	RawFrameSingle RawStreamFrameKind = iota
	// RawFrameMasked carries a single-shape, overflow-free union leaf suitable
	// for colwire.AppendMaskedPassthroughBatch.
	RawFrameMasked
	// RawFrameMultiShape carries a multi-shape, overflow-free leaf suitable for
	// colwire.AppendMultiShapePassthroughBatch.
	RawFrameMultiShape
)

// RawStreamFrame borrows validated compact column streams directly from a
// pinned primary .vjc leaf page. Slices remain valid only during the visit
// callback.
type RawStreamFrame struct {
	Kind     RawStreamFrameKind
	Rows     int
	Skip     int    // leading rows excluded on a clipped lower-boundary leaf
	Take     int    // rows to emit from [Skip, Skip+Take), or KeepRows when KeepMask != nil
	KeepRows int    // popcount of KeepMask when non-nil
	KeepMask []byte // optional LSB-first row mask over [0, Rows)
	Streams  []storeio.RawColumnStream
	Masked   []storeio.RawMaskedColumnStream
	Multi    storeio.RawMultiShapeBatch
}

// RawStreamResult summarizes a VisitRawColumnStreams walk. Handled is false
// when the table has pending overlay writes or any leaf cannot take the raw
// zero-transcode passthrough lane (e.g. overflow values, container paths, or
// unsupported stream encodings).
type RawStreamResult struct {
	Rows    int
	Leaves  int
	Handled bool
}

// RawStreamScratch holds reusable cursor, snapshot, and extraction workspace so
// repeated VisitRawColumnStreams calls perform zero heap allocations warm.
type RawStreamScratch struct {
	snap        Snapshot
	cursor      storeio.PrimaryGraphCursor
	raw         storeio.RawStreamWorkspace
	union       storeio.UnionRawStreamWorkspace
	lateMat     storeio.LateMatScratch
	keepMaskBuf [32]byte
	keepMask    []byte
	lower       []byte
}

// Close releases any retained snapshot binding held by scratch.
func (s *RawStreamScratch) Close() error {
	if s == nil {
		return nil
	}
	s.cursor.Close()
	s.cursor = storeio.PrimaryGraphCursor{}
	return s.snap.Close()
}

// VisitRawColumnStreams walks clean, overlay-free primary .vjc leaves of t in
// key order directly through PageCache and yields validated raw compact column
// streams ready for colwire CWPT framing without unpacking rows or formatting
// strings. Returns Handled=false cleanly without materializing when t has
// pending overlay writes, overflow values, or unsupported leaves so callers can
// fall back seamlessly to VisitColumnBlocks.
func (t *Table) VisitRawColumnStreams(
	f *ProjectionFilter,
	lower, upper []byte,
	lowerExclusive bool,
	skip *DataSkippingFilter,
	scratch *RawStreamScratch,
	visit func(frame RawStreamFrame) error,
) (RawStreamResult, error) {
	if t == nil {
		return RawStreamResult{}, ErrClosed
	}
	if f == nil || f.inner == nil {
		return RawStreamResult{}, fmt.Errorf("vibedb: invalid primary projection filter")
	}
	if t.isColumnar() {
		return RawStreamResult{Handled: false}, nil
	}
	if t.primaryUnifiedOverlay.hasPending() {
		return RawStreamResult{Handled: false}, nil
	}
	if err := t.SnapshotInto(&scratch.snap); err != nil {
		return RawStreamResult{}, err
	}
	defer scratch.snap.Close()
	return scratch.snap.VisitRawColumnStreams(f, lower, upper, lowerExclusive, skip, scratch, visit)
}

// VisitRawColumnStreams walks the snapshot's primary .vjc leaves in key order
// directly through PageCache and yields zero-copy raw compact column streams
// ready for colwire CWPT framing. Returns Handled=false cleanly if any leaf
// cannot take the zero-transcode lane.
func (s *Snapshot) VisitRawColumnStreams(
	f *ProjectionFilter,
	lower, upper []byte,
	lowerExclusive bool,
	skip *DataSkippingFilter,
	scratch *RawStreamScratch,
	visit func(frame RawStreamFrame) error,
) (RawStreamResult, error) {
	return s.VisitRawColumnStreamsFiltered(f, lower, upper, lowerExclusive, nil, skip, scratch, visit)
}

// VisitRawColumnStreamsFiltered walks the snapshot's primary .vjc leaves in key
// order directly through PageCache. When leafQuery is non-nil, each leaf is
// filtered in compressed space via ExecuteLateMat (zero projection decode);
// leaves with zero matches are skipped completely, all-match leaves emit
// unmasked frames, and partial-match leaves emit a row-masked RawStreamFrame.
// Returns Handled=false cleanly if any leaf cannot take the zero-transcode lane.
func (s *Snapshot) VisitRawColumnStreamsFiltered(
	f *ProjectionFilter,
	lower, upper []byte,
	lowerExclusive bool,
	leafQuery *storeio.LeafQuery,
	skip *DataSkippingFilter,
	scratch *RawStreamScratch,
	visit func(frame RawStreamFrame) error,
) (RawStreamResult, error) {
	if s == nil || s.collection == nil || s.state == nil {
		return RawStreamResult{}, ErrClosed
	}
	if s.live != nil {
		return RawStreamResult{}, nil
	}
	if f == nil || f.inner == nil {
		return RawStreamResult{}, fmt.Errorf("vibedb: invalid primary projection filter")
	}
	if s.collection.isColumnar() {
		return RawStreamResult{Handled: false}, nil
	}
	if lowerExclusive && len(lower) != 0 {
		scratch.lower = append(append(scratch.lower[:0], lower...), 0)
		lower = scratch.lower
	}
	if len(lower) != 0 && len(upper) != 0 && string(lower) >= string(upper) {
		return RawStreamResult{Handled: true}, nil
	}
	root := &s.state.root
	leafBounds := storeio.CommonPrimaryLeafBounds{
		FileEnd:           s.state.fileEnd,
		NextLogicalID:     root.NextLogicalID,
		AllocationQuantum: root.PageSize,
	}
	cursor := &scratch.cursor
	if err := storeio.InitPrimaryGraphCursor(
		cursor, s.collection.cache, root.PrimaryRoot, s.catalogBounds(), leafBounds, lower, upper,
	); err != nil {
		return RawStreamResult{}, err
	}
	defer func() {
		cursor.Close()
		*cursor = storeio.PrimaryGraphCursor{}
	}()
	var skipper storeio.LeafSkipper
	if skip != nil && skip.count != 0 {
		skipper = (*leafSkipper)(skip)
	}
	var res RawStreamResult
	for {
		_, leaf, ok := cursor.CurrentUnifiedLeaf()
		if !ok {
			res.Handled = true
			return res, nil
		}
		start, end, rok := cursor.CurrentUnifiedLeafRange()
		if !rok {
			res.Handled = false
			return res, nil
		}
		if start == end {
			if len(upper) != 0 && end < leaf.Len() {
				res.Handled = true
				return res, nil
			}
			if err := cursor.NextLeaf(); err != nil {
				return res, err
			}
			continue
		}
		isLast := len(upper) != 0 && end < leaf.Len()
		if skipper != nil {
			skipped, err := skipper.SkipLeaf(&leaf, end-start)
			if err != nil {
				return res, err
			}
			if skipped {
				if isLast {
					res.Handled = true
					return res, nil
				}
				if err := cursor.NextLeaf(); err != nil {
					return res, err
				}
				continue
			}
		}
		var keepMask []byte
		var keepCount int
		if leafQuery != nil {
			leafLen := leaf.Len()
			maskBytes := (leafLen + 7) / 8
			if maskBytes <= len(scratch.keepMaskBuf) {
				keepMask = scratch.keepMaskBuf[:maskBytes]
			} else {
				if cap(scratch.keepMask) < maskBytes {
					scratch.keepMask = make([]byte, maskBytes)
				}
				keepMask = scratch.keepMask[:maskBytes]
			}
			clear(keepMask)
			_, supported, lerr := leaf.ExecuteLateMat(leafQuery, &scratch.lateMat, func(row int, _ [][]byte, _ uint64) error {
				if row >= start && row < end {
					keepMask[row>>3] |= 1 << uint(row&7)
					keepCount++
				}
				return nil
			})
			if lerr != nil {
				return res, lerr
			}
			if !supported {
				res.Handled = false
				return res, nil
			}
			if keepCount == 0 {
				if isLast {
					res.Handled = true
					return res, nil
				}
				if err := cursor.NextLeaf(); err != nil {
					return res, err
				}
				continue
			}
		}
		var frame RawStreamFrame
		var extracted bool
		if rows, streams, ok := scratch.raw.ExtractRawColumnStreams(&leaf, f.inner); ok {
			frame = RawStreamFrame{Kind: RawFrameSingle, Rows: rows, Skip: start, Take: end - start, Streams: streams}
			extracted = true
		} else if rows, masked, ok := scratch.union.ExtractRawUnionStreams(&leaf, f.inner); ok {
			frame = RawStreamFrame{Kind: RawFrameMasked, Rows: rows, Skip: start, Take: end - start, Masked: masked}
			extracted = true
		} else if multi, ok := scratch.union.ExtractRawMultiShapeStreams(&leaf, f.inner); ok {
			frame = RawStreamFrame{Kind: RawFrameMultiShape, Rows: multi.Rows, Skip: start, Take: end - start, Multi: multi}
			extracted = true
		}
		if !extracted {
			res.Handled = false
			return res, nil
		}
		if leafQuery != nil && keepCount < end-start {
			frame.Skip = 0
			frame.Take = keepCount
			frame.KeepRows = keepCount
			frame.KeepMask = keepMask
		}
		if err := visit(frame); err != nil {
			return res, err
		}
		res.Leaves++
		res.Rows += frame.Take
		if isLast {
			res.Handled = true
			return res, nil
		}
		if err := cursor.NextLeaf(); err != nil {
			return res, err
		}
	}
}
