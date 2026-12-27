package gateway

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"slices"

	"github.com/thesyncim/vibedb/internal/colwire"
	"github.com/thesyncim/vibedb/internal/exchange"
)

// VZT1PushdownOpts supplies optional pushdown bitmasks embedded into a VZT1 frame.
type VZT1PushdownOpts struct {
	SelMask     []byte
	Bloom       []byte
	BloomK      uint8
	BloomBlocks uint16
	BWV1        []byte
	Final       bool
}

// EncodePartialAggVZT1Into encodes this Stage-1 aggregator's flat pointer-free
// SoA state directly into a CRC32C-protected VZT1 frame without materializing
// colwire.Rows or query.Cell values (0 B/op, 0 allocs/op warm, 0 unsafe).
//
// Returns (batch, false, nil) when the table contains composite/non-int64 keys,
// big.Int overflow accumulators, or general cell extrema so callers can fall
// back seamlessly to EncodePartialAggBlock (XCB2/CSB2).
func (t *PartialAggTable) EncodePartialAggVZT1Into(
	dst []byte,
	producer uint16,
	opts *VZT1PushdownOpts,
) (exchange.Batch, bool, error) {
	if t.isPartial {
		return exchange.Batch{}, false, fmt.Errorf("%w: EncodePartialAggVZT1Into called on combiner", ErrMergeAggregate)
	}
	nKeys := len(t.spec.GroupKeyCols)
	if t.hasBig || t.hasCell || (nKeys > 0 && !t.singleKey) {
		return exchange.Batch{}, false, nil
	}
	nGroups := t.numGroups
	if nGroups == 0 {
		return exchange.Batch{Producer: producer, Final: true}, true, nil
	}
	if uint64(nGroups) > math.MaxUint32 {
		return exchange.Batch{}, false, ErrVZT1Overflow
	}
	nAgg := len(t.spec.Aggs)
	width := t.partialWidth
	nullBytes := (nGroups + 7) >> 3
	colDataBytes := nGroups * 8

	// Compute worst-case staging buffer size (contiguous packed data + optional null masks).
	needStage := width * (colDataBytes + nullBytes)
	t.vzt1Buf = slices.Grow(t.vzt1Buf[:0], needStage)[:needStage]
	t.vzt1Cols = slices.Grow(t.vzt1Cols[:0], width)[:width]
	stagePos := 0
	allocData := func() []byte {
		s := t.vzt1Buf[stagePos : stagePos+colDataBytes]
		stagePos += colDataBytes
		return s
	}
	allocNull := func() []byte {
		s := t.vzt1Buf[stagePos : stagePos+nullBytes]
		clear(s)
		stagePos += nullBytes
		return s
	}

	colIdx := 0
	if nKeys == 1 {
		raw := allocData()
		var keyMask []byte
		hasNull := false
		for g := range nGroups {
			if t.keyNull[g] != 0 {
				if !hasNull {
					keyMask = allocNull()
					hasNull = true
				}
				keyMask[g>>3] |= 1 << uint(g&7)
				binary.LittleEndian.PutUint64(raw[g*8:], 0)
			} else {
				binary.LittleEndian.PutUint64(raw[g*8:], uint64(t.keyI64[g]))
			}
		}
		var cf uint8
		if hasNull {
			cf = VZT1ColFlagHasNullMask
		}
		t.vzt1Cols[colIdx] = VZT1ColumnInput{
			Encoding: VZT1EncRawI64,
			Flags:    cf,
			NullMask: keyMask,
			Data:     raw,
		}
		colIdx++
	}

	for a := range nAgg {
		spec := t.spec.Aggs[a]
		switch spec.Op {
		case PartialAggCount:
			raw := allocData()
			for g := range nGroups {
				idx := g*nAgg + a
				binary.LittleEndian.PutUint64(raw[g*8:], uint64(t.aggInt[idx]))
			}
			t.vzt1Cols[colIdx] = VZT1ColumnInput{
				Encoding: VZT1EncRawI64,
				Data:     raw,
			}
			colIdx++

		case PartialAggSum, PartialAggMin, PartialAggMax:
			useFloat := spec.Float8
			if !useFloat {
				for g := range nGroups {
					if t.aggFlags[g*nAgg+a]&aggFlagFloat != 0 {
						useFloat = true
						break
					}
				}
			}
			raw := allocData()
			var nullMask []byte
			hasNull := false
			enc := VZT1EncRawI64
			if useFloat {
				enc = VZT1EncRawF64
			}
			for g := range nGroups {
				idx := g*nAgg + a
				fl := t.aggFlags[idx]
				if fl&aggFlagHasValue == 0 {
					if !hasNull {
						nullMask = allocNull()
						hasNull = true
					}
					nullMask[g>>3] |= 1 << uint(g&7)
					binary.LittleEndian.PutUint64(raw[g*8:], 0)
					continue
				}
				if useFloat {
					var fv float64
					if fl&aggFlagFloat != 0 {
						fv = t.aggF64[idx]
					} else {
						fv = float64(t.aggInt[idx])
					}
					binary.LittleEndian.PutUint64(raw[g*8:], math.Float64bits(fv))
				} else {
					binary.LittleEndian.PutUint64(raw[g*8:], uint64(t.aggInt[idx]))
				}
			}
			var cf uint8
			if hasNull {
				cf = VZT1ColFlagHasNullMask
			}
			t.vzt1Cols[colIdx] = VZT1ColumnInput{
				Encoding: enc,
				Flags:    cf,
				NullMask: nullMask,
				Data:     raw,
			}
			colIdx++

		case PartialAggAvg:
			useFloat := spec.Float8
			if !useFloat {
				for g := range nGroups {
					if t.aggFlags[g*nAgg+a]&aggFlagFloat != 0 {
						useFloat = true
						break
					}
				}
			}
			sumRaw := allocData()
			cntRaw := allocData()
			var sumNull []byte
			hasSumNull := false
			sumEnc := VZT1EncRawI64
			if useFloat {
				sumEnc = VZT1EncRawF64
			}
			for g := range nGroups {
				idx := g*nAgg + a
				cnt := t.aggCnt[idx]
				fl := t.aggFlags[idx]
				binary.LittleEndian.PutUint64(cntRaw[g*8:], uint64(cnt))
				if fl&aggFlagHasValue == 0 {
					if !hasSumNull {
						sumNull = allocNull()
						hasSumNull = true
					}
					sumNull[g>>3] |= 1 << uint(g&7)
					binary.LittleEndian.PutUint64(sumRaw[g*8:], 0)
					continue
				}
				if useFloat {
					var fv float64
					if fl&aggFlagFloat != 0 {
						fv = t.aggF64[idx]
					} else {
						fv = float64(t.aggInt[idx])
					}
					binary.LittleEndian.PutUint64(sumRaw[g*8:], math.Float64bits(fv))
				} else {
					binary.LittleEndian.PutUint64(sumRaw[g*8:], uint64(t.aggInt[idx]))
				}
			}
			var cf uint8
			if hasSumNull {
				cf = VZT1ColFlagHasNullMask
			}
			t.vzt1Cols[colIdx] = VZT1ColumnInput{
				Encoding: sumEnc,
				Flags:    cf,
				NullMask: sumNull,
				Data:     sumRaw,
			}
			t.vzt1Cols[colIdx+1] = VZT1ColumnInput{
				Encoding: VZT1EncRawI64,
				Data:     cntRaw,
			}
			colIdx += 2
		}
	}

	vspec := VZT1ChunkSpec{
		Cols:     t.vzt1Cols[:colIdx],
		RowCount: uint32(nGroups),
		ChunkSeq: 0,
		Flags:    VZT1FlagFinalChunk,
	}
	if opts != nil {
		vspec.SelMask = opts.SelMask
		vspec.Bloom = opts.Bloom
		vspec.BloomK = opts.BloomK
		vspec.BloomBlocks = opts.BloomBlocks
		vspec.BWV1 = opts.BWV1
		if opts.Final {
			vspec.Flags = VZT1FlagFinalChunk
		}
	}

	t.vzt1Writer.Reset()
	out, err := t.vzt1Writer.WriteChunkInto(dst[:0], &vspec)
	if err != nil {
		return exchange.Batch{}, false, err
	}
	_, _, kept, _ := t.vzt1Writer.Stats()
	return exchange.Batch{
		Producer: producer,
		Sequence: 0,
		Rows:     uint32(kept),
		Data:     out,
		Final:    true,
	}, true, nil
}

// ShardPartialAggregateVZT1Into executes Stage-1 shard-local partial aggregation
// and emits a zero-transcode VZT1 frame directly from flat SoA buffers without
// materializing colwire.Rows (falls back via usedVZT1=false when composite keys
// or big.Int/cell accumulators are present).
func ShardPartialAggregateVZT1Into(
	dst []byte,
	raw *colwire.Rows,
	spec PartialAggSpec,
	producer uint16,
	sc *PartialAggScratch,
	opts *VZT1PushdownOpts,
) (batch exchange.Batch, usedVZT1 bool, err error) {
	if err := sc.Reset(spec, false); err != nil {
		return exchange.Batch{}, false, err
	}
	if err := sc.AddRawRows(raw); err != nil {
		return exchange.Batch{}, false, err
	}
	return sc.EncodePartialAggVZT1Into(dst, producer, opts)
}

// AddPartialVZT1Stream validates and folds one or more consecutive VZT1 frames
// from src using VZT1StreamReader with strict sequence and trailing-byte checks
// (0 B/op, 0 allocs/op warm).
func (t *PartialAggTable) AddPartialVZT1Stream(src []byte, limits VZT1Limits) error {
	if !t.isPartial {
		return fmt.Errorf("%w: AddPartialVZT1Stream called on raw aggregator", ErrMergeAggregate)
	}
	t.vzt1Reader.Reset(src, limits)
	for {
		ok, err := t.vzt1Reader.Next(&t.vzt1View)
		if err != nil {
			return errors.Join(ErrMergeSchema, err)
		}
		if !ok {
			break
		}
		if err := t.AddPartialVZT1View(&t.vzt1View); err != nil {
			return err
		}
	}
	if len(t.vzt1Reader.Remaining()) != 0 {
		return fmt.Errorf("%w: trailing bytes after VZT1 stream", ErrMergeSchema)
	}
	return nil
}

// AddPartialVZT1View merges a validated zero-copy VZT1 partial aggregate frame
// directly into Stage-2 flat SoA accumulators without allocating query.Cell or
// colwire.Rows (0 B/op, 0 allocs/op warm). Respects SelMask pushdown and skips
// zero-keep chunks in O(1).
func (t *PartialAggTable) AddPartialVZT1View(view *VZT1FrameView) error {
	if !t.isPartial {
		return fmt.Errorf("%w: AddPartialVZT1View called on raw aggregator", ErrMergeAggregate)
	}
	if view == nil {
		return ErrVZT1BadDescriptor
	}
	if view.RowCount == 0 || view.ShouldSkipChunk() {
		return nil
	}
	if int(view.ColCount) != t.partialWidth {
		return fmt.Errorf("%w: VZT1 partial width got=%d want=%d", ErrMergeSchema, view.ColCount, t.partialWidth)
	}
	nKeys := len(t.spec.GroupKeyCols)
	if nKeys > 1 || (nKeys == 1 && !t.singleKey) {
		return fmt.Errorf("%w: VZT1 partial requires ungrouped or single int64 key", ErrMergeSchema)
	}
	nRows := int(view.RowCount)
	needBytes := uint64(nRows) * 8

	// Validate every column descriptor and byte length fail-closed up front.
	for c := 0; c < int(view.ColCount); c++ {
		cv := &view.Cols[c]
		if cv.Encoding != VZT1EncRawI64 && cv.Encoding != VZT1EncRawF64 {
			return fmt.Errorf("%w: unexpected VZT1 partial column %d encoding %#x", ErrMergeSchema, c, cv.Encoding)
		}
		if uint64(len(cv.Data)) != needBytes {
			return fmt.Errorf("%w: VZT1 partial column %d data len=%d want=%d", ErrMergeSchema, c, len(cv.Data), needBytes)
		}
	}
	if nKeys == 1 && view.Cols[0].Encoding != VZT1EncRawI64 {
		return fmt.Errorf("%w: VZT1 partial key column must be raw int64", ErrMergeSchema)
	}

	nAgg := len(t.spec.Aggs)
	var foldErr error
	foldRow := func(r uint32) {
		if foldErr != nil {
			return
		}
		var g int
		if nKeys == 0 {
			if t.numGroups == 0 {
				t.allocGroup()
			}
			g = 0
		} else {
			kc := &view.Cols[0]
			if kc.IsNull(r) {
				g = t.findOrInsertSingleInt64(0, 1)
			} else {
				kv := int64(binary.LittleEndian.Uint64(kc.Data[r*8 : r*8+8]))
				g = t.findOrInsertSingleInt64(kv, 0)
			}
		}
		base := g * nAgg
		for a := range nAgg {
			spec := t.spec.Aggs[a]
			idx := base + a
			pCol := t.partialOff[a]
			cv := &view.Cols[pCol]
			switch spec.Op {
			case PartialAggCount:
				if cv.Encoding != VZT1EncRawI64 {
					foldErr = fmt.Errorf("%w: VZT1 partial COUNT must be int64", ErrMergeAggregate)
					return
				}
				if cv.IsNull(r) {
					continue
				}
				v := int64(binary.LittleEndian.Uint64(cv.Data[r*8 : r*8+8]))
				if v < 0 {
					foldErr = fmt.Errorf("%w: negative partial COUNT %d", ErrMergeAggregate, v)
					return
				}
				t.addInt64Checked(idx, v)
			case PartialAggSum:
				if cv.IsNull(r) {
					continue
				}
				if cv.Encoding == VZT1EncRawF64 {
					fv := math.Float64frombits(binary.LittleEndian.Uint64(cv.Data[r*8 : r*8+8]))
					if t.aggFlags[idx]&aggFlagHasValue == 0 {
						t.aggF64[idx] = fv
					} else if t.aggFlags[idx]&aggFlagFloat != 0 {
						t.aggF64[idx] += fv
					} else {
						t.aggF64[idx] = float64(t.aggInt[idx]) + fv
					}
					t.aggFlags[idx] |= aggFlagHasValue | aggFlagFloat
				} else {
					v := int64(binary.LittleEndian.Uint64(cv.Data[r*8 : r*8+8]))
					t.addInt64Checked(idx, v)
				}
			case PartialAggMin, PartialAggMax:
				if cv.IsNull(r) {
					continue
				}
				isMax := spec.Op == PartialAggMax
				if cv.Encoding == VZT1EncRawF64 {
					fv := math.Float64frombits(binary.LittleEndian.Uint64(cv.Data[r*8 : r*8+8]))
					fl := t.aggFlags[idx]
					if fl&aggFlagHasValue == 0 {
						t.aggF64[idx] = fv
						t.aggFlags[idx] = aggFlagHasValue | aggFlagFloat
					} else {
						cur := t.aggF64[idx]
						if fl&aggFlagFloat == 0 {
							cur = float64(t.aggInt[idx])
						}
						if (isMax && fv > cur) || (!isMax && fv < cur) {
							t.aggF64[idx] = fv
							t.aggFlags[idx] = aggFlagHasValue | aggFlagFloat
						} else if fl&aggFlagFloat == 0 {
							t.aggF64[idx] = cur
							t.aggFlags[idx] = aggFlagHasValue | aggFlagFloat
						}
					}
				} else {
					v := int64(binary.LittleEndian.Uint64(cv.Data[r*8 : r*8+8]))
					fl := t.aggFlags[idx]
					if fl&aggFlagHasValue == 0 || (fl&(aggFlagFloat|aggFlagCell) == 0 && ((isMax && v > t.aggInt[idx]) || (!isMax && v < t.aggInt[idx]))) {
						t.aggInt[idx] = v
						t.aggFlags[idx] = aggFlagHasValue
					}
				}
			case PartialAggAvg:
				cntCol := &view.Cols[pCol+1]
				if cntCol.Encoding != VZT1EncRawI64 {
					foldErr = fmt.Errorf("%w: VZT1 partial AVG count must be int64", ErrMergeAggregate)
					return
				}
				if cntCol.IsNull(r) {
					continue
				}
				cnt := int64(binary.LittleEndian.Uint64(cntCol.Data[r*8 : r*8+8]))
				if cnt < 0 {
					foldErr = fmt.Errorf("%w: negative partial AVG count %d", ErrMergeAggregate, cnt)
					return
				}
				if cnt == 0 {
					continue
				}
				t.aggCnt[idx] += cnt
				if cv.IsNull(r) {
					continue
				}
				if cv.Encoding == VZT1EncRawF64 {
					fv := math.Float64frombits(binary.LittleEndian.Uint64(cv.Data[r*8 : r*8+8]))
					if t.aggFlags[idx]&aggFlagHasValue == 0 {
						t.aggF64[idx] = fv
					} else if t.aggFlags[idx]&aggFlagFloat != 0 {
						t.aggF64[idx] += fv
					} else {
						t.aggF64[idx] = float64(t.aggInt[idx]) + fv
					}
					t.aggFlags[idx] |= aggFlagHasValue | aggFlagFloat
				} else {
					v := int64(binary.LittleEndian.Uint64(cv.Data[r*8 : r*8+8]))
					t.addInt64Checked(idx, v)
				}
			}
		}
	}
	view.ForEachSelected(foldRow)
	return foldErr
}
