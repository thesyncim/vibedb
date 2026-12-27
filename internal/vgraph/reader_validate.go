package vgraph

import (
	"fmt"
	"math/bits"
)

func (r *Reader) validateStructure() error {
	n := r.header.NodeCount
	nSpans := r.header.SpanCount
	docSpanTotal := uint64(r.header.DocSpanCount)

	// 1. Validate strict O(n) pre-order forest TreeLink invariants and doc span bounds.
	if err := validatePreOrderRange(0, n, func(i uint32) TreeLink {
		return r.treeLinks[i]
	}, docSpanTotal); err != nil {
		return err
	}

	// 2. Validate HashTable <-> KeyHashes 1-to-1 bijection and empty sentinel slot.
	var occupiedSlots uint64
	if len(r.hashTable) > 0 {
		emptySeen := false
		for i := range r.hashTable {
			sl := r.hashTable[i]
			if sl.Pad != 0 {
				return fmt.Errorf("%w: non-zero hash slot pad at %d", ErrCorrupt, i)
			}
			if sl.KeyHash == 0 {
				if sl.NodeID != 0 {
					return fmt.Errorf("%w: empty hash slot %d has non-zero node id %d", ErrCorrupt, i, sl.NodeID)
				}
				emptySeen = true
				continue
			}
			if sl.NodeID >= n {
				return fmt.Errorf("%w: hash slot %d references node %d >= %d", ErrCorrupt, i, sl.NodeID, n)
			}
			if r.keyHashes[sl.NodeID] != sl.KeyHash {
				return fmt.Errorf("%w: hash slot %d key 0x%x disagrees with node %d key 0x%x",
					ErrCorrupt, i, sl.KeyHash, sl.NodeID, r.keyHashes[sl.NodeID])
			}
			occupiedSlots++
		}
		if !emptySeen {
			return fmt.Errorf("%w: hash table has no empty sentinel slot", ErrCorrupt)
		}
	}
	var nonZeroKeys uint64
	for i := uint32(0); i < n; i++ {
		if kh := r.keyHashes[i]; kh != 0 {
			got, ok := r.lookupByHashUnpinned(kh)
			if !ok || got != i {
				return fmt.Errorf("%w: node %d key 0x%x resolves to (%d, %v)", ErrCorrupt, i, kh, got, ok)
			}
			nonZeroKeys++
		}
	}
	if occupiedSlots != nonZeroKeys {
		return fmt.Errorf("%w: hash table occupied=%d != non-zero keys=%d", ErrCorrupt, occupiedSlots, nonZeroKeys)
	}

	// 3. Validate ProvenanceSpan byte ranges (StartByte <= EndByte).
	for i := range r.spans {
		if r.spans[i].StartByte > r.spans[i].EndByte {
			return fmt.Errorf("%w: span %d start %d > end %d", ErrCorrupt, i, r.spans[i].StartByte, r.spans[i].EndByte)
		}
	}

	// 4. Validate CSR offset arrays (exact totals, including ColdOffsets == len(coldBlob)).
	if err := validateOffsets(r.outOffsets, r.header.OutEdgeCount); err != nil {
		return err
	}
	if err := validateOffsets(r.inOffsets, r.header.InEdgeCount); err != nil {
		return err
	}
	if len(r.hyperOffsets) > 0 {
		if err := validateOffsets(r.hyperOffsets, uint64(r.header.HyperCount)); err != nil {
			return err
		}
	}
	if len(r.coldOffsets) > 0 {
		if err := validateOffsets(r.coldOffsets, uint64(len(r.coldBlob))); err != nil {
			return err
		}
	}
	if r.hasPayloads && r.payloadEdgeCount > 0 {
		if err := validatePayloadRankBlocks(r.outPayloadRank, r.header.OutEdgeCount, r.payloadEdgeCount); err != nil {
			return err
		}
		if err := validatePayloadRankBlocks(r.inPayloadRank, r.header.InEdgeCount, r.payloadEdgeCount); err != nil {
			return err
		}
		if err := validateOffsets(r.payloadOffsets, uint64(len(r.payloadBlob))); err != nil {
			return err
		}
	}

	// 5. Validate OutEdges / InEdges bounds, spans, canonical 1-to-1 mirror bijection,
	//    and (for FormatVersion2) exact edge-payload rank, width, and Out/In index parity in O(N + E).
	if n > 0 && r.header.OutEdgeCount > 0 {
		if err := r.checkMirrors(r.inOffsets[:n]); err != nil {
			return err
		}
	}

	// 6. Validate HyperTuples Context CSR bucket matching, node bounds, and span bounds.
	if len(r.hyperOffsets) > 0 {
		for ctx := uint32(0); ctx < n; ctx++ {
			start := r.hyperOffsets[ctx]
			end := r.hyperOffsets[ctx+1]
			for pos := start; pos < end; pos++ {
				h := r.hyperTuples[pos]
				if h.Context != ctx {
					return fmt.Errorf("%w: hyper %d context %d != bucket %d", ErrCorrupt, pos, h.Context, ctx)
				}
				if h.Subject >= n || h.Object >= n {
					return fmt.Errorf("%w: hyper %d references invalid node", ErrCorrupt, pos)
				}
				if h.Span != InvalidSpanID && h.Span >= nSpans {
					return fmt.Errorf("%w: hyper %d span %d >= %d", ErrInvalidSpanID, pos, h.Span, nSpans)
				}
			}
		}
	}
	return nil
}

// validateMirrors consumes one position per destination as outgoing edges
// are visited in source order. The cursor must start at the incoming offsets.
func (r *Reader) validateMirrors(inCursor []uint64) error {
	n, nSpans := r.header.NodeCount, r.header.SpanCount
	var outPayloadOrd uint64
	for src := uint32(0); src < n; src++ {
		start := r.outOffsets[src]
		end := r.outOffsets[src+1]
		for pos := start; pos < end; pos++ {
			e := r.outEdges[pos]
			dst := e.Target
			if dst >= n {
				return fmt.Errorf("%w: out edge %d target %d >= %d", ErrCorrupt, pos, dst, n)
			}
			if e.Span != InvalidSpanID && e.Span >= nSpans {
				return fmt.Errorf("%w: out edge %d span %d >= %d", ErrInvalidSpanID, pos, e.Span, nSpans)
			}
			c := inCursor[dst]
			if c >= r.inOffsets[dst+1] {
				return fmt.Errorf("%w: out/in CSR mirror degree overflow at dst=%d", ErrCorrupt, dst)
			}
			wantIn := e
			wantIn.Target = src
			if r.inEdges[c] != wantIn {
				return fmt.Errorf("%w: out/in CSR mirror mismatch at src=%d dst=%d", ErrCorrupt, src, dst)
			}
			r.edgeTypeMask[e.Type>>6] |= uint64(1) << (e.Type & 63)
			if r.hasPayloads {
				w := r.payloadWidths[e.Type]
				if r.payloadEdgeCount == 0 {
					if w > 0 {
						return fmt.Errorf("%w: out edge %d type %d has width %d but payload_edge_count=0",
							ErrCorrupt, pos, e.Type, w)
					}
				} else {
					outBit := (r.outPayloadRank[pos>>6].Mask & (uint64(1) << (pos & 63))) != 0
					inBit := (r.inPayloadRank[c>>6].Mask & (uint64(1) << (c & 63))) != 0
					if w == 0 {
						if outBit || inBit {
							return fmt.Errorf("%w: zero-width edge %d marked in payload rank", ErrCorrupt, pos)
						}
					} else {
						if !outBit || !inBit {
							return fmt.Errorf("%w: payload edge %d missing from payload rank", ErrCorrupt, pos)
						}
						if outPayloadOrd >= r.payloadEdgeCount {
							return fmt.Errorf("%w: payload ordinal overflow at edge %d", ErrCorrupt, pos)
						}
						if r.payloadOffsets[outPayloadOrd+1]-r.payloadOffsets[outPayloadOrd] != uint64(w) {
							return fmt.Errorf("%w: edge %d payload span length != width %d", ErrCorrupt, pos, w)
						}
						inBlk := r.inPayloadRank[c>>6]
						inOrd := inBlk.Base + uint64(bits.OnesCount64(inBlk.Mask&((uint64(1)<<(c&63))-1)))
						if inOrd >= r.payloadEdgeCount || uint64(r.inPayloadMap[inOrd]) != outPayloadOrd {
							return fmt.Errorf("%w: in-edge %d payload map mismatch", ErrCorrupt, c)
						}
						outPayloadOrd++
					}
				}
			}
			inCursor[dst] = c + 1
		}
	}
	for dst := uint32(0); dst < n; dst++ {
		if inCursor[dst] != r.inOffsets[dst+1] {
			return fmt.Errorf("%w: unmirrored in-edges at dst=%d", ErrCorrupt, dst)
		}
	}
	if r.hasPayloads && outPayloadOrd != r.payloadEdgeCount {
		return fmt.Errorf("%w: matched payload edges=%d != header %d", ErrCorrupt, outPayloadOrd, r.payloadEdgeCount)
	}
	return nil
}

func validateOffsets(offsets []uint64, exactTotal uint64) error {
	if len(offsets) == 0 {
		if exactTotal != 0 {
			return ErrCorrupt
		}
		return nil
	}
	if offsets[0] != 0 {
		return fmt.Errorf("%w: CSR offset[0]=%d != 0", ErrCorrupt, offsets[0])
	}
	prev := uint64(0)
	for i := 1; i < len(offsets); i++ {
		cur := offsets[i]
		if cur < prev || cur > exactTotal {
			return fmt.Errorf("%w: CSR offsets non-monotonic or out of bounds at %d", ErrCorrupt, i)
		}
		prev = cur
	}
	if prev != exactTotal {
		return fmt.Errorf("%w: CSR final offset=%d want=%d", ErrCorrupt, prev, exactTotal)
	}
	return nil
}

func validatePayloadRankBlocks(blocks []PayloadRankBlock, edgeCount, payloadEdgeCount uint64) error {
	wantBlocks := rankBlockCount(edgeCount)
	if uint64(len(blocks)) != wantBlocks {
		return fmt.Errorf("%w: payload rank blocks=%d want=%d", ErrCorrupt, len(blocks), wantBlocks)
	}
	var running uint64
	rem := edgeCount & 63
	for i, blk := range blocks {
		if blk.Base != running {
			return fmt.Errorf("%w: payload rank block %d base=%d want=%d", ErrCorrupt, i, blk.Base, running)
		}
		if i == len(blocks)-1 && rem != 0 && (blk.Mask>>rem) != 0 {
			return fmt.Errorf("%w: payload rank tail block has bits past edge_count=%d", ErrCorrupt, edgeCount)
		}
		running += uint64(bits.OnesCount64(blk.Mask))
	}
	if running != payloadEdgeCount {
		return fmt.Errorf("%w: payload rank total=%d want=%d", ErrCorrupt, running, payloadEdgeCount)
	}
	return nil
}
