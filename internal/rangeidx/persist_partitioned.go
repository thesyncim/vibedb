package rangeidx

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"io"
	"math"
	"os"
	"slices"

	"github.com/thesyncim/vibedb/internal/idxutil/indexfile"
	"github.com/thesyncim/vibedb/internal/indexio"
)

// --- Public Persistence API: PartitionedRangeIndex --------------------------

// SaveToFile atomically persists idx in the canonical crash-safe .vrng format
// (temp file -> chmod 0600 -> write -> flush -> fsync -> close -> rename -> dir fsync).
func (idx *PartitionedRangeIndex) SaveToFile(path string) error {
	return rangeFileFormat().Save(path, idx.WriteTo)
}

// Save is an alias for SaveToFile.
func (idx *PartitionedRangeIndex) Save(path string) error {
	return idx.SaveToFile(path)
}

// WriteTo serializes idx in canonical .vrng format to w.
func (idx *PartitionedRangeIndex) WriteTo(w io.Writer) (int64, error) {
	idx.mu.Lock()
	if len(idx.overflow) > 0 {
		idx.compactLocked()
	}
	idx.mu.Unlock()

	idx.mu.RLock()
	defer idx.mu.RUnlock()

	// Build lexicographically sorted partition order for front-coded key compression.
	order := make([]int, 0, len(idx.parts))
	var nonEmptyTotal, emptyTotal uint64
	for pid := range idx.parts {
		p := &idx.parts[pid]
		if p.count == 0 && p.emptyCount == 0 {
			continue
		}
		order = append(order, pid)
		nonEmptyTotal += uint64(p.count)
		emptyTotal += uint64(p.emptyCount)
	}
	slices.SortFunc(order, func(a, b int) int {
		pa := &idx.parts[a]
		pb := &idx.parts[b]
		return bytes.Compare(
			idx.keyArena[pa.keyOff:pa.keyOff+pa.keyLen],
			idx.keyArena[pb.keyOff:pb.keyOff+pb.keyLen],
		)
	})

	cw := &indexfile.CountingWriter{W: w}
	crcH := crc32.New(vrngCRC32CTable)
	hw := &crcWriter{w: cw, crc: crcH}

	hdr := vrngHeader{
		version:       vrngVersion,
		kind:          vrngKindPartitioned,
		flags:         0,
		rowCount:      nonEmptyTotal + emptyTotal,
		nonEmptyCount: nonEmptyTotal,
		emptyCount:    emptyTotal,
		partCount:     uint64(len(order)),
	}
	if err := writeVRNGHeader(hw, hdr); err != nil {
		return cw.N, err
	}

	bodyStart := cw.N
	if err := idx.writeBodyLocked(hw, order); err != nil {
		return cw.N, err
	}
	bodyBytes := uint64(cw.N - bodyStart)
	totalCRC := crcH.Sum32()

	if err := writeVRNGFooter(cw, bodyBytes, totalCRC); err != nil {
		return cw.N, err
	}
	return cw.N, nil
}

func (idx *PartitionedRangeIndex) writeBodyLocked(w io.Writer, order []int) error {
	bw := newChunkBuf(w)

	// 1. Front-coded partition keys + packed (count, hasEmpty, disjoint) headers.
	var prevKey []byte
	for _, pid := range order {
		p := &idx.parts[pid]
		key := idx.keyArena[p.keyOff : p.keyOff+p.keyLen]

		shared := commonPrefixLen(prevKey, key)
		suffix := key[shared:]

		if err := bw.putUvarint(uint64(shared)); err != nil {
			return err
		}
		if err := bw.putUvarint(uint64(len(suffix))); err != nil {
			return err
		}
		if err := bw.putBytes(suffix); err != nil {
			return err
		}

		var meta uint64 = uint64(p.count) << 2
		if p.emptyCount > 0 {
			meta |= 1 << 1
		}
		if p.flags&partFlagDisjoint != 0 {
			meta |= 1
		}
		if err := bw.putUvarint(meta); err != nil {
			return err
		}
		if p.emptyCount > 0 {
			if err := bw.putUvarint(uint64(p.emptyCount)); err != nil {
				return err
			}
		}
		prevKey = key
	}

	// 2. Per-partition interval streams: (lower, upper) pairs delta-encoded against prevUpper,
	//    followed by mod-2^64 zigzag-delta docIDs.
	var prevDoc uint64
	for _, pid := range order {
		p := &idx.parts[pid]
		if p.count == 0 {
			continue
		}
		lowers, uppers, docIDs, _ := idx.partSlicesLocked(p)
		for j := 0; j < len(lowers); j++ {
			if j == 0 {
				if err := bw.putUvarint(zigzagEncode64(int64(lowers[0]))); err != nil {
					return err
				}
			} else if uppers[j-1] != PosInfDay {
				// Adjacent bi-temporal versions (lower[j] == upper[j-1]) encode as 0 (1 byte!).
				delta := int64(lowers[j]) - int64(uppers[j-1])
				if err := bw.putUvarint(zigzagEncode64(delta)); err != nil {
					return err
				}
			} else {
				delta := uint64(int64(lowers[j]) - int64(lowers[j-1]))
				if err := bw.putUvarint(delta); err != nil {
					return err
				}
			}
			if err := bw.putUvarint(encodeUpper(lowers[j], uppers[j])); err != nil {
				return err
			}
		}
		for _, docID := range docIDs {
			if err := bw.putUvarint(zigzagDeltaEncodeU64(docID, prevDoc)); err != nil {
				return err
			}
			prevDoc = docID
		}
	}

	// 3. Per-partition emptyDocIDs stream.
	var prevEmpty uint64
	for _, pid := range order {
		p := &idx.parts[pid]
		if p.emptyCount == 0 {
			continue
		}
		_, _, _, emptyDocIDs := idx.partSlicesLocked(p)
		for _, docID := range emptyDocIDs {
			if err := bw.putUvarint(zigzagDeltaEncodeU64(docID, prevEmpty)); err != nil {
				return err
			}
			prevEmpty = docID
		}
	}

	return bw.flush()
}

// OpenPartitionedRangeIndex loads and strictly verifies a PartitionedRangeIndex from a .vrng file.
// Fails closed on any truncation, bitflip, checksum mismatch, or structural corruption.
func OpenPartitionedRangeIndex(path string) (*PartitionedRangeIndex, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()

	size, err := statVRNGFile(f)
	if err != nil {
		return nil, err
	}

	return readPartitionedRangeIndex(bufio.NewReaderSize(f, vrngIOBufSize), size)
}

// ReadPartitionedRangeIndex loads and strictly verifies a PartitionedRangeIndex from r.
func ReadPartitionedRangeIndex(r io.Reader) (*PartitionedRangeIndex, error) {
	return readPartitionedRangeIndex(bufio.NewReaderSize(r, vrngIOBufSize), -1)
}

func readPartitionedRangeIndex(br *bufio.Reader, knownSize int64) (*PartitionedRangeIndex, error) {
	reader := indexio.NewReader(br)
	cr := &reader

	hdr, err := readVRNGHeader(cr)
	if err != nil {
		return nil, err
	}
	if hdr.kind != vrngKindPartitioned {
		return nil, fmt.Errorf("%w: got kind=%d, want partitioned (%d)", ErrWrongIndexKind, hdr.kind, vrngKindPartitioned)
	}
	if err := validateHeaderBounds(hdr, knownSize); err != nil {
		return nil, err
	}
	if hdr.rowCount > 0 && hdr.partCount == 0 {
		return nil, fmt.Errorf("%w: non-zero rows with zero partitions", ErrCorruptFile)
	}
	if hdr.rowCount == 0 && hdr.partCount > 0 {
		return nil, fmt.Errorf("%w: non-zero partitions with zero rows", ErrCorruptFile)
	}

	bodyStart := cr.Count()
	partCount := int(hdr.partCount)
	nonEmptyCnt := int(hdr.nonEmptyCount)
	emptyCnt := int(hdr.emptyCount)

	idx := NewPartitionedRangeIndex()
	if partCount > 0 {
		idx.parts = make([]partMeta, partCount)
		idx.keyArena = make([]byte, 0, partCount*16)
		idx.arenaBounds = make([]int32, nonEmptyCnt*2)
		idx.arenaDocIDs = make([]uint64, nonEmptyCnt)
		if emptyCnt > 0 {
			idx.arenaEmptyDocIDs = make([]uint64, emptyCnt)
		}

		// 1. Decode front-coded keys and per-partition counts.
		var prevKeyStart, prevKeyLen int
		var offCursor, emptyCursor uint64
		for p := 0; p < partCount; p++ {
			sharedU, err := binary.ReadUvarint(cr)
			if err != nil {
				return nil, fmt.Errorf("%w: read shared prefix[%d]: %v", ErrCorruptFile, p, err)
			}
			suffixU, err := binary.ReadUvarint(cr)
			if err != nil {
				return nil, fmt.Errorf("%w: read suffix len[%d]: %v", ErrCorruptFile, p, err)
			}
			if sharedU > uint64(prevKeyLen) {
				return nil, fmt.Errorf("%w: shared prefix %d exceeds prev key len %d", ErrCorruptFile, sharedU, prevKeyLen)
			}
			if suffixU > maxPartitionKeySize || sharedU+suffixU > maxPartitionKeySize {
				return nil, fmt.Errorf("%w: partition key too large at %d", ErrCorruptFile, p)
			}
			shared := int(sharedU)
			suffixLen := int(suffixU)
			keyLen := shared + suffixLen

			keyStart := len(idx.keyArena)
			if shared > 0 {
				idx.keyArena = append(idx.keyArena, idx.keyArena[prevKeyStart:prevKeyStart+shared]...)
			}
			if suffixLen > 0 {
				// Grow keyArena in place and read directly into it without per-key heap allocations.
				sStart := len(idx.keyArena)
				if cap(idx.keyArena)-sStart < suffixLen {
					newCap := cap(idx.keyArena) * 2
					if newCap < sStart+suffixLen {
						newCap = sStart + suffixLen
					}
					grown := make([]byte, sStart+suffixLen, newCap)
					copy(grown, idx.keyArena)
					idx.keyArena = grown
				} else {
					idx.keyArena = idx.keyArena[:sStart+suffixLen]
				}
				if _, err := io.ReadFull(cr, idx.keyArena[sStart:sStart+suffixLen]); err != nil {
					return nil, fmt.Errorf("%w: read key suffix[%d]: %v", ErrCorruptFile, p, err)
				}
			}
			if p > 0 {
				prevKey := idx.keyArena[prevKeyStart : prevKeyStart+prevKeyLen]
				curKey := idx.keyArena[keyStart : keyStart+keyLen]
				if bytes.Compare(prevKey, curKey) >= 0 {
					return nil, fmt.Errorf("%w: partition keys not strictly ordered at %d", ErrCorruptFile, p)
				}
			}

			meta, err := binary.ReadUvarint(cr)
			if err != nil {
				return nil, fmt.Errorf("%w: read part meta[%d]: %v", ErrCorruptFile, p, err)
			}
			count := meta >> 2
			hasEmpty := (meta & (1 << 1)) != 0
			disjoint := (meta & 1) != 0

			var eCount uint64
			if hasEmpty {
				eCount, err = binary.ReadUvarint(cr)
				if err != nil {
					return nil, fmt.Errorf("%w: read part emptyCount[%d]: %v", ErrCorruptFile, p, err)
				}
				if eCount == 0 {
					return nil, fmt.Errorf("%w: hasEmpty bit set with zero emptyCount at %d", ErrCorruptFile, p)
				}
			}
			if count == 0 && eCount == 0 {
				return nil, fmt.Errorf("%w: empty partition at %d", ErrCorruptFile, p)
			}
			if count > hdr.nonEmptyCount-offCursor {
				return nil, fmt.Errorf("%w: partition interval count overflow at %d", ErrCorruptFile, p)
			}
			if eCount > hdr.emptyCount-emptyCursor {
				return nil, fmt.Errorf("%w: partition empty count overflow at %d", ErrCorruptFile, p)
			}

			var flags uint8
			if disjoint {
				flags |= partFlagDisjoint
			}
			if eCount > 0 {
				flags |= partFlagHasEmpty
			}
			if keyLen > maxInlineKeyLen {
				flags |= partFlagLongKey
			}
			idx.parts[p] = partMeta{
				keyOff:     uint32(keyStart),
				keyLen:     uint32(keyLen),
				off:        uint32(offCursor),
				count:      uint32(count),
				emptyOff:   uint32(emptyCursor),
				emptyCount: uint32(eCount),
				minLower:   PosInfDay,
				maxUpper:   NegInfDay,
				flags:      flags,
			}
			offCursor += count
			emptyCursor += eCount
			prevKeyStart = keyStart
			prevKeyLen = keyLen
		}
		if offCursor != hdr.nonEmptyCount || emptyCursor != hdr.emptyCount {
			return nil, fmt.Errorf("%w: partition row sum mismatch", ErrCorruptFile)
		}

		// 2. Decode per-partition intervals and docIDs directly into flat SoA arena.
		var prevDoc uint64
		for p := 0; p < partCount; p++ {
			pm := &idx.parts[p]
			cnt := int(pm.count)
			if cnt == 0 {
				continue
			}
			off := int(pm.off)
			bOff := off * 2
			disjoint := pm.flags&partFlagDisjoint != 0
			minL := PosInfDay
			maxU := NegInfDay
			var prevL, prevU int32

			for j := 0; j < cnt; j++ {
				v, err := binary.ReadUvarint(cr)
				if err != nil {
					return nil, fmt.Errorf("%w: read part[%d].lower[%d]: %v", ErrCorruptFile, p, j, err)
				}
				var lower64 int64
				if j == 0 {
					lower64 = zigzagDecode64(v)
				} else if prevU != PosInfDay {
					lower64 = int64(prevU) + zigzagDecode64(v)
				} else {
					if v > math.MaxUint32 {
						return nil, fmt.Errorf("%w: lower delta overflow in part[%d][%d]", ErrCorruptFile, p, j)
					}
					lower64 = int64(prevL) + int64(v)
				}
				if lower64 < int64(NegInfDay) || lower64 >= int64(PosInfDay) {
					return nil, fmt.Errorf("%w: lower out of bounds in part[%d][%d]", ErrCorruptFile, p, j)
				}
				lower := int32(lower64)
				if j > 0 {
					if lower < prevL {
						return nil, fmt.Errorf("%w: partition lowers out of order in part[%d][%d]", ErrCorruptFile, p, j)
					}
					if disjoint && (prevU == PosInfDay || lower < prevU) {
						return nil, fmt.Errorf("%w: disjoint flag violated in part[%d][%d]", ErrCorruptFile, p, j)
					}
				}

				uCode, err := binary.ReadUvarint(cr)
				if err != nil {
					return nil, fmt.Errorf("%w: read part[%d].upper[%d]: %v", ErrCorruptFile, p, j, err)
				}
				upper, ok := decodeUpper(lower, uCode)
				if !ok {
					return nil, fmt.Errorf("%w: invalid upper in part[%d][%d]", ErrCorruptFile, p, j)
				}

				idx.arenaBounds[bOff+j] = lower
				idx.arenaBounds[bOff+cnt+j] = upper
				if lower < minL {
					minL = lower
				}
				if upper > maxU {
					maxU = upper
				}
				prevL, prevU = lower, upper
			}
			pm.minLower = minL
			pm.maxUpper = maxU

			for j := 0; j < cnt; j++ {
				zz, err := binary.ReadUvarint(cr)
				if err != nil {
					return nil, fmt.Errorf("%w: read part[%d].docID[%d]: %v", ErrCorruptFile, p, j, err)
				}
				docID := zigzagDeltaDecodeU64(zz, prevDoc)
				prevDoc = docID
				idx.arenaDocIDs[off+j] = docID
			}
		}

		// 3. Decode emptyDocIDs.
		var prevEmpty uint64
		for p := 0; p < partCount; p++ {
			pm := &idx.parts[p]
			eCnt := int(pm.emptyCount)
			if eCnt == 0 {
				continue
			}
			eOff := int(pm.emptyOff)
			for j := 0; j < eCnt; j++ {
				zz, err := binary.ReadUvarint(cr)
				if err != nil {
					return nil, fmt.Errorf("%w: read part[%d].emptyDocID[%d]: %v", ErrCorruptFile, p, j, err)
				}
				docID := zigzagDeltaDecodeU64(zz, prevEmpty)
				prevEmpty = docID
				idx.arenaEmptyDocIDs[eOff+j] = docID
			}
		}

		idx.totalRows = nonEmptyCnt + emptyCnt
		idx.totalEmpty = emptyCnt
		idx.rebuildHashTableLocked()
	}

	crcVal := cr.Sum32()
	bodyBytes := uint64(cr.Count() - bodyStart)

	if err := readAndVerifyVRNGFooter(br, bodyBytes, crcVal); err != nil {
		return nil, err
	}
	return idx, nil
}
