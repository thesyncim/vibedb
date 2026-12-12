package rangeidx

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash"
	"hash/crc32"
	"io"
	"math"
	"os"
	"path/filepath"
	"slices"
)

const (
	vrngVersion    uint32 = 1
	vrngHeaderSize        = 64
	vrngFooterSize        = 28

	vrngKindGlobal      uint32 = 1
	vrngKindPartitioned uint32 = 2

	vrngIOBufSize       = 256 << 10
	maxPartitionKeySize = 1 << 20 // 1 MiB fail-closed cap per partition key
	maxDecodedRows32    = math.MaxInt32 / 8
)

var (
	vrngHeaderMagic = [8]byte{'V', 'R', 'N', 'G', '0', '0', '0', '1'}
	vrngFooterMagic = [8]byte{'V', 'R', 'N', 'G', 'E', 'N', 'D', '1'}
	vrngCRC32CTable = crc32.MakeTable(crc32.Castagnoli)
)

// Persistence sentinel errors (fail-closed on any corruption or mismatch).
var (
	ErrCorruptFile    = errors.New("rangeidx: corrupt .vrng file")
	ErrUnsupportedVer = errors.New("rangeidx: unsupported .vrng format version")
	ErrWrongIndexKind = errors.New("rangeidx: .vrng index kind mismatch")
)

type vrngHeader struct {
	version       uint32
	kind          uint32
	flags         uint32
	rowCount      uint64
	nonEmptyCount uint64
	emptyCount    uint64
	partCount     uint64
}

// --- Public Persistence API: RangeIndex -------------------------------------

// SaveToFile atomically persists idx in the canonical crash-safe .vrng format
// (temp file -> chmod 0600 -> write -> flush -> fsync -> close -> rename -> dir fsync).
func (idx *RangeIndex) SaveToFile(path string) error {
	return atomicWriteFile(path, func(w io.Writer) error {
		_, err := idx.WriteTo(w)
		return err
	})
}

// Save is an alias for SaveToFile.
func (idx *RangeIndex) Save(path string) error {
	return idx.SaveToFile(path)
}

// WriteTo serializes idx in canonical .vrng format to w.
func (idx *RangeIndex) WriteTo(w io.Writer) (int64, error) {
	idx.mu.Lock()
	idx.compactLocked()
	idx.mu.Unlock()

	idx.mu.RLock()
	defer idx.mu.RUnlock()

	cw := &countingWriter{w: w}
	crcH := crc32.New(vrngCRC32CTable)
	hw := &crcWriter{w: cw, crc: crcH}

	nonEmpty := uint64(len(idx.baseDocIDs))
	empty := uint64(len(idx.emptyDocIDs))
	hdr := vrngHeader{
		version:       vrngVersion,
		kind:          vrngKindGlobal,
		flags:         0,
		rowCount:      nonEmpty + empty,
		nonEmptyCount: nonEmpty,
		emptyCount:    empty,
		partCount:     0,
	}
	if err := writeVRNGHeader(hw, hdr); err != nil {
		return cw.n, err
	}

	bodyStart := cw.n
	if err := idx.writeBodyLocked(hw); err != nil {
		return cw.n, err
	}
	bodyBytes := uint64(cw.n - bodyStart)
	totalCRC := crcH.Sum32()

	if err := writeVRNGFooter(cw, bodyBytes, totalCRC); err != nil {
		return cw.n, err
	}
	return cw.n, nil
}

func (idx *RangeIndex) writeBodyLocked(w io.Writer) error {
	bw := newChunkBuf(w)
	n := len(idx.baseDocIDs)

	// 1. Delta-varint sorted lowers.
	for i := 0; i < n; i++ {
		if i == 0 {
			if err := bw.putUvarint(zigzagEncode64(int64(idx.baseLowers[0]))); err != nil {
				return err
			}
		} else {
			delta := uint64(int64(idx.baseLowers[i]) - int64(idx.baseLowers[i-1]))
			if err := bw.putUvarint(delta); err != nil {
				return err
			}
		}
	}

	// 2. Span/infinity-encoded uppers.
	for i := 0; i < n; i++ {
		if err := bw.putUvarint(encodeUpper(idx.baseLowers[i], idx.baseUppers[i])); err != nil {
			return err
		}
	}

	// 3. Mod-2^64 zigzag-delta uvarint docIDs.
	var prevDoc uint64
	for i := 0; i < n; i++ {
		d := idx.baseDocIDs[i]
		if err := bw.putUvarint(zigzagDeltaEncodeU64(d, prevDoc)); err != nil {
			return err
		}
		prevDoc = d
	}

	// 4. Empty docIDs.
	var prevEmpty uint64
	for _, d := range idx.emptyDocIDs {
		if err := bw.putUvarint(zigzagDeltaEncodeU64(d, prevEmpty)); err != nil {
			return err
		}
		prevEmpty = d
	}

	return bw.flush()
}

// OpenRangeIndex loads and strictly verifies a global RangeIndex from a .vrng file.
// Fails closed on any truncation, bitflip, checksum mismatch, or structural corruption.
func OpenRangeIndex(path string) (*RangeIndex, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()

	st, err := f.Stat()
	if err != nil {
		return nil, err
	}
	if st.Size() < vrngHeaderSize+vrngFooterSize {
		return nil, fmt.Errorf("%w: file too short (%d bytes)", ErrCorruptFile, st.Size())
	}

	return readRangeIndex(bufio.NewReaderSize(f, vrngIOBufSize), st.Size())
}

// ReadRangeIndex loads and strictly verifies a global RangeIndex from r.
func ReadRangeIndex(r io.Reader) (*RangeIndex, error) {
	return readRangeIndex(bufio.NewReaderSize(r, vrngIOBufSize), -1)
}

func readRangeIndex(br *bufio.Reader, knownSize int64) (*RangeIndex, error) {
	cr := &countingCRCReader{r: br}

	hdr, err := readVRNGHeader(cr)
	if err != nil {
		return nil, err
	}
	if hdr.kind != vrngKindGlobal {
		return nil, fmt.Errorf("%w: got kind=%d, want global (%d)", ErrWrongIndexKind, hdr.kind, vrngKindGlobal)
	}
	if hdr.partCount != 0 {
		return nil, fmt.Errorf("%w: global index has non-zero partCount=%d", ErrCorruptFile, hdr.partCount)
	}
	if err := validateHeaderBounds(hdr, knownSize); err != nil {
		return nil, err
	}

	bodyStart := cr.n
	nonEmpty := int(hdr.nonEmptyCount)
	emptyCnt := int(hdr.emptyCount)

	idx := NewRangeIndexWithCapacity(nonEmpty + emptyCnt)
	if nonEmpty > 0 {
		idx.baseLowers = make([]int32, nonEmpty)
		idx.baseUppers = make([]int32, nonEmpty)
		idx.baseDocIDs = make([]uint64, nonEmpty)

		// 1. Lowers.
		var prevLower int32
		for i := 0; i < nonEmpty; i++ {
			v, err := readUvarint(cr)
			if err != nil {
				return nil, fmt.Errorf("%w: read lower[%d]: %v", ErrCorruptFile, i, err)
			}
			var cur64 int64
			if i == 0 {
				cur64 = zigzagDecode64(v)
			} else {
				if v > math.MaxUint32 {
					return nil, fmt.Errorf("%w: lower delta overflow at %d", ErrCorruptFile, i)
				}
				cur64 = int64(prevLower) + int64(v)
			}
			if cur64 < int64(NegInfDay) || cur64 >= int64(PosInfDay) {
				return nil, fmt.Errorf("%w: lower out of bounds at %d", ErrCorruptFile, i)
			}
			cur := int32(cur64)
			if i > 0 && cur < prevLower {
				return nil, fmt.Errorf("%w: lowers out of sorted order at %d", ErrCorruptFile, i)
			}
			idx.baseLowers[i] = cur
			prevLower = cur
		}

		// 2. Uppers.
		for i := 0; i < nonEmpty; i++ {
			code, err := readUvarint(cr)
			if err != nil {
				return nil, fmt.Errorf("%w: read upper[%d]: %v", ErrCorruptFile, i, err)
			}
			u, ok := decodeUpper(idx.baseLowers[i], code)
			if !ok {
				return nil, fmt.Errorf("%w: invalid upper encoding at %d", ErrCorruptFile, i)
			}
			idx.baseUppers[i] = u
		}

		// 3. DocIDs.
		var prevDoc uint64
		for i := 0; i < nonEmpty; i++ {
			zz, err := readUvarint(cr)
			if err != nil {
				return nil, fmt.Errorf("%w: read docID[%d]: %v", ErrCorruptFile, i, err)
			}
			docID := zigzagDeltaDecodeU64(zz, prevDoc)
			prevDoc = docID
			idx.baseDocIDs[i] = docID
			if i > 0 && !intervalLess(
				idx.baseLowers[i-1], idx.baseUppers[i-1], idx.baseDocIDs[i-1],
				idx.baseLowers[i], idx.baseUppers[i], docID,
			) {
				return nil, fmt.Errorf("%w: intervals not strictly sorted at %d", ErrCorruptFile, i)
			}
			if _, dup := idx.docLoc[docID]; dup {
				return nil, fmt.Errorf("%w: duplicate docID=%d", ErrCorruptFile, docID)
			}
			idx.docLoc[docID] = packLoc(locKindBase, i)
		}

		words := (nonEmpty + 63) / 64
		idx.baseDeleted = make([]uint64, words)
		idx.rebuildBlocksLocked()
	}

	if emptyCnt > 0 {
		idx.emptyDocIDs = make([]uint64, emptyCnt)
		var prevEmpty uint64
		for i := 0; i < emptyCnt; i++ {
			zz, err := readUvarint(cr)
			if err != nil {
				return nil, fmt.Errorf("%w: read emptyDocID[%d]: %v", ErrCorruptFile, i, err)
			}
			docID := zigzagDeltaDecodeU64(zz, prevEmpty)
			prevEmpty = docID
			if _, dup := idx.docLoc[docID]; dup {
				return nil, fmt.Errorf("%w: duplicate empty docID=%d", ErrCorruptFile, docID)
			}
			idx.emptyDocIDs[i] = docID
			idx.docLoc[docID] = packLoc(locKindEmpty, i)
		}
	}

	crcVal := cr.sum32()
	bodyBytes := uint64(cr.n - bodyStart)

	if err := readAndVerifyVRNGFooter(br, bodyBytes, crcVal); err != nil {
		return nil, err
	}
	return idx, nil
}

// --- Public Persistence API: PartitionedRangeIndex --------------------------

// SaveToFile atomically persists idx in the canonical crash-safe .vrng format
// (temp file -> chmod 0600 -> write -> flush -> fsync -> close -> rename -> dir fsync).
func (idx *PartitionedRangeIndex) SaveToFile(path string) error {
	return atomicWriteFile(path, func(w io.Writer) error {
		_, err := idx.WriteTo(w)
		return err
	})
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

	cw := &countingWriter{w: w}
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
		return cw.n, err
	}

	bodyStart := cw.n
	if err := idx.writeBodyLocked(hw, order); err != nil {
		return cw.n, err
	}
	bodyBytes := uint64(cw.n - bodyStart)
	totalCRC := crcH.Sum32()

	if err := writeVRNGFooter(cw, bodyBytes, totalCRC); err != nil {
		return cw.n, err
	}
	return cw.n, nil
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

	st, err := f.Stat()
	if err != nil {
		return nil, err
	}
	if st.Size() < vrngHeaderSize+vrngFooterSize {
		return nil, fmt.Errorf("%w: file too short (%d bytes)", ErrCorruptFile, st.Size())
	}

	return readPartitionedRangeIndex(bufio.NewReaderSize(f, vrngIOBufSize), st.Size())
}

// ReadPartitionedRangeIndex loads and strictly verifies a PartitionedRangeIndex from r.
func ReadPartitionedRangeIndex(r io.Reader) (*PartitionedRangeIndex, error) {
	return readPartitionedRangeIndex(bufio.NewReaderSize(r, vrngIOBufSize), -1)
}

func readPartitionedRangeIndex(br *bufio.Reader, knownSize int64) (*PartitionedRangeIndex, error) {
	cr := &countingCRCReader{r: br}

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

	bodyStart := cr.n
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
			sharedU, err := readUvarint(cr)
			if err != nil {
				return nil, fmt.Errorf("%w: read shared prefix[%d]: %v", ErrCorruptFile, p, err)
			}
			suffixU, err := readUvarint(cr)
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

			meta, err := readUvarint(cr)
			if err != nil {
				return nil, fmt.Errorf("%w: read part meta[%d]: %v", ErrCorruptFile, p, err)
			}
			count := meta >> 2
			hasEmpty := (meta & (1 << 1)) != 0
			disjoint := (meta & 1) != 0

			var eCount uint64
			if hasEmpty {
				eCount, err = readUvarint(cr)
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
				v, err := readUvarint(cr)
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

				uCode, err := readUvarint(cr)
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
				zz, err := readUvarint(cr)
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
				zz, err := readUvarint(cr)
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

	crcVal := cr.sum32()
	bodyBytes := uint64(cr.n - bodyStart)

	if err := readAndVerifyVRNGFooter(br, bodyBytes, crcVal); err != nil {
		return nil, err
	}
	return idx, nil
}

// --- Fail-Closed Verification API -------------------------------------------

// VerifyFile performs full fail-closed verification of any .vrng sidecar file
// (global or partitioned): validates header magic/version/flags/CRC32C, decodes
// and validates every interval invariant, checks exact body length and EOF,
// and verifies total + footer CRC32C checksums.
func VerifyFile(path string) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()

	st, err := f.Stat()
	if err != nil {
		return err
	}
	if st.Size() < vrngHeaderSize+vrngFooterSize {
		return fmt.Errorf("%w: file too short (%d bytes)", ErrCorruptFile, st.Size())
	}

	br := bufio.NewReaderSize(f, vrngIOBufSize)
	return verifyStream(br, st.Size())
}

// Verify performs full fail-closed verification of a .vrng byte stream.
func Verify(r io.Reader) error {
	return verifyStream(bufio.NewReaderSize(r, vrngIOBufSize), -1)
}

func verifyStream(br *bufio.Reader, knownSize int64) error {
	peek, err := br.Peek(vrngHeaderSize)
	if err != nil {
		return fmt.Errorf("%w: truncated header: %v", ErrCorruptFile, err)
	}
	kind := binary.LittleEndian.Uint32(peek[12:16])
	switch kind {
	case vrngKindGlobal:
		_, err = readRangeIndex(br, knownSize)
		return err
	case vrngKindPartitioned:
		_, err = readPartitionedRangeIndex(br, knownSize)
		return err
	default:
		// Let header reader report magic/version/CRC errors cleanly if header is corrupt.
		cr := &countingCRCReader{r: br}
		if _, hdrErr := readVRNGHeader(cr); hdrErr != nil {
			return hdrErr
		}
		return fmt.Errorf("%w: unknown index kind %d", ErrCorruptFile, kind)
	}
}

// --- Header, Footer, Atomic I/O, and Codec Helpers --------------------------

func writeVRNGHeader(w io.Writer, h vrngHeader) error {
	var buf [vrngHeaderSize]byte
	copy(buf[0:8], vrngHeaderMagic[:])
	binary.LittleEndian.PutUint32(buf[8:12], h.version)
	binary.LittleEndian.PutUint32(buf[12:16], h.kind)
	binary.LittleEndian.PutUint32(buf[16:20], h.flags)
	binary.LittleEndian.PutUint32(buf[20:24], 0)
	binary.LittleEndian.PutUint64(buf[24:32], h.rowCount)
	binary.LittleEndian.PutUint64(buf[32:40], h.nonEmptyCount)
	binary.LittleEndian.PutUint64(buf[40:48], h.emptyCount)
	binary.LittleEndian.PutUint64(buf[48:56], h.partCount)
	hdrCRC := crc32.Checksum(buf[0:56], vrngCRC32CTable)
	binary.LittleEndian.PutUint32(buf[56:60], hdrCRC)
	binary.LittleEndian.PutUint32(buf[60:64], 0)
	_, err := w.Write(buf[:])
	return err
}

func readVRNGHeader(r io.Reader) (vrngHeader, error) {
	var buf [vrngHeaderSize]byte
	if _, err := io.ReadFull(r, buf[:]); err != nil {
		return vrngHeader{}, fmt.Errorf("%w: read header: %v", ErrCorruptFile, err)
	}
	if !bytes.Equal(buf[0:8], vrngHeaderMagic[:]) {
		return vrngHeader{}, fmt.Errorf("%w: bad header magic", ErrCorruptFile)
	}
	wantCRC := binary.LittleEndian.Uint32(buf[56:60])
	gotCRC := crc32.Checksum(buf[0:56], vrngCRC32CTable)
	if gotCRC != wantCRC {
		return vrngHeader{}, fmt.Errorf("%w: header CRC32C mismatch (got %08x want %08x)", ErrCorruptFile, gotCRC, wantCRC)
	}
	if binary.LittleEndian.Uint32(buf[60:64]) != 0 || binary.LittleEndian.Uint32(buf[20:24]) != 0 {
		return vrngHeader{}, fmt.Errorf("%w: non-zero reserved header bytes", ErrCorruptFile)
	}
	ver := binary.LittleEndian.Uint32(buf[8:12])
	if ver != vrngVersion {
		return vrngHeader{}, fmt.Errorf("%w: version=%d", ErrUnsupportedVer, ver)
	}
	flags := binary.LittleEndian.Uint32(buf[16:20])
	if flags != 0 {
		return vrngHeader{}, fmt.Errorf("%w: unknown header flags 0x%x", ErrCorruptFile, flags)
	}
	h := vrngHeader{
		version:       ver,
		kind:          binary.LittleEndian.Uint32(buf[12:16]),
		flags:         flags,
		rowCount:      binary.LittleEndian.Uint64(buf[24:32]),
		nonEmptyCount: binary.LittleEndian.Uint64(buf[32:40]),
		emptyCount:    binary.LittleEndian.Uint64(buf[40:48]),
		partCount:     binary.LittleEndian.Uint64(buf[48:56]),
	}
	if h.nonEmptyCount > h.rowCount || h.rowCount-h.nonEmptyCount != h.emptyCount {
		return vrngHeader{}, fmt.Errorf("%w: rowCount != nonEmptyCount + emptyCount", ErrCorruptFile)
	}
	return h, nil
}

func validateHeaderBounds(h vrngHeader, knownSize int64) error {
	if h.nonEmptyCount > maxDecodedRows32 || h.emptyCount > maxDecodedRows32 || h.partCount > maxDecodedRows32 {
		return fmt.Errorf("%w: entry count exceeds implementation limit", ErrCorruptFile)
	}
	if knownSize >= 0 {
		bodyCap := uint64(knownSize - vrngHeaderSize - vrngFooterSize)
		// Each non-empty row encodes at least 3 varints (3 bytes); each empty row >= 1 byte; each partition >= 3 bytes.
		if h.nonEmptyCount > bodyCap/3 || h.emptyCount > bodyCap || h.partCount > bodyCap/3 {
			return fmt.Errorf("%w: header counts exceed file size (%d bytes)", ErrCorruptFile, knownSize)
		}
	}
	return nil
}

func writeVRNGFooter(w io.Writer, bodyBytes uint64, totalCRC uint32) error {
	var buf [vrngFooterSize]byte
	binary.LittleEndian.PutUint64(buf[0:8], bodyBytes)
	binary.LittleEndian.PutUint32(buf[8:12], totalCRC)
	copy(buf[16:24], vrngFooterMagic[:])
	binary.LittleEndian.PutUint32(buf[24:28], 0)

	fCRC := crc32.New(vrngCRC32CTable)
	_, _ = fCRC.Write(buf[0:12])
	_, _ = fCRC.Write(buf[16:28])
	binary.LittleEndian.PutUint32(buf[12:16], fCRC.Sum32())

	_, err := w.Write(buf[:])
	return err
}

func readAndVerifyVRNGFooter(br *bufio.Reader, gotBodyBytes uint64, gotTotalCRC uint32) error {
	var buf [vrngFooterSize]byte
	if _, err := io.ReadFull(br, buf[:]); err != nil {
		return fmt.Errorf("%w: truncated footer: %v", ErrCorruptFile, err)
	}
	if !bytes.Equal(buf[16:24], vrngFooterMagic[:]) {
		return fmt.Errorf("%w: bad footer magic", ErrCorruptFile)
	}
	if binary.LittleEndian.Uint32(buf[24:28]) != 0 {
		return fmt.Errorf("%w: non-zero reserved footer bytes", ErrCorruptFile)
	}
	fCRC := crc32.New(vrngCRC32CTable)
	_, _ = fCRC.Write(buf[0:12])
	_, _ = fCRC.Write(buf[16:28])
	wantFooterCRC := binary.LittleEndian.Uint32(buf[12:16])
	if fCRC.Sum32() != wantFooterCRC {
		return fmt.Errorf("%w: footer CRC32C mismatch", ErrCorruptFile)
	}
	wantBodyBytes := binary.LittleEndian.Uint64(buf[0:8])
	if gotBodyBytes != wantBodyBytes {
		return fmt.Errorf("%w: body byte length mismatch (got %d want %d)", ErrCorruptFile, gotBodyBytes, wantBodyBytes)
	}
	wantTotalCRC := binary.LittleEndian.Uint32(buf[8:12])
	if gotTotalCRC != wantTotalCRC {
		return fmt.Errorf("%w: body CRC32C mismatch (got %08x want %08x)", ErrCorruptFile, gotTotalCRC, wantTotalCRC)
	}
	// Fail closed on trailing garbage bytes after footer.
	var extra [1]byte
	n, err := br.Read(extra[:])
	if n > 0 || (err != nil && !errors.Is(err, io.EOF)) {
		return fmt.Errorf("%w: unexpected trailing bytes after footer", ErrCorruptFile)
	}
	return nil
}

func atomicWriteFile(path string, fn func(w io.Writer) error) error {
	dir := filepath.Dir(path)
	tmp, err := os.CreateTemp(dir, ".vrng-*.tmp")
	if err != nil {
		return fmt.Errorf("rangeidx: create temp file: %w", err)
	}
	tmpPath := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()

	if err := tmp.Chmod(0o600); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("rangeidx: chmod temp file: %w", err)
	}

	bw := bufio.NewWriterSize(tmp, vrngIOBufSize)
	if err := fn(bw); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := bw.Flush(); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("rangeidx: flush temp file: %w", err)
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("rangeidx: fsync temp file: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("rangeidx: close temp file: %w", err)
	}
	if err := os.Rename(tmpPath, path); err != nil {
		return fmt.Errorf("rangeidx: atomic rename: %w", err)
	}
	cleanup = false

	if err := syncDir(dir); err != nil {
		return fmt.Errorf("rangeidx: fsync directory: %w", err)
	}
	return nil
}

func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	syncErr := d.Sync()
	closeErr := d.Close()
	if syncErr != nil {
		return syncErr
	}
	return closeErr
}

// --- Lossless Varint & Span Codecs ------------------------------------------

func encodeUpper(lower, upper int32) uint64 {
	if upper == PosInfDay {
		return 0
	}
	if lower == NegInfDay {
		return zigzagEncode32(upper) + 1
	}
	return uint64(int64(upper) - int64(lower))
}

func decodeUpper(lower int32, code uint64) (int32, bool) {
	if code == 0 {
		return PosInfDay, true
	}
	if lower == NegInfDay {
		u, ok := zigzagDecode32(code - 1)
		if !ok || u <= NegInfDay || u >= PosInfDay {
			return 0, false
		}
		return u, true
	}
	if code > math.MaxUint32 {
		return 0, false
	}
	u64 := int64(lower) + int64(code)
	if u64 <= int64(lower) || u64 >= int64(PosInfDay) {
		return 0, false
	}
	return int32(u64), true
}

func zigzagEncode64(v int64) uint64 {
	return (uint64(v) << 1) ^ uint64(v>>63)
}

func zigzagDecode64(u uint64) int64 {
	return int64((u >> 1) ^ -(u & 1))
}

func zigzagEncode32(v int32) uint64 {
	return uint64((uint32(v) << 1) ^ uint32(v>>31))
}

func zigzagDecode32(u uint64) (int32, bool) {
	if u > math.MaxUint32 {
		return 0, false
	}
	v := uint32(u)
	return int32((v >> 1) ^ -(v & 1)), true
}

func zigzagDeltaEncodeU64(cur, prev uint64) uint64 {
	return zigzagEncode64(int64(cur - prev))
}

func zigzagDeltaDecodeU64(zz, prev uint64) uint64 {
	return prev + uint64(zigzagDecode64(zz))
}

func commonPrefixLen(a, b []byte) int {
	n := len(a)
	if len(b) < n {
		n = len(b)
	}
	i := 0
	for i < n && a[i] == b[i] {
		i++
	}
	return i
}

// --- Buffered Streaming Helpers ---------------------------------------------

type countingWriter struct {
	w io.Writer
	n int64
}

func (c *countingWriter) Write(p []byte) (int, error) {
	n, err := c.w.Write(p)
	c.n += int64(n)
	return n, err
}

type crcWriter struct {
	w   io.Writer
	crc hash.Hash32
}

func (c *crcWriter) Write(p []byte) (int, error) {
	n, err := c.w.Write(p)
	if n > 0 {
		_, _ = c.crc.Write(p[:n])
	}
	return n, err
}

type countingCRCReader struct {
	r      *bufio.Reader
	crc    uint32
	n      int64
	crcBuf [256]byte
	crcLen int
}

func (c *countingCRCReader) flushCRC() {
	if c.crcLen > 0 {
		c.crc = crc32.Update(c.crc, vrngCRC32CTable, c.crcBuf[:c.crcLen])
		c.crcLen = 0
	}
}

func (c *countingCRCReader) sum32() uint32 {
	c.flushCRC()
	return c.crc
}

func (c *countingCRCReader) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	if n > 0 {
		c.flushCRC()
		c.crc = crc32.Update(c.crc, vrngCRC32CTable, p[:n])
		c.n += int64(n)
	}
	return n, err
}

func (c *countingCRCReader) ReadByte() (byte, error) {
	b, err := c.r.ReadByte()
	if err != nil {
		return 0, err
	}
	c.crcBuf[c.crcLen] = b
	c.crcLen++
	if c.crcLen == len(c.crcBuf) {
		c.crc = crc32.Update(c.crc, vrngCRC32CTable, c.crcBuf[:])
		c.crcLen = 0
	}
	c.n++
	return b, nil
}

func readUvarint(r *countingCRCReader) (uint64, error) {
	return binary.ReadUvarint(r)
}

type chunkBuf struct {
	w   io.Writer
	buf []byte
}

func newChunkBuf(w io.Writer) *chunkBuf {
	return &chunkBuf{w: w, buf: make([]byte, 0, 64<<10)}
}

func (b *chunkBuf) putUvarint(v uint64) error {
	if cap(b.buf)-len(b.buf) < binary.MaxVarintLen64 {
		if err := b.flush(); err != nil {
			return err
		}
	}
	b.buf = binary.AppendUvarint(b.buf, v)
	return nil
}

func (b *chunkBuf) putBytes(p []byte) error {
	if len(p) == 0 {
		return nil
	}
	if len(p) > cap(b.buf)-len(b.buf) {
		if err := b.flush(); err != nil {
			return err
		}
		if len(p) >= cap(b.buf) {
			_, err := b.w.Write(p)
			return err
		}
	}
	b.buf = append(b.buf, p...)
	return nil
}

func (b *chunkBuf) flush() error {
	if len(b.buf) == 0 {
		return nil
	}
	_, err := b.w.Write(b.buf)
	b.buf = b.buf[:0]
	return err
}
