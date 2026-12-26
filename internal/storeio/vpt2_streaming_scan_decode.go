package storeio

import (
	"encoding/binary"
	"hash/crc32"
	"math"
)

type VPT2DecodedColumn struct {
	Col      int
	Kind     VPK1ColKind
	Valid    []bool
	AllValid bool
	Ints     []int64
	Floats   []float64
	Bools    []bool
	StrOffs  []uint32
	StrData  []byte
}

// StringAt returns the zero-copy string slice for row r inside a decoded string column.
func (c *VPT2DecodedColumn) StringAt(r int) []byte {
	return c.StrData[c.StrOffs[r]:c.StrOffs[r+1]]
}

// VPT2LeafBatch is passed to the Scan callback for each surviving leaf.
// Slices remain valid only until the callback returns.
type VPT2LeafBatch struct {
	LeafIdx     int
	Rows        int
	AllMatch    bool     // true when every row in [0, Rows) matched Pred
	MatchedRows []uint32 // sorted matching row indices when !AllMatch && pred active
	Cols        []VPT2DecodedColumn
}

// VPT2ScanScratch holds reusable pointer-free buffers for one scan slot.
type VPT2ScanScratch struct {
	batch      VPT2LeafBatch
	rawBuf     []byte
	bankBuf    []byte
	bwv1Hdr    [vpt2DSBWV1HdrLen]byte
	rowState   []uint8
	matched    []uint32
	cols       []VPT2DecodedColumn
	colByIndex []int
	projCols   []int
	normProj   []int
	seenCols   []bool
	ranges     []vpt2ReadRange
	allocBytes int
}

type vpt2ReadRange struct {
	startOff uint64
	endOff   uint64
	firstCol int // index into projCols
	lastCol  int // inclusive index into projCols
	bufOff   int
}

func (sc *VPT2ScanScratch) ensureBuf(b []byte, need int) []byte {
	if cap(b) < need {
		sc.allocBytes += need - cap(b)
		return make([]byte, need)
	}
	return b[:need]
}

func (sc *VPT2ScanScratch) prepareCols(d *VPT2Dataset, projCols []int, leafRows int) {
	if len(sc.colByIndex) != d.colCount {
		sc.colByIndex = make([]int, d.colCount)
	}
	for i := range sc.colByIndex {
		sc.colByIndex[i] = -1
	}
	if cap(sc.projCols) < len(projCols) {
		sc.projCols = make([]int, len(projCols))
	} else {
		sc.projCols = sc.projCols[:len(projCols)]
	}
	copy(sc.projCols, projCols)
	if cap(sc.cols) < len(projCols) {
		sc.cols = make([]VPT2DecodedColumn, len(projCols))
	} else {
		sc.cols = sc.cols[:len(projCols)]
	}
	for i, c := range projCols {
		sc.colByIndex[c] = i
		dc := &sc.cols[i]
		dc.Col = c
		dc.Kind = d.colKinds[c]
		if cap(dc.Valid) < leafRows {
			sc.allocBytes += leafRows - cap(dc.Valid)
			dc.Valid = make([]bool, leafRows)
		}
		switch dc.Kind {
		case VPK1Int64:
			if cap(dc.Ints) < leafRows {
				sc.allocBytes += (leafRows - cap(dc.Ints)) * 8
				dc.Ints = make([]int64, leafRows)
			}
		case VPK1Float64:
			if cap(dc.Floats) < leafRows {
				sc.allocBytes += (leafRows - cap(dc.Floats)) * 8
				dc.Floats = make([]float64, leafRows)
			}
		case VPK1Bool:
			if cap(dc.Bools) < leafRows {
				sc.allocBytes += leafRows - cap(dc.Bools)
				dc.Bools = make([]bool, leafRows)
			}
		case VPK1String:
			if cap(dc.StrOffs) < leafRows+1 {
				sc.allocBytes += (leafRows + 1 - cap(dc.StrOffs)) * 4
				dc.StrOffs = make([]uint32, leafRows+1)
			}
		}
	}
	if cap(sc.rowState) < leafRows {
		sc.allocBytes += leafRows - cap(sc.rowState)
		sc.rowState = make([]uint8, leafRows)
	}
	if cap(sc.matched) < leafRows {
		sc.allocBytes += (leafRows - cap(sc.matched)) * 4
		sc.matched = make([]uint32, leafRows)
	}
}

func (sc *VPT2ScanScratch) trackedBytes() int {
	total := cap(sc.rawBuf) + cap(sc.bankBuf) + cap(sc.rowState) + cap(sc.matched)*4
	for i := range sc.cols {
		c := &sc.cols[i]
		total += cap(c.Valid) + cap(c.Ints)*8 + cap(c.Floats)*8 + cap(c.Bools) + cap(c.StrOffs)*4 + cap(c.StrData)
	}
	return total
}

func (d *VPT2Dataset) evalBWV1EarlyStop(
	leaf, col int,
	op BWV1Op,
	lo, hi int64,
	sc *VPT2ScanScratch,
) (allMatch bool, matchCount int, banksRead, banksSkipped, bytesRead, readCalls int64, err error) {
	chunkOff, chunkLen := d.chunkSpan(leaf, col)
	if chunkLen < vpt2DSBWV1HdrLen {
		return false, 0, 0, 0, 0, 0, ErrVPT2DSCorrupt
	}
	if err = readAtExact(d.r, sc.bwv1Hdr[:], int64(chunkOff)); err != nil {
		return false, 0, 0, 0, 0, 0, ErrVPT2DSCorrupt
	}
	bytesRead += vpt2DSBWV1HdrLen
	readCalls++
	hdr := sc.bwv1Hdr[:]
	if hdr[0] != VPK1EncIntBWV1 || hdr[1]&vpt2DSChunkBWV1 == 0 || hdr[1]&vpt2DSChunkAllValid == 0 || hdr[3] != 0 {
		return false, 0, 0, 0, bytesRead, readCalls, ErrVPT2DSCorrupt
	}
	switch op {
	case BWV1OpEq, BWV1OpGT, BWV1OpGE, BWV1OpLT, BWV1OpLE, BWV1OpBetween:
	default:
		return false, 0, 0, 0, bytesRead, readCalls, ErrVPT2DSCorrupt
	}
	firstDiff := int(hdr[2])
	minKey := binary.LittleEndian.Uint64(hdr[4:12])
	maxKey := binary.LittleEndian.Uint64(hdr[12:20])
	count := int(binary.LittleEndian.Uint32(hdr[20:24]))
	rows := int(d.dir[leaf].rowCount)
	if firstDiff > 8 || minKey > maxKey || count != rows {
		return false, 0, 0, 0, bytesRead, readCalls, ErrVPT2DSCorrupt
	}
	stored := 8 - firstDiff
	if uint64(vpt2DSBWV1HdrLen)+uint64(stored)*uint64(rows+vpt2DSChunkCRCLen) != uint64(chunkLen) {
		return false, 0, 0, 0, bytesRead, readCalls, ErrVPT2DSCorrupt
	}

	colView := BWV1Column{count: count, signed: true, firstDiff: firstDiff, minKey: minKey, maxKey: maxKey}
	loK := uint64(lo) ^ (1 << 63)
	hiK := uint64(hi) ^ (1 << 63)
	switch colView.zoneCheck(op, loK, hiK) {
	case -1:
		return false, 0, 0, int64(stored), bytesRead, readCalls, nil
	case 1:
		return true, rows, 0, int64(stored), bytesRead, readCalls, nil
	}

	loB := bwv1KeyBytes(loK)
	hiB := bwv1KeyBytes(hiK)
	state := sc.rowState[:rows]
	clear(state)
	undecided := rows
	matched := 0
	bankNeed := rows + vpt2DSChunkCRCLen
	sc.bankBuf = sc.ensureBuf(sc.bankBuf, bankNeed)

	for b := firstDiff; b < 8 && undecided > 0; b++ {
		bankOff := chunkOff + uint64(vpt2DSBWV1HdrLen) + uint64(b-firstDiff)*uint64(bankNeed)
		if err = readAtExact(d.r, sc.bankBuf[:bankNeed], int64(bankOff)); err != nil {
			return false, 0, banksRead, int64(8 - b), bytesRead, readCalls, ErrVPT2DSCorrupt
		}
		bytesRead += int64(bankNeed)
		readCalls++
		banksRead++
		bank := sc.bankBuf[:rows]
		wantCRC := binary.LittleEndian.Uint32(sc.bankBuf[rows:bankNeed])
		if crc32.Checksum(bank, vpt2DSCRCTable) != wantCRC {
			return false, 0, banksRead, int64(8 - 1 - b), bytesRead, readCalls, ErrVPT2DSCorrupt
		}
		isLast := b == 7
		lb := loB[b]
		hb := hiB[b]
		switch op {
		case BWV1OpEq:
			for r := range rows {
				if state[r] != vpt2DSRowUndecided {
					continue
				}
				if bank[r] != lb {
					state[r] = vpt2DSRowReject
					undecided--
				} else if isLast {
					state[r] = vpt2DSRowMatch
					undecided--
					matched++
				}
			}
		case BWV1OpGT:
			for r := range rows {
				if state[r] != vpt2DSRowUndecided {
					continue
				}
				v := bank[r]
				if v > lb {
					state[r] = vpt2DSRowMatch
					undecided--
					matched++
				} else if v < lb || isLast {
					state[r] = vpt2DSRowReject
					undecided--
				}
			}
		case BWV1OpGE:
			for r := range rows {
				if state[r] != vpt2DSRowUndecided {
					continue
				}
				v := bank[r]
				if v > lb || (isLast && v == lb) {
					state[r] = vpt2DSRowMatch
					undecided--
					matched++
				} else if v < lb {
					state[r] = vpt2DSRowReject
					undecided--
				}
			}
		case BWV1OpLT:
			for r := range rows {
				if state[r] != vpt2DSRowUndecided {
					continue
				}
				v := bank[r]
				if v < lb {
					state[r] = vpt2DSRowMatch
					undecided--
					matched++
				} else if v > lb || isLast {
					state[r] = vpt2DSRowReject
					undecided--
				}
			}
		case BWV1OpLE:
			for r := range rows {
				if state[r] != vpt2DSRowUndecided {
					continue
				}
				v := bank[r]
				if v < lb || (isLast && v == lb) {
					state[r] = vpt2DSRowMatch
					undecided--
					matched++
				} else if v > lb {
					state[r] = vpt2DSRowReject
					undecided--
				}
			}
		case BWV1OpBetween:
			// Exact two-state tracking requires lo/hi equality refinement; fall back
			// cleanly by reading remaining banks and marking exact match.
			if b == firstDiff {
				// Use simple exact check only on full bank slice? Better: track lo/hi
				// directly using compact flags in state (bit2=loTight, bit3=hiTight).
				const (
					undecidedLo = 1 << 2
					undecidedHi = 1 << 3
				)
				for r := range rows {
					v := bank[r]
					if v < lb || v > hb {
						state[r] = vpt2DSRowReject
						undecided--
					} else {
						lt := v == lb
						ht := v == hb
						if (!lt && !ht) || isLast {
							state[r] = vpt2DSRowMatch
							undecided--
							matched++
						} else {
							st := uint8(0)
							if lt {
								st |= undecidedLo
							}
							if ht {
								st |= undecidedHi
							}
							state[r] = st | 0x80 // marker for active between-state
						}
					}
				}
			} else {
				const (
					undecidedLo = 1 << 2
					undecidedHi = 1 << 3
				)
				for r := range rows {
					st := state[r]
					if st&0x80 == 0 {
						continue
					}
					v := bank[r]
					lt := st&undecidedLo != 0
					ht := st&undecidedHi != 0
					if (lt && v < lb) || (ht && v > hb) {
						state[r] = vpt2DSRowReject
						undecided--
						continue
					}
					nlt := lt && v == lb
					nht := ht && v == hb
					if (!nlt && !nht) || isLast {
						state[r] = vpt2DSRowMatch
						undecided--
						matched++
					} else {
						ns := uint8(0x80)
						if nlt {
							ns |= undecidedLo
						}
						if nht {
							ns |= undecidedHi
						}
						state[r] = ns
					}
				}
			}
		}
	}
	banksSkipped = int64(stored) - banksRead
	if banksSkipped < 0 {
		banksSkipped = 0
	}
	if matched > 0 && matched < rows {
		out := sc.matched[:0]
		for r := range rows {
			if state[r] == vpt2DSRowMatch {
				out = append(out, uint32(r))
			}
		}
		sc.matched = out
	}
	return matched == rows, matched, banksRead, banksSkipped, bytesRead, readCalls, nil
}

// ScanLeafInto reads and CRC32C-validates ONLY the projected columns for one
// leaf into sc, evaluating any BWV1 pushdown predicate bank-by-bank first.
// Executes with 0 B/op, 0 allocs/op warm when sc is reused.
func (d *VPT2Dataset) ScanLeafInto(
	leaf int,
	projCols []int,
	pred VPT2Pred,
	sc *VPT2ScanScratch,
) (batch VPT2LeafBatch, prunedBWV1 bool, bytesRead, readCalls, banksRead, banksSkipped int64, err error) {
	if leaf < 0 || leaf >= d.leafCount || sc == nil {
		return batch, false, 0, 0, 0, 0, ErrVPT2DSInvalidInput
	}
	if pred.Kind != VPT2PredNone && (pred.Col < 0 || pred.Col >= d.colCount) {
		return batch, false, 0, 0, 0, 0, ErrVPT2DSInvalidInput
	}
	for _, c := range projCols {
		if c < 0 || c >= d.colCount {
			return batch, false, 0, 0, 0, 0, ErrVPT2DSInvalidInput
		}
	}
	rows := int(d.dir[leaf].rowCount)
	sc.prepareCols(d, projCols, d.leafRows)

	allMatch := true
	hasPred := pred.Kind != VPT2PredNone
	if hasPred && pred.Kind == VPT2PredBWV1 &&
		d.chunkFlags[leaf*d.colCount+pred.Col]&vpt2DSChunkBWV1 != 0 {
		var mc int
		allMatch, mc, banksRead, banksSkipped, bytesRead, readCalls, err = d.evalBWV1EarlyStop(leaf, pred.Col, pred.Op, pred.Lo, pred.Hi, sc)
		if err != nil {
			return batch, false, bytesRead, readCalls, banksRead, banksSkipped, err
		}
		if mc == 0 {
			return batch, true, bytesRead, readCalls, banksRead, banksSkipped, nil
		}
		hasPred = !allMatch
	}

	// Build coalesced contiguous byte ranges for strictly projected columns.
	ranges := sc.ranges[:0]
	totalBuf := 0
	base := leaf * d.colCount
	var curOff uint64 = d.dir[leaf].leafOff
	colCursor := 0
	for i, c := range projCols {
		for colCursor < c {
			curOff += uint64(d.chunkLens[base+colCursor])
			colCursor++
		}
		cLen := uint64(d.chunkLens[base+c])
		if len(ranges) > 0 && curOff == ranges[len(ranges)-1].endOff {
			ranges[len(ranges)-1].endOff = curOff + cLen
			ranges[len(ranges)-1].lastCol = i
		} else {
			ranges = append(ranges, vpt2ReadRange{
				startOff: curOff,
				endOff:   curOff + cLen,
				firstCol: i,
				lastCol:  i,
				bufOff:   totalBuf,
			})
		}
		totalBuf += int(cLen)
		curOff += cLen
		colCursor = c + 1
	}
	sc.ranges = ranges

	if totalBuf > 0 {
		sc.rawBuf = sc.ensureBuf(sc.rawBuf, totalBuf)
		for i := range ranges {
			rg := &ranges[i]
			rLen := int(rg.endOff - rg.startOff)
			if err = readAtExact(d.r, sc.rawBuf[rg.bufOff:rg.bufOff+rLen], int64(rg.startOff)); err != nil {
				return batch, false, bytesRead, readCalls, banksRead, banksSkipped, ErrVPT2DSCorrupt
			}
			bytesRead += int64(rLen)
			readCalls++
		}
		// Decode each projected column directly from its coalesced slice.
		for i := range ranges {
			rg := &ranges[i]
			pos := rg.bufOff
			for pi := rg.firstCol; pi <= rg.lastCol; pi++ {
				c := projCols[pi]
				cLen := int(d.chunkLens[base+c])
				if err = d.decodeColumnChunk(sc.rawBuf[pos:pos+cLen], rows, &sc.cols[pi]); err != nil {
					return batch, false, bytesRead, readCalls, banksRead, banksSkipped, err
				}
				pos += cLen
			}
		}
	}

	// If a predicate targets a projected non-BWV1 column, refine matches in-place.
	if hasPred {
		if slotIdx := sc.colByIndex[pred.Col]; slotIdx >= 0 && sc.cols[slotIdx].Kind == VPK1Int64 {
			dc := &sc.cols[slotIdx]
			out := sc.matched[:0]
			for r := range rows {
				if !dc.AllValid && !dc.Valid[r] {
					continue
				}
				v := dc.Ints[r]
				ok := false
				switch pred.Kind {
				case VPT2PredIntEq:
					ok = v == pred.Lo
				case VPT2PredIntRange:
					ok = v >= pred.Lo && v <= pred.Hi
				case VPT2PredIntOrder:
					switch pred.OrderOp {
					case UnifiedIntegerGreater:
						ok = v > pred.Lo
					case UnifiedIntegerGreaterEqual:
						ok = v >= pred.Lo
					case UnifiedIntegerLess:
						ok = v < pred.Lo
					case UnifiedIntegerLessEqual:
						ok = v <= pred.Lo
					}
				case VPT2PredBWV1:
					switch pred.Op {
					case BWV1OpEq:
						ok = v == pred.Lo
					case BWV1OpGT:
						ok = v > pred.Lo
					case BWV1OpGE:
						ok = v >= pred.Lo
					case BWV1OpLT:
						ok = v < pred.Lo
					case BWV1OpLE:
						ok = v <= pred.Lo
					case BWV1OpBetween:
						ok = v >= pred.Lo && v <= pred.Hi
					}
				}
				if ok {
					out = append(out, uint32(r))
				}
			}
			sc.matched = out
			allMatch = len(out) == rows
		}
	}

	batch = VPT2LeafBatch{
		LeafIdx:  leaf,
		Rows:     rows,
		AllMatch: allMatch,
		Cols:     sc.cols,
	}
	if !allMatch {
		batch.MatchedRows = sc.matched
	}
	return batch, false, bytesRead, readCalls, banksRead, banksSkipped, nil
}

func (d *VPT2Dataset) decodeColumnChunk(chunk []byte, rows int, dc *VPT2DecodedColumn) error {
	if len(chunk) < 4 {
		return ErrVPT2DSCorrupt
	}
	enc := chunk[0]
	flags := chunk[1]
	allValid := flags&vpt2DSChunkAllValid != 0
	dc.AllValid = allValid
	nullBytes := 0
	if !allValid {
		nullBytes = (rows + 7) / 8
	}

	// BWV1 chunks have independent per-bank CRC32C trailers.
	if enc == VPK1EncIntBWV1 {
		if dc.Kind != VPK1Int64 || !allValid || len(chunk) < vpt2DSBWV1HdrLen || chunk[3] != 0 {
			return ErrVPT2DSCorrupt
		}
		firstDiff := int(chunk[2])
		minKey := binary.LittleEndian.Uint64(chunk[4:12])
		maxKey := binary.LittleEndian.Uint64(chunk[12:20])
		count := int(binary.LittleEndian.Uint32(chunk[20:24]))
		if firstDiff > 8 || minKey > maxKey || count != rows {
			return ErrVPT2DSCorrupt
		}
		stored := 8 - firstDiff
		bankStride := rows + vpt2DSChunkCRCLen
		if vpt2DSBWV1HdrLen+stored*bankStride != len(chunk) {
			return ErrVPT2DSCorrupt
		}
		ints := dc.Ints[:rows]
		for r := range rows {
			ints[r] = int64(minKey)
		}
		off := vpt2DSBWV1HdrLen
		for b := firstDiff; b < 8; b++ {
			bank := chunk[off : off+rows]
			wantCRC := binary.LittleEndian.Uint32(chunk[off+rows : off+bankStride])
			if crc32.Checksum(bank, vpt2DSCRCTable) != wantCRC {
				return ErrVPT2DSCorrupt
			}
			shift := uint((7 - b) * 8)
			mask := ^(uint64(0xff) << shift)
			for r := range rows {
				k := (uint64(ints[r]) & mask) | (uint64(bank[r]) << shift)
				ints[r] = int64(k)
			}
			off += bankStride
		}
		for r := range rows {
			ints[r] = int64(uint64(ints[r]) ^ (1 << 63))
		}
		dc.Ints = ints
		return nil
	}

	// All other chunk encodings end with a single chunk Castagnoli CRC32C trailer.
	if len(chunk) < 4+vpt2DSChunkCRCLen {
		return ErrVPT2DSCorrupt
	}
	body := chunk[:len(chunk)-vpt2DSChunkCRCLen]
	wantCRC := binary.LittleEndian.Uint32(chunk[len(body):])
	if crc32.Checksum(body, vpt2DSCRCTable) != wantCRC {
		return ErrVPT2DSCorrupt
	}

	readNulls := func(pos int) (int, error) {
		if allValid {
			return pos, nil
		}
		if pos+nullBytes > len(body) {
			return 0, ErrVPT2DSCorrupt
		}
		bmp := body[pos : pos+nullBytes]
		valid := dc.Valid[:rows]
		for r := range rows {
			valid[r] = bmp[r>>3]&(1<<(uint(r)&7)) != 0
		}
		dc.Valid = valid
		return pos + nullBytes, nil
	}

	switch dc.Kind {
	case VPK1Int64:
		if len(body) < 12 {
			return ErrVPT2DSCorrupt
		}
		baseU := binary.LittleEndian.Uint64(body[4:12])
		pos, err := readNulls(12)
		if err != nil {
			return err
		}
		ints := dc.Ints[:rows]
		pay := body[pos:]
		switch enc {
		case VPK1EncIntConst:
			if len(pay) != 0 {
				return ErrVPT2DSCorrupt
			}
			bv := int64(baseU)
			for r := range rows {
				ints[r] = bv
			}
		case VPK1EncIntU8:
			if len(pay) != rows {
				return ErrVPT2DSCorrupt
			}
			for r := range rows {
				ints[r] = int64(baseU + uint64(pay[r]))
			}
		case VPK1EncIntU16:
			if len(pay) != rows*2 {
				return ErrVPT2DSCorrupt
			}
			for r := range rows {
				ints[r] = int64(baseU + uint64(binary.LittleEndian.Uint16(pay[r*2:])))
			}
		case VPK1EncIntU32:
			if len(pay) != rows*4 {
				return ErrVPT2DSCorrupt
			}
			for r := range rows {
				ints[r] = int64(baseU + uint64(binary.LittleEndian.Uint32(pay[r*4:])))
			}
		case VPK1EncIntU64:
			if len(pay) != rows*8 {
				return ErrVPT2DSCorrupt
			}
			for r := range rows {
				ints[r] = int64(baseU + binary.LittleEndian.Uint64(pay[r*8:]))
			}
		default:
			return ErrVPT2DSCorrupt
		}
		dc.Ints = ints
		return nil

	case VPK1Float64:
		if enc == VPK1EncFloatConst {
			if len(body) < 12 {
				return ErrVPT2DSCorrupt
			}
			bits := binary.LittleEndian.Uint64(body[4:12])
			pos, err := readNulls(12)
			if err != nil || pos != len(body) {
				return ErrVPT2DSCorrupt
			}
			fv := math.Float64frombits(bits)
			floats := dc.Floats[:rows]
			for r := range rows {
				floats[r] = fv
			}
			dc.Floats = floats
			return nil
		}
		if enc != VPK1EncFloatRaw {
			return ErrVPT2DSCorrupt
		}
		pos, err := readNulls(4)
		if err != nil || len(body)-pos != rows*8 {
			return ErrVPT2DSCorrupt
		}
		pay := body[pos:]
		floats := dc.Floats[:rows]
		for r := range rows {
			floats[r] = math.Float64frombits(binary.LittleEndian.Uint64(pay[r*8:]))
		}
		dc.Floats = floats
		return nil

	case VPK1Bool:
		if enc != VPK1EncBoolBitset {
			return ErrVPT2DSCorrupt
		}
		pos, err := readNulls(4)
		nBytes := (rows + 7) / 8
		if err != nil || len(body)-pos != nBytes {
			return ErrVPT2DSCorrupt
		}
		bmp := body[pos : pos+nBytes]
		bools := dc.Bools[:rows]
		for r := range rows {
			bools[r] = bmp[r>>3]&(1<<(uint(r)&7)) != 0
		}
		dc.Bools = bools
		return nil

	case VPK1String:
		pos, err := readNulls(4)
		if err != nil {
			return err
		}
		switch enc {
		case VPK1EncStrRaw:
			offBytes := (rows + 1) * 4
			if len(body)-pos < offBytes {
				return ErrVPT2DSCorrupt
			}
			offsRaw := body[pos : pos+offBytes]
			data := body[pos+offBytes:]
			offs := dc.StrOffs[:rows+1]
			prev := binary.LittleEndian.Uint32(offsRaw[0:4])
			if prev != 0 {
				return ErrVPT2DSCorrupt
			}
			offs[0] = 0
			for r := 1; r <= rows; r++ {
				cur := binary.LittleEndian.Uint32(offsRaw[r*4:])
				if cur < prev || int(cur) > len(data) {
					return ErrVPT2DSCorrupt
				}
				offs[r] = cur
				prev = cur
			}
			dc.StrOffs = offs
			dc.StrData = data
			return nil

		case VPK1EncStrSharedFSST:
			if d.dict == nil || len(body)-pos < 4+(rows+1)*4 {
				return ErrVPT2DSCorrupt
			}
			rawTotalU := binary.LittleEndian.Uint32(body[pos : pos+4])
			pos += 4
			offBytes := (rows + 1) * 4
			offsRaw := body[pos : pos+offBytes]
			comp := body[pos+offBytes:]
			// FSST symbols are at most 8 bytes each, so rawTotal cannot exceed 8*len(comp).
			if uint64(rawTotalU) > uint64(len(comp))*8 {
				return ErrVPT2DSCorrupt
			}
			rawTotal := int(rawTotalU)
			if cap(dc.StrData) < rawTotal {
				dc.StrData = make([]byte, rawTotal)
			}
			out := dc.StrData[:0]
			offs := dc.StrOffs[:rows+1]
			prev := binary.LittleEndian.Uint32(offsRaw[0:4])
			if prev != 0 {
				return ErrVPT2DSCorrupt
			}
			offs[0] = 0
			for r := 1; r <= rows; r++ {
				cur := binary.LittleEndian.Uint32(offsRaw[r*4:])
				if cur < prev || int(cur) > len(comp) {
					return ErrVPT2DSCorrupt
				}
				out = d.dict.dec.decode(out, comp[prev:cur])
				if len(out) > rawTotal {
					return ErrVPT2DSCorrupt
				}
				offs[r] = uint32(len(out))
				prev = cur
			}
			dc.StrOffs = offs
			dc.StrData = out
			return nil
		default:
			return ErrVPT2DSCorrupt
		}
	default:
		return ErrVPT2DSCorrupt
	}
}
