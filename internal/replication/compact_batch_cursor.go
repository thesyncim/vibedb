package replication

import (
	"crypto/sha256"
	"encoding/binary"
	"hash"
	"hash/crc32"

	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/memlife"
)

// Each template hole keeps its static offset and decoding state together.
// The integer stream starts at the encoded base and consumes a delta only
// after the first row that uses this hole.
type rmbHoleSpec struct {
	prevInt   int64
	constOff  uint32
	constLen  uint32
	position  uint16
	dictStart uint16
	dictCount uint8
	kind      uint8
	seenInt   bool
}

// CompactBatchCursor streams mutations one row at a time directly out of an
// RMB1 wire/WAL buffer with O(1) bounded scratch memory and zero heap
// allocations warm.
type CompactBatchCursor struct {
	// MaxRows bounds decoded rows (defaults to MaxMutations when zero).
	MaxRows int

	body        []byte
	mode        uint8
	flags       uint8
	rows        int
	rowIdx      int
	allSingle   bool
	keyMode     uint8
	keyPrefix   []byte
	keyPadWidth uint8
	keyPrev     int64
	keyPos      int
	metaMode    uint8
	metaConst   MutationKind
	metaPos     int
	auxPos      int
	valPos      int
	tmplCount   int
	templates   [rmbMaxTemplates]rmbTemplateDef
	holes       [rmbMaxTemplates * rmbMaxHoles]rmbHoleSpec
	dictEntries []rmbBytesSpan

	// VCR1 auto-dispatch state (zero allocs warm).
	isVCR1     bool
	vcrBatch   VCRBatchView
	vcrScratch VCRScratch
	vcrKeyMode bool
	vcrKeyPad  uint8
	vcrValJSON bool
	vcrSegs    []rmbBytesSpan
	vcrSegData []byte
}

// Open validates the RMB1 or VCR1 header, Castagnoli CRC32C, key/meta/aux
// headers, and descriptors, positioning the cursor at row 0. Returns the
// trailing bytes after the frame. Fails closed on any corruption or truncation.
func (c *CompactBatchCursor) Open(src []byte) ([]byte, error) {
	maxRows := compactRowLimit(c.MaxRows)
	if len(src) >= 4 && src[0] == vcrMagic0 && src[1] == vcrMagic1 && src[2] == vcrMagic2 && src[3] == vcrMagic3 {
		return c.openVCR1(src, maxRows)
	}
	c.isVCR1 = false
	if len(src) < rmbHdrLen+rmbCRCLen ||
		src[0] != rmbMagic0 || src[1] != rmbMagic1 || src[2] != rmbMagic2 || src[3] != rmbMagic3 ||
		src[4] != rmbVersion || src[7] != 0 {
		return nil, ErrCompactBatchCorrupt
	}
	mode := src[5]
	flags := src[6]
	if (mode != rmbModeRaw && mode != rmbModeTemplate) || flags&^rmbFlagHasAux != 0 {
		return nil, ErrCompactBatchCorrupt
	}
	rowsU := binary.LittleEndian.Uint32(src[8:12])
	bodyLenU := binary.LittleEndian.Uint32(src[12:16])
	if uint64(rowsU) > uint64(maxRows) {
		return nil, ErrCompactBatchCorrupt
	}
	total := uint64(rmbHdrLen) + uint64(bodyLenU) + rmbCRCLen
	if total > uint64(len(src)) {
		return nil, ErrCompactBatchCorrupt
	}
	wantCRC := binary.LittleEndian.Uint32(src[rmbHdrLen+int(bodyLenU) : int(total)])
	gotCRC := crc32.Checksum(src[:rmbHdrLen+int(bodyLenU)], castagnoliTable)
	if gotCRC != wantCRC {
		return nil, ErrCompactBatchCorrupt
	}

	body := src[rmbHdrLen : rmbHdrLen+int(bodyLenU) : rmbHdrLen+int(bodyLenU)]
	c.body = body
	c.mode = mode
	c.flags = flags
	c.rows = int(rowsU)
	c.rowIdx = 0
	c.tmplCount = 0
	c.dictEntries = c.dictEntries[:0]
	c.allSingle = false

	if c.rows == 0 {
		if len(body) != 0 {
			return nil, ErrCompactBatchCorrupt
		}
		return src[int(total):], nil
	}

	pos := 0
	// Parse key header (and validate/skip key payloads to find meta offset).
	if pos >= len(body) {
		return nil, ErrCompactBatchCorrupt
	}
	c.keyMode = body[pos]
	pos++
	switch c.keyMode {
	case rmbKeyRaw:
		c.keyPos = pos
		for range c.rows {
			_, next, ok := readUvarintBytes(body, pos)
			if !ok {
				return nil, ErrCompactBatchCorrupt
			}
			pos = next
		}
	case rmbKeyPrefix:
		pref, next, ok := readUvarintBytes(body, pos)
		if !ok {
			return nil, ErrCompactBatchCorrupt
		}
		c.keyPrefix = pref
		pos = next
		c.keyPos = pos
		for range c.rows {
			_, next, ok = readUvarintBytes(body, pos)
			if !ok {
				return nil, ErrCompactBatchCorrupt
			}
			pos = next
		}
	case rmbKeyPrefixInt:
		pref, next, ok := readUvarintBytes(body, pos)
		if !ok || next+9 > len(body) {
			return nil, ErrCompactBatchCorrupt
		}
		c.keyPrefix = pref
		c.keyPadWidth = body[next]
		c.keyPrev = int64(binary.LittleEndian.Uint64(body[next+1 : next+9]))
		pos = next + 9
		c.keyPos = pos
		for i := 1; i < c.rows; i++ {
			_, n := binary.Uvarint(body[pos:])
			if n <= 0 {
				return nil, ErrCompactBatchCorrupt
			}
			pos += n
		}
	default:
		return nil, ErrCompactBatchCorrupt
	}

	// Parse meta section.
	if pos >= len(body) {
		return nil, ErrCompactBatchCorrupt
	}
	c.metaMode = body[pos]
	pos++
	switch c.metaMode {
	case rmbMetaConst:
		if pos >= len(body) {
			return nil, ErrCompactBatchCorrupt
		}
		k := MutationKind(body[pos])
		if k == 0 || k > MutationCheckAbsent {
			return nil, ErrCompactBatchCorrupt
		}
		c.metaConst = k
		pos++
	case rmbMetaPer:
		if pos+c.rows > len(body) {
			return nil, ErrCompactBatchCorrupt
		}
		c.metaPos = pos
		for i := range c.rows {
			k := MutationKind(body[pos+i])
			if k == 0 || k > MutationCheckAbsent {
				return nil, ErrCompactBatchCorrupt
			}
		}
		pos += c.rows
	default:
		return nil, ErrCompactBatchCorrupt
	}

	// Locate aux section if present.
	if flags&rmbFlagHasAux != 0 {
		c.auxPos = pos
		for range c.rows {
			if pos >= len(body) {
				return nil, ErrCompactBatchCorrupt
			}
			af := body[pos]
			pos++
			if af&^rmbAuxMask != 0 {
				return nil, ErrCompactBatchCorrupt
			}
			if af&rmbAuxTimes != 0 {
				if pos+hlc.StatementTimesBytes > len(body) {
					return nil, ErrCompactBatchCorrupt
				}
				pos += hlc.StatementTimesBytes
			}
			if af&rmbAuxCompare != 0 {
				if pos+MutationDigestCompareBytes > len(body) {
					return nil, ErrCompactBatchCorrupt
				}
				pos += MutationDigestCompareBytes
			}
		}
	}

	if mode == rmbModeRaw {
		c.valPos = pos
		return src[int(total):], nil
	}

	// Parse template descriptors.
	if pos >= len(body) {
		return nil, ErrCompactBatchCorrupt
	}
	tc := int(body[pos])
	pos++
	if tc == 0 || tc > rmbMaxTemplates {
		return nil, ErrCompactBatchCorrupt
	}
	c.tmplCount = tc
	holeBase := 0
	for t := range tc {
		sLen, n := binary.Uvarint(body[pos:])
		if n <= 0 || sLen > rmbMaxStaticLen || sLen > uint64(len(body)-pos-n) {
			return nil, ErrCompactBatchCorrupt
		}
		pos += n
		sOff := uint32(pos)
		pos += int(sLen)
		if pos+2 > len(body) {
			return nil, ErrCompactBatchCorrupt
		}
		hc := int(binary.LittleEndian.Uint16(body[pos : pos+2]))
		pos += 2
		if hc == 0 || hc > rmbMaxHoles || holeBase+hc > len(c.holes) {
			return nil, ErrCompactBatchCorrupt
		}
		if pos+hc*2 > len(body) {
			return nil, ErrCompactBatchCorrupt
		}
		var prevPos uint16
		for h := range hc {
			hp := binary.LittleEndian.Uint16(body[pos : pos+2])
			pos += 2
			if uint64(hp) > sLen || (h > 0 && hp < prevPos) {
				return nil, ErrCompactBatchCorrupt
			}
			prevPos = hp
			c.holes[holeBase+h] = rmbHoleSpec{position: hp}
		}
		for h := range hc {
			if pos >= len(body) {
				return nil, ErrCompactBatchCorrupt
			}
			idx := holeBase + h
			hk := body[pos]
			pos++
			hs := &c.holes[idx]
			hs.kind = hk
			switch hk {
			case rmbHoleRaw:
			case rmbHoleConst, rmbHoleStrPrefix:
				cb, next, ok := readUvarintBytes(body, pos)
				if !ok {
					return nil, ErrCompactBatchCorrupt
				}
				hs.constOff = uint32(next - len(cb))
				hs.constLen = uint32(len(cb))
				pos = next
			case rmbHoleDict:
				if pos >= len(body) {
					return nil, ErrCompactBatchCorrupt
				}
				dc := int(body[pos])
				pos++
				if dc == 0 || dc > rmbMaxDictSize {
					return nil, ErrCompactBatchCorrupt
				}
				hs.dictCount = uint8(dc)
				hs.dictStart = uint16(len(c.dictEntries))
				for range dc {
					eb, next, ok := readUvarintBytes(body, pos)
					if !ok {
						return nil, ErrCompactBatchCorrupt
					}
					c.dictEntries = append(c.dictEntries, rmbBytesSpan{off: uint32(next - len(eb)), len: uint32(len(eb))})
					pos = next
				}
			case rmbHoleIntDelta:
				if pos+8 > len(body) {
					return nil, ErrCompactBatchCorrupt
				}
				hs.prevInt = int64(binary.LittleEndian.Uint64(body[pos : pos+8]))
				pos += 8
			default:
				return nil, ErrCompactBatchCorrupt
			}
		}
		c.templates[t] = rmbTemplateDef{
			staticOff: sOff,
			staticLen: uint32(sLen),
			holeStart: uint16(holeBase),
			holeCount: uint16(hc),
		}
		holeBase += hc
	}

	if pos >= len(body) {
		return nil, ErrCompactBatchCorrupt
	}
	tmMode := body[pos]
	pos++
	if tmMode > 1 || (tmMode == 0 && tc != 1) {
		return nil, ErrCompactBatchCorrupt
	}
	c.allSingle = tmMode == 0
	c.valPos = pos
	return src[int(total):], nil
}

// Rows returns the total number of mutations in the opened batch.
func (c *CompactBatchCursor) Rows() int { return c.rows }

// NextMutationInto decodes the next mutation as a MutationView directly into
// caller-owned keyDst, valDst, and timesDst with O(1) RAM and zero heap
// allocations warm. Returns ok=false once all rows have been streamed.
func (c *CompactBatchCursor) NextMutationInto(keyDst, valDst []byte, timesDst *hlc.StatementTimes) (
	view MutationView, ok bool, err error,
) {
	kind, key, val, hasTimes, expLen, expDigest, returnDoc, hasMore, decErr := c.nextRowInto(keyDst, valDst, timesDst)
	if decErr != nil || !hasMore {
		return MutationView{}, false, decErr
	}
	view = MutationView{
		Kind:                kind,
		Key:                 key,
		Value:               val,
		ReturnDoc:           returnDoc,
		ExpectedValueLength: expLen,
		ExpectedValueDigest: expDigest,
	}
	if hasTimes && timesDst != nil {
		view.Times = timesDst
	}
	return view, true, nil
}

// NextRowInto decodes the next mutation directly into caller-owned keyDst and
// valDst with O(1) RAM and zero heap allocations warm. Returns hasMore=false
// once all rows have been streamed.
func (c *CompactBatchCursor) NextRowInto(keyDst, valDst []byte, timesDst *hlc.StatementTimes) (
	kind MutationKind,
	key, val []byte,
	hasTimes bool,
	expLen uint64,
	expDigest Digest,
	ok bool,
	err error,
) {
	kind, key, val, hasTimes, expLen, expDigest, _, ok, err = c.nextRowInto(keyDst, valDst, timesDst)
	return kind, key, val, hasTimes, expLen, expDigest, ok, err
}

func (c *CompactBatchCursor) nextRowInto(keyDst, valDst []byte, timesDst *hlc.StatementTimes) (
	kind MutationKind,
	key, val []byte,
	hasTimes bool,
	expLen uint64,
	expDigest Digest,
	returnDoc bool,
	ok bool,
	err error,
) {
	if c.isVCR1 {
		if c.rowIdx >= c.rows {
			return 0, nil, nil, false, 0, Digest{}, false, false, nil
		}
		r := c.rowIdx
		c.rowIdx = r + 1
		kind, validKind := vcrOpToMutationKind(c.vcrBatch.Ops[r])
		if !validKind {
			return 0, nil, nil, false, 0, Digest{}, false, false, ErrCompactBatchCorrupt
		}
		if c.vcrKeyMode {
			key = append(keyDst[:0], c.vcrBatch.Columns[0].Strs[r]...)
			key = formatKeySuffixUint(key, int64(c.vcrBatch.PKs[r]), c.vcrKeyPad)
		} else {
			key = append(keyDst[:0], c.vcrBatch.Columns[0].Strs[r]...)
		}
		if !c.vcrValJSON {
			val = append(valDst[:0], c.vcrBatch.Columns[1].Strs[r]...)
		} else if c.vcrBatch.Columns[2].IsNull(r) {
			val = valDst[:0]
		} else {
			numFields := int(c.vcrBatch.Cols) - 2
			val = valDst[:0]
			seg0 := c.vcrSegs[0]
			val = append(val, c.vcrSegData[seg0.off:seg0.off+seg0.len]...)
			for f := range numFields {
				cv := &c.vcrBatch.Columns[2+f]
				if cv.Kind == VCRColInt64 {
					val = appendSignedInt(val, cv.Ints[r])
				} else {
					val = append(val, cv.Strs[r]...)
				}
				seg := c.vcrSegs[f+1]
				val = append(val, c.vcrSegData[seg.off:seg.off+seg.len]...)
			}
		}
		return kind, key, val, false, 0, Digest{}, false, true, nil
	}
	body := c.body
	bodyLen := len(body)
	if c.rowIdx >= c.rows {
		if c.valPos != bodyLen {
			return 0, nil, nil, false, 0, Digest{}, false, false, ErrCompactBatchCorrupt
		}
		return 0, nil, nil, false, 0, Digest{}, false, false, nil
	}
	row := c.rowIdx
	c.rowIdx++

	// 1. Decode key.
	key = keyDst[:0]
	switch c.keyMode {
	case rmbKeyRaw:
		kb, next, valid := readUvarintBytes(body, c.keyPos)
		if !valid {
			return 0, nil, nil, false, 0, Digest{}, false, false, ErrCompactBatchCorrupt
		}
		key = append(key, kb...)
		c.keyPos = next
	case rmbKeyPrefix:
		sb, next, valid := readUvarintBytes(body, c.keyPos)
		if !valid {
			return 0, nil, nil, false, 0, Digest{}, false, false, ErrCompactBatchCorrupt
		}
		key = append(key, c.keyPrefix...)
		key = append(key, sb...)
		c.keyPos = next
	case rmbKeyPrefixInt:
		var num int64
		if row == 0 {
			num = c.keyPrev
		} else {
			u, n := binary.Uvarint(body[c.keyPos:])
			if n <= 0 {
				return 0, nil, nil, false, 0, Digest{}, false, false, ErrCompactBatchCorrupt
			}
			c.keyPos += n
			num = c.keyPrev + zigzagDecode(u)
			c.keyPrev = num
		}
		key = append(key, c.keyPrefix...)
		key = formatKeySuffixUint(key, num, c.keyPadWidth)
	}
	if len(key) > MaxMutationKeyBytes {
		return 0, nil, nil, false, 0, Digest{}, false, false, ErrCompactBatchCorrupt
	}

	// 2. Decode kind.
	if c.metaMode == rmbMetaConst {
		kind = c.metaConst
	} else {
		kind = MutationKind(body[c.metaPos+row])
	}

	// 3. Decode optional aux.
	if c.flags&rmbFlagHasAux != 0 {
		af := body[c.auxPos]
		c.auxPos++
		if af&rmbAuxTimes != 0 {
			if timesDst != nil {
				copy(timesDst[:], body[c.auxPos:c.auxPos+hlc.StatementTimesBytes])
			}
			c.auxPos += hlc.StatementTimesBytes
			hasTimes = true
		}
		if af&rmbAuxCompare != 0 {
			expLen = binary.LittleEndian.Uint64(body[c.auxPos : c.auxPos+8])
			copy(expDigest[:], body[c.auxPos+8:c.auxPos+MutationDigestCompareBytes])
			c.auxPos += MutationDigestCompareBytes
		}
		returnDoc = af&rmbAuxReturnDoc != 0
	}

	// 4. Decode value.
	val = valDst[:0]
	if !kind.StoresRow() {
		return kind, key, val, hasTimes, expLen, expDigest, returnDoc, true, nil
	}
	if c.mode == rmbModeRaw {
		vb, next, valid := readUvarintBytes(body, c.valPos)
		if !valid || len(vb) > MaxMutationValueBytes {
			return 0, nil, nil, false, 0, Digest{}, false, false, ErrCompactBatchCorrupt
		}
		val = append(val, vb...)
		c.valPos = next
		return kind, key, val, hasTimes, expLen, expDigest, returnDoc, true, nil
	}

	var tid uint8
	valPos := c.valPos
	if c.allSingle {
		tid = 0
	} else {
		if valPos >= bodyLen {
			return 0, nil, nil, false, 0, Digest{}, false, false, ErrCompactBatchCorrupt
		}
		tid = body[valPos]
		valPos++
	}
	if tid == rmbRawSentinel {
		vb, next, valid := readUvarintBytes(body, valPos)
		if !valid || len(vb) > MaxMutationValueBytes {
			return 0, nil, nil, false, 0, Digest{}, false, false, ErrCompactBatchCorrupt
		}
		val = append(val, vb...)
		c.valPos = next
		return kind, key, val, hasTimes, expLen, expDigest, returnDoc, true, nil
	}
	if int(tid) >= c.tmplCount {
		return 0, nil, nil, false, 0, Digest{}, false, false, ErrCompactBatchCorrupt
	}
	td := &c.templates[tid]
	static := body[td.staticOff : td.staticOff+td.staticLen]
	staticAt := uint16(0)
	hBase := int(td.holeStart)
	hc := int(td.holeCount)
	for h := range hc {
		hs := &c.holes[hBase+h]
		val = append(val, static[staticAt:hs.position]...)
		staticAt = hs.position
		switch hs.kind {
		case rmbHoleConst:
			val = append(val, body[hs.constOff:hs.constOff+hs.constLen]...)
		case rmbHoleDict:
			if valPos >= bodyLen {
				return 0, nil, nil, false, 0, Digest{}, false, false, ErrCompactBatchCorrupt
			}
			code := int(body[valPos])
			valPos++
			if code >= int(hs.dictCount) {
				return 0, nil, nil, false, 0, Digest{}, false, false, ErrCompactBatchCorrupt
			}
			sp := c.dictEntries[int(hs.dictStart)+code]
			val = append(val, body[sp.off:sp.off+sp.len]...)
		case rmbHoleIntDelta:
			if hs.seenInt {
				u, n := binary.Uvarint(body[valPos:])
				if n <= 0 {
					return 0, nil, nil, false, 0, Digest{}, false, false, ErrCompactBatchCorrupt
				}
				valPos += n
				hs.prevInt += zigzagDecode(u)
			} else {
				hs.seenInt = true
			}
			val = appendSignedInt(val, hs.prevInt)
		case rmbHoleStrPrefix:
			tb, next, valid := readUvarintBytes(body, valPos)
			if !valid {
				return 0, nil, nil, false, 0, Digest{}, false, false, ErrCompactBatchCorrupt
			}
			val = append(val, body[hs.constOff:hs.constOff+hs.constLen]...)
			val = append(val, tb...)
			valPos = next
		default:
			vb, next, valid := readUvarintBytes(body, valPos)
			if !valid {
				return 0, nil, nil, false, 0, Digest{}, false, false, ErrCompactBatchCorrupt
			}
			val = append(val, vb...)
			valPos = next
		}
		if len(val) > MaxMutationValueBytes {
			return 0, nil, nil, false, 0, Digest{}, false, false, ErrCompactBatchCorrupt
		}
	}
	val = append(val, static[staticAt:]...)
	c.valPos = valPos
	return kind, key, val, hasTimes, expLen, expDigest, returnDoc, true, nil
}

type compactBatchCursorScratch struct {
	cursor         CompactBatchCursor
	key            [MaxMutationKeyBytes]byte
	val            []byte
	times          hlc.StatementTimes
	hash           hash.Hash
	framing        [8]byte
	relationHeader [relationBatchHeaderBytes]byte
	mutationHeader [mutationHeaderBytes]byte
	compare        [mutationDigestCompareBytes]byte
	digest         [sha256.Size]byte
}

const (
	maxPooledCompactValueBytes = 64 << 10
	maxPooledCompactRows       = 4096
	maxPooledCompactCells      = 32 << 10
)

var compactBatchCursorScratchPool = memlife.NewPool(func() *compactBatchCursorScratch {
	return &compactBatchCursorScratch{val: make([]byte, 0, 1024)}
}, func(s *compactBatchCursorScratch) bool {
	s.val = memlife.ReuseBytes(s.val, maxPooledCompactValueBytes)
	return s.cursor.resetFrame()
})

// AcquireCompactBatchCursor borrows a reusable CompactBatchCursor for O(1)-RAM
// streaming validation or inspection. Call Release when done.
func AcquireCompactBatchCursor() *CompactBatchCursor {
	return compactBatchCursorPool.Get()
}

// Release returns a cursor previously obtained from
// AcquireCompactBatchCursor.
func (c *CompactBatchCursor) Release() {
	compactBatchCursorPool.Put(c)
}

// A failed decode can leave borrowed strings and null masks in any column,
// including beyond the current row and column counts after a shorter frame.
func (c *CompactBatchCursor) resetFrame() bool {
	c.body, c.keyPrefix, c.vcrSegData = nil, nil, nil
	c.MaxRows, c.rows, c.rowIdx = 0, 0, 0
	c.isVCR1 = false
	c.dictEntries = memlife.ReuseCap(c.dictEntries, vcrMaxDictCount)
	c.vcrSegs = memlife.ReuseCap(c.vcrSegs, int(vcrMaxCols))
	b := &c.vcrBatch
	b.Rows, b.Cols = 0, 0
	b.Ops = memlife.ReuseCap(b.Ops, maxPooledCompactRows)
	b.PKs = memlife.ReuseCap(b.PKs, maxPooledCompactRows)
	b.LSNs = memlife.ReuseCap(b.LSNs, maxPooledCompactRows)
	b.Schema = memlife.ReuseCap(b.Schema, int(vcrMaxCols))
	b.Columns = memlife.ReuseCap(b.Columns, int(vcrMaxCols))
	remaining := maxPooledCompactCells
	columns := b.Columns[:cap(b.Columns)]
	for i := range columns {
		col := &columns[i]
		col.NullMask = nil
		col.Strs = memlife.ResetSlice(col.Strs[:cap(col.Strs)], min(remaining, maxPooledCompactRows))
		remaining -= cap(col.Strs)
		col.Ints = memlife.ReuseCap(col.Ints, min(remaining, maxPooledCompactRows))
		remaining -= cap(col.Ints)
	}
	s := &c.vcrScratch
	s.u64Buf = memlife.ReuseCap(s.u64Buf, maxPooledCompactRows)
	s.packBuf = memlife.ReuseCap(s.packBuf, maxPooledCompactRows)
	s.dictSpans = memlife.ReuseCap(s.dictSpans, vcrMaxDictCount)
	return true
}

var compactBatchCursorPool = memlife.NewPool(nil, (*CompactBatchCursor).resetFrame)
