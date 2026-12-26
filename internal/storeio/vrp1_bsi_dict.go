package storeio

import (
	"bytes"
	"encoding/binary"
	"errors"
	"math"
	"math/bits"
	"slices"

	"github.com/thesyncim/vibedb/internal/bytemap"
)

// VBD1 is a zero-copy, fail-closed, Castagnoli CRC32C-checked Order-Preserving
// String Dictionary backed by a FOR-shifted VRP1+EF16 BSI1 index.
//
// Because dictionary IDs 0..card-1 are strictly lexicographically ascending,
// string equality (=), range (BETWEEN), prefix (LIKE 'prefix%'), IN, and
// sorted GROUP BY all execute as pure compressed-domain NEON/AVX2 bitmap
// algebra with ZERO row string decoding and 0 B/op, 0 allocs/op warm.
//
// Header (24 bytes, little-endian):
//
//	magic("VBD1", 4B) | ver(u8=1) | flags(u8=0) | reserved(u16=0) |
//	rows(u32) | card(u32) | dataLen(u32) | bsiLen(u32)
//
// Offsets table: (card + 1) * u32 LE (offsets[0] == 0, offsets[card] == dataLen,
// strictly non-decreasing).
// Data slab: dataLen raw UTF-8/binary bytes (entries strictly ascending).
// Payload: bsiLen bytes containing a valid BSI1 block of IDs 0..card-1 (NULLs
// tracked by BSI1's existence bitmap, distinct from the empty string "").
// Trailer: 4-byte Castagnoli CRC32C over header + offsets + data + bsi.
const (
	vbdMagic0 = 'V'
	vbdMagic1 = 'B'
	vbdMagic2 = 'D'
	vbdMagic3 = '1'
	vbdVer    = 1
	vbdHdrLen = 24
	vbdCRCLen = 4

	// DefaultDictBSIMaxCard caps dictionary cardinality so high-cardinality
	// columns (UUIDs, URLs, random IDs) fail closed without storage bloat.
	DefaultDictBSIMaxCard = 16384
)

var (
	// ErrVBD1Corrupt is returned when a VBD1 block fails framing, CRC32C,
	// offset monotonicity, strict lexicographical order, or inner BSI1 checks.
	ErrVBD1Corrupt = errors.New("storeio: corrupt VBD1 string dictionary BSI")
	// ErrVBD1HighCard is returned when unique string count exceeds maxCard.
	ErrVBD1HighCard = errors.New("storeio: VBD1 dictionary cardinality exceeds limit")
)

// DictBSIScratch holds caller-owned reusable scratch for zero-alloc VBD1 build
// and query operations.
type DictBSIScratch struct {
	BSI       BSIScratch
	prefixBuf []byte
	idBuf     []int64
	// Zero-CRC32C chunk-bitmap workspace (pointer-free noscan slabs).
	grpBM    [][8192]byte
	aggBM    [][8192]byte
	lvlBM    [][8192]byte
	lvlAndBM [][8192]byte
	rootBM   [8192]byte
	maskBM   [8192]byte
	aggEBMB  [8192]byte
	outBM    [8192]byte
	grpPtrs  [][]byte
	aggPtrs  [][]byte
	inKeys   []uint64
	dictMap  bytemap.Table[int32]
	unique   [][]byte
	bsiBuf   []byte
}

// DictBSIView is a zero-copy, pointer-free validated view over a VBD1 block.
type DictBSIView struct {
	raw        []byte
	offsetsRaw []byte
	data       []byte
	rows       uint32
	card       uint32
	bsi        BSIView
}

// Rows returns the logical row count of the indexed column.
func (v *DictBSIView) Rows() int { return int(v.rows) }

// Cardinality returns the number of unique non-null strings in the dictionary.
func (v *DictBSIView) Cardinality() int { return int(v.card) }

// NonNullCount returns the number of non-null rows.
func (v *DictBSIView) NonNullCount() uint64 { return v.bsi.NonNullCount() }

// Bytes returns the serialized byte length of the VBD1 block.
func (v *DictBSIView) Bytes() int { return len(v.raw) }

// BSI returns the underlying validated BSIView over sorted dictionary IDs.
func (v *DictBSIView) BSI() *BSIView { return &v.bsi }

// EntryAt returns dictionary entry i (0 <= i < Cardinality()) as a zero-copy slice.
func (v *DictBSIView) EntryAt(i int) []byte {
	base := i * 4
	lo := binary.LittleEndian.Uint32(v.offsetsRaw[base : base+4])
	hi := binary.LittleEndian.Uint32(v.offsetsRaw[base+4 : base+8])
	return v.data[lo:hi]
}

// Lookup returns the exact dictionary ID for s, or (-1, false) if absent.
func (v *DictBSIView) Lookup(s []byte) (int, bool) {
	i := v.lowerBound(s, 0, int(v.card))
	if i < int(v.card) && bytes.Equal(v.EntryAt(i), s) {
		return i, true
	}
	return -1, false
}

func (v *DictBSIView) lowerBound(target []byte, lo, hi int) int {
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if bytes.Compare(v.EntryAt(mid), target) < 0 {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	return lo
}

// upperBoundExclusive returns the smallest index in [lo, card) strictly > target.
func (v *DictBSIView) upperBoundExclusive(target []byte, lo, hi int) int {
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if bytes.Compare(v.EntryAt(mid), target) <= 0 {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	return lo
}

// BuildDictBSIInto builds a CRC32C-checked VBD1 block from vals/valid (len(valid)
// may be 0 when all rows are non-null). Returns ErrVBD1HighCard if unique strings
// exceed maxCard (DefaultDictBSIMaxCard when maxCard <= 0).
func BuildDictBSIInto(dst []byte, vals [][]byte, valid []bool, maxCard int, sc *DictBSIScratch) ([]byte, error) {
	if len(valid) != 0 && len(valid) != len(vals) {
		return dst, errors.New("storeio: BuildDictBSIInto len(valid) != len(vals)")
	}
	if maxCard <= 0 {
		maxCard = DefaultDictBSIMaxCard
	}
	if sc == nil {
		sc = &DictBSIScratch{}
	}

	// Collect unique non-null byte slices directly via bytemap so build-time
	// deduplication avoids string([]byte) conversions and per-entry copies.
	sc.dictMap.Reset()
	if sc.dictMap.SlotCount() == 0 && len(vals) > 0 {
		sc.dictMap.Reserve(min(len(vals), 64))
	}
	allNonNull := len(valid) == 0
	for i, s := range vals {
		if !allNonNull && !valid[i] {
			continue
		}
		if sc.dictMap.Has(s) {
			continue
		}
		if sc.dictMap.Len() >= maxCard {
			return dst, ErrVBD1HighCard
		}
		sc.dictMap.Put(s, 0)
	}

	// Sort lexicographically and assign order-preserving IDs 0..card-1.
	unique := sc.unique[:0]
	sc.dictMap.Iterate(func(k []byte, _ int32) bool {
		unique = append(unique, k)
		return true
	})
	slices.SortFunc(unique, bytes.Compare)
	dataLen := 0
	for id, s := range unique {
		if p, ok := sc.dictMap.GetPtr(s); ok {
			*p = int32(id)
		}
		dataLen += len(s)
	}
	sc.unique = unique

	if cap(sc.idBuf) < len(vals) {
		sc.idBuf = make([]int64, len(vals))
	}
	ids := sc.idBuf[:len(vals)]
	clear(ids)
	for i, s := range vals {
		if !allNonNull && !valid[i] {
			continue
		}
		id, _ := sc.dictMap.Get(s)
		ids[i] = int64(id)
	}

	return buildDictBSIFromSorted(dst, unique, dataLen, ids, valid, sc)
}

// BuildDictBSIFromStringsInto builds a VBD1 block from []string values.
func BuildDictBSIFromStringsInto(dst []byte, vals []string, valid []bool, maxCard int, sc *DictBSIScratch) ([]byte, error) {
	if len(valid) != 0 && len(valid) != len(vals) {
		return dst, errors.New("storeio: BuildDictBSIFromStringsInto len(valid) != len(vals)")
	}
	if maxCard <= 0 {
		maxCard = DefaultDictBSIMaxCard
	}
	if sc == nil {
		sc = &DictBSIScratch{}
	}
	sc.dictMap.Reset()
	if sc.dictMap.SlotCount() == 0 && len(vals) > 0 {
		sc.dictMap.Reserve(min(len(vals), 64))
	}
	allNonNull := len(valid) == 0
	for i, s := range vals {
		if !allNonNull && !valid[i] {
			continue
		}
		if sc.dictMap.HasString(s) {
			continue
		}
		if sc.dictMap.Len() >= maxCard {
			return dst, ErrVBD1HighCard
		}
		sc.dictMap.PutString(s, 0)
	}
	unique := sc.unique[:0]
	sc.dictMap.Iterate(func(k []byte, _ int32) bool {
		unique = append(unique, k)
		return true
	})
	slices.SortFunc(unique, bytes.Compare)
	dataLen := 0
	for id, s := range unique {
		if p, ok := sc.dictMap.GetPtr(s); ok {
			*p = int32(id)
		}
		dataLen += len(s)
	}
	sc.unique = unique

	if cap(sc.idBuf) < len(vals) {
		sc.idBuf = make([]int64, len(vals))
	}
	ids := sc.idBuf[:len(vals)]
	clear(ids)
	for i, s := range vals {
		if !allNonNull && !valid[i] {
			continue
		}
		id, _ := sc.dictMap.GetString(s)
		ids[i] = int64(id)
	}
	return buildDictBSIFromSorted(dst, unique, dataLen, ids, valid, sc)
}

func buildDictBSIFromSorted(dst []byte, unique [][]byte, dataLen int, ids []int64, valid []bool, sc *DictBSIScratch) ([]byte, error) {
	if uint64(len(ids)) > math.MaxUint32 || uint64(dataLen) > math.MaxUint32 {
		return dst, errors.New("storeio: VBD1 size overflow")
	}
	bsiBytes, err := BuildBSIInto(sc.bsiBuf[:0], ids, valid, &sc.BSI)
	sc.bsiBuf = bsiBytes
	if err != nil {
		return dst, err
	}
	if uint64(len(bsiBytes)) > math.MaxUint32 {
		return dst, errors.New("storeio: VBD1 BSI payload overflow")
	}
	start := len(dst)
	card := len(unique)
	total := vbdHdrLen + (card+1)*4 + dataLen + len(bsiBytes) + vbdCRCLen
	dst = slices.Grow(dst, total)

	var hdr [vbdHdrLen]byte
	hdr[0], hdr[1], hdr[2], hdr[3] = vbdMagic0, vbdMagic1, vbdMagic2, vbdMagic3
	hdr[4] = vbdVer
	binary.LittleEndian.PutUint32(hdr[8:12], uint32(len(ids)))
	binary.LittleEndian.PutUint32(hdr[12:16], uint32(card))
	binary.LittleEndian.PutUint32(hdr[16:20], uint32(dataLen))
	binary.LittleEndian.PutUint32(hdr[20:24], uint32(len(bsiBytes)))
	dst = append(dst, hdr[:]...)

	off := uint32(0)
	dst = binary.LittleEndian.AppendUint32(dst, off)
	for _, s := range unique {
		off += uint32(len(s))
		dst = binary.LittleEndian.AppendUint32(dst, off)
	}
	for _, s := range unique {
		dst = append(dst, s...)
	}
	dst = append(dst, bsiBytes...)
	crc := PageChecksum(dst[start:])
	return binary.LittleEndian.AppendUint32(dst, crc), nil
}

// OpenVBD1Into validates raw (magic, version, flags, CRC32C, offset table
// bounds/monotonicity, strict ascending dictionary order, and inner BSI1 block
// including ID range) and populates dst with zero heap allocations.
func OpenVBD1Into(raw []byte, dst *DictBSIView) error {
	if dst == nil {
		return ErrVBD1Corrupt
	}
	if len(raw) < vbdHdrLen+vbdCRCLen {
		return ErrVBD1Corrupt
	}
	if raw[0] != vbdMagic0 || raw[1] != vbdMagic1 || raw[2] != vbdMagic2 || raw[3] != vbdMagic3 || raw[4] != vbdVer {
		return ErrVBD1Corrupt
	}
	if raw[5] != 0 || raw[6] != 0 || raw[7] != 0 {
		return ErrVBD1Corrupt
	}
	payloadEnd := len(raw) - vbdCRCLen
	wantCRC := binary.LittleEndian.Uint32(raw[payloadEnd:])
	if PageChecksum(raw[:payloadEnd]) != wantCRC {
		return ErrVBD1Corrupt
	}

	rows := binary.LittleEndian.Uint32(raw[8:12])
	card := binary.LittleEndian.Uint32(raw[12:16])
	dataLen := binary.LittleEndian.Uint32(raw[16:20])
	bsiLen := binary.LittleEndian.Uint32(raw[20:24])

	offBytes := (uint64(card) + 1) * 4
	expected := uint64(vbdHdrLen) + offBytes + uint64(dataLen) + uint64(bsiLen)
	if expected != uint64(payloadEnd) {
		return ErrVBD1Corrupt
	}
	offStart := vbdHdrLen
	dataStart := offStart + int(offBytes)
	bsiStart := dataStart + int(dataLen)
	offsetsRaw := raw[offStart:dataStart]
	data := raw[dataStart:bsiStart]
	bsiRaw := raw[bsiStart:payloadEnd]

	firstOff := binary.LittleEndian.Uint32(offsetsRaw[0:4])
	if firstOff != 0 {
		return ErrVBD1Corrupt
	}
	prev := firstOff
	var prevEntry []byte
	for i := uint32(1); i <= card; i++ {
		cur := binary.LittleEndian.Uint32(offsetsRaw[int(i)*4 : int(i)*4+4])
		if cur < prev || cur > dataLen {
			return ErrVBD1Corrupt
		}
		entry := data[prev:cur]
		if i > 1 && bytes.Compare(prevEntry, entry) >= 0 {
			return ErrVBD1Corrupt
		}
		prevEntry = entry
		prev = cur
	}
	if prev != dataLen {
		return ErrVBD1Corrupt
	}
	if err := OpenBSIInto(bsiRaw, &dst.bsi); err != nil {
		return ErrVBD1Corrupt
	}
	if dst.bsi.Rows() != int(rows) {
		return ErrVBD1Corrupt
	}
	if card == 0 {
		if dst.bsi.NonNullCount() != 0 {
			return ErrVBD1Corrupt
		}
	} else if dst.bsi.NonNullCount() > 0 {
		if dst.bsi.MinBound() < 0 || dst.bsi.MaxBound() >= int64(card) {
			return ErrVBD1Corrupt
		}
	}

	dst.raw = raw
	dst.offsetsRaw = offsetsRaw
	dst.data = data
	dst.rows = rows
	dst.card = card
	return nil
}

// --- Zero-Decode String Predicates & Aggregations (0 B/op, 0 allocs/op warm) ---

// EqStringInto appends a VRP1 bitmap of rows where col == val (optionally ANDed
// with mask). O(log C) binary search + single BSI1 EqInto.
func (v *DictBSIView) EqStringInto(dst []byte, val []byte, mask *RoaringView, sc *DictBSIScratch) ([]byte, error) {
	if v == nil || v.card == 0 || v.bsi.NonNullCount() == 0 {
		return finalizeVRP1(dst, 0, 0, nil, nil), nil
	}
	id, ok := v.Lookup(val)
	if !ok {
		return finalizeVRP1(dst, 0, 0, nil, nil), nil
	}
	if sc == nil {
		sc = &DictBSIScratch{}
	}
	return v.bsi.EqInto(dst, int64(id), mask, &sc.BSI)
}

// RangeStringInto appends a VRP1 bitmap of rows in [lo, hi] (with independent
// inclusive/exclusive flags). Zero string decoding over rows.
func (v *DictBSIView) RangeStringInto(dst []byte, lo, hi []byte, loInc, hiInc bool, mask *RoaringView, sc *DictBSIScratch) ([]byte, error) {
	if v == nil || v.card == 0 || v.bsi.NonNullCount() == 0 {
		return finalizeVRP1(dst, 0, 0, nil, nil), nil
	}
	var loID int
	if loInc {
		loID = v.lowerBound(lo, 0, int(v.card))
	} else {
		loID = v.upperBoundExclusive(lo, 0, int(v.card))
	}
	var hiExcl int
	if hiInc {
		hiExcl = v.upperBoundExclusive(hi, loID, int(v.card))
	} else {
		hiExcl = v.lowerBound(hi, loID, int(v.card))
	}
	if loID >= hiExcl {
		return finalizeVRP1(dst, 0, 0, nil, nil), nil
	}
	if sc == nil {
		sc = &DictBSIScratch{}
	}
	return v.bsi.BetweenInto(dst, int64(loID), int64(hiExcl-1), true, true, mask, &sc.BSI)
}

// PrefixInto evaluates LIKE 'prefix%' purely via O(log C) lexicographical bounds
// and a single BSI1 BetweenInto. Exact for all byte sequences including 0xFF and "".
func (v *DictBSIView) PrefixInto(dst []byte, prefix []byte, mask *RoaringView, sc *DictBSIScratch) ([]byte, error) {
	if v == nil || v.card == 0 || v.bsi.NonNullCount() == 0 {
		return finalizeVRP1(dst, 0, 0, nil, nil), nil
	}
	if sc == nil {
		sc = &DictBSIScratch{}
	}
	if len(prefix) == 0 {
		if mask == nil {
			return append(dst, v.bsi.EBM().Raw()...), nil
		}
		return AndInto(dst, v.bsi.EBM(), mask, &sc.BSI.rp)
	}
	loID := v.lowerBound(prefix, 0, int(v.card))
	if loID >= int(v.card) {
		return finalizeVRP1(dst, 0, 0, nil, nil), nil
	}

	// Compute exclusive upper bound prefix (increment rightmost byte < 0xFF).
	// If all bytes are 0xFF, every string >= prefix matches through card-1.
	lastNonFF := -1
	for i := len(prefix) - 1; i >= 0; i-- {
		if prefix[i] < 0xff {
			lastNonFF = i
			break
		}
	}
	hiExcl := int(v.card)
	if lastNonFF >= 0 {
		need := lastNonFF + 1
		var stackBuf [128]byte
		var nextP []byte
		if need <= len(stackBuf) {
			nextP = stackBuf[:need]
		} else {
			if cap(sc.prefixBuf) < need {
				sc.prefixBuf = make([]byte, need)
			}
			nextP = sc.prefixBuf[:need]
		}
		copy(nextP, prefix[:need])
		nextP[lastNonFF]++
		hiExcl = v.lowerBound(nextP, loID, int(v.card))
	}
	if loID >= hiExcl {
		return finalizeVRP1(dst, 0, 0, nil, nil), nil
	}
	return v.bsi.BetweenInto(dst, int64(loID), int64(hiExcl-1), true, true, mask, &sc.BSI)
}

// InStringsInto evaluates WHERE col IN (sortedVals...) by mapping matched strings
// to sorted dictionary IDs and walking bit-slices directly over NEON/AVX2 8 KiB
// chunk bitmaps (zero intermediate VRP1 framing, zero CRC32C, zero EF16 re-decode).
// Fails closed if sortedVals is not in non-decreasing lexicographical order.
func (v *DictBSIView) InStringsInto(dst []byte, sortedVals [][]byte, mask *RoaringView, sc *DictBSIScratch) ([]byte, error) {
	for i := 1; i < len(sortedVals); i++ {
		if bytes.Compare(sortedVals[i], sortedVals[i-1]) < 0 {
			return dst, errors.New("storeio: InStringsInto values not sorted")
		}
	}
	if v == nil || v.card == 0 || v.bsi.NonNullCount() == 0 || len(sortedVals) == 0 {
		return finalizeVRP1(dst, 0, 0, nil, nil), nil
	}
	if sc == nil {
		sc = &DictBSIScratch{}
	}
	ids := sc.idBuf[:0]
	lo := 0
	card := int(v.card)
	for i, s := range sortedVals {
		if i > 0 && bytes.Equal(s, sortedVals[i-1]) {
			continue
		}
		pos := v.lowerBound(s, lo, card)
		if pos >= card {
			break
		}
		lo = pos
		if bytes.Equal(v.EntryAt(pos), s) {
			ids = append(ids, int64(pos))
			lo = pos + 1
		}
	}
	sc.idBuf = ids
	if len(ids) == 0 {
		return finalizeVRP1(dst, 0, 0, nil, nil), nil
	}
	if len(ids) == 1 {
		return v.bsi.EqInto(dst, ids[0], mask, &sc.BSI)
	}
	return v.inIDsChunkBMInto(dst, ids, mask, sc), nil
}

// fillChunkBM materializes one container of any kind (Bitmap, Array, Run, or
// EliasFano) into dst with zero heap allocations warm.
func fillChunkBM(dst *[8192]byte, kind RoaringKind, card uint32, elemCount uint16, data []byte, arrScratch *[]uint16) []byte {
	if kind == RoaringBitmap {
		return data
	}
	if kind == RoaringEliasFano {
		efScatterIntoBitmap(dst, data, int(card))
		return dst[:]
	}
	clear(dst[:])
	orIntoBitmap(dst[:], kind, int(elemCount), data)
	return dst[:]
}

// resolveChunkBM returns an 8 KiB bitmap view for chunk key in rv. When the
// container is already RoaringBitmap it returns a zero-copy slice directly into
// rv.raw; otherwise it materializes into dst. Returns nil if key is absent.
func resolveChunkBM(dst *[8192]byte, rv *RoaringView, key uint16, arrScratch *[]uint16) []byte {
	if rv == nil || rv.Chunks() == 0 {
		return nil
	}
	idx := rv.findChunk(key)
	if idx < 0 {
		return nil
	}
	_, kind, card, elemCount, data := rv.chunkMeta(idx)
	return fillChunkBM(dst, kind, card, elemCount, data, arrScratch)
}

func (sc *DictBSIScratch) ensureSliceBMs(bw int, isAgg bool) {
	if isAgg {
		if cap(sc.aggBM) < bw {
			sc.aggBM = make([][8192]byte, bw)
		}
		sc.aggBM = sc.aggBM[:bw]
		if cap(sc.aggPtrs) < bw {
			sc.aggPtrs = make([][]byte, bw)
		}
		sc.aggPtrs = sc.aggPtrs[:bw]
		return
	}
	if cap(sc.grpBM) < bw {
		sc.grpBM = make([][8192]byte, bw)
	}
	sc.grpBM = sc.grpBM[:bw]
	if cap(sc.grpPtrs) < bw {
		sc.grpPtrs = make([][]byte, bw)
	}
	sc.grpPtrs = sc.grpPtrs[:bw]
	if cap(sc.lvlBM) < bw {
		sc.lvlBM = make([][8192]byte, bw)
	}
	sc.lvlBM = sc.lvlBM[:bw]
	if cap(sc.lvlAndBM) < bw {
		sc.lvlAndBM = make([][8192]byte, bw)
	}
	sc.lvlAndBM = sc.lvlAndBM[:bw]
}

func (v *DictBSIView) inIDsChunkBMInto(dst []byte, ids []int64, mask *RoaringView, sc *DictBSIScratch) []byte {
	bw := v.bsi.BitWidth()
	minBound := v.bsi.MinBound()
	maxBound := v.bsi.MaxBound()
	minU := uint64(minBound)
	keys := sc.inKeys[:0]
	for _, id := range ids {
		if id < minBound || id > maxBound {
			continue
		}
		keys = append(keys, uint64(id)-minU)
	}
	sc.inKeys = keys
	if len(keys) == 0 {
		return finalizeVRP1(dst, 0, 0, nil, nil)
	}

	sc.ensureSliceBMs(bw, false)
	rp := &sc.BSI.rp
	rp.ensureBuilder()
	rp.dirBuf = rp.dirBuf[:0]
	rp.payloadBuf = rp.payloadBuf[:0]
	var chunks uint32
	var total uint64

	nChunks := v.bsi.ebm.Chunks()
	for ci := range nChunks {
		key, eKind, eCard, eCount, eData := v.bsi.ebm.chunkMeta(ci)
		var root []byte
		var rootCnt int
		if mask != nil {
			mBM := resolveChunkBM(&sc.maskBM, mask, key, &rp.arrBuf)
			if mBM == nil {
				continue
			}
			eBM := fillChunkBM(&sc.rootBM, eKind, eCard, eCount, eData, &rp.arrBuf)
			rootCnt = rpBitmapAndInto(sc.rootBM[:], eBM, mBM)
			if rootCnt == 0 {
				continue
			}
			root = sc.rootBM[:]
		} else {
			root = fillChunkBM(&sc.rootBM, eKind, eCard, eCount, eData, &rp.arrBuf)
			rootCnt = int(eCard)
		}

		for b := range bw {
			sc.grpPtrs[b] = resolveChunkBM(&sc.grpBM[b], &v.bsi.slices[b], key, &rp.arrBuf)
		}
		clear(sc.outBM[:])
		outCnt := 0
		hasAny := false
		inChunkBMRecurseCount(keys, root, rootCnt, bw-1, sc.grpPtrs, sc.lvlBM, &sc.outBM, &outCnt, &hasAny)
		if !hasAny || outCnt == 0 {
			continue
		}
		rp.emitOptimalFromBitmap(key, sc.outBM[:], outCnt)
		chunks++
		total += uint64(outCnt)
	}
	return finalizeVRP1(dst, chunks, total, rp.dirBuf, rp.payloadBuf)
}

func inChunkBMRecurseCount(keys []uint64, cur []byte, curCnt int, b int, slicePtrs [][]byte, lvlBM [][8192]byte, out *[8192]byte, outCnt *int, hasAny *bool) {
	if len(keys) == 0 || curCnt == 0 {
		return
	}
	if b < 0 {
		if !*hasAny {
			copy(out[:], cur)
			*outCnt = curCnt
			*hasAny = true
			return
		}
		*outCnt = rpBitmapOrInto(out[:], out[:], cur)
		return
	}
	bit := uint64(1) << uint(b)
	lo, hi := 0, len(keys)
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if keys[mid]&bit == 0 {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	mid := lo
	sb := slicePtrs[b]
	if sb == nil {
		// All rows in this chunk have bit b == 0.
		if mid > 0 {
			inChunkBMRecurseCount(keys[:mid], cur, curCnt, b-1, slicePtrs, lvlBM, out, outCnt, hasAny)
		}
		return
	}
	// Left branch: bit b == 0.
	if mid > 0 {
		if cnt := rpBitmapAndNotInto(lvlBM[b][:], cur, sb); cnt > 0 {
			inChunkBMRecurseCount(keys[:mid], lvlBM[b][:], cnt, b-1, slicePtrs, lvlBM, out, outCnt, hasAny)
		}
	}
	// Right branch: bit b == 1.
	if mid < len(keys) {
		if cnt := rpBitmapAndInto(lvlBM[b][:], cur, sb); cnt > 0 {
			inChunkBMRecurseCount(keys[mid:], lvlBM[b][:], cnt, b-1, slicePtrs, lvlBM, out, outCnt, hasAny)
		}
	}
}

func inChunkBMRecurse(keys []uint64, cur []byte, b int, slicePtrs [][]byte, lvlBM [][8192]byte, out *[8192]byte, hasAny *bool) {
	if len(keys) == 0 {
		return
	}
	if b < 0 {
		rpBitmapOrInto(out[:], out[:], cur)
		*hasAny = true
		return
	}
	bit := uint64(1) << uint(b)
	lo, hi := 0, len(keys)
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if keys[mid]&bit == 0 {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	mid := lo
	sb := slicePtrs[b]
	if sb == nil {
		if mid > 0 {
			inChunkBMRecurse(keys[:mid], cur, b-1, slicePtrs, lvlBM, out, hasAny)
		}
		return
	}
	if mid > 0 {
		if rpBitmapAndNotInto(lvlBM[b][:], cur, sb) > 0 {
			inChunkBMRecurse(keys[:mid], lvlBM[b][:], b-1, slicePtrs, lvlBM, out, hasAny)
		}
	}
	if mid < len(keys) {
		if rpBitmapAndInto(lvlBM[b][:], cur, sb) > 0 {
			inChunkBMRecurse(keys[mid:], lvlBM[b][:], b-1, slicePtrs, lvlBM, out, hasAny)
		}
	}
}

// GroupByStringCountSum performs hash-table-free, zero-decode GROUP BY over v
// (with optional numeric agg BSI for exact SUM). Emits (valBytes, count, sum,
// sumNonNull, sumOK) in strictly ascending lexicographical order. Stops early
// if emit returns false. 0 B/op, 0 allocs/op warm.
func (v *DictBSIView) GroupByStringCountSum(
	mask *RoaringView,
	agg *BSIView,
	sc *DictBSIScratch,
	emit func(val []byte, count uint64, sum int64, sumNonNull, sumOK bool) bool,
) error {
	if v == nil || emit == nil || v.card == 0 || v.bsi.NonNullCount() == 0 {
		return nil
	}
	if sc == nil {
		sc = &DictBSIScratch{}
	}
	// Single-chunk fast path (<= 65,536 rows): runs pure NEON/AVX2 8 KiB bitmap
	// splitting and aggregation with zero intermediate VRP1 framing, zero CRC32C,
	// and zero repeated EF16 decoding.
	if v.bsi.ebm.Chunks() == 1 && (mask == nil || mask.Chunks() <= 1) {
		key, eKind, eCard, eCount, eData := v.bsi.ebm.chunkMeta(0)
		var root []byte
		var rootCnt int
		if mask != nil {
			mBM := resolveChunkBM(&sc.maskBM, mask, key, &sc.BSI.rp.arrBuf)
			if mBM == nil {
				return nil
			}
			eBM := fillChunkBM(&sc.rootBM, eKind, eCard, eCount, eData, &sc.BSI.rp.arrBuf)
			rootCnt = rpBitmapAndInto(sc.rootBM[:], eBM, mBM)
			if rootCnt == 0 {
				return nil
			}
			root = sc.rootBM[:]
		} else {
			root = fillChunkBM(&sc.rootBM, eKind, eCard, eCount, eData, &sc.BSI.rp.arrBuf)
			rootCnt = int(v.bsi.ebm.Count())
		}

		bw := v.bsi.BitWidth()
		sc.ensureSliceBMs(bw, false)
		for b := range bw {
			sc.grpPtrs[b] = resolveChunkBM(&sc.grpBM[b], &v.bsi.slices[b], key, &sc.BSI.rp.arrBuf)
		}
		var aggEBM []byte
		var aggBW int
		var aggMin int64
		if agg != nil && agg.ebm.Count() > 0 {
			aggEBM = resolveChunkBM(&sc.aggEBMB, &agg.ebm, key, &sc.BSI.rp.arrBuf)
			if aggEBM != nil {
				aggBW = agg.BitWidth()
				aggMin = agg.MinBound()
				sc.ensureSliceBMs(aggBW, true)
				for b := range aggBW {
					sc.aggPtrs[b] = resolveChunkBM(&sc.aggBM[b], &agg.slices[b], key, &sc.BSI.rp.arrBuf)
				}
			}
		}
		minID := uint64(v.bsi.MinBound())
		if !groupDictBMRecurse(v, root, rootCnt, minID, 0, bw-1, sc.grpPtrs, sc.lvlBM, sc.lvlAndBM, agg != nil, aggEBM, aggMin, sc.aggPtrs, emit) {
			return nil
		}
		return nil
	}

	var outErr error
	err := v.bsi.GroupByCountSum(mask, agg, &sc.BSI, func(id int64, count uint64, sum int64, sumNonNull, sumOK bool) bool {
		if id < 0 || id >= int64(v.card) {
			outErr = ErrVBD1Corrupt
			return false
		}
		return emit(v.EntryAt(int(id)), count, sum, sumNonNull, sumOK)
	})
	if outErr != nil {
		return outErr
	}
	return err
}

func groupDictBMRecurse(
	v *DictBSIView,
	cur []byte,
	curCnt int,
	minID uint64,
	prefix uint64,
	b int,
	slicePtrs [][]byte,
	lvlBM [][8192]byte,
	lvlAndBM [][8192]byte,
	hasAgg bool,
	aggEBM []byte,
	aggMin int64,
	aggPtrs [][]byte,
	emit func(val []byte, count uint64, sum int64, sumNonNull, sumOK bool) bool,
) bool {
	if curCnt == 0 {
		return true
	}
	if b < 0 {
		id := minID + prefix
		if id >= uint64(v.card) {
			return false
		}
		var s int64
		var nn, ok bool
		if hasAgg {
			s, nn, ok = sumChunkBM128(cur, aggEBM, aggMin, aggPtrs)
		}
		return emit(v.EntryAt(int(id)), uint64(curCnt), s, nn, ok)
	}
	sb := slicePtrs[b]
	if sb == nil {
		return groupDictBMRecurse(v, cur, curCnt, minID, prefix, b-1, slicePtrs, lvlBM, lvlAndBM, hasAgg, aggEBM, aggMin, aggPtrs, emit)
	}
	// Single-pass fused split: reads cur and sb once instead of three times.
	withB, zeros := rpBitmapAndAndNotInto(lvlAndBM[b][:], lvlBM[b][:], cur, sb)
	// Left subtree: bit b == 0.
	if zeros > 0 {
		if !groupDictBMRecurse(v, lvlBM[b][:], zeros, minID, prefix, b-1, slicePtrs, lvlBM, lvlAndBM, hasAgg, aggEBM, aggMin, aggPtrs, emit) {
			return false
		}
	}
	// Right subtree: bit b == 1.
	if withB > 0 {
		if !groupDictBMRecurse(v, lvlAndBM[b][:], withB, minID, prefix|(uint64(1)<<uint(b)), b-1, slicePtrs, lvlBM, lvlAndBM, hasAgg, aggEBM, aggMin, aggPtrs, emit) {
			return false
		}
	}
	return true
}

func sumChunkBM128Raw(cur, aggEBM []byte, aggMin int64, aggPtrs [][]byte) (resHi int64, resLo uint64, nonNull, ok bool) {
	if aggEBM == nil {
		return 0, 0, false, true
	}
	nn := uint64(rpBitmapAndCount(cur, aggEBM))
	if nn == 0 {
		return 0, 0, false, true
	}
	var addHi, addLo uint64
	for b, sb := range aggPtrs {
		if sb == nil {
			continue
		}
		c := uint64(rpBitmapAndCount(cur, sb))
		if c == 0 {
			continue
		}
		sh := uint(b)
		lo := c << sh
		hi := uint64(0)
		if sh > 0 {
			hi = c >> (64 - sh)
		}
		var carry uint64
		addLo, carry = bits.Add64(addLo, lo, 0)
		addHi += hi + carry
	}
	var baseHi int64
	var baseLo uint64
	if aggMin >= 0 {
		hi, lo := bits.Mul64(uint64(aggMin), nn)
		if hi > math.MaxInt64 {
			return 0, 0, true, false
		}
		baseHi, baseLo = int64(hi), lo
	} else {
		mag := uint64(-aggMin)
		hi, lo := bits.Mul64(mag, nn)
		negLo := ^lo + 1
		carry := uint64(0)
		if negLo == 0 {
			carry = 1
		}
		negHi := ^hi + carry
		baseHi, baseLo = int64(negHi), negLo
	}
	resLo, carry := bits.Add64(baseLo, addLo, 0)
	resHi = baseHi + int64(addHi+carry)
	return resHi, resLo, true, true
}

func sumChunkBM128(cur, aggEBM []byte, aggMin int64, aggPtrs [][]byte) (sum int64, nonNull, ok bool) {
	resHi, resLo, nn, good := sumChunkBM128Raw(cur, aggEBM, aggMin, aggPtrs)
	if !good || !nn {
		return 0, nn, good
	}
	res := int64(resLo)
	if resHi != res>>63 {
		return 0, true, false
	}
	return res, true, true
}
