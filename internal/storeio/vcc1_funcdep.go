package storeio

import (
	"bytes"
	"encoding/binary"
	"errors"
	"math"
	"slices"
)

// --- VDF1: Functional-Dependency Dictionary Folding ---

// FuncDepView is a zero-copy, pointer-free validated view over a VDF1 block.
type FuncDepView struct {
	raw        []byte
	fdMapRaw   []byte // cardA * 4B u32 LE (0..cardB-1 or VFDNullCode)
	offsetsRaw []byte // (cardB+1) * 4B u32 LE
	dataB      []byte // sorted unique string bytes for colB
	excRaw     []byte // excCount * 8B (u32 rowID, u32 codeB)
	rows       uint32
	cardA      uint32
	cardB      uint32
	excCount   uint32
}

// Rows returns the logical row count.
func (v *FuncDepView) Rows() int { return int(v.rows) }

// CardA returns determinant dictionary cardinality.
func (v *FuncDepView) CardA() int { return int(v.cardA) }

// CardB returns dependent dictionary cardinality.
func (v *FuncDepView) CardB() int { return int(v.cardB) }

// ExceptionCount returns the number of rows deviating from fdMap[codeA].
func (v *FuncDepView) ExceptionCount() int { return int(v.excCount) }

// Bytes returns the serialized byte length of the VDF1 block.
func (v *FuncDepView) Bytes() int { return len(v.raw) }

// MappedCode returns the default colB dictionary code (or VFDNullCode) for codeA.
func (v *FuncDepView) MappedCode(codeA int) uint32 {
	return binary.LittleEndian.Uint32(v.fdMapRaw[codeA*4 : codeA*4+4])
}

// EntryB returns dependent dictionary entry i as a zero-copy byte slice.
func (v *FuncDepView) EntryB(i int) []byte {
	base := i * 4
	lo := binary.LittleEndian.Uint32(v.offsetsRaw[base : base+4])
	hi := binary.LittleEndian.Uint32(v.offsetsRaw[base+4 : base+8])
	return v.dataB[lo:hi]
}

// LookupB returns the dictionary code for val in colB, or (-1, false) if absent.
func (v *FuncDepView) LookupB(val []byte) (int, bool) {
	lo, hi := 0, int(v.cardB)
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		c := bytes.Compare(v.EntryB(mid), val)
		if c < 0 {
			lo = mid + 1
		} else if c > 0 {
			hi = mid
		} else {
			return mid, true
		}
	}
	return -1, false
}

// BuildFuncDepInto builds a VDF1 block expressing colB as a function of
// determinant dictA's codes (0..cardA-1 or VFDNullCode for NULL in colA).
// Returns ErrVCC1NoBenefit if exceptions exceed maxExcPct (default 5%).
func BuildFuncDepInto(
	dst []byte,
	codesA []uint32,
	cardA int,
	valsB [][]byte,
	validB []bool,
	maxExcPct int,
) ([]byte, error) {
	n := len(valsB)
	if len(codesA) != n || (len(validB) != 0 && len(validB) != n) {
		return dst, errors.New("storeio: BuildFuncDepInto length mismatch")
	}
	if maxExcPct <= 0 {
		maxExcPct = DefaultVFDMaxExcPct
	}
	if cardA < 0 {
		return dst, errors.New("storeio: BuildFuncDepInto negative cardA")
	}
	if uint64(n) >= uint64(VFDNullCode) || uint64(cardA) > math.MaxUint32 {
		return dst, errors.New("storeio: BuildFuncDepInto dimension overflow")
	}

	allNonNullB := len(validB) == 0
	// Build unique dictionary for colB using a dynamically grown flat
	// open-addressed index table (no map[string], no per-entry byte copies).
	ht := make([]uint32, 64)
	mask := uint64(len(ht) - 1)
	uniqueIdx := make([]uint32, 0, min(n, 32))
	codesB := make([]uint32, n)
	var dataBLen64 uint64
	for i, s := range valsB {
		if !allNonNullB && !validB[i] {
			codesB[i] = VFDNullCode
			continue
		}
		h := cascadeFNV1a(s)
		slot := h & mask
		for {
			entry := ht[slot]
			if entry == 0 {
				rawID := uint32(len(uniqueIdx))
				dataBLen64 += uint64(len(s))
				if dataBLen64 > math.MaxUint32 {
					return dst, errors.New("storeio: BuildFuncDepInto dictB overflow")
				}
				uniqueIdx = append(uniqueIdx, uint32(i))
				codesB[i] = rawID
				ht[slot] = rawID + 1
				if len(uniqueIdx)*2 >= len(ht) {
					newHT := make([]uint32, len(ht)*2)
					newMask := uint64(len(newHT) - 1)
					for k, rowIdx := range uniqueIdx {
						ns := cascadeFNV1a(valsB[rowIdx]) & newMask
						for newHT[ns] != 0 {
							ns = (ns + 1) & newMask
						}
						newHT[ns] = uint32(k) + 1
					}
					ht = newHT
					mask = newMask
				}
				break
			}
			rawID := entry - 1
			if bytes.Equal(valsB[uniqueIdx[rawID]], s) {
				codesB[i] = rawID
				break
			}
			slot = (slot + 1) & mask
		}
	}
	cardB := len(uniqueIdx)
	var perm []uint32
	if cardB > 1 {
		perm = make([]uint32, cardB)
		for i := range perm {
			perm[i] = uint32(i)
		}
		slices.SortFunc(perm, func(a, b uint32) int {
			return bytes.Compare(valsB[uniqueIdx[a]], valsB[uniqueIdx[b]])
		})
		invPerm := make([]uint32, cardB)
		for sortedID, rawID := range perm {
			invPerm[rawID] = uint32(sortedID)
		}
		for i, cb := range codesB {
			if cb != VFDNullCode {
				codesB[i] = invPerm[cb]
			}
		}
	}

	// Find exact majority codeB for each codeA using a pure-FD single-pass
	// fast path and a flat sorted (codeA, codeB) fallback on conflicts (zero maps).
	unseen := uint32(cardB) // strictly distinct from 0..cardB-1 and VFDNullCode
	fdMap := make([]uint32, cardA)
	for ca := range fdMap {
		fdMap[ca] = unseen
	}
	hasConflict := false
	for i := range n {
		ca := codesA[i]
		if ca == VFDNullCode {
			continue
		}
		if uint64(ca) >= uint64(cardA) {
			return dst, errors.New("storeio: BuildFuncDepInto codeA >= cardA")
		}
		cb := codesB[i]
		cur := fdMap[ca]
		if cur == unseen {
			fdMap[ca] = cb
		} else if cur != cb {
			hasConflict = true
		}
	}
	if hasConflict {
		pairs := make([]uint64, 0, n)
		for i := range n {
			ca := codesA[i]
			if ca != VFDNullCode {
				pairs = append(pairs, uint64(ca)<<32|uint64(codesB[i]))
			}
		}
		slices.Sort(pairs)
		for i := 0; i < len(pairs); {
			ca := uint32(pairs[i] >> 32)
			bestCode := VFDNullCode
			bestCnt := 0
			for i < len(pairs) && uint32(pairs[i]>>32) == ca {
				cb := uint32(pairs[i])
				j := i + 1
				for j < len(pairs) && pairs[j] == pairs[i] {
					j++
				}
				if cnt := j - i; cnt > bestCnt {
					bestCnt = cnt
					bestCode = cb
				}
				i = j
			}
			fdMap[ca] = bestCode
		}
	}
	for ca, cb := range fdMap {
		if cb == unseen {
			fdMap[ca] = VFDNullCode
		}
	}

	// Collect exceptions (including rows where colA is NULL and colB is non-null or vice-versa).
	excMax := int(min(uint64(n)*uint64(maxExcPct)/100, uint64(n)))
	var excRows []uint32
	var excCodes []uint32
	for i := range n {
		ca := codesA[i]
		expected := VFDNullCode
		if ca != VFDNullCode {
			expected = fdMap[ca]
		}
		if codesB[i] != expected {
			if len(excRows) >= excMax {
				return dst, ErrVCC1NoBenefit
			}
			excRows = append(excRows, uint32(i))
			excCodes = append(excCodes, codesB[i])
		}
	}

	start := len(dst)
	var hdr [vfdHdrLen]byte
	hdr[0], hdr[1], hdr[2], hdr[3] = vfdMagic0, vfdMagic1, vfdMagic2, vfdMagic3
	hdr[4] = vfdVer
	binary.LittleEndian.PutUint32(hdr[8:12], uint32(n))
	binary.LittleEndian.PutUint32(hdr[12:16], uint32(cardA))
	binary.LittleEndian.PutUint32(hdr[16:20], uint32(cardB))
	binary.LittleEndian.PutUint32(hdr[20:24], uint32(len(excRows)))
	binary.LittleEndian.PutUint32(hdr[24:28], uint32(dataBLen64))
	dst = append(dst, hdr[:]...)

	for _, c := range fdMap {
		dst = binary.LittleEndian.AppendUint32(dst, c)
	}
	off := uint32(0)
	dst = binary.LittleEndian.AppendUint32(dst, off)
	if cardB == 1 {
		off += uint32(len(valsB[uniqueIdx[0]]))
		dst = binary.LittleEndian.AppendUint32(dst, off)
		dst = append(dst, valsB[uniqueIdx[0]]...)
	} else {
		for _, rawID := range perm {
			off += uint32(len(valsB[uniqueIdx[rawID]]))
			dst = binary.LittleEndian.AppendUint32(dst, off)
		}
		for _, rawID := range perm {
			dst = append(dst, valsB[uniqueIdx[rawID]]...)
		}
	}
	for i := range excRows {
		dst = binary.LittleEndian.AppendUint32(dst, excRows[i])
		dst = binary.LittleEndian.AppendUint32(dst, excCodes[i])
	}
	crc := PageChecksum(dst[start:])
	return binary.LittleEndian.AppendUint32(dst, crc), nil
}

// OpenVFD1Into validates raw fail-closed (magic, version, flags, CRC32C,
// section sizes, fdMap bounds, strict ascending dictB order, and strictly
// ascending exception rowIDs with valid codes).
func OpenVFD1Into(raw []byte, dst *FuncDepView) error {
	if dst == nil || len(raw) < vfdHdrLen+vfdCRCLen {
		return ErrVCC1Corrupt
	}
	if raw[0] != vfdMagic0 || raw[1] != vfdMagic1 || raw[2] != vfdMagic2 || raw[3] != vfdMagic3 || raw[4] != vfdVer {
		return ErrVCC1Corrupt
	}
	if raw[5] != 0 || raw[6] != 0 || raw[7] != 0 {
		return ErrVCC1Corrupt
	}
	end := len(raw) - vfdCRCLen
	if PageChecksum(raw[:end]) != binary.LittleEndian.Uint32(raw[end:]) {
		return ErrVCC1Corrupt
	}

	rows := binary.LittleEndian.Uint32(raw[8:12])
	cardA := binary.LittleEndian.Uint32(raw[12:16])
	cardB := binary.LittleEndian.Uint32(raw[16:20])
	excCount := binary.LittleEndian.Uint32(raw[20:24])
	dataBLen := binary.LittleEndian.Uint32(raw[24:28])
	if uint64(rows) > math.MaxInt32 || uint64(cardA) > math.MaxInt32 || uint64(cardB) > math.MaxInt32 {
		return ErrVCC1Corrupt
	}

	mapBytes := uint64(cardA) * 4
	offBytes := (uint64(cardB) + 1) * 4
	excBytes := uint64(excCount) * 8
	if uint64(vfdHdrLen)+mapBytes+offBytes+uint64(dataBLen)+excBytes != uint64(end) {
		return ErrVCC1Corrupt
	}
	mStart := vfdHdrLen
	oStart := mStart + int(mapBytes)
	dStart := oStart + int(offBytes)
	eStart := dStart + int(dataBLen)

	fdMapRaw := raw[mStart:oStart]
	for i := uint32(0); i < cardA; i++ {
		c := binary.LittleEndian.Uint32(fdMapRaw[int(i)*4 : int(i)*4+4])
		if c != VFDNullCode && c >= cardB {
			return ErrVCC1Corrupt
		}
	}
	offsetsRaw := raw[oStart:dStart]
	dataB := raw[dStart:eStart]
	lastOff, ok := vccValidateOffsets(offsetsRaw, int(cardB))
	if !ok || lastOff != dataBLen {
		return ErrVCC1Corrupt
	}
	var prevEntry []byte
	prev := uint32(0)
	for i := uint32(1); i <= cardB; i++ {
		cur := binary.LittleEndian.Uint32(offsetsRaw[int(i)*4 : int(i)*4+4])
		entry := dataB[prev:cur]
		if i > 1 && bytes.Compare(prevEntry, entry) >= 0 {
			return ErrVCC1Corrupt
		}
		prevEntry = entry
		prev = cur
	}
	excRaw := raw[eStart:end]
	if !vccValidateExcRows(excRaw, int(excCount), int(rows), 8) {
		return ErrVCC1Corrupt
	}
	for i := uint32(0); i < excCount; i++ {
		cb := binary.LittleEndian.Uint32(excRaw[int(i)*8+4 : int(i)*8+8])
		if cb != VFDNullCode && cb >= cardB {
			return ErrVCC1Corrupt
		}
	}

	dst.raw = raw
	dst.fdMapRaw = fdMapRaw
	dst.offsetsRaw = offsetsRaw
	dst.dataB = dataB
	dst.excRaw = excRaw
	dst.rows = rows
	dst.cardA = cardA
	dst.cardB = cardB
	dst.excCount = excCount
	return nil
}

// LookupRowCode returns colB's dictionary code (or VFDNullCode) for rowID given
// colA's code at rowID (or VFDNullCode if colA is NULL). 0 B/op, 0 allocs/op warm.
func (v *FuncDepView) LookupRowCode(rowID uint32, codeA uint32) uint32 {
	if v.excCount > 0 {
		if idx, hit := vccFindExcIndex(v.excRaw, int(v.excCount), 8, rowID); hit {
			return binary.LittleEndian.Uint32(v.excRaw[idx*8+4 : idx*8+8])
		}
	}
	if codeA == VFDNullCode {
		return VFDNullCode
	}
	return v.MappedCode(int(codeA))
}

// DecodeCodesInto decodes colB's dictionary codes from colA's codes in one pass,
// patching sparse sorted exceptions directly. 0 B/op, 0 allocs/op warm.
func (v *FuncDepView) DecodeCodesInto(dst, codesA []uint32) ([]uint32, error) {
	n := int(v.rows)
	if len(codesA) != n {
		return dst, errors.New("storeio: FuncDepView.DecodeCodesInto length mismatch")
	}
	if cap(dst) < n {
		dst = make([]uint32, n)
	}
	dst = dst[:n]
	for i := range n {
		ca := codesA[i]
		if ca == VFDNullCode {
			dst[i] = VFDNullCode
		} else {
			dst[i] = v.MappedCode(int(ca))
		}
	}
	for i := uint32(0); i < v.excCount; i++ {
		id := binary.LittleEndian.Uint32(v.excRaw[int(i)*8 : int(i)*8+4])
		cb := binary.LittleEndian.Uint32(v.excRaw[int(i)*8+4 : int(i)*8+8])
		dst[id] = cb
	}
	return dst, nil
}

// FilterEqViaDictAInto evaluates WHERE colB = target directly over determinant
// dictA's VBD1 BSI1 index + VDF1's sparse exception list WITHOUT ever decoding
// colB rows. Allocates 0 B/op, 0 allocs/op warm.
func (v *FuncDepView) FilterEqViaDictAInto(
	dst []byte,
	dictA *DictBSIView,
	target []byte,
	mask *RoaringView,
	sc *VCC1Scratch,
) ([]byte, error) {
	if v == nil || dictA == nil || v.cardB == 0 || v.rows == 0 {
		return finalizeVRP1(dst, 0, 0, nil, nil), nil
	}
	if sc == nil {
		sc = &VCC1Scratch{}
	}
	targetCode, found := v.LookupB(target)
	if !found {
		return finalizeVRP1(dst, 0, 0, nil, nil), nil
	}
	tCode := uint32(targetCode)

	// Collect determinant codes in ascending order that default to targetCode.
	sc.matchIDs = sc.matchIDs[:0]
	for ca := uint32(0); ca < v.cardA; ca++ {
		if v.MappedCode(int(ca)) == tCode {
			sc.matchIDs = append(sc.matchIDs, int64(ca))
		}
	}

	// Fast path: single chunk (<= 65,536 rows) runs pure zero-CRC32C NEON 8 KiB
	// chunk bitmaps and patches addIDs/remIDs directly in place before encoding
	// the single final VRP1 output (eliminates 4x CRC32C + EF16 re-decodes!).
	if dictA.bsi.ebm.Chunks() == 1 && v.rows <= 65536 && (mask == nil || mask.Chunks() <= 1) {
		key, eKind, eCard, eCount, eData := dictA.bsi.ebm.chunkMeta(0)
		var root []byte
		if mask != nil {
			mBM := resolveChunkBM(&sc.dict.maskBM, mask, key, &sc.rp.arrBuf)
			if mBM == nil {
				return finalizeVRP1(dst, 0, 0, nil, nil), nil
			}
			eBM := fillChunkBM(&sc.dict.rootBM, eKind, eCard, eCount, eData, &sc.rp.arrBuf)
			if rpBitmapAndInto(sc.dict.rootBM[:], eBM, mBM) == 0 {
				return finalizeVRP1(dst, 0, 0, nil, nil), nil
			}
			root = sc.dict.rootBM[:]
		} else {
			root = fillChunkBM(&sc.dict.rootBM, eKind, eCard, eCount, eData, &sc.rp.arrBuf)
		}
		clear(sc.dict.outBM[:])
		if len(sc.matchIDs) > 0 {
			bw := dictA.bsi.BitWidth()
			minU := uint64(dictA.bsi.MinBound())
			keys := sc.dict.inKeys[:0]
			for _, id := range sc.matchIDs {
				keys = append(keys, uint64(id)-minU)
			}
			sc.dict.inKeys = keys
			sc.dict.ensureSliceBMs(bw, false)
			for b := range bw {
				sc.dict.grpPtrs[b] = resolveChunkBM(&sc.dict.grpBM[b], &dictA.bsi.slices[b], key, &sc.rp.arrBuf)
			}
			hasAny := false
			inChunkBMRecurse(keys, root, bw-1, sc.dict.grpPtrs, sc.dict.lvlBM, &sc.dict.outBM, &hasAny)
		}
		// Patch sparse sorted exceptions directly on the 8 KiB bitmap (zero VRP1 rebuild!).
		baseLo := uint32(key) << 16
		baseHi := baseLo + 65536
		for i := uint32(0); i < v.excCount; i++ {
			id := binary.LittleEndian.Uint32(v.excRaw[int(i)*8 : int(i)*8+4])
			if id < baseLo || id >= baseHi {
				continue
			}
			if mask != nil && !mask.Contains(id) {
				continue
			}
			cb := binary.LittleEndian.Uint32(v.excRaw[int(i)*8+4 : int(i)*8+8])
			local := id - baseLo
			if cb == tCode {
				sc.dict.outBM[local>>3] |= 1 << uint(local&7)
			} else {
				sc.dict.outBM[local>>3] &^= 1 << uint(local&7)
			}
		}
		cnt := rpBitmapPopCount(sc.dict.outBM[:])
		if cnt == 0 {
			return finalizeVRP1(dst, 0, 0, nil, nil), nil
		}
		sc.rp.ensureBuilder()
		sc.rp.dirBuf = sc.rp.dirBuf[:0]
		sc.rp.payloadBuf = sc.rp.payloadBuf[:0]
		sc.rp.emitOptimalFromBitmap(key, sc.dict.outBM[:], cnt)
		return finalizeVRP1(dst, 1, uint64(cnt), sc.rp.dirBuf, sc.rp.payloadBuf), nil
	}

	var baseView *RoaringView
	if len(sc.matchIDs) > 0 {
		sc.baseRaw = dictA.inIDsChunkBMInto(sc.baseRaw[:0], sc.matchIDs, mask, &sc.dict)
		if err := OpenVRP1Into(sc.baseRaw, &sc.baseView); err != nil {
			return dst, err
		}
		baseView = &sc.baseView
	}

	// Fast path: 0 exceptions -> baseView IS the exact final answer!
	if v.excCount == 0 {
		if baseView == nil {
			return finalizeVRP1(dst, 0, 0, nil, nil), nil
		}
		return append(dst, baseView.Raw()...), nil
	}

	// Partition exceptions into addIDs (override TO tCode) and remIDs (override AWAY FROM tCode).
	sc.addIDs = sc.addIDs[:0]
	sc.remIDs = sc.remIDs[:0]
	for i := uint32(0); i < v.excCount; i++ {
		id := binary.LittleEndian.Uint32(v.excRaw[int(i)*8 : int(i)*8+4])
		cb := binary.LittleEndian.Uint32(v.excRaw[int(i)*8+4 : int(i)*8+8])
		if mask != nil && !mask.Contains(id) {
			continue
		}
		if cb == tCode {
			sc.addIDs = append(sc.addIDs, id)
		} else {
			sc.remIDs = append(sc.remIDs, id)
		}
	}

	// Apply remIDs then addIDs purely with sorted VRP1 algebra (0 allocs warm).
	if len(sc.remIDs) > 0 && baseView != nil && baseView.Count() > 0 {
		var err error
		sc.bsi.ppA, err = BuildVRP1Into(sc.bsi.ppA[:0], sc.remIDs, &sc.rp)
		if err != nil {
			return dst, err
		}
		if err := OpenVRP1Into(sc.bsi.ppA, &sc.bsi.vA); err != nil {
			return dst, err
		}
		sc.bsi.ppB, err = AndNotInto(sc.bsi.ppB[:0], baseView, &sc.bsi.vA, &sc.rp)
		if err != nil {
			return dst, err
		}
		if err := OpenVRP1Into(sc.bsi.ppB, &sc.bsi.vB); err != nil {
			return dst, err
		}
		baseView = &sc.bsi.vB
	}
	if len(sc.addIDs) > 0 {
		var err error
		sc.bsi.ppA, err = BuildVRP1Into(sc.bsi.ppA[:0], sc.addIDs, &sc.rp)
		if err != nil {
			return dst, err
		}
		if err := OpenVRP1Into(sc.bsi.ppA, &sc.bsi.vA); err != nil {
			return dst, err
		}
		if baseView == nil || baseView.Count() == 0 {
			return append(dst, sc.bsi.vA.Raw()...), nil
		}
		return OrInto(dst, baseView, &sc.bsi.vA, &sc.rp)
	}
	if baseView == nil {
		return finalizeVRP1(dst, 0, 0, nil, nil), nil
	}
	return append(dst, baseView.Raw()...), nil
}
