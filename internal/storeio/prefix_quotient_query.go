package storeio

import (
	"bytes"
	"encoding/binary"
)

func vpkqReadUvarint(raw []byte, cur, endPos int) (uint64, int, bool) {
	if cur >= endPos {
		return 0, cur, false
	}
	if b := raw[cur]; b < 0x80 {
		return uint64(b), cur + 1, true
	}
	v, n := binary.Uvarint(raw[cur:endPos])
	if n <= 0 {
		return 0, cur, false
	}
	return v, cur + n, true
}

func (v *PrefixQuotientView) blockMeta(b uint32) (dataOff, first uint32, cnt, firstKeyLen uint32) {
	d := v.raw[v.dirOff+int(b)*vpkqBlockLen:]
	dataOff = binary.LittleEndian.Uint32(d[0:4])
	first = binary.LittleEndian.Uint32(d[4:8])
	cnt = uint32(binary.LittleEndian.Uint16(d[8:10]))
	firstKeyLen = uint32(binary.LittleEndian.Uint16(d[10:12]))
	return
}

func (v *PrefixQuotientView) blockDataEnd(b uint32) int {
	if b+1 < v.blockCount {
		nextOff, _, _, _ := v.blockMeta(b + 1)
		return v.dataOff + int(nextOff)
	}
	return v.dataOff + v.dataLen
}

func (v *PrefixQuotientView) blockFirstKey(b uint32) []byte {
	dOff, _, _, kLen := v.blockMeta(b)
	start := v.dataOff + int(dOff)
	return v.raw[start : start+int(kLen)]
}

func (v *PrefixQuotientView) findBlock(key []byte) int {
	// Returns the last block whose firstKey <= key, or -1 if key < block[0].firstKey.
	lo, hi := 0, int(v.blockCount)
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if bytes.Compare(v.blockFirstKey(uint32(mid)), key) <= 0 {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	return lo - 1
}

// GetInto searches for exact key, skipping tombstoned entries inline. It uses
// the block's contiguous 16-bit quotient fingerprint tags to avoid decoding
// non-matching front-coded strings. Passing a reusable keyScratch achieves
// 0.00 allocs/run warm.
func (v *PrefixQuotientView) GetInto(key []byte, keyScratch []byte) (rowID uint64, entryIdx uint32, found bool, err error) {
	if v == nil || !v.verified || v.entryCount == 0 {
		return 0, 0, false, nil
	}
	b := v.findBlock(key)
	if b < 0 {
		return 0, 0, false, nil
	}
	bu := uint32(b)
	bDataOff, first, cnt, firstKeyLen := v.blockMeta(bu)
	endPos := v.blockDataEnd(bu)
	pos := v.dataOff + int(bDataOff)

	// Fast path: exact match on uncompressed restart key (entry 0).
	fk := v.raw[pos : pos+int(firstKeyLen)]
	if bytes.Equal(fk, key) {
		rid, _, ok := vpkqReadUvarint(v.raw, pos+int(firstKeyLen), endPos)
		if !ok {
			return 0, 0, false, ErrPrefixQuotientCorrupt
		}
		if v.IsDeleted(first) {
			return 0, 0, false, nil
		}
		return rid, first, true, nil
	}

	wantTag := vpkqTag16(key)
	fpBase := v.fpOff + int(first)*2
	// Scan contiguous uint16 quotient fingerprint tags before decoding any string.
	for j := uint32(1); j < cnt; j++ {
		tag := binary.LittleEndian.Uint16(v.raw[fpBase+int(j)*2:])
		if tag != wantTag {
			continue
		}
		// Decode entries 0..j lazily into keyScratch.
		keyScratch = append(keyScratch[:0], fk...)
		_, cur, ok := vpkqReadUvarint(v.raw, pos+int(firstKeyLen), endPos)
		if !ok {
			return 0, 0, false, ErrPrefixQuotientCorrupt
		}
		for step := uint32(1); step <= j; step++ {
			shared, next, ok := vpkqReadUvarint(v.raw, cur, endPos)
			if !ok || shared > uint64(len(keyScratch)) {
				return 0, 0, false, ErrPrefixQuotientCorrupt
			}
			suffLen, next, ok := vpkqReadUvarint(v.raw, next, endPos)
			if !ok || uint64(endPos-next) < suffLen {
				return 0, 0, false, ErrPrefixQuotientCorrupt
			}
			keyScratch = append(keyScratch[:int(shared)], v.raw[next:next+int(suffLen)]...)
			next += int(suffLen)
			rid, next, ok := vpkqReadUvarint(v.raw, next, endPos)
			if !ok {
				return 0, 0, false, ErrPrefixQuotientCorrupt
			}
			cur = next
			if step == j && bytes.Equal(keyScratch, key) {
				idx := first + j
				if v.IsDeleted(idx) {
					return 0, 0, false, nil
				}
				return rid, idx, true, nil
			}
		}
	}
	return 0, 0, false, nil
}

// PrefixScanInto invokes fn for every live entry whose key starts with prefix
// in ascending key order, stopping early if fn returns false.
func (v *PrefixQuotientView) PrefixScanInto(prefix []byte, keyScratch []byte, fn func(key []byte, rowID uint64, entryIdx uint32) bool) (int, error) {
	return v.scanInto(prefix, nil, true, keyScratch, fn)
}

// RangeScanInto invokes fn for every live entry with lo <= key <= hi in
// ascending key order (nil lo means unbounded below, nil hi unbounded above).
func (v *PrefixQuotientView) RangeScanInto(lo, hi []byte, keyScratch []byte, fn func(key []byte, rowID uint64, entryIdx uint32) bool) (int, error) {
	return v.scanInto(lo, hi, false, keyScratch, fn)
}

func (v *PrefixQuotientView) scanInto(lo, hi []byte, isPrefix bool, keyScratch []byte, fn func(key []byte, rowID uint64, entryIdx uint32) bool) (int, error) {
	if v == nil || !v.verified || v.entryCount == 0 {
		return 0, nil
	}
	startBlock := 0
	if len(lo) > 0 {
		startBlock = v.findBlock(lo)
		if startBlock < 0 {
			startBlock = 0
		}
	}
	emitted := 0
	for b := uint32(startBlock); b < v.blockCount; b++ {
		bDataOff, first, cnt, firstKeyLen := v.blockMeta(b)
		endPos := v.blockDataEnd(b)
		cur := v.dataOff + int(bDataOff)
		keyScratch = append(keyScratch[:0], v.raw[cur:cur+int(firstKeyLen)]...)
		cur += int(firstKeyLen)
		for j := uint32(0); j < cnt; j++ {
			if j > 0 {
				shared, next, ok := vpkqReadUvarint(v.raw, cur, endPos)
				if !ok || shared > uint64(len(keyScratch)) {
					return emitted, ErrPrefixQuotientCorrupt
				}
				suffLen, next, ok := vpkqReadUvarint(v.raw, next, endPos)
				if !ok || uint64(endPos-next) < suffLen {
					return emitted, ErrPrefixQuotientCorrupt
				}
				keyScratch = append(keyScratch[:int(shared)], v.raw[next:next+int(suffLen)]...)
				cur = next + int(suffLen)
			}
			rid, next, ok := vpkqReadUvarint(v.raw, cur, endPos)
			if !ok {
				return emitted, ErrPrefixQuotientCorrupt
			}
			cur = next
			if isPrefix {
				if len(lo) > 0 && !bytes.HasPrefix(keyScratch, lo) {
					if bytes.Compare(keyScratch, lo) > 0 {
						return emitted, nil
					}
					continue
				}
			} else {
				if len(lo) > 0 && bytes.Compare(keyScratch, lo) < 0 {
					continue
				}
				if len(hi) > 0 && bytes.Compare(keyScratch, hi) > 0 {
					return emitted, nil
				}
			}
			idx := first + j
			if v.IsDeleted(idx) {
				continue
			}
			emitted++
			if !fn(keyScratch, rid, idx) {
				return emitted, nil
			}
		}
	}
	return emitted, nil
}
