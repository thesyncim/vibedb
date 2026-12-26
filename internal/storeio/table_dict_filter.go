package storeio

import (
	"bytes"
	"encoding/binary"
	"math/bits"
)

// FSSTFilterScratch holds reusable caller-owned buffers for zero-alloc
// compressed-domain VFD1/VFC1 predicate pushdown (EQ, PREFIX, IN).
type FSSTFilterScratch struct {
	encoded   []byte
	inEnds    []uint32
	inLens    []int
	inFirst   []byte
	inLast    []byte
	inMinLen  int
	inMaxLen  int
	inLenMask [4]uint64
	inFirstBM [4]uint64
	inLastBM  [4]uint64
	firstOK   [4]uint64
}

func (sc *FSSTFilterScratch) resetFirstOK(dec *fsstDecoder, firstByte byte) {
	clear(sc.firstOK[:])
	for code := range dec.symCnt {
		if byte(dec.syms[code]) == firstByte {
			sc.firstOK[code>>6] |= uint64(1) << (uint(code) & 63)
		}
	}
}

func (sc *FSSTFilterScratch) orFirstOK(dec *fsstDecoder, firstByte byte) {
	for code := range dec.symCnt {
		if byte(dec.syms[code]) == firstByte {
			sc.firstOK[code>>6] |= uint64(1) << (uint(code) & 63)
		}
	}
}

// matchDecodedEqual compares row's decoded bytes directly against needle in
// compressed space (register-width uint64 XOR), writing zero output bytes and
// exiting on the very first mismatching byte. 100% sound for ANY valid FSST
// encoding (canonical or non-canonical escapes).
func matchDecodedEqual(dec *fsstDecoder, src, needle []byte) bool {
	pos := 0
	nLen := len(needle)
	p := 0
	for p < len(src) {
		code := src[p]
		if code == fsstEscapeCode {
			if p+1 >= len(src) || pos >= nLen || src[p+1] != needle[pos] {
				return false
			}
			pos++
			p += 2
			continue
		}
		l := int(dec.lens[code])
		if pos+l > nLen {
			return false
		}
		sym := dec.syms[code]
		if pos+8 <= nLen {
			if (sym^binary.LittleEndian.Uint64(needle[pos:]))&fsstMask(uint8(l)) != 0 {
				return false
			}
		} else {
			if sym != loadUpTo8(needle[pos:pos+l]) {
				return false
			}
		}
		pos += l
		p++
	}
	return pos == nLen
}

// matchDecodedPrefix reports whether row's decoded bytes start with prefix,
// comparing directly in compressed space with zero output buffer. 100% sound
// across symbol boundaries, escapes, and multi-byte UTF-8.
func matchDecodedPrefix(dec *fsstDecoder, src, prefix []byte) bool {
	pos := 0
	pLen := len(prefix)
	p := 0
	for p < len(src) && pos < pLen {
		code := src[p]
		if code == fsstEscapeCode {
			if p+1 >= len(src) || src[p+1] != prefix[pos] {
				return false
			}
			pos++
			p += 2
			continue
		}
		l := int(dec.lens[code])
		sym := dec.syms[code]
		rem := pLen - pos
		if l <= rem {
			if rem >= 8 {
				if (sym^binary.LittleEndian.Uint64(prefix[pos:]))&fsstMask(uint8(l)) != 0 {
					return false
				}
			} else if sym != loadUpTo8(prefix[pos:pos+l]) {
				return false
			}
			pos += l
		} else {
			// Symbol straddles the end of prefix: compare only the remaining rem bytes.
			want := loadUpTo8(prefix[pos:pLen])
			mask := fsstMask(uint8(rem))
			if (sym & mask) != want {
				return false
			}
			return true
		}
		p++
	}
	return pos == pLen
}

// FilterEqualInto appends row indices whose decoded bytes equal needle.
// On canonical VFC1 streams it uses SIMD 16/32-row compressed-length block
// skipping and direct compressed memcmp (zero decoding). On general VFD1
// streams it falls back to exact streaming register comparison (zero false
// negatives even for adversarial non-canonical escape encodings).
func (c *TableDictFSSTColumn) FilterEqualInto(
	dst []uint32, needle []byte, dict *TableDict, sc *FSSTFilterScratch,
) ([]uint32, error) {
	if c == nil || c.dec == nil {
		return dst, ErrTableDictCorrupt
	}
	if c.rows == 0 {
		return dst, nil
	}
	if sc == nil {
		var local FSSTFilterScratch
		sc = &local
	}
	if len(needle) == 0 {
		for r := range c.rows {
			s, e, err := c.idx.rowSpan(r, len(c.data))
			if err != nil {
				return dst, ErrTableDictCorrupt
			}
			if s == e {
				dst = append(dst, uint32(r))
			}
		}
		return dst, nil
	}

	// Fast canonical path: VFC1 guarantees exact greedy encoding equality.
	if c.canonical && dict != nil && int(c.dictID) < len(dict.fsstEncs) {
		encNeedle := dict.fsstEncs[c.dictID].encodeRow(sc.encoded[:0], needle)
		sc.encoded = encNeedle
		nLen := len(encNeedle)
		nFirst := encNeedle[0]
		nLast := encNeedle[nLen-1]
		if c.idx.lenWidth == 1 && nLen <= 0xFF {
			targetLen := uint8(nLen)
			blocks := (c.rows + structuralOffsetBlockRows - 1) / structuralOffsetBlockRows
			for b := range blocks {
				baseRow := b * structuralOffsetBlockRows
				cnt := min(structuralOffsetBlockRows, c.rows-baseRow)
				lens := c.idx.lens[baseRow : baseRow+cnt]
				mask := fsstBlockLenEqMaskImpl(lens, targetLen)
				if mask == 0 {
					continue
				}
				pos := binary.LittleEndian.Uint32(c.idx.bases[b*4:])
				i := 0
				for mask != 0 {
					tz := bits.TrailingZeros32(mask)
					for ; i < tz; i++ {
						pos += uint32(lens[i])
					}
					s := int(pos)
					row := c.data[s : s+nLen]
					if row[0] == nFirst && row[nLen-1] == nLast && bytes.Equal(row, encNeedle) {
						dst = append(dst, uint32(baseRow+i))
					}
					pos += uint32(nLen)
					i++
					mask &= mask - 1
				}
			}
			return dst, nil
		}
		for r := range c.rows {
			s, e, err := c.idx.rowSpan(r, len(c.data))
			if err != nil {
				return dst, ErrTableDictCorrupt
			}
			if e-s == nLen && c.data[s] == nFirst && bytes.Equal(c.data[s:e], encNeedle) {
				dst = append(dst, uint32(r))
			}
		}
		return dst, nil
	}

	// Sound non-canonical VFD1 fallback: first-byte symbol bitmap + zero-buffer match.
	firstByte := needle[0]
	sc.resetFirstOK(c.dec, firstByte)
	firstOK := &sc.firstOK
	minComp := (len(needle) + fsstMaxSymLen - 1) / fsstMaxSymLen
	if c.idx.lenWidth == 1 && minComp <= 0xFF {
		blocks := (c.rows + structuralOffsetBlockRows - 1) / structuralOffsetBlockRows
		minB := uint8(minComp)
		for b := range blocks {
			baseRow := b * structuralOffsetBlockRows
			cnt := min(structuralOffsetBlockRows, c.rows-baseRow)
			lens := c.idx.lens[baseRow : baseRow+cnt]
			mask := fsstBlockLenGeMaskImpl(lens, minB)
			if mask == 0 {
				continue
			}
			pos := binary.LittleEndian.Uint32(c.idx.bases[b*4:])
			i := 0
			for mask != 0 {
				tz := bits.TrailingZeros32(mask)
				for ; i < tz; i++ {
					pos += uint32(lens[i])
				}
				l := uint32(lens[i])
				src := c.data[pos : pos+l]
				code := src[0]
				if (code == fsstEscapeCode || firstOK[code>>6]&(uint64(1)<<(uint(code)&63)) != 0) &&
					matchDecodedEqual(c.dec, src, needle) {
					dst = append(dst, uint32(baseRow+i))
				}
				pos += l
				i++
				mask &= mask - 1
			}
		}
		return dst, nil
	}
	for r := range c.rows {
		s, e, err := c.idx.rowSpan(r, len(c.data))
		if err != nil {
			return dst, ErrTableDictCorrupt
		}
		if e-s < minComp {
			continue
		}
		src := c.data[s:e]
		code := src[0]
		if code != fsstEscapeCode && firstOK[code>>6]&(uint64(1)<<(uint(code)&63)) == 0 {
			continue
		}
		if matchDecodedEqual(c.dec, src, needle) {
			dst = append(dst, uint32(r))
		}
	}
	return dst, nil
}

// CountEqual counts rows whose decoded bytes equal needle without building an
// index slice or allocating.
func (c *TableDictFSSTColumn) CountEqual(needle []byte, dict *TableDict, sc *FSSTFilterScratch) (int, error) {
	if c == nil || c.dec == nil {
		return 0, ErrTableDictCorrupt
	}
	if c.rows == 0 {
		return 0, nil
	}
	if sc == nil {
		var local FSSTFilterScratch
		sc = &local
	}
	if len(needle) == 0 {
		hits := 0
		for r := range c.rows {
			s, e, err := c.idx.rowSpan(r, len(c.data))
			if err != nil {
				return 0, ErrTableDictCorrupt
			}
			if s == e {
				hits++
			}
		}
		return hits, nil
	}
	if c.canonical && dict != nil && int(c.dictID) < len(dict.fsstEncs) {
		encNeedle := dict.fsstEncs[c.dictID].encodeRow(sc.encoded[:0], needle)
		sc.encoded = encNeedle
		nLen := len(encNeedle)
		nFirst := encNeedle[0]
		nLast := encNeedle[nLen-1]
		hits := 0
		if c.idx.lenWidth == 1 && nLen <= 0xFF {
			targetLen := uint8(nLen)
			blocks := (c.rows + structuralOffsetBlockRows - 1) / structuralOffsetBlockRows
			for b := range blocks {
				baseRow := b * structuralOffsetBlockRows
				cnt := min(structuralOffsetBlockRows, c.rows-baseRow)
				lens := c.idx.lens[baseRow : baseRow+cnt]
				mask := fsstBlockLenEqMaskImpl(lens, targetLen)
				if mask == 0 {
					continue
				}
				pos := binary.LittleEndian.Uint32(c.idx.bases[b*4:])
				i := 0
				for mask != 0 {
					tz := bits.TrailingZeros32(mask)
					for ; i < tz; i++ {
						pos += uint32(lens[i])
					}
					s := int(pos)
					row := c.data[s : s+nLen]
					if row[0] == nFirst && row[nLen-1] == nLast && bytes.Equal(row, encNeedle) {
						hits++
					}
					pos += uint32(nLen)
					i++
					mask &= mask - 1
				}
			}
			return hits, nil
		}
		for r := range c.rows {
			s, e, err := c.idx.rowSpan(r, len(c.data))
			if err != nil {
				return 0, ErrTableDictCorrupt
			}
			if e-s == nLen && c.data[s] == nFirst && bytes.Equal(c.data[s:e], encNeedle) {
				hits++
			}
		}
		return hits, nil
	}
	// Sound fallback for non-canonical VFD1.
	firstByte := needle[0]
	sc.resetFirstOK(c.dec, firstByte)
	firstOK := &sc.firstOK
	minComp := (len(needle) + fsstMaxSymLen - 1) / fsstMaxSymLen
	hits := 0
	for r := range c.rows {
		s, e, err := c.idx.rowSpan(r, len(c.data))
		if err != nil {
			return 0, ErrTableDictCorrupt
		}
		if e-s < minComp {
			continue
		}
		src := c.data[s:e]
		code := src[0]
		if code != fsstEscapeCode && firstOK[code>>6]&(uint64(1)<<(uint(code)&63)) == 0 {
			continue
		}
		if matchDecodedEqual(c.dec, src, needle) {
			hits++
		}
	}
	return hits, nil
}

// FilterPrefixInto appends row indices whose decoded bytes start with prefix.
// Sound on both VFC1 and non-canonical VFD1 streams (handles symbol straddling,
// escapes, empty prefix, and multi-byte UTF-8 with zero false negatives).
func (c *TableDictFSSTColumn) FilterPrefixInto(
	dst []uint32, prefix []byte, sc *FSSTFilterScratch,
) ([]uint32, error) {
	if c == nil || c.dec == nil {
		return dst, ErrTableDictCorrupt
	}
	if c.rows == 0 {
		return dst, nil
	}
	if len(prefix) == 0 {
		for r := range c.rows {
			dst = append(dst, uint32(r))
		}
		return dst, nil
	}
	if sc == nil {
		var local FSSTFilterScratch
		sc = &local
	}
	sc.resetFirstOK(c.dec, prefix[0])
	firstOK := &sc.firstOK
	minComp := (len(prefix) + fsstMaxSymLen - 1) / fsstMaxSymLen
	if c.idx.lenWidth == 1 && minComp <= 0xFF {
		blocks := (c.rows + structuralOffsetBlockRows - 1) / structuralOffsetBlockRows
		minB := uint8(minComp)
		for b := range blocks {
			baseRow := b * structuralOffsetBlockRows
			cnt := min(structuralOffsetBlockRows, c.rows-baseRow)
			lens := c.idx.lens[baseRow : baseRow+cnt]
			mask := fsstBlockLenGeMaskImpl(lens, minB)
			if mask == 0 {
				continue
			}
			pos := binary.LittleEndian.Uint32(c.idx.bases[b*4:])
			i := 0
			for mask != 0 {
				tz := bits.TrailingZeros32(mask)
				for ; i < tz; i++ {
					pos += uint32(lens[i])
				}
				l := uint32(lens[i])
				src := c.data[pos : pos+l]
				code := src[0]
				if (code == fsstEscapeCode || firstOK[code>>6]&(uint64(1)<<(uint(code)&63)) != 0) &&
					matchDecodedPrefix(c.dec, src, prefix) {
					dst = append(dst, uint32(baseRow+i))
				}
				pos += l
				i++
				mask &= mask - 1
			}
		}
		return dst, nil
	}
	for r := range c.rows {
		s, e, err := c.idx.rowSpan(r, len(c.data))
		if err != nil {
			return dst, ErrTableDictCorrupt
		}
		if e-s < minComp {
			continue
		}
		src := c.data[s:e]
		code := src[0]
		if code != fsstEscapeCode && firstOK[code>>6]&(uint64(1)<<(uint(code)&63)) == 0 {
			continue
		}
		if matchDecodedPrefix(c.dec, src, prefix) {
			dst = append(dst, uint32(r))
		}
	}
	return dst, nil
}

// FilterInInto appends row indices whose decoded bytes match any element of needles.
// Uses canonical compressed-domain length-range SIMD + bitmask rejection on
// VFC1 streams, and sound union first-byte bitmap + streaming match on VFD1.
func (c *TableDictFSSTColumn) FilterInInto(
	dst []uint32, needles [][]byte, dict *TableDict, sc *FSSTFilterScratch,
) ([]uint32, error) {
	if c == nil || c.dec == nil {
		return dst, ErrTableDictCorrupt
	}
	if c.rows == 0 || len(needles) == 0 {
		return dst, nil
	}
	if sc == nil {
		var local FSSTFilterScratch
		sc = &local
	}
	if len(needles) == 1 {
		return c.FilterEqualInto(dst, needles[0], dict, sc)
	}

	if c.canonical && dict != nil && int(c.dictID) < len(dict.fsstEncs) {
		enc := &dict.fsstEncs[c.dictID]
		sc.encoded = sc.encoded[:0]
		sc.inEnds = sc.inEnds[:0]
		sc.inLens = sc.inLens[:0]
		sc.inFirst = sc.inFirst[:0]
		sc.inLast = sc.inLast[:0]
		clear(sc.inLenMask[:])
		clear(sc.inFirstBM[:])
		clear(sc.inLastBM[:])
		hasEmpty := false
		minL, maxL := 1<<30, 0
		for _, nd := range needles {
			if len(nd) == 0 {
				hasEmpty = true
				minL = 0
				sc.inLenMask[0] |= 1
				continue
			}
			start := len(sc.encoded)
			sc.encoded = enc.encodeRow(sc.encoded, nd)
			l := len(sc.encoded) - start
			fb := sc.encoded[start]
			lb := sc.encoded[len(sc.encoded)-1]
			sc.inEnds = append(sc.inEnds, uint32(len(sc.encoded)))
			sc.inLens = append(sc.inLens, l)
			sc.inFirst = append(sc.inFirst, fb)
			sc.inLast = append(sc.inLast, lb)
			if l < minL {
				minL = l
			}
			if l > maxL {
				maxL = l
			}
			if l < 256 {
				sc.inLenMask[l>>6] |= uint64(1) << (uint(l) & 63)
			}
			sc.inFirstBM[fb>>6] |= uint64(1) << (uint(fb) & 63)
			sc.inLastBM[lb>>6] |= uint64(1) << (uint(lb) & 63)
		}
		if c.idx.lenWidth == 1 && minL <= 0xFF && maxL <= 0xFF {
			lo, hi := uint8(minL), uint8(maxL)
			blocks := (c.rows + structuralOffsetBlockRows - 1) / structuralOffsetBlockRows
			for b := range blocks {
				baseRow := b * structuralOffsetBlockRows
				cnt := min(structuralOffsetBlockRows, c.rows-baseRow)
				lens := c.idx.lens[baseRow : baseRow+cnt]
				mask := fsstBlockLenRangeMaskImpl(lens, lo, hi)
				if mask == 0 {
					continue
				}
				pos := binary.LittleEndian.Uint32(c.idx.bases[b*4:])
				i := 0
				for mask != 0 {
					tz := bits.TrailingZeros32(mask)
					for ; i < tz; i++ {
						pos += uint32(lens[i])
					}
					l := uint32(lens[i])
					if l == 0 {
						if hasEmpty {
							dst = append(dst, uint32(baseRow+i))
						}
					} else if sc.inLenMask[l>>6]&(uint64(1)<<(uint(l)&63)) != 0 {
						src := c.data[pos : pos+l]
						fb := src[0]
						lb := src[l-1]
						if sc.inFirstBM[fb>>6]&(uint64(1)<<(uint(fb)&63)) != 0 &&
							sc.inLastBM[lb>>6]&(uint64(1)<<(uint(lb)&63)) != 0 {
							for k, nl := range sc.inLens {
								if nl == int(l) && sc.inFirst[k] == fb && sc.inLast[k] == lb {
									end := sc.inEnds[k]
									if bytes.Equal(src, sc.encoded[int(end)-nl:end]) {
										dst = append(dst, uint32(baseRow+i))
										break
									}
								}
							}
						}
					}
					pos += l
					i++
					mask &= mask - 1
				}
			}
			return dst, nil
		}
		for r := range c.rows {
			s, e, err := c.idx.rowSpan(r, len(c.data))
			if err != nil {
				return dst, ErrTableDictCorrupt
			}
			l := e - s
			if l == 0 {
				if hasEmpty {
					dst = append(dst, uint32(r))
				}
				continue
			}
			if l < minL || l > maxL {
				continue
			}
			if l < 256 && sc.inLenMask[l>>6]&(uint64(1)<<(uint(l)&63)) == 0 {
				continue
			}
			src := c.data[s:e]
			fb := src[0]
			lb := src[l-1]
			if sc.inFirstBM[fb>>6]&(uint64(1)<<(uint(fb)&63)) == 0 ||
				sc.inLastBM[lb>>6]&(uint64(1)<<(uint(lb)&63)) == 0 {
				continue
			}
			for k, nl := range sc.inLens {
				if nl == l && sc.inFirst[k] == fb && sc.inLast[k] == lb {
					end := sc.inEnds[k]
					if bytes.Equal(src, sc.encoded[int(end)-nl:end]) {
						dst = append(dst, uint32(r))
						break
					}
				}
			}
		}
		return dst, nil
	}

	// Sound non-canonical VFD1 fallback.
	clear(sc.firstOK[:])
	hasEmpty := false
	for _, nd := range needles {
		if len(nd) == 0 {
			hasEmpty = true
			continue
		}
		sc.orFirstOK(c.dec, nd[0])
	}
	firstOK := &sc.firstOK
	for r := range c.rows {
		s, e, err := c.idx.rowSpan(r, len(c.data))
		if err != nil {
			return dst, ErrTableDictCorrupt
		}
		if s == e {
			if hasEmpty {
				dst = append(dst, uint32(r))
			}
			continue
		}
		src := c.data[s:e]
		code := src[0]
		if code != fsstEscapeCode && firstOK[code>>6]&(uint64(1)<<(uint(code)&63)) == 0 {
			continue
		}
		for _, nd := range needles {
			if len(nd) > 0 && matchDecodedEqual(c.dec, src, nd) {
				dst = append(dst, uint32(r))
				break
			}
		}
	}
	return dst, nil
}

// Scalar 16-row block length mask helpers (replaced by NEON/AVX2 when GOEXPERIMENT=simd).
func fsstBlockLenEqMaskScalar(lens []byte, target uint8) uint32 {
	var mask uint32
	for i, l := range lens {
		if l == target {
			mask |= uint32(1) << uint(i)
		}
	}
	return mask
}

func fsstBlockLenGeMaskScalar(lens []byte, minLen uint8) uint32 {
	var mask uint32
	for i, l := range lens {
		if l >= minLen {
			mask |= uint32(1) << uint(i)
		}
	}
	return mask
}

func fsstBlockLenRangeMaskScalar(lens []byte, lo, hi uint8) uint32 {
	var mask uint32
	for i, l := range lens {
		if l >= lo && l <= hi {
			mask |= uint32(1) << uint(i)
		}
	}
	return mask
}
