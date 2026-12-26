package columnbatch

import (
	"bytes"
	"encoding/binary"
	"math/bits"
)

const (
	// MaxDictHashEntries is the maximum number of distinct values stored in an EncDictHash dictionary.
	MaxDictHashEntries = 8192

	dictHashBuildTableSize = 16384 // power of 2, load factor <= 0.5 for MaxDictHashEntries
	dictHashBuildTableMask = dictHashBuildTableSize - 1
)

// CanonicalHash64 computes a fixed, deterministic, cross-architecture,
// cross-node 64-bit hash (XXH64 with seed 0, pure Go, little-endian).
func CanonicalHash64(b []byte) uint64 {
	const (
		prime1 uint64 = 11400714785074694791
		prime2 uint64 = 14029467366897019727
		prime3 uint64 = 1609587929392839161
		prime4 uint64 = 9650029242287828579
		prime5 uint64 = 2870177450012600261
	)
	n := len(b)
	var h uint64
	i := 0

	if n >= 32 {
		p1 := prime1
		v1 := p1 + prime2
		v2 := prime2
		v3 := uint64(0)
		v4 := ^p1 + 1
		for ; i+32 <= n; i += 32 {
			v1 = xxh64Round(v1, binary.LittleEndian.Uint64(b[i:i+8]))
			v2 = xxh64Round(v2, binary.LittleEndian.Uint64(b[i+8:i+16]))
			v3 = xxh64Round(v3, binary.LittleEndian.Uint64(b[i+16:i+24]))
			v4 = xxh64Round(v4, binary.LittleEndian.Uint64(b[i+24:i+32]))
		}
		h = bits.RotateLeft64(v1, 1) + bits.RotateLeft64(v2, 7) + bits.RotateLeft64(v3, 12) + bits.RotateLeft64(v4, 18)
		h = xxh64MergeRound(h, v1)
		h = xxh64MergeRound(h, v2)
		h = xxh64MergeRound(h, v3)
		h = xxh64MergeRound(h, v4)
	} else {
		h = prime5
	}

	h += uint64(n)
	for ; i+8 <= n; i += 8 {
		k1 := xxh64Round(0, binary.LittleEndian.Uint64(b[i:i+8]))
		h ^= k1
		h = bits.RotateLeft64(h, 27)*prime1 + prime4
	}
	for ; i+4 <= n; i += 4 {
		h ^= uint64(binary.LittleEndian.Uint32(b[i:i+4])) * prime1
		h = bits.RotateLeft64(h, 23)*prime2 + prime3
	}
	for ; i < n; i++ {
		h ^= uint64(b[i]) * prime5
		h = bits.RotateLeft64(h, 11) * prime1
	}

	h ^= h >> 33
	h *= prime2
	h ^= h >> 29
	h *= prime3
	h ^= h >> 32
	return h
}

func xxh64Round(acc, input uint64) uint64 {
	const (
		prime1 uint64 = 11400714785074694791
		prime2 uint64 = 14029467366897019727
	)
	acc += input * prime2
	acc = bits.RotateLeft64(acc, 31)
	acc *= prime1
	return acc
}

func xxh64MergeRound(acc, val uint64) uint64 {
	const (
		prime1 uint64 = 11400714785074694791
		prime4 uint64 = 9650029242287828579
	)
	val = xxh64Round(0, val)
	acc ^= val
	acc = acc*prime1 + prime4
	return acc
}

// CanonicalHash64Int64 returns the deterministic CanonicalHash64 of v encoded
// as 8 little-endian bytes.
func CanonicalHash64Int64(v int64) uint64 {
	var buf [8]byte
	binary.LittleEndian.PutUint64(buf[:], uint64(v))
	return CanonicalHash64(buf[:])
}

func (e *StripeEncoder) resetDictHashTable() {
	if len(e.dhTable) != dictHashBuildTableSize {
		e.dhTable = make([]uint64, dictHashBuildTableSize)
		e.dictGen = 1
		return
	}
	e.dictGen++
	if e.dictGen == 0 {
		clear(e.dhTable)
		e.dictGen = 1
	}
}

// tryEncodeDictHashBytes encodes a TypeBytes column as a sorted, canonical-hash-anchored
// dictionary supporting up to MaxDictHashEntries (8192) unique values.
// Returns (encoded, true) when strictly smaller than sizeLimit.
func (e *StripeEncoder) tryEncodeDictHashBytes(col *Column, rows int, sizeLimit int) ([]byte, bool, error) {
	if rows < 2 || len(col.Refs) < rows {
		return nil, false, nil
	}
	refs := col.Refs[:rows]
	arena := col.Arena
	arenaLenU64 := uint64(len(arena))
	hasNulls := col.hasNulls
	nulls := col.Nulls

	dictLimit := rows / 2
	if dictLimit > MaxDictHashEntries {
		dictLimit = MaxDictHashEntries
	}
	if dictLimit < 1 {
		return nil, false, nil
	}

	e.resetDictHashTable()
	table := (*[dictHashBuildTableSize]uint64)(e.dhTable)
	gen := uint64(e.dictGen)
	genPrefix := gen << 48
	entries := e.dictEntries[:0]
	indices := e.resizeDictIndices(rows)
	var dictArenaLen uint64
	probed127 := false

	for i, rawRef := range refs {
		if hasNulls && (nulls[i>>6]>>(uint(i)&63))&1 != 0 {
			indices[i] = 0
			continue
		}
		var s []byte
		var ref uint64
		uOff := rawRef >> refOffBits
		uLen := rawRef & refLenMask
		if uOff > arenaLenU64 || uLen > arenaLenU64-uOff {
			e.dictEntries = entries[:0]
			return nil, false, ErrBoundsExceeded
		}
		if uLen > 0 {
			s = arena[int(uOff):int(uOff+uLen)]
			ref = rawRef
		}

		h := CanonicalHash64(s)
		var head, tail uint64
		n := len(s)
		if n >= 8 {
			head = binary.LittleEndian.Uint64(s[0:8])
			tail = binary.LittleEndian.Uint64(s[n-8 : n])
		} else if n >= 4 {
			head = uint64(binary.LittleEndian.Uint32(s[0:4])) | (uint64(binary.LittleEndian.Uint32(s[n-4:n])) << 32)
		} else if n > 0 {
			head = uint64(s[0]) | (uint64(s[n>>1]) << 8) | (uint64(s[n-1]) << 16)
		}
		genTag := genPrefix | (uint64(uint32(h>>32)) << 16)
		pos := int(h) & dictHashBuildTableMask
		var idx uint32
		found := false
		for {
			slot := table[pos]
			if slot&^uint64(0xffff) == genTag {
				candIdx := uint32(slot & 0xffff)
				cand := entries[candIdx]
				candLen := int(cand.ref & refLenMask)
				if candLen == n && cand.head == head && cand.tail == tail {
					if candLen <= 16 {
						idx = candIdx
						found = true
						break
					}
					candOff := int(cand.ref >> refOffBits)
					if bytes.Equal(arena[candOff+8:candOff+candLen-8], s[8:candLen-8]) {
						idx = candIdx
						found = true
						break
					}
				}
			} else if slot>>48 != gen {
				break
			}
			pos = (pos + 1) & dictHashBuildTableMask
		}
		if !found {
			if len(entries) >= dictLimit {
				e.dictEntries = entries[:0]
				return nil, false, nil
			}
			idx = uint32(len(entries))
			dictArenaLen += uint64(n)
			if dictArenaLen > stripeMaxArenaSize {
				e.dictEntries = entries[:0]
				return nil, false, ErrBoundsExceeded
			}
			table[pos] = genTag | uint64(idx)
			entries = append(entries, dictEntry{ref: ref, head: head, tail: tail})
			// Early bailout on clearly high-cardinality columns.
			if rows >= 512 && ((i == 63 && len(entries) == 64) || (!probed127 && i >= 255 && len(entries) >= 240)) {
				if i >= 255 {
					probed127 = true
				}
				if !e.dictHashProbeHasRepeat(col, refs, arena, arenaLenU64, entries, rows, i+1) {
					e.dictEntries = entries[:0]
					return nil, false, nil
				}
			}
		}
		indices[i] = idx
	}

	e.dictEntries = entries
	dictCount := len(entries)
	if dictCount == 0 {
		return nil, false, nil
	}

	bw := bits.Len32(uint32(dictCount - 1))
	totalSize := 8 + dictCount*8 + dictCount*4 + int(dictArenaLen) + 1 + packedByteLen(rows, bw)
	if totalSize >= sizeLimit {
		return nil, false, nil
	}

	// Build sorted permutation of [0, dictCount) using in-place heapsort (0 allocs!).
	if cap(e.dhOrder) < dictCount {
		e.dhOrder = make([]uint32, dictCount)
	} else {
		e.dhOrder = e.dhOrder[:dictCount]
	}
	if cap(e.dhRemap) < dictCount {
		e.dhRemap = make([]uint32, dictCount)
	} else {
		e.dhRemap = e.dhRemap[:dictCount]
	}
	order := e.dhOrder
	for d := 0; d < dictCount; d++ {
		order[d] = uint32(d)
	}
	entryLess := func(a, b uint32) bool {
		ra := entries[a].ref
		rb := entries[b].ref
		oa, la := int(ra>>refOffBits), int(ra&refLenMask)
		ob, lb := int(rb>>refOffBits), int(rb&refLenMask)
		return bytes.Compare(arena[oa:oa+la], arena[ob:ob+lb]) < 0
	}
	heapsortUint32(order, entryLess)

	remap := e.dhRemap
	for sortedIdx, origIdx := range order {
		remap[origIdx] = uint32(sortedIdx)
	}
	for i := 0; i < rows; i++ {
		if hasNulls && (nulls[i>>6]>>(uint(i)&63))&1 != 0 {
			indices[i] = 0
		} else {
			indices[i] = remap[indices[i]]
		}
	}

	buf := e.dhScratch[:0]
	if cap(buf) < totalSize {
		buf = make([]byte, totalSize)
	} else {
		buf = buf[:totalSize]
	}
	binary.LittleEndian.PutUint32(buf[0:4], uint32(dictCount))
	binary.LittleEndian.PutUint32(buf[4:8], uint32(dictArenaLen))
	hashOff := 8
	lenOff := hashOff + dictCount*8
	arenaOff := lenOff + dictCount*4
	curArena := arenaOff

	for sIdx, origIdx := range order {
		ref := entries[origIdx].ref
		off, l := int(ref>>refOffBits), int(ref&refLenMask)
		s := arena[off : off+l]
		binary.LittleEndian.PutUint64(buf[hashOff+sIdx*8:hashOff+sIdx*8+8], CanonicalHash64(s))
		binary.LittleEndian.PutUint32(buf[lenOff+sIdx*4:lenOff+sIdx*4+4], uint32(l))
		curArena += copy(buf[curArena:curArena+l], s)
	}
	buf[curArena] = uint8(bw)
	out := buf[:curArena+1]
	out = packUint32(out, indices, bw)
	e.dhScratch = out
	return e.dhScratch, true, nil
}

func (e *StripeEncoder) dictHashProbeHasRepeat(
	col *Column,
	refs []uint64,
	arena []byte,
	arenaLenU64 uint64,
	entries []dictEntry,
	rows, start int,
) bool {
	const maxProbes = 48
	rem := rows - start
	step := rem / maxProbes
	if step < 1 {
		step = 1
	} else if step > 1 {
		step |= 1
	}
	table := (*[dictHashBuildTableSize]uint64)(e.dhTable)
	gen := uint64(e.dictGen)
	genPrefix := gen << 48
	hasNulls := col.hasNulls
	nulls := col.Nulls
	var prevSlice []byte
	hasPrev := false

	for p := start; p < rows; p += step {
		var s []byte
		if !hasNulls || (nulls[p>>6]>>(uint(p)&63))&1 == 0 {
			rawRef := refs[p]
			uOff := rawRef >> refOffBits
			uLen := rawRef & refLenMask
			if uOff > arenaLenU64 || uLen > arenaLenU64-uOff {
				return false
			}
			if uLen > 0 {
				s = arena[int(uOff):int(uOff+uLen)]
			}
		} else {
			continue
		}
		if hasPrev && bytes.Equal(s, prevSlice) {
			return true
		}
		prevSlice = s
		hasPrev = true

		h := CanonicalHash64(s)
		genTag := genPrefix | (uint64(uint32(h>>32)) << 16)
		pos := int(h) & dictHashBuildTableMask
		for {
			slot := table[pos]
			if slot>>48 != gen {
				break
			}
			if slot&^uint64(0xffff) == genTag {
				cand := entries[slot&0xffff]
				candLen := int(cand.ref & refLenMask)
				if candLen == len(s) {
					candOff := int(cand.ref >> refOffBits)
					if bytes.Equal(arena[candOff:candOff+candLen], s) {
						return true
					}
				}
			}
			pos = (pos + 1) & dictHashBuildTableMask
		}
	}
	return false
}

// tryEncodeDictHashInt64 encodes a TypeInt64/TypeDecimal column as a sorted,
// canonical-hash-anchored dictionary supporting up to MaxDictHashEntries (8192).
func (e *StripeEncoder) tryEncodeDictHashInt64(col *Column, rows int, sizeLimit int) ([]byte, bool) {
	if rows < 8 || len(col.I64) < rows {
		return nil, false
	}
	vals := col.I64[:rows]
	hasNulls := col.hasNulls
	nulls := col.Nulls

	dictLimit := rows / 2
	if dictLimit > MaxDictHashEntries {
		dictLimit = MaxDictHashEntries
	}
	if dictLimit < 1 {
		return nil, false
	}

	e.resetDictHashTable()
	table := (*[dictHashBuildTableSize]uint64)(e.dhTable)
	gen := uint64(e.dictGen)
	genPrefix := gen << 48
	dictU64 := e.dictU64[:0]
	indices := e.resizeDictIndices(rows)

	for i := 0; i < rows; i++ {
		if hasNulls && (nulls[i>>6]>>(uint(i)&63))&1 != 0 {
			indices[i] = 0
			continue
		}
		v := vals[i]
		u := uint64(v)
		h := CanonicalHash64Int64(v)
		genTag := genPrefix | (uint64(uint32(h>>32)) << 16)
		pos := int(h) & dictHashBuildTableMask
		var idx uint32
		found := false
		for {
			slot := table[pos]
			if slot&^uint64(0xffff) == genTag {
				candIdx := uint32(slot & 0xffff)
				if dictU64[candIdx] == u {
					idx = candIdx
					found = true
					break
				}
			} else if slot>>48 != gen {
				break
			}
			pos = (pos + 1) & dictHashBuildTableMask
		}
		if !found {
			if len(dictU64) >= dictLimit {
				e.dictU64 = dictU64[:0]
				return nil, false
			}
			idx = uint32(len(dictU64))
			table[pos] = genTag | uint64(idx)
			dictU64 = append(dictU64, u)
		}
		indices[i] = idx
	}

	e.dictU64 = dictU64
	dictCount := len(dictU64)
	if dictCount == 0 {
		return nil, false
	}

	bw := bits.Len32(uint32(dictCount - 1))
	totalSize := 4 + dictCount*8 + dictCount*8 + 1 + packedByteLen(rows, bw)
	if totalSize >= sizeLimit {
		return nil, false
	}

	if cap(e.dhOrder) < dictCount {
		e.dhOrder = make([]uint32, dictCount)
	} else {
		e.dhOrder = e.dhOrder[:dictCount]
	}
	if cap(e.dhRemap) < dictCount {
		e.dhRemap = make([]uint32, dictCount)
	} else {
		e.dhRemap = e.dhRemap[:dictCount]
	}
	order := e.dhOrder
	for d := 0; d < dictCount; d++ {
		order[d] = uint32(d)
	}
	heapsortUint32(order, func(a, b uint32) bool {
		return int64(dictU64[a]) < int64(dictU64[b])
	})
	remap := e.dhRemap
	for sortedIdx, origIdx := range order {
		remap[origIdx] = uint32(sortedIdx)
	}
	for i := 0; i < rows; i++ {
		if hasNulls && (nulls[i>>6]>>(uint(i)&63))&1 != 0 {
			indices[i] = 0
		} else {
			indices[i] = remap[indices[i]]
		}
	}

	buf := e.dhScratch[:0]
	if cap(buf) < totalSize {
		buf = make([]byte, totalSize)
	} else {
		buf = buf[:totalSize]
	}
	binary.LittleEndian.PutUint32(buf[0:4], uint32(dictCount))
	hashOff := 4
	valOff := hashOff + dictCount*8
	for sIdx, origIdx := range order {
		v := int64(dictU64[origIdx])
		binary.LittleEndian.PutUint64(buf[hashOff+sIdx*8:hashOff+sIdx*8+8], CanonicalHash64Int64(v))
		binary.LittleEndian.PutUint64(buf[valOff+sIdx*8:valOff+sIdx*8+8], uint64(v))
	}
	bwOff := valOff + dictCount*8
	buf[bwOff] = uint8(bw)
	out := buf[:bwOff+1]
	out = packUint32(out, indices, bw)
	e.dhScratch = out
	return e.dhScratch, true
}

// heapsortUint32 sorts a in place using less(a[i], a[j]) with 0 allocations.
func heapsortUint32(a []uint32, less func(uint32, uint32) bool) {
	n := len(a)
	if n <= 1 {
		return
	}
	siftDown := func(lo, hi int) {
		root := lo
		for {
			child := 2*root + 1
			if child >= hi {
				break
			}
			if child+1 < hi && less(a[child], a[child+1]) {
				child++
			}
			if !less(a[root], a[child]) {
				break
			}
			a[root], a[child] = a[child], a[root]
			root = child
		}
	}
	for i := (n - 2) / 2; i >= 0; i-- {
		siftDown(i, n)
	}
	for end := n - 1; end > 0; end-- {
		a[0], a[end] = a[end], a[0]
		siftDown(0, end)
	}
}

// dictHashBytesView provides zero-allocation random access to a validated EncDictHash bytes payload.
type dictHashBytesView struct {
	dictCount int
	hashes    []byte // [dictCount]uint64 LE
	lengths   []byte // [dictCount]uint32 LE
	arena     []byte
	bw        int
	packed    []byte
	offsets   []uint32 // optional precomputed entry start offsets into arena
}

func parseDictHashBytesMeta(data []byte, rows int, offsetsBuf []uint32) (dictHashBytesView, []uint32, error) {
	var v dictHashBytesView
	if rows <= 0 || len(data) < 8 {
		return v, offsetsBuf, ErrCorruptStream
	}
	dictCountU32 := binary.LittleEndian.Uint32(data[0:4])
	dictArenaLenU32 := binary.LittleEndian.Uint32(data[4:8])
	if dictCountU32 == 0 || dictCountU32 > MaxDictHashEntries || dictCountU32 > uint32(rows) || uint64(dictArenaLenU32) > stripeMaxArenaSize {
		return v, offsetsBuf, ErrCorruptStream
	}
	dictCount := int(dictCountU32)
	dictArenaLen := int(dictArenaLenU32)
	hashesBytes := uint64(dictCount) * 8
	lensBytes := uint64(dictCount) * 4
	metaEnd := uint64(8) + hashesBytes + lensBytes + uint64(dictArenaLen) + 1
	if metaEnd > uint64(len(data)) {
		return v, offsetsBuf, ErrCorruptStream
	}
	v.dictCount = dictCount
	v.hashes = data[8 : 8+hashesBytes]
	lenStart := 8 + int(hashesBytes)
	v.lengths = data[lenStart : lenStart+int(lensBytes)]
	arenaStart := lenStart + int(lensBytes)
	v.arena = data[arenaStart : arenaStart+dictArenaLen]
	bwPos := arenaStart + dictArenaLen
	bw := int(data[bwPos])
	if bw > 13 {
		return v, offsetsBuf, ErrCorruptStream
	}
	v.bw = bw
	packed := data[bwPos+1:]
	if len(packed) != packedByteLen(rows, bw) {
		return v, offsetsBuf, ErrCorruptStream
	}
	v.packed = packed

	if cap(offsetsBuf) < dictCount {
		offsetsBuf = make([]uint32, dictCount)
	} else {
		offsetsBuf = offsetsBuf[:dictCount]
	}
	arenaOff := 0
	var prevEntry []byte
	for d := 0; d < dictCount; d++ {
		lU32 := binary.LittleEndian.Uint32(v.lengths[d*4 : d*4+4])
		if lU32 > MaxCellLen || uint64(arenaOff)+uint64(lU32) > uint64(dictArenaLen) {
			return v, offsetsBuf, ErrCorruptStream
		}
		offsetsBuf[d] = uint32(arenaOff)
		cur := v.arena[arenaOff : arenaOff+int(lU32)]
		if d > 0 && bytes.Compare(prevEntry, cur) >= 0 {
			return v, offsetsBuf, ErrCorruptStream
		}
		prevEntry = cur
		arenaOff += int(lU32)
	}
	if arenaOff != dictArenaLen {
		return v, offsetsBuf, ErrCorruptStream
	}
	v.offsets = offsetsBuf
	return v, offsetsBuf, nil
}

func (v *dictHashBytesView) hashAt(d int) uint64 {
	return binary.LittleEndian.Uint64(v.hashes[d*8 : d*8+8])
}

func (v *dictHashBytesView) entryAt(d int) []byte {
	off := int(v.offsets[d])
	l := int(binary.LittleEndian.Uint32(v.lengths[d*4 : d*4+4]))
	return v.arena[off : off+l]
}

// lowerBound finds the first dictionary index d with entryAt(d) >= target (O(log |D|)).
func (v *dictHashBytesView) lowerBound(target []byte) int {
	lo, hi := 0, v.dictCount
	for lo < hi {
		mid := lo + (hi-lo)/2
		if bytes.Compare(v.entryAt(mid), target) < 0 {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	return lo
}

// upperBound finds the first dictionary index d with entryAt(d) > target (O(log |D|)).
func (v *dictHashBytesView) upperBound(target []byte) int {
	lo, hi := 0, v.dictCount
	for lo < hi {
		mid := lo + (hi-lo)/2
		if bytes.Compare(v.entryAt(mid), target) <= 0 {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	return lo
}

type dictHashInt64View struct {
	dictCount int
	hashes    []byte // [dictCount]uint64 LE
	values    []byte // [dictCount]int64 LE
	bw        int
	packed    []byte
}

func parseDictHashInt64Meta(data []byte, rows int) (dictHashInt64View, error) {
	var v dictHashInt64View
	if rows <= 0 || len(data) < 4 {
		return v, ErrCorruptStream
	}
	dictCountU32 := binary.LittleEndian.Uint32(data[0:4])
	if dictCountU32 == 0 || dictCountU32 > MaxDictHashEntries || dictCountU32 > uint32(rows) {
		return v, ErrCorruptStream
	}
	dictCount := int(dictCountU32)
	hashesBytes := uint64(dictCount) * 8
	valsBytes := uint64(dictCount) * 8
	bwPosU64 := uint64(4) + hashesBytes + valsBytes
	if bwPosU64+1 > uint64(len(data)) {
		return v, ErrCorruptStream
	}
	bwPos := int(bwPosU64)
	bw := int(data[bwPos])
	if bw > 13 {
		return v, ErrCorruptStream
	}
	packed := data[bwPos+1:]
	if len(packed) != packedByteLen(rows, bw) {
		return v, ErrCorruptStream
	}
	v.dictCount = dictCount
	v.hashes = data[4 : 4+hashesBytes]
	v.values = data[4+int(hashesBytes) : bwPos]
	v.bw = bw
	v.packed = packed

	// Validate strictly ascending order for safe binary search.
	var prev int64
	for d := 0; d < dictCount; d++ {
		cur := int64(binary.LittleEndian.Uint64(v.values[d*8 : d*8+8]))
		if d > 0 && prev >= cur {
			return v, ErrCorruptStream
		}
		prev = cur
	}
	return v, nil
}

func (v *dictHashInt64View) hashAt(d int) uint64 {
	return binary.LittleEndian.Uint64(v.hashes[d*8 : d*8+8])
}

func (v *dictHashInt64View) valueAt(d int) int64 {
	return int64(binary.LittleEndian.Uint64(v.values[d*8 : d*8+8]))
}

func decodeDictHashBytesColumn(batch *Batch, col *Column, rows int, data []byte) error {
	var offsetsBuf []uint32
	if batch != nil {
		offsetsBuf = batch.auxU32
	}
	v, newOffs, err := parseDictHashBytesMeta(data, rows, offsetsBuf)
	if batch != nil {
		batch.auxU32 = newOffs
	}
	if err != nil {
		col.DictRefs = col.DictRefs[:0]
		col.DictCodes = col.DictCodes[:0]
		return err
	}
	col.resizeDictRefs(v.dictCount)
	for d := 0; d < v.dictCount; d++ {
		l := int(binary.LittleEndian.Uint32(v.lengths[d*4 : d*4+4]))
		col.DictRefs[d] = PackRef(int(v.offsets[d]), l)
	}
	col.resizeArena(len(v.arena))
	copy(col.Arena, v.arena)

	col.resizeDictCodes(rows)
	unpackUint32(col.DictCodes, v.packed, v.bw)
	if uint32(1)<<uint(v.bw) > uint32(v.dictCount) {
		if maxUint32Slice(col.DictCodes) >= uint32(v.dictCount) {
			col.DictRefs = col.DictRefs[:0]
			col.DictCodes = col.DictCodes[:0]
			return ErrCorruptStream
		}
	}

	col.resizeRefs(rows)
	dictRefs := col.DictRefs
	dictCodes := col.DictCodes
	refs := col.Refs
	i := 0
	for ; i+4 <= rows; i += 4 {
		cw := dictCodes[i : i+4 : i+4]
		rw := refs[i : i+4 : i+4]
		rw[0] = dictRefs[cw[0]]
		rw[1] = dictRefs[cw[1]]
		rw[2] = dictRefs[cw[2]]
		rw[3] = dictRefs[cw[3]]
	}
	for ; i < rows; i++ {
		refs[i] = dictRefs[dictCodes[i]]
	}
	return nil
}

func decodeDictHashInt64Column(batch *Batch, col *Column, rows int, data []byte) error {
	v, err := parseDictHashInt64Meta(data, rows)
	if err != nil {
		return err
	}
	var codes []uint32
	if batch != nil {
		codes = batch.resizeDictIndices(rows)
	} else {
		codes = make([]uint32, rows)
	}
	unpackUint32(codes, v.packed, v.bw)
	if uint32(1)<<uint(v.bw) > uint32(v.dictCount) {
		if maxUint32Slice(codes) >= uint32(v.dictCount) {
			return ErrCorruptStream
		}
	}
	col.resizeI64(rows)
	dst := col.I64
	for i := 0; i < rows; i++ {
		dst[i] = v.valueAt(int(codes[i]))
	}
	return nil
}

func decodeDictHashBytesRow(batch *Batch, col *Column, rows, rowIdx int, data []byte) error {
	var offsetsBuf []uint32
	if batch != nil {
		offsetsBuf = batch.auxU32
	}
	v, newOffs, err := parseDictHashBytesMeta(data, rows, offsetsBuf)
	if batch != nil {
		batch.auxU32 = newOffs
	}
	if err != nil {
		return err
	}
	code := uint32(unpackBitWidthAt(v.packed, rowIdx, v.bw))
	if code >= uint32(v.dictCount) {
		return ErrCorruptStream
	}
	s := v.entryAt(int(code))
	col.resizeArena(len(s))
	copy(col.Arena, s)
	col.resizeRefs(1)
	col.Refs[0] = PackRef(0, len(s))
	col.DictRefs = col.DictRefs[:0]
	col.DictCodes = col.DictCodes[:0]
	col.Rows = 1
	return nil
}

func decodeDictHashInt64Row(col *Column, rows, rowIdx int, data []byte) error {
	v, err := parseDictHashInt64Meta(data, rows)
	if err != nil {
		return err
	}
	code := uint32(unpackBitWidthAt(v.packed, rowIdx, v.bw))
	if code >= uint32(v.dictCount) {
		return ErrCorruptStream
	}
	col.resizeI64(1)
	col.I64[0] = v.valueAt(int(code))
	col.Rows = 1
	return nil
}
