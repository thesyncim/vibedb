package storeio

import (
	"encoding/binary"
	"errors"
	"hash/crc32"
	"math"
	"slices"
)

// VBF1 is a B-epsilon-tree-inspired sorted leaf with an inline append-only
// micro-delta buffer, a 64-bit Bloom filter, and a compact 1-byte-per-slot
// fingerprint tag array.
//
// Design and invariants:
//   - Zero background goroutines and zero vacuum: every fold runs inline,
//     synchronously, and deterministically when the delta buffer fills.
//   - Random Put/Update/Delete appends only a 16-byte descriptor plus value bytes
//     to the delta buffer (O(1), no base rewrite). On overflow, a single inline
//     sort-merge fold compacts all deltas into strictly sorted, densely packed
//     base records (100% live base bytes, zero split holes).
//   - Point lookups test the 64-bit delta Bloom filter first; on a hit, they scan
//     deltaTags backward from newest to oldest so the latest write or tombstone
//     wins before falling back to binary search over sorted baseRecs.
//   - All wire integers are little-endian and protected by Castagnoli CRC32C
//     (headerCRC over bytes [0..27], frameCRC over [0..totalLen-4)).
//   - Not safe for concurrent use; callers synchronize access externally.
//   - Zero unsafe; warm Put/Get/Delete/RangeScanInto/OpenVBF1Into perform
//     0 B/op and 0 allocs/op when dst and scratch are reused.
const (
	vbfMagic0, vbfMagic1, vbfMagic2, vbfMagic3 = 'V', 'B', 'F', '1'
	vbfVersion                                 = 1
	vbfHdrLen                                  = 32
	vbfHdrCRCOff                               = 28
	vbfBloomLen                                = 8
	vbfRecLen                                  = 16
	vbfTrailerLen                              = 4

	// DefaultDeltaCap is the default inline micro-delta slot capacity.
	DefaultDeltaCap = 128
	// DefaultDeltaDataCap is the default inline micro-delta payload budget (4 KiB).
	DefaultDeltaDataCap = 4096

	vbfMaxDeltaCap     = 256
	vbfMaxDeltaDataCap = 16 << 20
	vbfMaxBaseRecs     = 1 << 20
	vbfMaxValLen       = math.MaxUint16

	vbfOpPut    uint8 = 1
	vbfOpDelete uint8 = 2
)

var (
	// ErrVBF1Corrupt reports a truncated, malformed, unsorted, CRC-invalid, or
	// bloom-mismatched VBF1 leaf frame.
	ErrVBF1Corrupt = errors.New("storeio: corrupt VBF1 buffered delta leaf")
	// ErrVBF1Limit reports a value, record count, or buffer budget exceeding VBF1 bounds.
	ErrVBF1Limit = errors.New("storeio: VBF1 buffered delta leaf exceeds limit")

	vbfCRCTable = crc32.MakeTable(crc32.Castagnoli)
)

type vbfBaseRec struct {
	key    uint64
	valOff uint32
	valLen uint32
}

type vbfDeltaRec struct {
	key    uint64
	valOff uint32
	valLen uint16
	op     uint8
	fp     uint8
}

// VBFRecord is a borrowed (Key, Value) view returned by RangeScanInto.
// Value remains valid until the next mutation, Fold, or Reset on the leaf.
type VBFRecord struct {
	Key   uint64
	Value []byte
}

// VBFScratch owns reusable caller-allocated buffers so inline folds and
// RangeScanInto perform zero heap allocations once warm.
type VBFScratch struct {
	order      []uint16
	dedup      []vbfDeltaRec
	mergedRecs []vbfBaseRec
	mergedData []byte
}

// BufferedDeltaLeaf holds a strictly sorted base record slab paired with an
// inline append-only micro-delta buffer. All hot slices are pointer-free.
type BufferedDeltaLeaf struct {
	baseRecs     []vbfBaseRec
	baseData     []byte
	deltaRecs    []vbfDeltaRec
	deltaData    []byte
	deltaTags    [vbfMaxDeltaCap]uint8
	deltaBloom   uint64
	deltaCap     int
	deltaDataCap int
	folds        uint64
}

// NewBufferedDeltaLeaf initializes a leaf with inline delta slot cap deltaCap
// and payload budget deltaDataCap (0 selects defaults: 128 slots, 4 KiB).
func NewBufferedDeltaLeaf(deltaCap, deltaDataCap int) *BufferedDeltaLeaf {
	if deltaCap <= 0 {
		deltaCap = DefaultDeltaCap
	}
	if deltaCap > vbfMaxDeltaCap {
		deltaCap = vbfMaxDeltaCap
	}
	if deltaDataCap <= 0 {
		deltaDataCap = DefaultDeltaDataCap
	}
	if deltaDataCap > vbfMaxDeltaDataCap {
		deltaDataCap = vbfMaxDeltaDataCap
	}
	return &BufferedDeltaLeaf{
		deltaRecs:    make([]vbfDeltaRec, 0, deltaCap),
		deltaData:    make([]byte, 0, deltaDataCap),
		deltaCap:     deltaCap,
		deltaDataCap: deltaDataCap,
	}
}

// Reset clears all base and delta records while retaining backing capacity.
func (l *BufferedDeltaLeaf) Reset() {
	l.baseRecs = l.baseRecs[:0]
	l.baseData = l.baseData[:0]
	l.deltaRecs = l.deltaRecs[:0]
	l.deltaData = l.deltaData[:0]
	clear(l.deltaTags[:])
	l.deltaBloom = 0
	l.folds = 0
}

// BaseCount returns the number of sorted records currently compacted in base.
func (l *BufferedDeltaLeaf) BaseCount() int { return len(l.baseRecs) }

// DeltaCount returns the number of buffered mutations awaiting fold.
func (l *BufferedDeltaLeaf) DeltaCount() int { return len(l.deltaRecs) }

// Folds returns the number of synchronous inline sort-merge folds performed.
func (l *BufferedDeltaLeaf) Folds() uint64 { return l.folds }

// PayloadBytes returns total serialized payload bytes currently held in base + delta.
func (l *BufferedDeltaLeaf) PayloadBytes() int {
	return len(l.baseRecs)*vbfRecLen + len(l.baseData) + len(l.deltaRecs)*vbfRecLen + len(l.deltaData)
}

// BaseFillRatio returns the fraction of base storage occupied by live data (1.0 when folded).
func (l *BufferedDeltaLeaf) BaseFillRatio() float64 {
	total := l.PayloadBytes()
	if total == 0 {
		return 1.0
	}
	live := len(l.baseRecs)*vbfRecLen + len(l.baseData)
	if len(l.deltaRecs) == 0 {
		return 1.0
	}
	return float64(live) / float64(total)
}

func vbfHash64(k uint64) uint64 {
	k ^= k >> 30
	k *= 0xbf58476d1ce4e5b9
	k ^= k >> 27
	k *= 0x94d049bb133111eb
	k ^= k >> 31
	return k
}

func vbfBloomAndFP(k uint64) (uint64, uint8) {
	h := vbfHash64(k)
	mask := (uint64(1) << (h & 63)) | (uint64(1) << ((h >> 17) & 63))
	fp := uint8(h>>56) | 1
	return mask, fp
}

// Put appends an insert or update delta for key. If the inline micro-delta
// buffer is full, it synchronously folds all buffered deltas into the sorted
// base using sc before appending. Values larger than 65,535 bytes return ErrVBF1Limit.
func (l *BufferedDeltaLeaf) Put(key uint64, val []byte, sc *VBFScratch) error {
	if len(val) > vbfMaxValLen {
		return ErrVBF1Limit
	}
	if len(val) > l.deltaDataCap {
		if len(l.deltaRecs) > 0 {
			l.Fold(sc)
		}
		return l.applySingleBase(key, val, vbfOpPut, sc)
	}
	if len(l.deltaRecs) >= l.deltaCap || len(l.deltaData)+len(val) > l.deltaDataCap {
		l.Fold(sc)
	}
	slot := len(l.deltaRecs)
	off := uint32(len(l.deltaData))
	l.deltaData = append(l.deltaData, val...)
	mask, fp := vbfBloomAndFP(key)
	l.deltaTags[slot] = fp
	l.deltaBloom |= mask
	l.deltaRecs = append(l.deltaRecs, vbfDeltaRec{
		key:    key,
		valOff: off,
		valLen: uint16(len(val)),
		op:     vbfOpPut,
		fp:     fp,
	})
	return nil
}

// Delete appends a tombstone delta for key, folding inline if the delta buffer is full.
func (l *BufferedDeltaLeaf) Delete(key uint64, sc *VBFScratch) error {
	if len(l.deltaRecs) >= l.deltaCap {
		l.Fold(sc)
	}
	slot := len(l.deltaRecs)
	mask, fp := vbfBloomAndFP(key)
	l.deltaTags[slot] = fp
	l.deltaBloom |= mask
	l.deltaRecs = append(l.deltaRecs, vbfDeltaRec{
		key: key,
		op:  vbfOpDelete,
		fp:  fp,
	})
	return nil
}

// Get returns a zero-copy view of the latest value for key across the inline
// micro-delta buffer and sorted base. Returns (nil, false) if absent or deleted.
func (l *BufferedDeltaLeaf) Get(key uint64) ([]byte, bool) {
	if len(l.deltaRecs) > 0 {
		mask, fp := vbfBloomAndFP(key)
		if l.deltaBloom&mask == mask {
			for i := len(l.deltaRecs) - 1; i >= 0; i-- {
				if l.deltaTags[i] != fp {
					continue
				}
				rec := l.deltaRecs[i]
				if rec.key != key {
					continue
				}
				if rec.op == vbfOpDelete {
					return nil, false
				}
				return l.deltaData[rec.valOff : rec.valOff+uint32(rec.valLen)], true
			}
		}
	}
	idx, ok := l.searchBase(key)
	if !ok {
		return nil, false
	}
	rec := l.baseRecs[idx]
	return l.baseData[rec.valOff : rec.valOff+rec.valLen], true
}

func (l *BufferedDeltaLeaf) searchBase(key uint64) (int, bool) {
	recs := l.baseRecs
	lo, hi := 0, len(recs)
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if recs[mid].key < key {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	if lo < len(recs) && recs[lo].key == key {
		return lo, true
	}
	return lo, false
}

// Fold synchronously merges all pending micro-deltas into the strictly sorted,
// densely packed base slab. Latest mutation per duplicate key wins and deleted
// keys are removed with zero leftover holes. Zero heap allocations once sc is warm.
func (l *BufferedDeltaLeaf) Fold(sc *VBFScratch) {
	if len(l.deltaRecs) == 0 {
		return
	}
	var local VBFScratch
	if sc == nil {
		sc = &local
	}
	dedup := l.dedupSortedDeltas(sc)

	baseLen := len(l.baseRecs)
	sc.mergedRecs = slices.Grow(sc.mergedRecs[:0], baseLen+len(dedup))[:0]
	sc.mergedData = slices.Grow(sc.mergedData[:0], len(l.baseData)+len(l.deltaData))[:0]

	bi, di := 0, 0
	for bi < baseLen && di < len(dedup) {
		b := l.baseRecs[bi]
		d := dedup[di]
		switch {
		case b.key < d.key:
			off := uint32(len(sc.mergedData))
			sc.mergedData = append(sc.mergedData, l.baseData[b.valOff:b.valOff+b.valLen]...)
			sc.mergedRecs = append(sc.mergedRecs, vbfBaseRec{key: b.key, valOff: off, valLen: b.valLen})
			bi++
		case b.key > d.key:
			if d.op == vbfOpPut {
				off := uint32(len(sc.mergedData))
				sc.mergedData = append(sc.mergedData, l.deltaData[d.valOff:d.valOff+uint32(d.valLen)]...)
				sc.mergedRecs = append(sc.mergedRecs, vbfBaseRec{key: d.key, valOff: off, valLen: uint32(d.valLen)})
			}
			di++
		default:
			if d.op == vbfOpPut {
				off := uint32(len(sc.mergedData))
				sc.mergedData = append(sc.mergedData, l.deltaData[d.valOff:d.valOff+uint32(d.valLen)]...)
				sc.mergedRecs = append(sc.mergedRecs, vbfBaseRec{key: d.key, valOff: off, valLen: uint32(d.valLen)})
			}
			bi++
			di++
		}
	}
	for ; bi < baseLen; bi++ {
		b := l.baseRecs[bi]
		off := uint32(len(sc.mergedData))
		sc.mergedData = append(sc.mergedData, l.baseData[b.valOff:b.valOff+b.valLen]...)
		sc.mergedRecs = append(sc.mergedRecs, vbfBaseRec{key: b.key, valOff: off, valLen: b.valLen})
	}
	for ; di < len(dedup); di++ {
		d := dedup[di]
		if d.op == vbfOpPut {
			off := uint32(len(sc.mergedData))
			sc.mergedData = append(sc.mergedData, l.deltaData[d.valOff:d.valOff+uint32(d.valLen)]...)
			sc.mergedRecs = append(sc.mergedRecs, vbfBaseRec{key: d.key, valOff: off, valLen: uint32(d.valLen)})
		}
	}

	l.baseRecs = append(l.baseRecs[:0], sc.mergedRecs...)
	l.baseData = append(l.baseData[:0], sc.mergedData...)
	l.deltaRecs = l.deltaRecs[:0]
	l.deltaData = l.deltaData[:0]
	clear(l.deltaTags[:])
	l.deltaBloom = 0
	l.folds++
}

func (l *BufferedDeltaLeaf) applySingleBase(key uint64, val []byte, op uint8, sc *VBFScratch) error {
	var local VBFScratch
	if sc == nil {
		sc = &local
	}
	baseLen := len(l.baseRecs)
	sc.mergedRecs = slices.Grow(sc.mergedRecs[:0], baseLen+1)[:0]
	sc.mergedData = slices.Grow(sc.mergedData[:0], len(l.baseData)+len(val))[:0]
	inserted := false
	for _, b := range l.baseRecs {
		if !inserted && b.key >= key {
			if op == vbfOpPut {
				off := uint32(len(sc.mergedData))
				sc.mergedData = append(sc.mergedData, val...)
				sc.mergedRecs = append(sc.mergedRecs, vbfBaseRec{key: key, valOff: off, valLen: uint32(len(val))})
			}
			inserted = true
			if b.key == key {
				continue
			}
		}
		off := uint32(len(sc.mergedData))
		sc.mergedData = append(sc.mergedData, l.baseData[b.valOff:b.valOff+b.valLen]...)
		sc.mergedRecs = append(sc.mergedRecs, vbfBaseRec{key: b.key, valOff: off, valLen: b.valLen})
	}
	if !inserted && op == vbfOpPut {
		off := uint32(len(sc.mergedData))
		sc.mergedData = append(sc.mergedData, val...)
		sc.mergedRecs = append(sc.mergedRecs, vbfBaseRec{key: key, valOff: off, valLen: uint32(len(val))})
	}
	l.baseRecs = append(l.baseRecs[:0], sc.mergedRecs...)
	l.baseData = append(l.baseData[:0], sc.mergedData...)
	l.folds++
	return nil
}

// dedupSortedDeltas sorts delta indices by (key ASC, slot DESC) and keeps only
// the newest mutation per key. Zero allocations once sc is warm.
func (l *BufferedDeltaLeaf) dedupSortedDeltas(sc *VBFScratch) []vbfDeltaRec {
	n := len(l.deltaRecs)
	ord := slices.Grow(sc.order[:0], n)[:n]
	for i := range n {
		ord[i] = uint16(i)
	}
	// Shell sort by (key ASC, original index DESC) so newest entry comes first.
	for gap := n >> 1; gap > 0; gap >>= 1 {
		for i := gap; i < n; i++ {
			cur := ord[i]
			ck := l.deltaRecs[cur].key
			j := i
			for j >= gap {
				prev := ord[j-gap]
				pk := l.deltaRecs[prev].key
				if pk < ck || (pk == ck && prev > cur) {
					break
				}
				ord[j] = prev
				j -= gap
			}
			ord[j] = cur
		}
	}
	sc.order = ord
	dedup := slices.Grow(sc.dedup[:0], n)[:0]
	for i, idx := range ord {
		rec := l.deltaRecs[idx]
		if i > 0 && rec.key == dedup[len(dedup)-1].key {
			continue
		}
		dedup = append(dedup, rec)
	}
	sc.dedup = dedup
	return dedup
}

// RangeScanInto appends all live records with key in [keyLo, keyHi] in strictly
// ascending key order across both sorted base and pending micro-deltas.
func (l *BufferedDeltaLeaf) RangeScanInto(dst []VBFRecord, keyLo, keyHi uint64, sc *VBFScratch) []VBFRecord {
	if keyLo > keyHi {
		return dst
	}
	bi, _ := l.searchBase(keyLo)
	if len(l.deltaRecs) == 0 {
		for ; bi < len(l.baseRecs) && l.baseRecs[bi].key <= keyHi; bi++ {
			b := l.baseRecs[bi]
			dst = append(dst, VBFRecord{Key: b.key, Value: l.baseData[b.valOff : b.valOff+b.valLen]})
		}
		return dst
	}
	var local VBFScratch
	if sc == nil {
		sc = &local
	}
	dedup := l.dedupSortedDeltas(sc)
	di := 0
	for di < len(dedup) && dedup[di].key < keyLo {
		di++
	}
	for {
		hasB := bi < len(l.baseRecs) && l.baseRecs[bi].key <= keyHi
		hasD := di < len(dedup) && dedup[di].key <= keyHi
		if !hasB && !hasD {
			break
		}
		switch {
		case hasB && (!hasD || l.baseRecs[bi].key < dedup[di].key):
			b := l.baseRecs[bi]
			dst = append(dst, VBFRecord{Key: b.key, Value: l.baseData[b.valOff : b.valOff+b.valLen]})
			bi++
		case hasD && (!hasB || dedup[di].key < l.baseRecs[bi].key):
			d := dedup[di]
			if d.op == vbfOpPut {
				dst = append(dst, VBFRecord{Key: d.key, Value: l.deltaData[d.valOff : d.valOff+uint32(d.valLen)]})
			}
			di++
		default:
			d := dedup[di]
			if d.op == vbfOpPut {
				dst = append(dst, VBFRecord{Key: d.key, Value: l.deltaData[d.valOff : d.valOff+uint32(d.valLen)]})
			}
			bi++
			di++
		}
	}
	return dst
}

// MarshalVBF1Into serializes l into a fail-closed, CRC32C-protected VBF1 frame.
func (l *BufferedDeltaLeaf) MarshalVBF1Into(dst []byte) ([]byte, error) {
	if len(l.baseRecs) > vbfMaxBaseRecs || len(l.deltaRecs) > vbfMaxDeltaCap {
		return dst, ErrVBF1Limit
	}
	payLen := uint64(vbfBloomLen) +
		uint64(len(l.baseRecs))*vbfRecLen + uint64(len(l.baseData)) +
		uint64(len(l.deltaRecs))*vbfRecLen + uint64(len(l.deltaData))
	totalU64 := uint64(vbfHdrLen) + payLen + uint64(vbfTrailerLen)
	if totalU64 > uint64(math.MaxInt) {
		return dst, ErrVBF1Limit
	}
	total := int(totalU64)
	start := len(dst)
	dst = slices.Grow(dst, total)[:start+total]
	buf := dst[start : start+total]

	buf[0], buf[1], buf[2], buf[3] = vbfMagic0, vbfMagic1, vbfMagic2, vbfMagic3
	buf[4] = vbfVersion
	buf[5] = 0
	binary.LittleEndian.PutUint16(buf[6:8], uint16(l.deltaCap))
	binary.LittleEndian.PutUint32(buf[8:12], uint32(len(l.baseRecs)))
	binary.LittleEndian.PutUint32(buf[12:16], uint32(len(l.deltaRecs)))
	binary.LittleEndian.PutUint32(buf[16:20], uint32(len(l.baseData)))
	binary.LittleEndian.PutUint32(buf[20:24], uint32(len(l.deltaData)))
	binary.LittleEndian.PutUint32(buf[24:28], uint32(l.deltaDataCap))
	binary.LittleEndian.PutUint32(buf[vbfHdrCRCOff:vbfHdrLen], crc32.Checksum(buf[:vbfHdrCRCOff], vbfCRCTable))

	pos := vbfHdrLen
	binary.LittleEndian.PutUint64(buf[pos:pos+8], l.deltaBloom)
	pos += vbfBloomLen
	for _, b := range l.baseRecs {
		binary.LittleEndian.PutUint64(buf[pos:pos+8], b.key)
		binary.LittleEndian.PutUint32(buf[pos+8:pos+12], b.valOff)
		binary.LittleEndian.PutUint32(buf[pos+12:pos+16], b.valLen)
		pos += vbfRecLen
	}
	pos += copy(buf[pos:], l.baseData)
	for _, d := range l.deltaRecs {
		binary.LittleEndian.PutUint64(buf[pos:pos+8], d.key)
		binary.LittleEndian.PutUint32(buf[pos+8:pos+12], d.valOff)
		binary.LittleEndian.PutUint16(buf[pos+12:pos+14], d.valLen)
		buf[pos+14] = d.op
		buf[pos+15] = d.fp
		pos += vbfRecLen
	}
	pos += copy(buf[pos:], l.deltaData)
	binary.LittleEndian.PutUint32(buf[pos:pos+vbfTrailerLen], crc32.Checksum(buf[:pos], vbfCRCTable))
	return dst, nil
}

// OpenVBF1Into validates a VBF1 frame fail-closed (magic, version, headerCRC,
// frameCRC, bounds, sorted unique base keys, op tags, value spans, and delta
// Bloom consistency) and decodes it into dst reusing backing memory.
func OpenVBF1Into(dst *BufferedDeltaLeaf, src []byte) error {
	if dst == nil || len(src) < vbfHdrLen+vbfBloomLen+vbfTrailerLen {
		return ErrVBF1Corrupt
	}
	if src[0] != vbfMagic0 || src[1] != vbfMagic1 || src[2] != vbfMagic2 || src[3] != vbfMagic3 ||
		src[4] != vbfVersion || src[5] != 0 {
		return ErrVBF1Corrupt
	}
	if crc32.Checksum(src[:vbfHdrCRCOff], vbfCRCTable) != binary.LittleEndian.Uint32(src[vbfHdrCRCOff:vbfHdrLen]) {
		return ErrVBF1Corrupt
	}
	deltaCap := int(binary.LittleEndian.Uint16(src[6:8]))
	baseCount := uint64(binary.LittleEndian.Uint32(src[8:12]))
	deltaCount := uint64(binary.LittleEndian.Uint32(src[12:16]))
	baseDataLen := uint64(binary.LittleEndian.Uint32(src[16:20]))
	deltaDataLen := uint64(binary.LittleEndian.Uint32(src[20:24]))
	deltaDataCap := int(binary.LittleEndian.Uint32(src[24:28]))
	if deltaCap == 0 || deltaCap > vbfMaxDeltaCap || deltaDataCap <= 0 || deltaDataCap > vbfMaxDeltaDataCap ||
		baseCount > vbfMaxBaseRecs || deltaCount > uint64(deltaCap) || deltaDataLen > uint64(deltaDataCap) {
		return ErrVBF1Corrupt
	}
	payEnd := uint64(vbfHdrLen) + vbfBloomLen + baseCount*vbfRecLen + baseDataLen + deltaCount*vbfRecLen + deltaDataLen
	if payEnd+vbfTrailerLen != uint64(len(src)) {
		return ErrVBF1Corrupt
	}
	if crc32.Checksum(src[:payEnd], vbfCRCTable) != binary.LittleEndian.Uint32(src[payEnd:payEnd+vbfTrailerLen]) {
		return ErrVBF1Corrupt
	}

	pos := vbfHdrLen
	storedBloom := binary.LittleEndian.Uint64(src[pos : pos+8])
	pos += vbfBloomLen

	dst.deltaCap = deltaCap
	dst.deltaDataCap = deltaDataCap
	dst.baseRecs = slices.Grow(dst.baseRecs[:0], int(baseCount))[:int(baseCount)]
	var prevKey uint64
	for i := range int(baseCount) {
		k := binary.LittleEndian.Uint64(src[pos : pos+8])
		off := binary.LittleEndian.Uint32(src[pos+8 : pos+12])
		ln := binary.LittleEndian.Uint32(src[pos+12 : pos+16])
		pos += vbfRecLen
		if (i > 0 && k <= prevKey) || uint64(off)+uint64(ln) > baseDataLen {
			dst.Reset()
			return ErrVBF1Corrupt
		}
		dst.baseRecs[i] = vbfBaseRec{key: k, valOff: off, valLen: ln}
		prevKey = k
	}
	dst.baseData = slices.Grow(dst.baseData[:0], int(baseDataLen))[:int(baseDataLen)]
	copy(dst.baseData, src[pos:pos+int(baseDataLen)])
	pos += int(baseDataLen)

	clear(dst.deltaTags[:])
	dst.deltaRecs = slices.Grow(dst.deltaRecs[:0], int(deltaCount))[:int(deltaCount)]
	var recomputedBloom uint64
	for i := range int(deltaCount) {
		k := binary.LittleEndian.Uint64(src[pos : pos+8])
		off := binary.LittleEndian.Uint32(src[pos+8 : pos+12])
		ln := binary.LittleEndian.Uint16(src[pos+12 : pos+14])
		op := src[pos+14]
		fp := src[pos+15]
		pos += vbfRecLen
		wantMask, wantFP := vbfBloomAndFP(k)
		if (op != vbfOpPut && op != vbfOpDelete) || fp != wantFP ||
			(op == vbfOpDelete && ln != 0) || uint64(off)+uint64(ln) > deltaDataLen {
			dst.Reset()
			return ErrVBF1Corrupt
		}
		recomputedBloom |= wantMask
		dst.deltaTags[i] = fp
		dst.deltaRecs[i] = vbfDeltaRec{key: k, valOff: off, valLen: ln, op: op, fp: fp}
	}
	if recomputedBloom != storedBloom {
		dst.Reset()
		return ErrVBF1Corrupt
	}
	dst.deltaBloom = storedBloom
	dst.deltaData = slices.Grow(dst.deltaData[:0], int(deltaDataLen))[:int(deltaDataLen)]
	copy(dst.deltaData, src[pos:pos+int(deltaDataLen)])
	return nil
}
