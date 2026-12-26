package storeio

import (
	"encoding/binary"
	"errors"
	"hash/crc32"
	"math"
	"math/bits"
	"slices"

	"github.com/thesyncim/vibedb/internal/crc32c"
)

const (
	vsk1Magic0      = 'V'
	vsk1Magic1      = 'S'
	vsk1Magic2      = 'K'
	vsk1Magic3      = '1'
	vsk1Version     = 1
	vsk1HdrLen      = 32
	vsk1CRCOffset   = 28
	vsk1DescSize    = 36
	vsk1MaxCols     = 64
	vsk1MaxRetries  = 24
	vsk1MaxSegCount = 1<<16 - 1

	// VSK1FlagHilbert marks that the optional 2D/3D curve bounds use Hilbert
	// ordering instead of Morton Z-order.
	VSK1FlagHilbert uint8 = 1 << 0
)

// VSK1FilterKind identifies the succinct membership filter stored per (leaf, col).
type VSK1FilterKind uint8

const (
	VSK1FilterNone         VSK1FilterKind = iota // empty or all-null (0 filter bytes)
	VSK1FilterSingle                             // single distinct value stored inline as min==max (0 filter bytes)
	VSK1FilterFuse8                              // 8-bit Binary-Fuse / XOR filter (FPR ~ 1/256)
	VSK1FilterFuse16                             // 16-bit Binary-Fuse / XOR filter (FPR ~ 1/65536)
	VSK1FilterTokenFuse8                         // 8-bit Binary-Fuse3 / XOR filter over ASCII-lowercased [a-z0-9_]+ tokens (min len 2)
	VSK1FilterTrigramFuse8                       // 8-bit Binary-Fuse3 / XOR filter over ASCII-lowercased 3-byte trigrams
)

// VSK1 per-(leaf, col) flag bits.
const (
	VSK1ColHasNull        uint8 = 1 << 0
	VSK1ColAllNull        uint8 = 1 << 1
	VSK1ColIsStringHash   uint8 = 1 << 2
	VSK1ColHasFoldToASCII uint8 = 1 << 3
)

// ErrVSK1Corrupt reports a truncated, overflowed, out-of-bounds, or CRC-failed VSK1 buffer.
var ErrVSK1Corrupt = errors.New("storeio: corrupt VSK1 smart skip index")

var vsk1CRCTable = crc32c.Table

func vsk1CRC32(hdrPrefix, payload []byte) uint32 {
	c := crc32.Update(0, vsk1CRCTable, hdrPrefix)
	return crc32.Update(c, vsk1CRCTable, payload)
}

func vsk1Mix64(x uint64) uint64 {
	x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9
	x = (x ^ (x >> 27)) * 0x94d049bb133111eb
	return x ^ (x >> 31)
}

func vsk1HashInt64(v int64) uint64 {
	return vsk1Mix64(uint64(v))
}

func vsk1HashBytes(b []byte) uint64 {
	h := uint64(14695981039346656037)
	for _, c := range b {
		h ^= uint64(c)
		h *= 1099511628211
	}
	return vsk1Mix64(h)
}

func vsk1Fingerprint8(h uint64) uint8 {
	return uint8(h ^ (h >> 32))
}

func vsk1Fingerprint16(h uint64) uint16 {
	return uint16(h ^ (h >> 32))
}

// vsk1FuseParams returns 3-wise XOR (segCount==3, arbitrary segLen) or
// Binary-Fuse3 (segCount>3, power-of-2 segLen) geometry for n distinct keys
// using 64-bit arithmetic (safe on 32-bit targets).
func vsk1FuseParams(n int) (segLen uint32, segCount uint16) {
	if n < 2048 {
		// Exact 3-partition XOR: 1.23*n + 32 slots, zero power-of-2 rounding waste.
		raw := (uint64(n)*123)/100 + 32
		perSeg := (raw + 2) / 3
		if perSeg < 2 {
			perSeg = 2
		}
		return uint32(perSeg), 3
	}
	// Binary-Fuse3 sizing (Graf & Lemire 2022): approaches 1.125x lower bound.
	// Use half-size segment power-of-2 so segment rounding waste stays small.
	arity := 3.33
	ln := math.Log(float64(n))
	exp := int(math.Floor(ln/math.Log(arity)+2.25)) - 1
	if exp < 4 {
		exp = 4
	}
	if exp > 18 {
		exp = 18
	}
	sl := uint32(1) << uint(exp)
	sizeFactor := math.Max(1.125, 0.875+0.25*math.Log(1_000_000.0)/ln)
	capNeeded := uint64(math.Ceil(sizeFactor * float64(n)))
	sc := uint64((capNeeded + uint64(sl) - 1) / uint64(sl))
	if sc < 4 {
		sc = 4
	}
	if sc > vsk1MaxSegCount {
		sc = vsk1MaxSegCount
	}
	return sl, uint16(sc)
}

func vsk1FuseSlots(keyHash uint64, seed uint32, segLen uint32, segCount uint16) (h0, h1, h2 uint32) {
	h := vsk1Mix64(keyHash + uint64(seed)*0x9e3779b97f4a7c15)
	if segCount == 3 {
		// Exact 3-partition XOR: works for any segLen >= 2 (zero power-of-2 waste).
		sl := uint64(segLen)
		p0, _ := bits.Mul64(h, sl)
		p1, _ := bits.Mul64(bits.RotateLeft64(h, 21), sl)
		p2, _ := bits.Mul64(bits.RotateLeft64(h, 42), sl)
		return uint32(p0), segLen + uint32(p1), 2*segLen + uint32(p2)
	}
	segMask := segLen - 1
	segCountLen := uint64(segCount-2) * uint64(segLen)
	hi, _ := bits.Mul64(h, segCountLen)
	h0 = uint32(hi)
	h1 = h0 + segLen
	h2 = h1 + segLen
	h1 ^= uint32(h>>18) & segMask
	h2 ^= uint32(h) & segMask
	return h0, h1, h2
}

type vsk1BuildEntry struct {
	key  uint64
	slot uint32
}

func vsk1ValidateFuseGeom(segLen, segCount uint64) (capSlots uint64, ok bool) {
	if segLen == 0 || segCount < 3 || (segCount > 3 && segLen&(segLen-1) != 0) {
		return 0, false
	}
	if segLen > math.MaxUint64/segCount {
		return 0, false
	}
	return segLen * segCount, true
}

func vsk1PeelWithRetry(hashes []uint64, seedBase uint32, sc *VSK1TokenScratch) (order []vsk1BuildEntry, segLen uint32, segCount uint16, seed uint32, ok bool) {
	segLen, segCount = vsk1FuseParams(len(hashes))
	order, seed, ok = vsk1PeelBuildInto(hashes, segLen, segCount, seedBase, sc)
	if !ok {
		// Rare peel exhaustion: bump geometry and retry once.
		if segCount == 3 {
			segLen += max(uint32(4), segLen/8)
			order, seed, ok = vsk1PeelBuildInto(hashes, segLen, segCount, seedBase^0x27d4eb2d, sc)
		} else if segCount < vsk1MaxSegCount {
			segCount++
			order, seed, ok = vsk1PeelBuildInto(hashes, segLen, segCount, seedBase^0x27d4eb2d, sc)
		}
	}
	return order, segLen, segCount, seed, ok
}

func vsk1PeelBuildInto(hashes []uint64, segLen uint32, segCount uint16, seedBase uint32, sc *VSK1TokenScratch) (order []vsk1BuildEntry, seed uint32, ok bool) {
	n := len(hashes)
	capacity := int(segCount) * int(segLen)
	var t2count []uint8
	var t2hash []uint64
	var queue []uint32
	if sc != nil {
		if cap(sc.t2count) < capacity {
			sc.t2count = make([]uint8, capacity)
		}
		t2count = sc.t2count[:capacity]
		if cap(sc.t2hash) < capacity {
			sc.t2hash = make([]uint64, capacity)
		}
		t2hash = sc.t2hash[:capacity]
		if cap(sc.queue) < capacity {
			sc.queue = make([]uint32, 0, capacity)
		}
		queue = sc.queue[:0]
		if cap(sc.order) < n {
			sc.order = make([]vsk1BuildEntry, 0, n)
		}
		order = sc.order[:0]
	} else {
		t2count = make([]uint8, capacity)
		t2hash = make([]uint64, capacity)
		queue = make([]uint32, 0, capacity)
		order = make([]vsk1BuildEntry, 0, n)
	}

	for attempt := range uint32(vsk1MaxRetries) {
		seed = seedBase + attempt
		clear(t2count)
		clear(t2hash)
		queue = queue[:0]
		order = order[:0]
		overflowed := false

		for _, kh := range hashes {
			h0, h1, h2 := vsk1FuseSlots(kh, seed, segLen, segCount)
			if t2count[h0] == 255 || t2count[h1] == 255 || t2count[h2] == 255 {
				overflowed = true
				break
			}
			t2count[h0]++
			t2hash[h0] ^= kh
			t2count[h1]++
			t2hash[h1] ^= kh
			t2count[h2]++
			t2hash[h2] ^= kh
		}
		if overflowed {
			continue
		}
		for i := range capacity {
			if t2count[i] == 1 {
				queue = append(queue, uint32(i))
			}
		}
		head := 0
		for head < len(queue) {
			slot := queue[head]
			head++
			if t2count[slot] != 1 {
				continue
			}
			kh := t2hash[slot]
			order = append(order, vsk1BuildEntry{key: kh, slot: slot})
			h0, h1, h2 := vsk1FuseSlots(kh, seed, segLen, segCount)
			t2count[h0]--
			t2hash[h0] ^= kh
			if t2count[h0] == 1 {
				queue = append(queue, h0)
			}
			t2count[h1]--
			t2hash[h1] ^= kh
			if t2count[h1] == 1 {
				queue = append(queue, h1)
			}
			t2count[h2]--
			t2hash[h2] ^= kh
			if t2count[h2] == 1 {
				queue = append(queue, h2)
			}
		}
		if len(order) == n {
			if sc != nil {
				sc.queue = queue
				sc.order = order
			}
			return order, seed, true
		}
	}
	if sc != nil {
		sc.queue = queue
		sc.order = order
	}
	return nil, 0, false
}

func vsk1DedupHashes(hashes []uint64) []uint64 {
	if len(hashes) <= 1 {
		return hashes
	}
	slices.Sort(hashes)
	out := 1
	for i := 1; i < len(hashes); i++ {
		if hashes[i] != hashes[out-1] {
			hashes[out] = hashes[i]
			out++
		}
	}
	return hashes[:out]
}

// VSK1ColInput describes one column's values for one leaf when building VSK1.
type VSK1ColInput struct {
	FilterBits uint8    // 8 or 16 (0 disables membership filter, keeps min/max/null stats)
	IsString   bool     // true if values are supplied via StringHashes / Strings
	HasNull    bool     // true if any row in this leaf is NULL
	AllNull    bool     // true if every row in this leaf is NULL
	MinVal     int64    // exact min (ignored when AllNull or IsString)
	MaxVal     int64    // exact max (ignored when AllNull or IsString)
	Ints       []int64  // non-NULL int64 values (optional if AllNull)
	Strings    [][]byte // non-NULL string values (optional if AllNull)
}

// VSK1LeafInput describes one leaf (row group) when building VSK1.
type VSK1LeafInput struct {
	RowCount uint32
	Cols     []VSK1ColInput
	// Optional 2D/3D quantized coordinates for space-filling curve bounding boxes.
	MinCoord [3]uint32
	MaxCoord [3]uint32
}

// VSK1Config configures VSK1 construction.
type VSK1Config struct {
	NumCols  int
	BBoxDims int // 0, 2, or 3
	Hilbert  bool
	Seed     uint32
}

type vsk1ColDesc struct {
	minVal    int64
	maxVal    int64
	distinct  uint32
	seed      uint32
	filterOff uint32
	segLen    uint32
	segCount  uint16
	kind      VSK1FilterKind
	flags     uint8
}

// VSK1Builder builds a compact, CRC32C-checked VSK1 smart skip sidecar.
type VSK1Builder struct {
	cfg     VSK1Config
	leaves  []uint32
	bboxes  []vsk1BBox
	descs   []vsk1ColDesc
	filters []byte
	total   uint64

	hashes []uint64
	peelSc VSK1TokenScratch
	fp8    []uint8
	fp16   []uint16
}

type vsk1BBox struct {
	minCode  uint64
	maxCode  uint64
	minCoord [3]uint32
	maxCoord [3]uint32
}

// NewVSK1Builder creates a new VSK1Builder.
func NewVSK1Builder(cfg VSK1Config) (*VSK1Builder, error) {
	if cfg.NumCols <= 0 || cfg.NumCols > vsk1MaxCols {
		return nil, ErrVSK1Corrupt
	}
	if cfg.BBoxDims != 0 && cfg.BBoxDims != 2 && cfg.BBoxDims != 3 {
		return nil, ErrVSK1Corrupt
	}
	if cfg.Seed == 0 {
		cfg.Seed = 0x517cc1b7
	}
	return &VSK1Builder{cfg: cfg}, nil
}

func (b *VSK1Builder) encodeCurve(c [3]uint32) uint64 {
	if b.cfg.BBoxDims == 2 {
		if b.cfg.Hilbert {
			return HilbertEncode2D(c[0], c[1])
		}
		return MortonEncode2D(c[0], c[1])
	}
	if b.cfg.Hilbert {
		return HilbertEncode3D(c[0], c[1], c[2])
	}
	return MortonEncode3D(c[0], c[1], c[2])
}

// AddLeaf encodes and appends one leaf's column skip descriptors, Binary-Fuse/XOR
// filters, and optional 2D/3D space-filling curve bounding box.
func (b *VSK1Builder) AddLeaf(leaf VSK1LeafInput) error {
	if len(leaf.Cols) != b.cfg.NumCols {
		return ErrVSK1Corrupt
	}
	b.leaves = append(b.leaves, leaf.RowCount)
	b.total += uint64(leaf.RowCount)

	if b.cfg.BBoxDims > 0 {
		cMin := b.encodeCurve(leaf.MinCoord)
		cMax := b.encodeCurve(leaf.MaxCoord)
		if cMin > cMax {
			cMin, cMax = cMax, cMin
		}
		b.bboxes = append(b.bboxes, vsk1BBox{
			minCode:  cMin,
			maxCode:  cMax,
			minCoord: leaf.MinCoord,
			maxCoord: leaf.MaxCoord,
		})
	}

	leafIdx := uint32(len(b.leaves) - 1)
	hashes := b.hashes
	for ci, col := range leaf.Cols {
		var desc vsk1ColDesc
		if col.HasNull {
			desc.flags |= VSK1ColHasNull
		}
		if col.AllNull {
			desc.flags |= VSK1ColAllNull | VSK1ColHasNull
			desc.kind = VSK1FilterNone
			b.descs = append(b.descs, desc)
			continue
		}
		if col.IsString {
			desc.flags |= VSK1ColIsStringHash
			if len(col.Strings) == 0 {
				desc.kind = VSK1FilterNone
				b.descs = append(b.descs, desc)
				continue
			}
			hashes = hashes[:0]
			for _, s := range col.Strings {
				hashes = append(hashes, vsk1HashBytes(s))
			}
			hashes = vsk1DedupHashes(hashes)
			desc.distinct = uint32(len(hashes))
			if len(hashes) == 1 {
				desc.minVal = int64(hashes[0])
				desc.maxVal = int64(hashes[0])
				desc.kind = VSK1FilterSingle
				b.descs = append(b.descs, desc)
				continue
			}
		} else {
			if len(col.Ints) == 0 {
				desc.minVal = col.MinVal
				desc.maxVal = col.MaxVal
				if col.MinVal == col.MaxVal {
					desc.distinct = 1
					desc.kind = VSK1FilterSingle
				} else {
					desc.kind = VSK1FilterNone
				}
				b.descs = append(b.descs, desc)
				continue
			}
			minV, maxV := col.Ints[0], col.Ints[0]
			hashes = hashes[:0]
			for _, v := range col.Ints {
				if v < minV {
					minV = v
				}
				if v > maxV {
					maxV = v
				}
				hashes = append(hashes, vsk1HashInt64(v))
			}
			desc.minVal = minV
			desc.maxVal = maxV
			hashes = vsk1DedupHashes(hashes)
			desc.distinct = uint32(len(hashes))
			if len(hashes) == 1 {
				desc.kind = VSK1FilterSingle
				b.descs = append(b.descs, desc)
				continue
			}
		}

		bitsWidth := col.FilterBits
		if bitsWidth != 8 && bitsWidth != 16 {
			desc.kind = VSK1FilterNone
			b.descs = append(b.descs, desc)
			continue
		}

		seedBase := b.cfg.Seed ^ (leafIdx * 0x9e3779b1) ^ (uint32(ci) * 0x85ebca6b)
		order, segLen, segCount, seed, ok := vsk1PeelWithRetry(hashes, seedBase, &b.peelSc)
		if !ok {
			// Fail-safe exactness: omit filter, keep min/max so zero false negatives.
			desc.kind = VSK1FilterNone
			b.descs = append(b.descs, desc)
			continue
		}

		capacity := int(segCount) * int(segLen)
		if uint64(len(b.filters)) > math.MaxUint32 {
			return ErrVSK1Corrupt
		}
		desc.filterOff = uint32(len(b.filters))
		desc.segLen = segLen
		desc.segCount = segCount
		desc.seed = seed

		if bitsWidth == 8 {
			desc.kind = VSK1FilterFuse8
			if cap(b.fp8) < capacity {
				b.fp8 = make([]uint8, capacity)
			}
			fp := b.fp8[:capacity]
			clear(fp)
			for i := len(order) - 1; i >= 0; i-- {
				ent := order[i]
				h0, h1, h2 := vsk1FuseSlots(ent.key, seed, segLen, segCount)
				fp[ent.slot] = vsk1Fingerprint8(ent.key) ^ fp[h0] ^ fp[h1] ^ fp[h2]
			}
			b.filters = append(b.filters, fp...)
		} else {
			desc.kind = VSK1FilterFuse16
			if cap(b.fp16) < capacity {
				b.fp16 = make([]uint16, capacity)
			}
			fp := b.fp16[:capacity]
			clear(fp)
			for i := len(order) - 1; i >= 0; i-- {
				ent := order[i]
				h0, h1, h2 := vsk1FuseSlots(ent.key, seed, segLen, segCount)
				fp[ent.slot] = vsk1Fingerprint16(ent.key) ^ fp[h0] ^ fp[h1] ^ fp[h2]
			}
			start := len(b.filters)
			b.filters = slices.Grow(b.filters, capacity*2)[:start+capacity*2]
			for i, v := range fp {
				binary.LittleEndian.PutUint16(b.filters[start+i*2:start+i*2+2], v)
			}
		}
		b.descs = append(b.descs, desc)
	}
	b.hashes = hashes
	return nil
}

// MarshalAppend serializes the built VSK1 sidecar with Castagnoli CRC32C.
func (b *VSK1Builder) MarshalAppend(dst []byte) ([]byte, error) {
	if b.total > math.MaxUint32 {
		return nil, ErrVSK1Corrupt
	}
	numLeaves := len(b.leaves)
	bboxBytes := uint64(0)
	if b.cfg.BBoxDims > 0 {
		bboxBytes = uint64(numLeaves) * uint64(16+8*b.cfg.BBoxDims)
	}
	metaLen64 := uint64(numLeaves)*4 + bboxBytes + uint64(len(b.descs))*vsk1DescSize
	filterLen64 := uint64(len(b.filters))
	if metaLen64 > math.MaxUint32 || filterLen64 > math.MaxUint32 {
		return nil, ErrVSK1Corrupt
	}
	metaLen := int(metaLen64)
	filterLen := int(filterLen64)
	payloadLen := metaLen + filterLen

	var flags uint8
	if b.cfg.Hilbert {
		flags = VSK1FlagHilbert
	}
	start := len(dst)
	dst = slices.Grow(dst, vsk1HdrLen+payloadLen)[:start+vsk1HdrLen+payloadLen]
	hdr := dst[start : start+vsk1HdrLen]
	hdr[0] = vsk1Magic0
	hdr[1] = vsk1Magic1
	hdr[2] = vsk1Magic2
	hdr[3] = vsk1Magic3
	hdr[4] = vsk1Version
	hdr[5] = uint8(b.cfg.NumCols)
	hdr[6] = uint8(b.cfg.BBoxDims)
	hdr[7] = flags
	binary.LittleEndian.PutUint32(hdr[8:12], uint32(numLeaves))
	binary.LittleEndian.PutUint32(hdr[12:16], uint32(b.total))
	binary.LittleEndian.PutUint32(hdr[16:20], 0)
	binary.LittleEndian.PutUint32(hdr[20:24], uint32(metaLen))
	binary.LittleEndian.PutUint32(hdr[24:28], uint32(filterLen))

	pos := start + vsk1HdrLen
	for _, rc := range b.leaves {
		binary.LittleEndian.PutUint32(dst[pos:pos+4], rc)
		pos += 4
	}
	if b.cfg.BBoxDims > 0 {
		for _, bb := range b.bboxes {
			binary.LittleEndian.PutUint64(dst[pos:pos+8], bb.minCode)
			binary.LittleEndian.PutUint64(dst[pos+8:pos+16], bb.maxCode)
			pos += 16
			for d := range b.cfg.BBoxDims {
				binary.LittleEndian.PutUint32(dst[pos:pos+4], bb.minCoord[d])
				binary.LittleEndian.PutUint32(dst[pos+4:pos+8], bb.maxCoord[d])
				pos += 8
			}
		}
	}
	for _, d := range b.descs {
		binary.LittleEndian.PutUint64(dst[pos:pos+8], uint64(d.minVal))
		binary.LittleEndian.PutUint64(dst[pos+8:pos+16], uint64(d.maxVal))
		binary.LittleEndian.PutUint32(dst[pos+16:pos+20], d.distinct)
		binary.LittleEndian.PutUint32(dst[pos+20:pos+24], d.seed)
		binary.LittleEndian.PutUint32(dst[pos+24:pos+28], d.filterOff)
		binary.LittleEndian.PutUint32(dst[pos+28:pos+32], d.segLen)
		binary.LittleEndian.PutUint16(dst[pos+32:pos+34], d.segCount)
		dst[pos+34] = uint8(d.kind)
		dst[pos+35] = d.flags
		pos += vsk1DescSize
	}
	pos += copy(dst[pos:pos+filterLen], b.filters)

	sum := vsk1CRC32(hdr[:vsk1CRCOffset], dst[start+vsk1HdrLen:pos])
	binary.LittleEndian.PutUint32(hdr[vsk1CRCOffset:vsk1HdrLen], sum)
	return dst, nil
}

// VSK1View is a zero-copy, zero-unsafe, immutable read view over a validated
// VSK1 buffer. Every query method executes with 0 B/op, 0 allocs/op.
type VSK1View struct {
	numLeaves  int
	numCols    int
	bboxDims   int
	hilbert    bool
	totalRows  uint32
	rawLeaves  []byte
	rawBBoxes  []byte
	bboxStride int
	rawDescs   []byte
	rawFilters []byte
	totalBytes int
}

// OpenVSK1ZeroCopy strictly validates a VSK1 buffer (magic, version, reserved
// fields, overflow-safe sizes, Castagnoli CRC32C over header prefix and payload,
// and every descriptor's filter slice bounds and segment geometry) and returns
// a zero-copy read view borrowing src with zero unsafe usage.
func OpenVSK1ZeroCopy(src []byte) (*VSK1View, error) {
	if len(src) < vsk1HdrLen ||
		src[0] != vsk1Magic0 || src[1] != vsk1Magic1 || src[2] != vsk1Magic2 || src[3] != vsk1Magic3 ||
		src[4] != vsk1Version {
		return nil, ErrVSK1Corrupt
	}
	numCols := int(src[5])
	bboxDims := int(src[6])
	flags := src[7]
	if numCols <= 0 || numCols > vsk1MaxCols ||
		(bboxDims != 0 && bboxDims != 2 && bboxDims != 3) ||
		flags&^VSK1FlagHilbert != 0 {
		return nil, ErrVSK1Corrupt
	}
	numLeaves := uint64(binary.LittleEndian.Uint32(src[8:12]))
	totalRows := binary.LittleEndian.Uint32(src[12:16])
	rsv := binary.LittleEndian.Uint32(src[16:20])
	metaLen := uint64(binary.LittleEndian.Uint32(src[20:24]))
	filterLen := uint64(binary.LittleEndian.Uint32(src[24:28]))
	wantCRC := binary.LittleEndian.Uint32(src[vsk1CRCOffset:vsk1HdrLen])
	if rsv != 0 {
		return nil, ErrVSK1Corrupt
	}

	rem := uint64(len(src) - vsk1HdrLen)
	if metaLen > rem || filterLen != rem-metaLen {
		return nil, ErrVSK1Corrupt
	}

	bboxStride := uint64(0)
	if bboxDims > 0 {
		bboxStride = uint64(16 + 8*bboxDims)
	}
	if numLeaves > math.MaxUint64/4 {
		return nil, ErrVSK1Corrupt
	}
	leavesLen := numLeaves * 4
	if bboxStride > 0 && numLeaves > math.MaxUint64/bboxStride {
		return nil, ErrVSK1Corrupt
	}
	bboxesLen := numLeaves * bboxStride
	if numLeaves > math.MaxUint64/uint64(numCols) {
		return nil, ErrVSK1Corrupt
	}
	descCount := numLeaves * uint64(numCols)
	if descCount > math.MaxUint64/vsk1DescSize {
		return nil, ErrVSK1Corrupt
	}
	descsLen := descCount * vsk1DescSize
	wantMeta := leavesLen + bboxesLen
	if wantMeta < leavesLen || math.MaxUint64-wantMeta < descsLen {
		return nil, ErrVSK1Corrupt
	}
	wantMeta += descsLen
	if wantMeta != metaLen {
		return nil, ErrVSK1Corrupt
	}

	payload := src[vsk1HdrLen:]
	if vsk1CRC32(src[:vsk1CRCOffset], payload) != wantCRC {
		return nil, ErrVSK1Corrupt
	}

	rawLeaves := payload[:leavesLen]
	rawBBoxes := payload[leavesLen : leavesLen+bboxesLen]
	rawDescs := payload[leavesLen+bboxesLen : metaLen]
	rawFilters := payload[metaLen:]

	// Strictly validate every descriptor's filter slice bounds & segment geometry.
	for i := range int(descCount) {
		off := i * vsk1DescSize
		filterOff := uint64(binary.LittleEndian.Uint32(rawDescs[off+24 : off+28]))
		segLen := uint64(binary.LittleEndian.Uint32(rawDescs[off+28 : off+32]))
		segCount := uint64(binary.LittleEndian.Uint16(rawDescs[off+32 : off+34]))
		kind := VSK1FilterKind(rawDescs[off+34])
		colFlags := rawDescs[off+35]
		if colFlags&^(VSK1ColHasNull|VSK1ColAllNull|VSK1ColIsStringHash|VSK1ColHasFoldToASCII) != 0 {
			return nil, ErrVSK1Corrupt
		}
		switch kind {
		case VSK1FilterNone, VSK1FilterSingle:
			if filterOff != 0 || segLen != 0 || segCount != 0 {
				return nil, ErrVSK1Corrupt
			}
		case VSK1FilterFuse8, VSK1FilterFuse16, VSK1FilterTokenFuse8, VSK1FilterTrigramFuse8:
			capSlots, ok := vsk1ValidateFuseGeom(segLen, segCount)
			if !ok {
				return nil, ErrVSK1Corrupt
			}
			width := uint64(1)
			if kind == VSK1FilterFuse16 {
				width = 2
			}
			if capSlots > math.MaxUint64/width {
				return nil, ErrVSK1Corrupt
			}
			need := capSlots * width
			if filterOff > filterLen || need > filterLen-filterOff {
				return nil, ErrVSK1Corrupt
			}
		default:
			return nil, ErrVSK1Corrupt
		}
	}

	return &VSK1View{
		numLeaves:  int(numLeaves),
		numCols:    numCols,
		bboxDims:   bboxDims,
		hilbert:    flags&VSK1FlagHilbert != 0,
		totalRows:  totalRows,
		rawLeaves:  rawLeaves,
		rawBBoxes:  rawBBoxes,
		bboxStride: int(bboxStride),
		rawDescs:   rawDescs,
		rawFilters: rawFilters,
		totalBytes: len(src),
	}, nil
}

// NumLeaves returns the number of indexed leaves.
func (v *VSK1View) NumLeaves() int { return v.numLeaves }

// NumCols returns the number of indexed columns per leaf.
func (v *VSK1View) NumCols() int { return v.numCols }

// TotalRows returns the total row count across all indexed leaves.
func (v *VSK1View) TotalRows() uint32 { return v.totalRows }

// Bytes returns the serialized VSK1 byte length.
func (v *VSK1View) Bytes() int { return v.totalBytes }

// FilterBytes returns the contiguous Binary-Fuse/XOR filter payload byte length.
func (v *VSK1View) FilterBytes() int { return len(v.rawFilters) }

// BytesPerRow returns the total sidecar overhead in bytes per indexed row.
func (v *VSK1View) BytesPerRow() float64 {
	if v.totalRows == 0 {
		return 0
	}
	return float64(v.totalBytes) / float64(v.totalRows)
}

func (v *VSK1View) descOffset(leaf, col int) int {
	return (leaf*v.numCols + col) * vsk1DescSize
}

// LeafRowCount returns the row count of leaf.
func (v *VSK1View) LeafRowCount(leaf int) uint32 {
	off := leaf * 4
	return binary.LittleEndian.Uint32(v.rawLeaves[off : off+4])
}

// AllNull reports whether every value of (leaf, col) is NULL.
func (v *VSK1View) AllNull(leaf, col int) bool {
	off := v.descOffset(leaf, col)
	return v.rawDescs[off+35]&VSK1ColAllNull != 0
}

// NullFree reports whether (leaf, col) contains zero NULLs.
func (v *VSK1View) NullFree(leaf, col int) bool {
	off := v.descOffset(leaf, col)
	return v.rawDescs[off+35]&VSK1ColHasNull == 0
}

// MayHaveNull reports whether (leaf, col) contains at least one NULL.
func (v *VSK1View) MayHaveNull(leaf, col int) bool {
	off := v.descOffset(leaf, col)
	return v.rawDescs[off+35]&VSK1ColHasNull != 0
}

// DistinctCount returns the exact distinct non-NULL count recorded for (leaf, col).
func (v *VSK1View) DistinctCount(leaf, col int) uint32 {
	off := v.descOffset(leaf, col)
	return binary.LittleEndian.Uint32(v.rawDescs[off+16 : off+20])
}

func (v *VSK1View) fuseDescArgs(off int) (seed uint32, filterOff int, segLen uint32, segCount uint16) {
	d := v.rawDescs[off : off+vsk1DescSize]
	seed = binary.LittleEndian.Uint32(d[20:24])
	filterOff = int(binary.LittleEndian.Uint32(d[24:28]))
	segLen = binary.LittleEndian.Uint32(d[28:32])
	segCount = binary.LittleEndian.Uint16(d[32:34])
	return seed, filterOff, segLen, segCount
}

func (v *VSK1View) probeHash(off int, h uint64) bool {
	kind := VSK1FilterKind(v.rawDescs[off+34])
	switch kind {
	case VSK1FilterNone:
		return true
	case VSK1FilterSingle:
		return h == uint64(binary.LittleEndian.Uint64(v.rawDescs[off:off+8]))
	case VSK1FilterFuse8:
		seed, filterOff, segLen, segCount := v.fuseDescArgs(off)
		h0, h1, h2 := vsk1FuseSlots(h, seed, segLen, segCount)
		fb := v.rawFilters[filterOff : filterOff+int(segCount)*int(segLen)]
		got := fb[h0] ^ fb[h1] ^ fb[h2]
		return got == vsk1Fingerprint8(h)
	case VSK1FilterFuse16:
		seed, filterOff, segLen, segCount := v.fuseDescArgs(off)
		h0, h1, h2 := vsk1FuseSlots(h, seed, segLen, segCount)
		fb := v.rawFilters[filterOff : filterOff+int(segCount)*int(segLen)*2]
		f0 := binary.LittleEndian.Uint16(fb[h0*2 : h0*2+2])
		f1 := binary.LittleEndian.Uint16(fb[h1*2 : h1*2+2])
		f2 := binary.LittleEndian.Uint16(fb[h2*2 : h2*2+2])
		return (f0 ^ f1 ^ f2) == vsk1Fingerprint16(h)
	default:
		return true
	}
}

// MayContainInt64 reports whether val may appear in (leaf, col).
// Guaranteed zero false negatives. Zero allocations.
func (v *VSK1View) MayContainInt64(leaf, col int, val int64) bool {
	off := v.descOffset(leaf, col)
	if v.rawDescs[off+35]&VSK1ColAllNull != 0 {
		return false
	}
	minV := int64(binary.LittleEndian.Uint64(v.rawDescs[off : off+8]))
	maxV := int64(binary.LittleEndian.Uint64(v.rawDescs[off+8 : off+16]))
	if val < minV || val > maxV {
		return false
	}
	kind := VSK1FilterKind(v.rawDescs[off+34])
	if kind == VSK1FilterSingle {
		return true // already verified val == minV == maxV
	}
	return v.probeHash(off, vsk1HashInt64(val))
}

// MayContainBytes reports whether key may appear in string column (leaf, col).
// Guaranteed zero false negatives. Zero allocations.
func (v *VSK1View) MayContainBytes(leaf, col int, key []byte) bool {
	off := v.descOffset(leaf, col)
	if v.rawDescs[off+35]&VSK1ColAllNull != 0 {
		return false
	}
	return v.probeHash(off, vsk1HashBytes(key))
}

// MayContainAnyInt64 reports whether any value in vals may appear in (leaf, col).
// Guaranteed zero false negatives. Zero allocations.
func (v *VSK1View) MayContainAnyInt64(leaf, col int, vals []int64) bool {
	off := v.descOffset(leaf, col)
	if v.rawDescs[off+35]&VSK1ColAllNull != 0 {
		return false
	}
	minV := int64(binary.LittleEndian.Uint64(v.rawDescs[off : off+8]))
	maxV := int64(binary.LittleEndian.Uint64(v.rawDescs[off+8 : off+16]))
	single := VSK1FilterKind(v.rawDescs[off+34]) == VSK1FilterSingle
	for _, val := range vals {
		if val < minV || val > maxV {
			continue
		}
		if single || v.probeHash(off, vsk1HashInt64(val)) {
			return true
		}
	}
	return false
}

// MayContainAnyBytes reports whether any key in keys may appear in string
// column (leaf, col). Guaranteed zero false negatives. Zero allocations.
func (v *VSK1View) MayContainAnyBytes(leaf, col int, keys [][]byte) bool {
	off := v.descOffset(leaf, col)
	if v.rawDescs[off+35]&VSK1ColAllNull != 0 {
		return false
	}
	for _, k := range keys {
		if v.probeHash(off, vsk1HashBytes(k)) {
			return true
		}
	}
	return false
}

// MayOverlapRangeInt64 reports whether [lo, hi] overlaps (leaf, col)'s [min, max].
// Guaranteed zero false negatives. Zero allocations.
func (v *VSK1View) MayOverlapRangeInt64(leaf, col int, lo, hi int64) bool {
	if lo > hi {
		return false
	}
	off := v.descOffset(leaf, col)
	if v.rawDescs[off+35]&VSK1ColAllNull != 0 {
		return false
	}
	minV := int64(binary.LittleEndian.Uint64(v.rawDescs[off : off+8]))
	maxV := int64(binary.LittleEndian.Uint64(v.rawDescs[off+8 : off+16]))
	return hi >= minV && lo <= maxV
}

// MayOverlapBox2D reports whether the axis-aligned box [minX..maxX]x[minY..maxY]
// overlaps leaf's 2D bounding box. Guaranteed zero false negatives.
func (v *VSK1View) MayOverlapBox2D(leaf int, minX, maxX, minY, maxY uint32) bool {
	if v.bboxDims < 2 || minX > maxX || minY > maxY {
		return v.bboxDims < 2
	}
	off := leaf*v.bboxStride + 16
	lxMin := binary.LittleEndian.Uint32(v.rawBBoxes[off : off+4])
	lxMax := binary.LittleEndian.Uint32(v.rawBBoxes[off+4 : off+8])
	if maxX < lxMin || minX > lxMax {
		return false
	}
	lyMin := binary.LittleEndian.Uint32(v.rawBBoxes[off+8 : off+12])
	lyMax := binary.LittleEndian.Uint32(v.rawBBoxes[off+12 : off+16])
	return maxY >= lyMin && minY <= lyMax
}

// MayOverlapBox3D reports whether the axis-aligned 3D box overlaps leaf's 3D
// bounding box. Guaranteed zero false negatives.
func (v *VSK1View) MayOverlapBox3D(leaf int, minX, maxX, minY, maxY, minZ, maxZ uint32) bool {
	if v.bboxDims < 3 || minX > maxX || minY > maxY || minZ > maxZ {
		return v.bboxDims < 3
	}
	off := leaf*v.bboxStride + 16
	lxMin := binary.LittleEndian.Uint32(v.rawBBoxes[off : off+4])
	lxMax := binary.LittleEndian.Uint32(v.rawBBoxes[off+4 : off+8])
	if maxX < lxMin || minX > lxMax {
		return false
	}
	lyMin := binary.LittleEndian.Uint32(v.rawBBoxes[off+8 : off+12])
	lyMax := binary.LittleEndian.Uint32(v.rawBBoxes[off+12 : off+16])
	if maxY < lyMin || minY > lyMax {
		return false
	}
	lzMin := binary.LittleEndian.Uint32(v.rawBBoxes[off+16 : off+20])
	lzMax := binary.LittleEndian.Uint32(v.rawBBoxes[off+20 : off+24])
	return maxZ >= lzMin && minZ <= lzMax
}

// MayOverlapCurveRange reports whether the Hilbert/Morton curve interval
// [loCode, hiCode] overlaps leaf's curve span. Guaranteed zero false negatives.
func (v *VSK1View) MayOverlapCurveRange(leaf int, loCode, hiCode uint64) bool {
	if v.bboxDims == 0 {
		return true
	}
	if loCode > hiCode {
		return false
	}
	off := leaf * v.bboxStride
	cMin := binary.LittleEndian.Uint64(v.rawBBoxes[off : off+8])
	cMax := binary.LittleEndian.Uint64(v.rawBBoxes[off+8 : off+16])
	return hiCode >= cMin && loCode <= cMax
}
