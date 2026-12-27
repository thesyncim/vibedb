package storeio

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"math/bits"
	"unsafe"
)

// This is the common-page form of the adaptive ordered primary leaf.
// PagePrimaryLeaf is its only durable discriminator. The payload does not carry
// a second magic, version, identity, generation, or class: common framing and
// the selecting PageRef already bind them.
//
// Stable hash slots and lexical ranks are independent. Normal slots use two
// bounded keyed-hash groups. Narrow stash misses are rejected by a compact
// filter; Wide uses a 50%-loaded exact-confirmation directory. Record
// boundaries are succinct and the record heap is physically lexical.
const (
	CommonPrimaryLeafNarrowBytes = 4 << 10
	CommonPrimaryLeafWideBytes   = 8 << 10
	// CommonPrimaryLeafMaxExtentBytes is the largest physical extent a common
	// primary leaf or its owned raw mutation workspace may occupy.
	CommonPrimaryLeafMaxExtentBytes = 64 << 10

	CommonPrimaryLeafNormalSlots = 192
	CommonPrimaryLeafNarrowSlots = 217
	CommonPrimaryLeafWideSlots   = 256
	CommonPrimaryLeafNarrowLive  = 195
	CommonPrimaryLeafMaxKeyBytes = 256

	// Overflow values carry the complete durable PageRef used by the existing
	// overflow chain. The first overflow page carries Total; inventing a
	// shorter, lossy leaf descriptor would make recovery or validation depend
	// on unchecked ambient state.
	CommonPrimaryLeafOverflowBytes = PageRefSize

	CommonPrimaryLeafLeafLogicalIDBase     = PrimaryLeafLogicalIDBase
	CommonPrimaryLeafLeafLogicalIDLimit    = PrimaryLeafLogicalIDLimit
	CommonPrimaryLeafFirstDynamicLogicalID = PrimaryFirstDynamicLogicalID

	commonPrimaryLeafPayloadHeader = 3
	commonPrimaryLeafGroupSize     = 16
	commonPrimaryLeafGroupCount    = CommonPrimaryLeafNormalSlots /
		commonPrimaryLeafGroupSize
	commonPrimaryLeafLowerBits    = 8
	commonPrimaryLeafControlLive  = byte(0x80)
	commonPrimaryLeafControlTag   = byte(0x7f)
	commonPrimaryLeafNarrowFilter = 32
	commonPrimaryLeafWideHash     = 128
	commonPrimaryLeafEscapeLength = 127
	commonPrimaryLeafPageKind     = PagePrimaryLeaf
)

var (
	// ErrCommonPrimaryLeafCorrupt reports that a leaf image failed checksum or
	// structural admission and must not be read.
	ErrCommonPrimaryLeafCorrupt = errors.New(
		"vibedb: corrupt common primary leaf",
	)
	// ErrCommonPrimaryLeafNotFound reports that a key is absent from the leaf.
	ErrCommonPrimaryLeafNotFound = errors.New(
		"vibedb: common primary leaf key not found",
	)
	// ErrCommonPrimaryLeafFull reports that the current slot class has no room
	// for another record; the caller must split.
	ErrCommonPrimaryLeafFull = errors.New(
		"vibedb: common primary leaf class is full",
	)
	// ErrCommonPrimaryLeafNeedsWide reports that the rows exceed the narrow
	// budget and must be re-encoded in the wide class.
	ErrCommonPrimaryLeafNeedsWide = errors.New(
		"vibedb: common primary leaf needs wide class",
	)
)

// CommonPrimaryLeafClass is the encoded class byte. Production durable primary
// leaves use CommonPrimaryLeafCompact. The other classes remain decodable
// development or internal raw-envelope geometries used by placement and
// structural mutation.
type CommonPrimaryLeafClass uint8

const (
	// CommonPrimaryLeafNarrow is the 4 KiB-oriented succinct class with the
	// smaller stable-slot count.
	CommonPrimaryLeafNarrow CommonPrimaryLeafClass = 1
	// CommonPrimaryLeafWide is the larger succinct class used when the same rows
	// exceed the narrow budget.
	CommonPrimaryLeafWide CommonPrimaryLeafClass = 2
)

func (class CommonPrimaryLeafClass) slots() int {
	switch class {
	case CommonPrimaryLeafNarrow:
		return CommonPrimaryLeafNarrowSlots
	case CommonPrimaryLeafWide:
		return CommonPrimaryLeafWideSlots
	default:
		return 0
	}
}

func (class CommonPrimaryLeafClass) stashSlots() int {
	if class.slots() == 0 {
		return 0
	}
	return class.slots() - CommonPrimaryLeafNormalSlots
}

// CommonPrimaryLeafBounds are the selecting state-root bounds needed
// to admit physical PageRefs embedded in overflow records.
type CommonPrimaryLeafBounds struct {
	FileEnd           uint64
	NextLogicalID     uint64
	AllocationQuantum uint32
}

// CommonPrimaryLeafHeader is a leaf's stable identity: the store it belongs to,
// the generation that sealed it, and the BucketID it holds. PageSize is carried
// here too because a leaf's physical extent is independent of its slot class.
type CommonPrimaryLeafHeader struct {
	StoreID    [16]byte
	Generation uint64
	Bucket     BucketID
	// PageSize is independent of the stable-slot class. Tiny values can use a
	// 4 KiB extent while representative inline JSON can use 32 or 64 KiB
	// without changing BucketID, slots, postings, or lookup geometry.
	PageSize uint32
}

// CommonPrimaryLeafValue has exactly one representation. Inline
// borrows caller/page memory. Overflow is the complete first-page reference.
type CommonPrimaryLeafValue struct {
	Inline   []byte
	Overflow PageRef
}

// IsOverflow reports whether the value is stored out of line, so the caller
// must follow Overflow rather than read Inline.
func (v CommonPrimaryLeafValue) IsOverflow() bool {
	return len(v.Inline) == 0 && v.Overflow.LogicalID != 0
}

// DecodePrimaryOverflowRef decodes the borrowed 32-byte out-of-line value
// descriptor a raw or posting-row scan yields for an overflow record into its
// chain-head PageRef. It returns the zero PageRef for a wrong-length input; the
// selecting snapshot bounds still gate the reference when the chain is opened.
func DecodePrimaryOverflowRef(raw []byte) PageRef {
	if len(raw) != PageRefSize {
		return PageRef{}
	}
	return decodePageRef(raw)
}

// CommonPrimaryLeafRecord is one key/value together with its stable slot. It is
// the build-and-mutate spelling: the slot is authoritative so an update or
// delete lands on the same physical slot the key already occupies. Key and
// Value.Inline are borrowed until the encoder returns.
//
// The row's version (see RowStamp) is split across StampLogical, which sits in
// the padding after Slot, and StampWall at the end, so the record stays 96
// bytes; Stamp and SetStamp read and write it as one value. Only the compact
// stripe stores stamps; every other leaf class refuses a stamped record rather
// than drop its version.
type CommonPrimaryLeafRecord struct {
	Slot         uint8
	StampLogical int32
	Key          []byte
	Value        CommonPrimaryLeafValue
	StampWall    int64
}

// Stamp returns the record's row version, zero when unversioned.
func (r *CommonPrimaryLeafRecord) Stamp() RowStamp {
	return RowStamp{Wall: r.StampWall, Logical: r.StampLogical}
}

// SetStamp sets the record's row version.
func (r *CommonPrimaryLeafRecord) SetStamp(stamp RowStamp) {
	r.StampWall, r.StampLogical = stamp.Wall, stamp.Logical
}

// RowStamp is the version of one stored row: the hybrid-logical commit clock
// of the replicated entry that last wrote it. The zero stamp means the row
// carries no version. A stamped compact stripe stores every row's stamp as
// fixed-width deltas from the leaf's smallest wall time and logical counter,
// so a leaf of rows written together costs a few bits per row and one row's
// stamp is read in O(1) without decoding its neighbours.
type RowStamp struct {
	Wall    int64
	Logical int32
}

// ErrPrimaryLeafStampUnsupported refuses a stamped record in a leaf class
// that stores no stamps.
var ErrPrimaryLeafStampUnsupported = errors.New("storeio: primary leaf class stores no row stamps")

// stampedPrimaryRecords reports whether any record carries a stamp.
func stampedPrimaryRecords(records []CommonPrimaryLeafRecord) bool {
	for i := range records {
		if records[i].StampWall != 0 || records[i].StampLogical != 0 {
			return true
		}
	}
	return false
}

// IsZero reports whether s is the absent stamp.
func (s RowStamp) IsZero() bool { return s.Wall == 0 && s.Logical == 0 }

// valid reports whether s is a storable stamp: zero, or a non-negative wall
// time and logical counter with at least one of them set.
func (s RowStamp) valid() bool { return s.Wall >= 0 && s.Logical >= 0 }

// CommonPrimaryLeafRow is one key/value pair yielded by iteration, without the
// stable slot readers do not need. Both fields borrow the page image.
type CommonPrimaryLeafRow struct {
	Key   []byte
	Value CommonPrimaryLeafValue
}

type commonPrimaryLeafLayout struct {
	controlStart     int
	normalRankStart  int
	stashBitmap      int
	stashBitmapLen   int
	stashRankStart   int
	stashTagStart    int
	stashTagLen      int
	stashHashStart   int
	stashHashLen     int
	filterStart      int
	filterLen        int
	keyLengthStart   int
	overflowStart    int
	lowStart         int
	highStart        int
	highBytes        int
	checkpointStart  int
	checkpointCount  int
	checkpointStride int
	checkpointWidth  int
	heapStart        int
}

func commonPrimaryLeafLayoutFor(
	class CommonPrimaryLeafClass, live, extent int,
) commonPrimaryLeafLayout {
	if class.slots() == 0 || live < 0 || live > class.slots() ||
		extent < CommonPrimaryLeafNarrowBytes ||
		extent > 64<<10 || extent&(extent-1) != 0 {
		return commonPrimaryLeafLayout{}
	}
	stashSlots := class.stashSlots()
	boundaries := live + 1
	layout := commonPrimaryLeafLayout{
		controlStart:     commonPrimaryLeafPayloadHeader,
		keyLengthStart:   0,
		overflowStart:    0,
		lowStart:         0,
		highBytes:        (boundaries + extent/(1<<commonPrimaryLeafLowerBits) + 7) / 8,
		checkpointStride: 16,
		checkpointWidth:  2,
	}
	if extent == CommonPrimaryLeafNarrowBytes {
		// 4 KiB offsets have at most four high bits. Adding a maximum lexical
		// rank of 217 still fits one byte, halving the select table.
		layout.checkpointWidth = 1
	}
	if class == CommonPrimaryLeafNarrow {
		layout.stashTagLen = stashSlots
		layout.filterLen = commonPrimaryLeafNarrowFilter
	} else {
		layout.stashBitmapLen = (stashSlots + 7) / 8
		layout.stashHashLen = commonPrimaryLeafWideHash
		layout.checkpointStride = 8
	}
	layout.checkpointCount = (boundaries + layout.checkpointStride - 1) /
		layout.checkpointStride
	layout.normalRankStart = layout.controlStart + CommonPrimaryLeafNormalSlots
	layout.stashBitmap = layout.normalRankStart + CommonPrimaryLeafNormalSlots
	layout.stashRankStart = layout.stashBitmap + layout.stashBitmapLen
	layout.stashTagStart = layout.stashRankStart + stashSlots
	layout.stashHashStart = layout.stashTagStart + layout.stashTagLen
	layout.filterStart = layout.stashHashStart + layout.stashHashLen
	layout.keyLengthStart = layout.filterStart + layout.filterLen
	layout.overflowStart = layout.keyLengthStart + (live*7+7)/8
	layout.lowStart = layout.overflowStart + (live+7)/8
	layout.highStart = layout.lowStart + boundaries
	layout.checkpointStart = layout.highStart + layout.highBytes
	layout.heapStart = layout.checkpointStart +
		layout.checkpointCount*layout.checkpointWidth
	return layout
}

// CommonPrimaryLeafStructuralBytes includes common framing and exact
// persistent leaf metadata, but excludes live keys, values, and physical slack.
func CommonPrimaryLeafStructuralBytes(
	class CommonPrimaryLeafClass, live, extent int,
) int {
	extra := 0
	if class == CommonPrimaryLeafCompact {
		return PageHeaderSize + compactPrimaryHeaderBytes + PageTrailerSize
	}
	if class == CommonPrimaryLeafUnified {
		// Class 5 deliberately reuses the wide slot envelope. The unified
		// section header is fixed metadata; template and dictionary bytes are
		// compressed document content and therefore are not structural bytes.
		class = CommonPrimaryLeafWide
		extra = commonPrimaryUnifiedHeaderBytes
	}
	layout := commonPrimaryLeafLayoutFor(class, live, extent)
	if layout.heapStart == 0 {
		return 0
	}
	return PageHeaderSize + layout.heapStart + extra + PageTrailerSize
}

// CommonPrimaryLeafLogicalID derives the collision-free leaf identity
// shared by the tablet router and secondary posting coordinates.
func CommonPrimaryLeafLogicalID(bucket BucketID) (uint64, bool) {
	if uint32(bucket) >= PrimaryBucketIDLimit {
		return 0, false
	}
	return CommonPrimaryLeafLeafLogicalIDBase + uint64(bucket), true
}

type commonPrimaryLeafPlacer struct {
	homes    [CommonPrimaryLeafWideSlots][2]uint8
	owner    [CommonPrimaryLeafNormalSlots]int16
	assigned [CommonPrimaryLeafWideSlots]uint8
	visited  [commonPrimaryLeafGroupCount]uint16
}

// PlaceCommonPrimaryLeafRecords assigns each record its stable slot for the
// given class and seed, writing the slot back into records in place. It is the
// deterministic placement step a build runs before EncodeCommonPrimaryLeaf, and
// it fails closed when the records cannot be placed within the class.
func PlaceCommonPrimaryLeafRecords(
	class CommonPrimaryLeafClass,
	seed [16]byte,
	records []CommonPrimaryLeafRecord,
) error {
	_, err := placeCommonPrimaryPrefix(class, seed, records, false)
	return err
}

// Placement processes the records in order. A failed augmenting search
// changes no assignments, so a full stash also proves the maximum prefix.
// Only the planner can publish that prefix. Whole-leaf callers leave all
// input slots intact on failure.
func placeCommonPrimaryPrefix(class CommonPrimaryLeafClass, seed [16]byte, records []CommonPrimaryLeafRecord, allowPrefix bool) (int, error) {
	limit := class.slots()
	if limit == 0 || seed == ([16]byte{}) || len(records) > limit {
		return 0, fmt.Errorf("%w: placement class/count", ErrInvalidWrite)
	}
	var p commonPrimaryLeafPlacer
	for i := range p.owner {
		p.owner[i] = -1
	}
	nextStash := CommonPrimaryLeafNormalSlots
	count := len(records)
	for index := range records {
		key := records[index].Key
		if len(key) == 0 || len(key) > CommonPrimaryLeafMaxKeyBytes {
			return 0, fmt.Errorf("%w: placement key", ErrInvalidWrite)
		}
		// Once all normal slots are occupied, no displacement can succeed.
		if index < nextStash {
			hash := commonPrimaryLeafHash(seed, key)
			p.homes[index] = [2]uint8{commonPrimaryLeafCandidate(hash, 0), commonPrimaryLeafCandidate(hash, commonPrimaryLeafGroupSize)}
			clear(p.visited[:])
			if p.place(index) {
				continue
			}
		}
		if nextStash >= limit {
			if allowPrefix {
				count = index
				break
			}
			if class == CommonPrimaryLeafNarrow {
				return 0, ErrCommonPrimaryLeafNeedsWide
			}
			return 0, ErrCommonPrimaryLeafFull
		}
		p.assigned[index] = uint8(nextStash)
		nextStash++
	}
	for i := range count {
		records[i].Slot = p.assigned[i]
	}
	return count, nil
}

func (p *commonPrimaryLeafPlacer) place(index int) bool {
	// Each group has 16 slots. Rotate the unvisited bits into candidate
	// order, then skip already explored slots in one trailing-zero count.
	// Recursive searches share the mask, so reload it after every miss.
	for _, home := range p.homes[index] {
		group := home / commonPrimaryLeafGroupSize
		for p.visited[group] != 0xffff {
			available := bits.RotateLeft16(^p.visited[group], -int(home))
			pos := (home + uint8(bits.TrailingZeros16(available))) & (commonPrimaryLeafGroupSize - 1)
			slot := group*commonPrimaryLeafGroupSize + pos
			p.visited[group] |= 1 << pos
			previous := p.owner[slot]
			if previous < 0 || p.place(int(previous)) {
				p.owner[slot] = int16(index)
				p.assigned[index] = slot
				return true
			}
		}
	}
	return false
}

func commonPrimaryLeafGroups(hash uint64) (uint8, uint8) {
	first := uint8(hash) % commonPrimaryLeafGroupCount
	second := uint8(hash>>8) % commonPrimaryLeafGroupCount
	if second == first {
		second = (second + 1) % commonPrimaryLeafGroupCount
	}
	return first, second
}

func commonPrimaryLeafCandidate(hash uint64, ordinal int) uint8 {
	first, second := commonPrimaryLeafGroups(hash)
	group := first
	home := uint8(hash>>16) & (commonPrimaryLeafGroupSize - 1)
	if ordinal >= commonPrimaryLeafGroupSize {
		group = second
		home = uint8(hash>>20) & (commonPrimaryLeafGroupSize - 1)
		ordinal -= commonPrimaryLeafGroupSize
	}
	return group*commonPrimaryLeafGroupSize +
		(home+uint8(ordinal))&(commonPrimaryLeafGroupSize-1)
}

func commonPrimaryLeafNormalCandidate(hash uint64, slot uint8) bool {
	if int(slot) >= CommonPrimaryLeafNormalSlots {
		return false
	}
	first, second := commonPrimaryLeafGroups(hash)
	group := slot / commonPrimaryLeafGroupSize
	return group == first || group == second
}

func commonPrimaryLeafHash(seed [16]byte, key []byte) uint64 {
	if len(key) != 8 {
		return KeyHashBytes(seed, key)
	}
	k0 := binary.LittleEndian.Uint64(seed[0:8])
	k1 := binary.LittleEndian.Uint64(seed[8:16])
	v0 := k0 ^ 0x736f6d6570736575
	v1 := k1 ^ 0x646f72616e646f6d
	v2 := k0 ^ 0x6c7967656e657261
	v3 := k1 ^ 0x7465646279746573
	message := binary.LittleEndian.Uint64(key)
	v3 ^= message
	commonPrimaryLeafSipFront(&v0, &v1, &v2, &v3)
	commonPrimaryLeafSipBack(&v0, &v1, &v2, &v3)
	v0 ^= message
	last := uint64(8) << 56
	v3 ^= last
	commonPrimaryLeafSipFront(&v0, &v1, &v2, &v3)
	commonPrimaryLeafSipBack(&v0, &v1, &v2, &v3)
	v0 ^= last
	v2 ^= 0xff
	for range 3 {
		commonPrimaryLeafSipFront(&v0, &v1, &v2, &v3)
		commonPrimaryLeafSipBack(&v0, &v1, &v2, &v3)
	}
	return v0 ^ v1 ^ v2 ^ v3
}

func commonPrimaryLeafSipFront(v0, v1, v2, v3 *uint64) {
	*v0 += *v1
	*v1 = bits.RotateLeft64(*v1, 13)
	*v1 ^= *v0
	*v0 = bits.RotateLeft64(*v0, 32)
	*v2 += *v3
	*v3 = bits.RotateLeft64(*v3, 16)
	*v3 ^= *v2
}

func commonPrimaryLeafSipBack(v0, v1, v2, v3 *uint64) {
	*v0 += *v3
	*v3 = bits.RotateLeft64(*v3, 21)
	*v3 ^= *v0
	*v2 += *v1
	*v1 = bits.RotateLeft64(*v1, 17)
	*v1 ^= *v2
	*v2 = bits.RotateLeft64(*v2, 32)
}

func commonPrimaryLeafFilterAdd(filter []byte, hash uint64) {
	for shift := uint(0); shift < 64; shift += 16 {
		bit := byte(hash >> shift)
		filter[int(bit)>>3] |= byte(1) << uint(bit&7)
	}
}

func commonPrimaryLeafFilterMayContain(filter []byte, hash uint64) bool {
	for shift := uint(0); shift < 64; shift += 16 {
		bit := byte(hash >> shift)
		if filter[int(bit)>>3]&(byte(1)<<uint(bit&7)) == 0 {
			return false
		}
	}
	return true
}

func commonPrimaryLeafValueBytes(value CommonPrimaryLeafValue) int {
	if len(value.Inline) != 0 {
		if value.Overflow.LogicalID != 0 {
			return 0
		}
		return len(value.Inline)
	}
	if value.Overflow.LogicalID != 0 {
		return PageRefSize
	}
	return 0
}

func commonPrimaryLeafValidateBounds(
	bounds CommonPrimaryLeafBounds,
) bool {
	if !validPhysicalPageSize(bounds.AllocationQuantum) ||
		bounds.NextLogicalID < CommonPrimaryLeafFirstDynamicLogicalID {
		return false
	}
	layout, err := MutableStoreLayout(bounds.AllocationQuantum)
	return err == nil && bounds.FileEnd >= layout.DataStart &&
		bounds.FileEnd <= maxSuperblockFileOffset &&
		bounds.FileEnd%uint64(bounds.AllocationQuantum) == 0
}

func commonPrimaryLeafValidateOverflow(
	ref PageRef,
	leafLogicalID, leafGeneration uint64,
	bounds CommonPrimaryLeafBounds,
) bool {
	if !commonPrimaryLeafValidateBounds(bounds) {
		return false
	}
	layout, _ := MutableStoreLayout(bounds.AllocationQuantum)
	length := uint64(ref.Length)
	return ref.Offset >= layout.DataStart &&
		ref.Offset%uint64(bounds.AllocationQuantum) == 0 &&
		ref.Offset <= maxSuperblockFileOffset &&
		length <= bounds.FileEnd && ref.Offset <= bounds.FileEnd-length &&
		ref.LogicalID >= CommonPrimaryLeafFirstDynamicLogicalID &&
		ref.LogicalID < bounds.NextLogicalID && ref.LogicalID != leafLogicalID &&
		ref.Generation != 0 && ref.Generation < uint64(1)<<48 &&
		ref.Generation <= leafGeneration && ref.Kind == PageOverflow &&
		validPageExtentSize(PageOverflow, ref.Length) &&
		ref.Length >= bounds.AllocationQuantum &&
		ref.Length%bounds.AllocationQuantum == 0
}

func commonPrimaryLeafValidateExpectedRef(
	ref PageRef,
	bucket BucketID,
	selectingGeneration uint64,
	bounds CommonPrimaryLeafBounds,
) bool {
	logicalID, ok := CommonPrimaryLeafLogicalID(bucket)
	if !ok || selectingGeneration == 0 ||
		selectingGeneration >= uint64(1)<<48 ||
		!commonPrimaryLeafValidateBounds(bounds) {
		return false
	}
	return ref.Offset != 0 &&
		ref.Offset%uint64(bounds.AllocationQuantum) == 0 &&
		ref.Offset <= maxSuperblockFileOffset &&
		uint64(ref.Length) <= bounds.FileEnd &&
		ref.Offset <= bounds.FileEnd-uint64(ref.Length) &&
		ref.Length >= CommonPrimaryLeafNarrowBytes &&
		ref.Length <= CommonPrimaryLeafMaxExtentBytes &&
		validPageExtentSize(PagePrimaryLeaf, ref.Length) &&
		ref.LogicalID == logicalID &&
		ref.Generation != 0 && ref.Generation < uint64(1)<<48 &&
		ref.Generation <= selectingGeneration &&
		ref.Kind == commonPrimaryLeafPageKind
}

// EncodeCommonPrimaryLeaf writes one immutable leaf image into dst from records
// whose slots PlaceCommonPrimaryLeafRecords already assigned. It validates the
// class, geometry, and every overflow PageRef against bounds, seals the image,
// and returns the slice aliasing dst. It allocates nothing.
func EncodeCommonPrimaryLeaf(
	dst []byte,
	class CommonPrimaryLeafClass,
	header CommonPrimaryLeafHeader,
	seed [16]byte,
	records []CommonPrimaryLeafRecord,
	bounds CommonPrimaryLeafBounds,
) ([]byte, error) {
	extent := int(header.PageSize)
	logicalID, logicalOK := CommonPrimaryLeafLogicalID(header.Bucket)
	if class.slots() == 0 || extent < CommonPrimaryLeafNarrowBytes ||
		extent > 64<<10 || !validPhysicalPageSize(header.PageSize) ||
		len(dst) < extent || header.StoreID == ([16]byte{}) ||
		header.Generation == 0 || header.Generation >= uint64(1)<<48 ||
		seed == ([16]byte{}) || len(records) > class.slots() ||
		(extent == CommonPrimaryLeafNarrowBytes && class != CommonPrimaryLeafNarrow && len(records) > unifiedNarrowExtentMaxRows) ||
		!logicalOK ||
		!commonPrimaryLeafValidateBounds(bounds) {
		return nil, fmt.Errorf("%w: primary leaf identity/class/bounds", ErrInvalidWrite)
	}
	if stampedPrimaryRecords(records) {
		return nil, fmt.Errorf("%w: %w", ErrInvalidWrite, ErrPrimaryLeafStampUnsupported)
	}
	layout := commonPrimaryLeafLayoutFor(class, len(records), extent)
	heapEnd := layout.heapStart
	for rank := range records {
		record := &records[rank]
		valueBytes := commonPrimaryLeafValueBytes(record.Value)
		if len(record.Key) == 0 ||
			len(record.Key) > CommonPrimaryLeafMaxKeyBytes ||
			valueBytes == 0 {
			return nil, fmt.Errorf("%w: primary leaf key/value", ErrInvalidWrite)
		}
		if rank != 0 && bytes.Compare(records[rank-1].Key, record.Key) >= 0 {
			return nil, fmt.Errorf("%w: primary leaf keys not lexical", ErrInvalidWrite)
		}
		if record.Value.IsOverflow() &&
			!commonPrimaryLeafValidateOverflow(
				record.Value.Overflow, logicalID, header.Generation, bounds,
			) {
			return nil, fmt.Errorf(
				"%w: primary leaf overflow ref row=%d ref=%+v leaf_generation=%d bounds=%+v",
				ErrInvalidWrite, rank, record.Value.Overflow, header.Generation, bounds,
			)
		}
		heapEnd += len(record.Key) + valueBytes
		if len(record.Key) >= commonPrimaryLeafEscapeLength {
			heapEnd++
		}
	}
	payloadCapacity := extent - PageHeaderSize - PageTrailerSize
	if heapEnd > payloadCapacity {
		if class == CommonPrimaryLeafNarrow {
			return nil, ErrCommonPrimaryLeafNeedsWide
		}
		return nil, ErrCommonPrimaryLeafFull
	}
	payload, err := InitPage(dst, PageHeader{
		StoreID: header.StoreID, Generation: header.Generation,
		LogicalID: logicalID, PageSize: uint32(extent),
		PayloadLength: uint32(heapEnd), Kind: commonPrimaryLeafPageKind,
	})
	if err != nil {
		return nil, err
	}
	if len(records) == 0 {
		payload[2] = byte(class) | 0x80
	} else {
		payload[0] = byte(len(records) - 1)
		payload[2] = byte(class)
	}
	cursor := layout.heapStart
	stashCount := 0
	var occupied [4]uint64
	var wideHashes [CommonPrimaryLeafWideSlots - CommonPrimaryLeafNormalSlots]uint64
	for rank := range records {
		record := &records[rank]
		slot := int(record.Slot)
		if slot >= class.slots() {
			return nil, fmt.Errorf("%w: primary leaf slot", ErrInvalidWrite)
		}
		bit := uint64(1) << uint(slot&63)
		if occupied[slot>>6]&bit != 0 {
			return nil, fmt.Errorf("%w: duplicate primary leaf slot", ErrInvalidWrite)
		}
		occupied[slot>>6] |= bit
		hash := commonPrimaryLeafHash(seed, record.Key)
		if slot < CommonPrimaryLeafNormalSlots {
			if !commonPrimaryLeafNormalCandidate(hash, record.Slot) {
				return nil, fmt.Errorf("%w: primary leaf candidate slot", ErrInvalidWrite)
			}
			payload[layout.controlStart+slot] =
				commonPrimaryLeafControlLive | byte(hash>>57)
			payload[layout.normalRankStart+slot] = byte(rank)
		} else {
			stash := slot - CommonPrimaryLeafNormalSlots
			if class == CommonPrimaryLeafNarrow {
				payload[layout.stashRankStart+stash] = byte(rank + 1)
				payload[layout.stashTagStart+stash] = byte(hash >> 56)
				commonPrimaryLeafFilterAdd(
					payload[layout.filterStart:layout.filterStart+layout.filterLen],
					hash,
				)
			} else {
				payload[layout.stashBitmap+stash/8] |= byte(1) << uint(stash&7)
				payload[layout.stashRankStart+stash] = byte(rank)
				wideHashes[stash] = hash
			}
			stashCount++
		}
		commonPrimaryLeafPutKeyLength(
			payload, &layout, rank, len(record.Key),
		)
		if record.Value.IsOverflow() {
			payload[layout.overflowStart+rank/8] |= byte(1) << uint(rank&7)
		}
		commonPrimaryLeafPutBoundary(payload, &layout, rank, uint16(cursor))
		if len(record.Key) >= commonPrimaryLeafEscapeLength {
			payload[cursor] = byte(len(record.Key) - 1)
			cursor++
		}
		copy(payload[cursor:], record.Key)
		cursor += len(record.Key)
		if record.Value.IsOverflow() {
			encodePageRef(payload[cursor:cursor+PageRefSize], record.Value.Overflow)
			cursor += PageRefSize
		} else {
			copy(payload[cursor:], record.Value.Inline)
			cursor += len(record.Value.Inline)
		}
	}
	if class == CommonPrimaryLeafWide {
		for stash, hash := range wideHashes {
			if payload[layout.stashBitmap+stash/8]&
				(byte(1)<<uint(stash&7)) == 0 {
				continue
			}
			commonPrimaryLeafInsertWideHash(payload, layout, hash, stash)
		}
	}
	commonPrimaryLeafPutBoundary(
		payload, &layout, len(records), uint16(cursor),
	)
	commonPrimaryLeafBuildCheckpoints(payload, &layout, len(records)+1)
	payload[1] = byte(stashCount)
	page := dst[:extent]
	if _, err := sealInitializedPage(page); err != nil {
		return nil, err
	}
	return page, nil
}

func commonPrimaryLeafInsertWideHash(
	payload []byte, layout commonPrimaryLeafLayout, hash uint64, stash int,
) {
	home := int(hash>>32) & (commonPrimaryLeafWideHash - 1)
	for probe := range commonPrimaryLeafWideHash {
		at := layout.stashHashStart +
			(home+probe)&(commonPrimaryLeafWideHash-1)
		if payload[at] == 0 {
			payload[at] = byte(stash + 1)
			return
		}
	}
	panic("common primary leaf wide directory full")
}

func commonPrimaryLeafPutKeyLength(
	payload []byte, layout *commonPrimaryLeafLayout, rank, length int,
) {
	code := min(length, commonPrimaryLeafEscapeLength)
	bit := rank * 7
	at := layout.keyLengthStart + bit/8
	shift := uint(bit & 7)
	word := uint16(payload[at]) | uint16(code)<<shift
	if at+1 < layout.overflowStart {
		word |= uint16(payload[at+1]) << 8
	}
	payload[at] = byte(word)
	if at+1 < layout.overflowStart {
		payload[at+1] = byte(word >> 8)
	}
}

func commonPrimaryLeafKeyCode(
	payload []byte, layout *commonPrimaryLeafLayout, rank int,
) int {
	bit := rank * 7
	at := layout.keyLengthStart + bit/8
	shift := uint(bit & 7)
	word := uint16(payload[at])
	if at+1 < layout.overflowStart {
		word |= uint16(payload[at+1]) << 8
	}
	return int(word>>shift) & 0x7f
}

func commonPrimaryLeafPutBoundary(
	payload []byte, layout *commonPrimaryLeafLayout,
	index int, offset uint16,
) {
	payload[layout.lowStart+index] = byte(offset)
	position := int(offset>>commonPrimaryLeafLowerBits) + index
	payload[layout.highStart+position/8] |= byte(1) << uint(position&7)
}

func commonPrimaryLeafBuildCheckpoints(
	payload []byte, layout *commonPrimaryLeafLayout, boundaries int,
) {
	for index := 0; index < boundaries; index += layout.checkpointStride {
		position, ok := commonPrimaryLeafSelectFromStart(
			payload, layout, index,
		)
		if !ok {
			panic("common primary leaf invalid boundary bitmap")
		}
		at := layout.checkpointStart +
			(index/layout.checkpointStride)*layout.checkpointWidth
		if layout.checkpointWidth == 1 {
			if position > 255 {
				panic("common primary leaf one-byte checkpoint overflow")
			}
			payload[at] = byte(position)
		} else {
			binary.LittleEndian.PutUint16(payload[at:], uint16(position))
		}
	}
}

func commonPrimaryLeafSelectFromStart(
	payload []byte, layout *commonPrimaryLeafLayout, target int,
) (int, bool) {
	remaining := target
	for byteIndex := 0; byteIndex < layout.highBytes; byteIndex++ {
		value := payload[layout.highStart+byteIndex]
		count := bits.OnesCount8(value)
		if remaining >= count {
			remaining -= count
			continue
		}
		for value != 0 {
			bit := bits.TrailingZeros8(value)
			if remaining == 0 {
				return byteIndex*8 + bit, true
			}
			value &= value - 1
			remaining--
		}
	}
	return 0, false
}

func commonPrimaryLeafOverlaps(dst, src []byte) bool {
	if len(dst) == 0 || len(src) == 0 {
		return false
	}
	dstStart := uintptr(unsafe.Pointer(&dst[0]))
	dstEnd := dstStart + uintptr(len(dst))
	srcStart := uintptr(unsafe.Pointer(&src[0]))
	srcEnd := srcStart + uintptr(len(src))
	return dstStart < srcEnd && srcStart < dstEnd
}
