package storeio

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"math/bits"
)

// The tablet anchor map is the lexical half of the proposed primary router.
// It maps immutable interval fences to stable BucketIDs; physical PageRefs are
// deliberately absent. BucketMap is the only structure allowed to translate a
// BucketID into a current leaf page.
//
// A macro-tablet owns one exact image. At the 100-billion-row design point,
// roughly 4,300 230-row leaves per tablet fit comfortably below the 16-bit key
// arena limit. If unusually long fences exceed that bound, the tablet must
// split instead of silently widening every anchor.
const (
	TabletAnchorMapHeaderSize       = 64
	TabletAnchorMapAcceleratorSlots = 257
	TabletAnchorMapRestart          = 16
	TabletAnchorMapTrailerSize      = 8
	TabletAnchorMapMaxFences        = 65535

	tabletAnchorMapAcceleratorBytes = TabletAnchorMapAcceleratorSlots * 2
	tabletAnchorMapMagic            = "AMLAB000"
	tabletAnchorMapVersion          = DevelopmentFormatVersion
)

var (
	// ErrTabletAnchorMapCorrupt reports that an anchor-map image failed
	// checksum or structural admission; a rejected image must never be routed.
	ErrTabletAnchorMapCorrupt = errors.New(
		"vibedb: corrupt tablet anchor-map lab image",
	)
	// ErrTabletAnchorMapScratch reports that ApplyBatch was handed a scratch
	// buffer too small to stage the edited fence set.
	ErrTabletAnchorMapScratch = errors.New(
		"vibedb: tablet anchor-map lab scratch is too small",
	)
	// ErrTabletAnchorHandleCorrupt reports that an anchor-handle image failed
	// checksum or structural admission.
	ErrTabletAnchorHandleCorrupt = errors.New(
		"vibedb: corrupt tablet anchor-handle lab image",
	)
)

// TabletAnchorMapHeader is the stable identity of one immutable macro
// tablet routing image. Hash seeds remain a store-root property and are not
// repeated in every tablet.
type TabletAnchorMapHeader struct {
	TabletID   uint64
	Generation uint64
}

// TabletAnchorMapAnchor is one right-hand interval fence and the stable
// bucket entered at that fence. The first bucket covers (-infinity, fence[0]).
type TabletAnchorMapAnchor struct {
	Fence  []byte
	Bucket BucketID
}

// TabletAnchorMapEditOperation names the structural change one canonical edit
// applies to a fence.
type TabletAnchorMapEditOperation uint8

const (
	// TabletAnchorMapInsert adds a new fence and the bucket entered at it.
	TabletAnchorMapInsert TabletAnchorMapEditOperation = iota + 1
	// TabletAnchorMapDelete removes a fence and folds its right-hand bucket
	// into the preceding interval.
	TabletAnchorMapDelete
	// TabletAnchorMapReplace keeps a fence but changes the bucket it enters.
	TabletAnchorMapReplace
)

// TabletAnchorMapEdit is one canonical structural edit. Edits must be in
// strict fence order. Delete removes the right-hand bucket at Fence; Replace
// preserves the fence while changing that bucket. Ordinary document writes do
// not touch this map.
type TabletAnchorMapEdit struct {
	Operation TabletAnchorMapEditOperation
	Fence     []byte
	Bucket    BucketID
}

// TabletAnchorMapRoute carries the hash needed by the ordered leaf, so a
// caller that starts at the lexical router never hashes the primary key twice.
type TabletAnchorMapRoute struct {
	Bucket  BucketID
	Hash    uint64
	Ordinal uint16
}

// TabletAnchorMapView borrows one checksum- and structure-admitted image.
// Every read method is allocation-free.
type TabletAnchorMapView struct {
	header       TabletAnchorMapHeader
	image        []byte
	accelerator  []byte
	common       []byte
	offsets      []byte
	buckets      []byte
	keys         []byte
	fenceCount   uint16
	maxFence     uint16
	commonLength uint16
}

// TabletAnchorMapCursor walks stable bucket identities in lexical interval
// order. It never follows leaf sibling PageRefs.
type TabletAnchorMapCursor struct {
	view    TabletAnchorMapView
	ordinal uint16
	valid   bool
}

// EncodeTabletAnchorMap writes one exact immutable image. Anchors must be
// strictly ordered by Fence. The returned slice aliases dst.
func EncodeTabletAnchorMap(
	dst []byte,
	header TabletAnchorMapHeader,
	firstBucket BucketID,
	anchors []TabletAnchorMapAnchor,
) ([]byte, error) {
	if header.TabletID == 0 || header.Generation == 0 ||
		uint32(firstBucket) >= PrimaryBucketIDLimit ||
		len(anchors) > TabletAnchorMapMaxFences {
		return nil, fmt.Errorf("%w: anchor-map identity or count", ErrInvalidWrite)
	}
	commonLength, maxFence, keyBytes, err := tabletAnchorMapMeasure(anchors)
	if err != nil {
		return nil, err
	}
	total := tabletAnchorMapImageBytes(
		len(anchors), commonLength, keyBytes,
	)
	if len(dst) < total {
		return nil, fmt.Errorf(
			"%w: anchor-map buffer has %d bytes, need %d",
			ErrInvalidWrite, len(dst), total,
		)
	}
	image := dst[:total]
	clear(image)
	tabletAnchorMapWriteHeader(
		image, header, len(anchors), commonLength, maxFence, keyBytes,
	)
	layout := tabletAnchorMapLayoutFor(
		len(anchors), commonLength, keyBytes,
	)
	accelerator := image[TabletAnchorMapHeaderSize:layout.commonAt]
	common := image[layout.commonAt:layout.offsetsAt]
	offsets := image[layout.offsetsAt:layout.bucketsAt]
	buckets := image[layout.bucketsAt:layout.keysAt]
	keys := image[layout.keysAt:layout.trailerAt]
	if len(anchors) != 0 {
		copy(common, anchors[0].Fence[:commonLength])
	}
	binary.LittleEndian.PutUint32(buckets[0:4], uint32(firstBucket))

	keyAt := 0
	acceleratorByte := 0
	var restart []byte
	for rank, anchor := range anchors {
		stripped := anchor.Fence[commonLength:]
		for acceleratorByte <= int(stripped[0]) {
			binary.LittleEndian.PutUint16(
				accelerator[acceleratorByte*2:], uint16(rank),
			)
			acceleratorByte++
		}
		binary.LittleEndian.PutUint16(offsets[rank*2:], uint16(keyAt))
		binary.LittleEndian.PutUint32(
			buckets[(rank+1)*4:], uint32(anchor.Bucket),
		)
		shared := 0
		if rank%TabletAnchorMapRestart == 0 {
			restart = stripped
		} else {
			shared = tabletAnchorMapPrefix(restart, stripped)
		}
		binary.LittleEndian.PutUint16(keys[keyAt:keyAt+2], uint16(shared))
		keyAt += 2
		copy(keys[keyAt:], stripped[shared:])
		keyAt += len(stripped) - shared
	}
	for acceleratorByte < TabletAnchorMapAcceleratorSlots {
		binary.LittleEndian.PutUint16(
			accelerator[acceleratorByte*2:], uint16(len(anchors)),
		)
		acceleratorByte++
	}
	binary.LittleEndian.PutUint16(
		offsets[len(anchors)*2:], uint16(keyAt),
	)
	tabletAnchorMapSeal(image)
	return image, nil
}

// OpenTabletAnchorMap verifies checksum, canonical section geometry,
// accelerator ranks, front coding, strict lexical ordering, and every 30-bit
// BucketID before returning a borrowed view.
func OpenTabletAnchorMap(src []byte) (TabletAnchorMapView, error) {
	if len(src) < TabletAnchorMapHeaderSize+
		tabletAnchorMapAcceleratorBytes+4+TabletAnchorMapTrailerSize ||
		string(src[0:8]) != tabletAnchorMapMagic ||
		binary.LittleEndian.Uint32(src[8:12]) != tabletAnchorMapVersion ||
		binary.LittleEndian.Uint16(src[12:14]) !=
			TabletAnchorMapHeaderSize ||
		src[14] != TabletAnchorMapRestart ||
		src[15] != 0 {
		return TabletAnchorMapView{}, tabletAnchorMapCorrupt("header")
	}
	header := TabletAnchorMapHeader{
		TabletID:   binary.LittleEndian.Uint64(src[16:24]),
		Generation: binary.LittleEndian.Uint64(src[24:32]),
	}
	fenceCount := int(binary.LittleEndian.Uint16(src[32:34]))
	commonLength := int(binary.LittleEndian.Uint16(src[34:36]))
	maxFence := int(binary.LittleEndian.Uint16(src[36:38]))
	keyBytes := int(binary.LittleEndian.Uint16(src[38:40]))
	imageBytes := int(binary.LittleEndian.Uint32(src[40:44]))
	if header.TabletID == 0 || header.Generation == 0 ||
		imageBytes != len(src) || !allZero(src[44:TabletAnchorMapHeaderSize]) {
		return TabletAnchorMapView{}, tabletAnchorMapCorrupt(
			"identity, length, or reserved bytes",
		)
	}
	layout := tabletAnchorMapLayoutFor(
		fenceCount, commonLength, keyBytes,
	)
	if layout.trailerAt+TabletAnchorMapTrailerSize != len(src) {
		return TabletAnchorMapView{}, tabletAnchorMapCorrupt("section geometry")
	}
	checksum := binary.LittleEndian.Uint32(src[layout.trailerAt:])
	if binary.LittleEndian.Uint32(src[layout.trailerAt+4:]) != ^checksum ||
		PageChecksum(src[:layout.trailerAt]) != checksum {
		return TabletAnchorMapView{}, tabletAnchorMapCorrupt("checksum")
	}
	view := TabletAnchorMapView{
		header:       header,
		image:        src,
		accelerator:  src[TabletAnchorMapHeaderSize:layout.commonAt],
		common:       src[layout.commonAt:layout.offsetsAt],
		offsets:      src[layout.offsetsAt:layout.bucketsAt],
		buckets:      src[layout.bucketsAt:layout.keysAt],
		keys:         src[layout.keysAt:layout.trailerAt],
		fenceCount:   uint16(fenceCount),
		maxFence:     uint16(maxFence),
		commonLength: uint16(commonLength),
	}
	if err := view.validateCanonical(); err != nil {
		return TabletAnchorMapView{}, err
	}
	return view, nil
}

// AdmittedTabletAnchorMap reconstructs a view whose checksum, section
// geometry, accelerators, front coding, ordering, and bucket identities were
// already validated by the admitting page cache. Calling it on arbitrary
// bytes is invalid.
func AdmittedTabletAnchorMap(src []byte) TabletAnchorMapView {
	fenceCount := int(binary.LittleEndian.Uint16(src[32:34]))
	commonLength := int(binary.LittleEndian.Uint16(src[34:36]))
	keyBytes := int(binary.LittleEndian.Uint16(src[38:40]))
	layout := tabletAnchorMapLayoutFor(
		fenceCount, commonLength, keyBytes,
	)
	return TabletAnchorMapView{
		header: TabletAnchorMapHeader{
			TabletID:   binary.LittleEndian.Uint64(src[16:24]),
			Generation: binary.LittleEndian.Uint64(src[24:32]),
		},
		image:        src,
		accelerator:  src[TabletAnchorMapHeaderSize:layout.commonAt],
		common:       src[layout.commonAt:layout.offsetsAt],
		offsets:      src[layout.offsetsAt:layout.bucketsAt],
		buckets:      src[layout.bucketsAt:layout.keysAt],
		keys:         src[layout.keysAt:layout.trailerAt],
		fenceCount:   uint16(fenceCount),
		maxFence:     binary.LittleEndian.Uint16(src[36:38]),
		commonLength: uint16(commonLength),
	}
}

// Header returns the tablet identity and generation this image was sealed with.
func (v TabletAnchorMapView) Header() TabletAnchorMapHeader {
	return v.header
}

// FenceCount returns the number of interval fences, which is one fewer than the
// number of buckets the map routes to.
func (v TabletAnchorMapView) FenceCount() int {
	return int(v.fenceCount)
}

// BucketCount returns the number of stable buckets the map routes to, or zero
// for an empty image.
func (v TabletAnchorMapView) BucketCount() int {
	if len(v.image) == 0 {
		return 0
	}
	return int(v.fenceCount) + 1
}

// PersistentBytes returns the borrowed on-disk image. It aliases the admitted
// page and must not be mutated or retained past the page's lease.
func (v TabletAnchorMapView) PersistentBytes() []byte {
	return v.image
}

// BytesPerAnchor reports the sealed image size amortized over its fences, a
// space-accounting probe used by benchmarks rather than the read path.
func (v TabletAnchorMapView) BytesPerAnchor() float64 {
	if v.fenceCount == 0 {
		return 0
	}
	return float64(len(v.image)) / float64(v.fenceCount)
}

// Route hashes key exactly once and returns both the lexical interval and the
// hash consumed by the ordered leaf.
func (v TabletAnchorMapView) Route(
	seed [16]byte, key []byte,
) TabletAnchorMapRoute {
	hash := KeyHashBytes(seed, key)
	return v.RouteHashed(hash, key)
}

// RouteHashed reuses a hash already computed by a batch router or exact-index
// path. Tags never determine identity; the ordered leaf still verifies key.
func (v TabletAnchorMapView) RouteHashed(
	hash uint64, key []byte,
) TabletAnchorMapRoute {
	ordinal := v.upperBound(key)
	return TabletAnchorMapRoute{
		Bucket:  v.bucketAt(ordinal),
		Hash:    hash,
		Ordinal: uint16(ordinal),
	}
}

// LowerBound returns a lexical bucket cursor positioned at the first candidate
// interval. A shortened separator can leave a keyless gap after the left leaf;
// if that leaf is exhausted, Next advances by anchor order, never a sibling
// pointer.
func (v TabletAnchorMapView) LowerBound(
	target []byte,
) TabletAnchorMapCursor {
	if len(v.image) == 0 {
		return TabletAnchorMapCursor{}
	}
	return TabletAnchorMapCursor{
		view: v, ordinal: uint16(v.upperBound(target)), valid: true,
	}
}

// Bucket returns the stable BucketID at the cursor's current interval, or false
// once the cursor is exhausted.
func (c *TabletAnchorMapCursor) Bucket() (BucketID, bool) {
	if c == nil || !c.valid {
		return 0, false
	}
	return c.view.bucketAt(int(c.ordinal)), true
}

// Ordinal returns the cursor's current lexical position, or false once the
// cursor is exhausted.
func (c *TabletAnchorMapCursor) Ordinal() (int, bool) {
	if c == nil || !c.valid {
		return 0, false
	}
	return int(c.ordinal), true
}

// Next advances to the next interval in lexical order and reports whether one
// exists, invalidating the cursor when it walks off the end.
func (c *TabletAnchorMapCursor) Next() bool {
	if c == nil || !c.valid ||
		int(c.ordinal)+1 >= c.view.BucketCount() {
		if c != nil {
			c.valid = false
		}
		return false
	}
	c.ordinal++
	return true
}

// FenceAt returns one borrowed, non-contiguous fence spelling. The common,
// restart-prefix, and suffix parts concatenate to the exact fence without
// reconstruction or allocation.
func (v TabletAnchorMapView) FenceAt(
	rank int,
) (common, restartPrefix, suffix []byte, ok bool) {
	if rank < 0 || rank >= int(v.fenceCount) {
		return nil, nil, nil, false
	}
	common, restartPrefix, suffix = v.fenceParts(rank)
	return common, restartPrefix, suffix, true
}

// ShortestTabletAnchorMapFence derives the shortest prefix of rightMin that
// is strictly greater than leftMax. The returned fence is <= rightMin, so it
// cannot route any right-leaf key left.
func ShortestTabletAnchorMapFence(
	dst, leftMax, rightMin []byte,
) ([]byte, error) {
	if bytes.Compare(leftMax, rightMin) >= 0 {
		return nil, fmt.Errorf("%w: overlapping split ranges", ErrInvalidWrite)
	}
	length := tabletAnchorMapPrefix(leftMax, rightMin) + 1
	if len(dst) < length {
		return nil, fmt.Errorf(
			"%w: split-fence buffer has %d bytes, need %d",
			ErrInvalidWrite, len(dst), length,
		)
	}
	copy(dst, rightMin[:length])
	return dst[:length], nil
}

// ComposeTabletAnchorBucketID encodes one hierarchical 30-bit identity. The
// two evaluated production geometries are localBits=12 (18/12) and 13 (17/13).
func ComposeTabletAnchorBucketID(
	tabletID uint32, localID uint16, localBits uint8,
) (BucketID, bool) {
	if localBits == 0 || localBits >= 16 ||
		tabletID >= uint32(1)<<(30-localBits) ||
		uint32(localID) >= uint32(1)<<localBits {
		return 0, false
	}
	return BucketID(tabletID<<localBits | uint32(localID)), true
}

// SplitTabletAnchorBucketID inverts ComposeTabletAnchorBucketID, recovering the
// tablet ID and local leaf ID from a BucketID given the tablet's local-ID bit
// width. It returns false for an out-of-range width or bucket.
func SplitTabletAnchorBucketID(
	bucket BucketID, localBits uint8,
) (tabletID uint32, localID uint16, ok bool) {
	if localBits == 0 || localBits >= 16 ||
		uint32(bucket) >= PrimaryBucketIDLimit {
		return 0, 0, false
	}
	mask := uint32(1)<<localBits - 1
	return uint32(bucket) >> localBits, uint16(uint32(bucket) & mask), true
}

type tabletAnchorMapLayout struct {
	commonAt, offsetsAt, bucketsAt, keysAt, trailerAt int
}

func tabletAnchorMapLayoutFor(
	fenceCount, commonLength, keyBytes int,
) tabletAnchorMapLayout {
	layout := tabletAnchorMapLayout{
		commonAt: TabletAnchorMapHeaderSize +
			tabletAnchorMapAcceleratorBytes,
	}
	layout.offsetsAt = layout.commonAt + commonLength
	layout.bucketsAt = layout.offsetsAt + (fenceCount+1)*2
	layout.keysAt = layout.bucketsAt + (fenceCount+1)*4
	layout.trailerAt = layout.keysAt + keyBytes
	return layout
}

func tabletAnchorMapImageBytes(
	fenceCount, commonLength, keyBytes int,
) int {
	return tabletAnchorMapLayoutFor(
		fenceCount, commonLength, keyBytes,
	).trailerAt + TabletAnchorMapTrailerSize
}

func tabletAnchorMapWriteHeader(
	image []byte,
	header TabletAnchorMapHeader,
	fenceCount, commonLength, maxFence, keyBytes int,
) {
	copy(image[0:8], tabletAnchorMapMagic)
	binary.LittleEndian.PutUint32(image[8:12], tabletAnchorMapVersion)
	binary.LittleEndian.PutUint16(
		image[12:14], TabletAnchorMapHeaderSize,
	)
	image[14] = TabletAnchorMapRestart
	binary.LittleEndian.PutUint64(image[16:24], header.TabletID)
	binary.LittleEndian.PutUint64(image[24:32], header.Generation)
	binary.LittleEndian.PutUint16(image[32:34], uint16(fenceCount))
	binary.LittleEndian.PutUint16(image[34:36], uint16(commonLength))
	binary.LittleEndian.PutUint16(image[36:38], uint16(maxFence))
	binary.LittleEndian.PutUint16(image[38:40], uint16(keyBytes))
	binary.LittleEndian.PutUint32(image[40:44], uint32(len(image)))
}

func tabletAnchorMapSeal(image []byte) {
	trailer := len(image) - TabletAnchorMapTrailerSize
	checksum := PageChecksum(image[:trailer])
	binary.LittleEndian.PutUint32(image[trailer:trailer+4], checksum)
	binary.LittleEndian.PutUint32(image[trailer+4:], ^checksum)
}

func tabletAnchorMapMeasure(
	anchors []TabletAnchorMapAnchor,
) (commonLength, maxFence, keyBytes int, err error) {
	if len(anchors) == 0 {
		return 0, 0, 0, nil
	}
	minimum := len(anchors[0].Fence)
	commonLength = minimum
	var previous []byte
	for rank, anchor := range anchors {
		if len(anchor.Fence) == 0 ||
			uint32(anchor.Bucket) >= PrimaryBucketIDLimit ||
			len(anchor.Fence) > int(^uint16(0)) ||
			rank != 0 && bytes.Compare(previous, anchor.Fence) >= 0 {
			return 0, 0, 0, fmt.Errorf(
				"%w: non-canonical anchor at rank %d", ErrInvalidWrite, rank,
			)
		}
		if rank != 0 {
			commonLength = min(
				commonLength,
				tabletAnchorMapPrefix(
					anchors[0].Fence[:commonLength], anchor.Fence,
				),
			)
		}
		minimum = min(minimum, len(anchor.Fence))
		maxFence = max(maxFence, len(anchor.Fence))
		previous = anchor.Fence
	}
	commonLength = min(commonLength, minimum-1)
	var restart []byte
	for rank, anchor := range anchors {
		stripped := anchor.Fence[commonLength:]
		shared := 0
		if rank%TabletAnchorMapRestart == 0 {
			restart = stripped
		} else {
			shared = tabletAnchorMapPrefix(restart, stripped)
		}
		keyBytes += 2 + len(stripped) - shared
		if keyBytes > int(^uint16(0)) {
			return 0, 0, 0, fmt.Errorf(
				"%w: anchor key arena exceeds 16 bits", ErrInvalidWrite,
			)
		}
	}
	return commonLength, maxFence, keyBytes, nil
}

func (v TabletAnchorMapView) validateCanonical() error {
	count := int(v.fenceCount)
	if len(v.accelerator) != tabletAnchorMapAcceleratorBytes ||
		len(v.offsets) != (count+1)*2 ||
		len(v.buckets) != (count+1)*4 ||
		len(v.common) != int(v.commonLength) ||
		binary.LittleEndian.Uint16(v.offsets[0:2]) != 0 ||
		int(binary.LittleEndian.Uint16(v.offsets[count*2:])) != len(v.keys) {
		return tabletAnchorMapCorrupt("section sizes or terminal offset")
	}
	if uint32(v.bucketAt(0)) >= PrimaryBucketIDLimit {
		return tabletAnchorMapCorrupt("first bucket")
	}
	if count == 0 {
		if len(v.common) != 0 || len(v.keys) != 0 || v.maxFence != 0 {
			return tabletAnchorMapCorrupt("empty map metadata")
		}
		for slot := range TabletAnchorMapAcceleratorSlots {
			if binary.LittleEndian.Uint16(v.accelerator[slot*2:]) != 0 {
				return tabletAnchorMapCorrupt("empty accelerator")
			}
		}
		return nil
	}

	observedMax := 0
	minimum := int(^uint(0) >> 1)
	firstByte := -1
	acceleratorSlot := 0
	var previous [3][]byte
	for rank := range count {
		start := int(binary.LittleEndian.Uint16(v.offsets[rank*2:]))
		end := int(binary.LittleEndian.Uint16(v.offsets[(rank+1)*2:]))
		if start < 0 || end < start+2 || end > len(v.keys) ||
			uint32(v.bucketAt(rank+1)) >= PrimaryBucketIDLimit {
			return tabletAnchorMapCorrupt("entry offset or bucket")
		}
		shared := int(binary.LittleEndian.Uint16(v.keys[start : start+2]))
		restartRank := rank / TabletAnchorMapRestart *
			TabletAnchorMapRestart
		restartStart := int(binary.LittleEndian.Uint16(
			v.offsets[restartRank*2:],
		))
		restartEnd := int(binary.LittleEndian.Uint16(
			v.offsets[(restartRank+1)*2:],
		))
		if restartEnd < restartStart+2 || restartEnd > len(v.keys) {
			return tabletAnchorMapCorrupt("restart offset")
		}
		restart := v.keys[restartStart+2 : restartEnd]
		if rank%TabletAnchorMapRestart == 0 {
			if shared != 0 {
				return tabletAnchorMapCorrupt("restart sharing")
			}
		} else if shared > len(restart) {
			return tabletAnchorMapCorrupt("shared prefix")
		}
		suffix := v.keys[start+2 : end]
		length := len(v.common) + shared + len(suffix)
		if length == 0 || length > int(^uint16(0)) {
			return tabletAnchorMapCorrupt("fence length")
		}
		observedMax = max(observedMax, length)
		minimum = min(minimum, length)
		current := [3][]byte{v.common, restart[:shared], suffix}
		if rank != 0 &&
			tabletAnchorMapCompareParts(previous, current) >= 0 {
			return tabletAnchorMapCorrupt("fence order")
		}
		previous = current
		strippedFirst := 0
		if len(current[1]) == 0 {
			strippedFirst = int(current[2][0])
		} else {
			strippedFirst = int(current[1][0])
		}
		if strippedFirst < firstByte {
			return tabletAnchorMapCorrupt("accelerator order")
		}
		for acceleratorSlot <= strippedFirst {
			if int(binary.LittleEndian.Uint16(
				v.accelerator[acceleratorSlot*2:],
			)) != rank {
				return tabletAnchorMapCorrupt("accelerator rank")
			}
			acceleratorSlot++
		}
		firstByte = strippedFirst
	}
	for acceleratorSlot < TabletAnchorMapAcceleratorSlots {
		if int(binary.LittleEndian.Uint16(
			v.accelerator[acceleratorSlot*2:],
		)) != count {
			return tabletAnchorMapCorrupt("accelerator tail")
		}
		acceleratorSlot++
	}
	if observedMax != int(v.maxFence) {
		return tabletAnchorMapCorrupt("maximum fence")
	}
	// The common prefix is canonical and maximal, except that one byte remains
	// in every stripped fence for the accelerator.
	if len(v.common) >= minimum {
		return tabletAnchorMapCorrupt("common prefix length")
	}
	if minimum > len(v.common)+1 && firstByte ==
		tabletAnchorMapFirstStrippedByte(v, 0) {
		allEqual := true
		want := tabletAnchorMapFirstStrippedByte(v, 0)
		for rank := 1; rank < count; rank++ {
			if tabletAnchorMapFirstStrippedByte(v, rank) != want {
				allEqual = false
				break
			}
		}
		if allEqual {
			return tabletAnchorMapCorrupt("non-maximal common prefix")
		}
	}
	return nil
}

func (v TabletAnchorMapView) upperBound(target []byte) int {
	if v.fenceCount == 0 {
		return 0
	}
	common := v.common
	limit := min(len(common), len(target))
	if comparison := bytes.Compare(target[:limit], common[:limit]); comparison < 0 {
		return 0
	} else if comparison > 0 {
		return int(v.fenceCount)
	}
	if len(target) <= len(common) {
		return 0
	}
	stripped := target[len(common):]
	selector := int(stripped[0])
	low := int(binary.LittleEndian.Uint16(v.accelerator[selector*2:]))
	high := int(binary.LittleEndian.Uint16(
		v.accelerator[(selector+1)*2:],
	))
	for low < high {
		middle := int(uint(low+high) >> 1)
		if v.compareStrippedFence(middle, stripped) <= 0 {
			low = middle + 1
		} else {
			high = middle
		}
	}
	return low
}

func (v TabletAnchorMapView) compareStrippedFence(
	rank int, target []byte,
) int {
	_, prefix, suffix := v.fenceParts(rank)
	at := 0
	if len(prefix) > 0 {
		limit := min(len(prefix), len(target))
		if limit > 0 {
			if prefix[0] != target[0] {
				if prefix[0] < target[0] {
					return -1
				}
				return 1
			}
			if limit > 1 {
				if c := bytes.Compare(prefix[1:limit], target[1:limit]); c != 0 {
					return c
				}
			}
			at = limit
		}
		if limit != len(prefix) {
			return 1
		}
	}
	rem := target[at:]
	if len(suffix) > 0 && len(rem) > 0 && suffix[0] != rem[0] {
		if suffix[0] < rem[0] {
			return -1
		}
		return 1
	}
	return bytes.Compare(suffix, rem)
}

func (v TabletAnchorMapView) fenceParts(
	rank int,
) (common, restartPrefix, suffix []byte) {
	start := int(binary.LittleEndian.Uint16(v.offsets[rank*2:]))
	end := int(binary.LittleEndian.Uint16(v.offsets[(rank+1)*2:]))
	shared := int(binary.LittleEndian.Uint16(v.keys[start : start+2]))
	restartRank := rank / TabletAnchorMapRestart *
		TabletAnchorMapRestart
	restartStart := int(binary.LittleEndian.Uint16(
		v.offsets[restartRank*2:],
	))
	restartEnd := int(binary.LittleEndian.Uint16(
		v.offsets[(restartRank+1)*2:],
	))
	restart := v.keys[restartStart+2 : restartEnd]
	return v.common, restart[:shared], v.keys[start+2 : end]
}

func (v TabletAnchorMapView) materializeFence(
	rank int, dst []byte,
) []byte {
	common, prefix, suffix := v.fenceParts(rank)
	length := len(common) + len(prefix) + len(suffix)
	out := dst[:length]
	at := copy(out, common)
	at += copy(out[at:], prefix)
	copy(out[at:], suffix)
	return out
}

func (v TabletAnchorMapView) bucketAt(ordinal int) BucketID {
	return BucketID(binary.LittleEndian.Uint32(v.buckets[ordinal*4:]))
}

func tabletAnchorMapFirstStrippedByte(
	v TabletAnchorMapView, rank int,
) int {
	_, prefix, suffix := v.fenceParts(rank)
	if len(prefix) != 0 {
		return int(prefix[0])
	}
	return int(suffix[0])
}

func tabletAnchorMapCompareParts(left, right [3][]byte) int {
	leftPart, rightPart := 0, 0
	leftAt, rightAt := 0, 0
	for {
		for leftPart < len(left) && leftAt == len(left[leftPart]) {
			leftPart++
			leftAt = 0
		}
		for rightPart < len(right) && rightAt == len(right[rightPart]) {
			rightPart++
			rightAt = 0
		}
		if leftPart == len(left) || rightPart == len(right) {
			switch {
			case leftPart == len(left) && rightPart == len(right):
				return 0
			case leftPart == len(left):
				return -1
			default:
				return 1
			}
		}
		if left[leftPart][leftAt] < right[rightPart][rightAt] {
			return -1
		}
		if left[leftPart][leftAt] > right[rightPart][rightAt] {
			return 1
		}
		leftAt++
		rightAt++
	}
}

func tabletAnchorMapPrefix(left, right []byte) int {
	limit := min(len(left), len(right))
	at := 0
	for at+8 <= limit {
		wa := binary.LittleEndian.Uint64(left[at:])
		wb := binary.LittleEndian.Uint64(right[at:])
		if wa != wb {
			return at + bits.TrailingZeros64(wa^wb)>>3
		}
		at += 8
	}
	for at < limit && left[at] == right[at] {
		at++
	}
	return at
}

func tabletAnchorMapCorrupt(reason string) error {
	return fmt.Errorf("%w: %s", ErrTabletAnchorMapCorrupt, reason)
}
