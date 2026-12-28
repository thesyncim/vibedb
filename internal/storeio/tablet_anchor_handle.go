package storeio

import (
	"encoding/binary"
	"fmt"
)

// The combined-router companion below measures the physical mapping that can
// replace BucketMap once a tablet is segmented. It is kept separate from the
// fence codec so the stable-BucketID-only and combined designs remain directly
// comparable in benchmarks.
//
// A current leaf PageRef is represented once as a 48-bit 4-KiB page number, a
// 48-bit generation, and a one-byte extent class. LogicalID is derived from
// BucketID, Kind is fixed by the tablet, and flags are zero. Four opaque zone
// bytes bring the exact handle to 17 bytes.
const (
	TabletAnchorHandleHeaderSize  = 64
	TabletAnchorHandleHandleSize  = 17
	TabletAnchorHandleTrailerSize = 8

	tabletAnchorHandleMagic   = "AHLAB000"
	tabletAnchorHandleVersion = DevelopmentFormatVersion
	tabletAnchorHandleMissing = uint16(0xffff)
	tabletAnchorHandleMaxPage = uint64(1) << 48
)

// TabletAnchorHandleLeaf is one bucket's current physical binding: the stable
// BucketID, the PageRef of the leaf that presently holds it, and the zone
// summary that lets scans prune the leaf without reading it.
type TabletAnchorHandleLeaf struct {
	Bucket BucketID
	Ref    PageRef
	Zone   BucketZone
}

// TabletAnchorHandleRoute is a lexical route resolved to physical state: the
// fence route plus the current leaf PageRef and its zone summary, so one lookup
// yields both the logical bucket and where to read it.
type TabletAnchorHandleRoute struct {
	TabletAnchorMapRoute
	Ref  PageRef
	Zone BucketZone
}

// TabletAnchorHandleView binds one lexical fence image to its compact
// current handles and dense LocalLeafID resolver. The dense value is a stable
// anchor-page/slot locator in the segmented design; this monolithic lab spells
// the same 16-bit field as a lexical ordinal to isolate lookup cost.
type TabletAnchorHandleView struct {
	anchors   TabletAnchorMapView
	image     []byte
	locators  []byte
	handles   []byte
	tabletID  uint32
	localBits uint8
	leafKind  PageKind
}

// EncodeTabletAnchorHandles writes every current PageRef/zone exactly once
// and a dense LocalLeafID resolver. The fence image remains separate only so
// benchmarks can compare the old and combined physical charges; the segmented
// production codec interleaves each handle with its fence row.
func EncodeTabletAnchorHandles(
	dst []byte,
	anchors TabletAnchorMapView,
	localBits uint8,
	leafKind PageKind,
	leaves []TabletAnchorHandleLeaf,
) ([]byte, error) {
	if len(anchors.image) == 0 || anchors.header.TabletID >
		uint64(^uint32(0)) ||
		localBits < 12 || localBits > 13 ||
		!validPageKind(leafKind) ||
		len(leaves) != anchors.BucketCount() ||
		len(leaves) > 1<<localBits {
		return nil, fmt.Errorf(
			"%w: combined anchor identity or geometry", ErrInvalidWrite,
		)
	}
	tabletID := uint32(anchors.header.TabletID)
	locatorBytes := (1 << localBits) * 2
	total := TabletAnchorHandleHeaderSize + locatorBytes +
		len(leaves)*TabletAnchorHandleHandleSize +
		TabletAnchorHandleTrailerSize
	if len(dst) < total {
		return nil, fmt.Errorf(
			"%w: anchor-handle buffer has %d bytes, need %d",
			ErrInvalidWrite, len(dst), total,
		)
	}
	image := dst[:total]
	clear(image)
	copy(image[0:8], tabletAnchorHandleMagic)
	binary.LittleEndian.PutUint32(
		image[8:12], tabletAnchorHandleVersion,
	)
	binary.LittleEndian.PutUint16(
		image[12:14], TabletAnchorHandleHeaderSize,
	)
	image[14] = localBits
	image[15] = byte(leafKind)
	binary.LittleEndian.PutUint32(image[16:20], tabletID)
	binary.LittleEndian.PutUint16(image[20:22], uint16(len(leaves)))
	binary.LittleEndian.PutUint16(
		image[22:24], TabletAnchorHandleHandleSize,
	)
	binary.LittleEndian.PutUint64(
		image[24:32], anchors.header.Generation,
	)
	binary.LittleEndian.PutUint32(image[32:36], uint32(total))
	binary.LittleEndian.PutUint32(
		image[36:40], PageChecksum(anchors.image),
	)
	locators := image[TabletAnchorHandleHeaderSize : TabletAnchorHandleHeaderSize+locatorBytes]
	for at := range locators {
		locators[at] = 0xff
	}
	handles := image[TabletAnchorHandleHeaderSize+locatorBytes : total-TabletAnchorHandleTrailerSize]
	for ordinal, leaf := range leaves {
		if leaf.Bucket != anchors.bucketAt(ordinal) {
			return nil, fmt.Errorf(
				"%w: handle bucket at ordinal %d", ErrInvalidWrite, ordinal,
			)
		}
		bucketTablet, localID, ok := SplitTabletAnchorBucketID(
			leaf.Bucket, localBits,
		)
		if !ok || bucketTablet != tabletID ||
			binary.LittleEndian.Uint16(locators[int(localID)*2:]) !=
				tabletAnchorHandleMissing {
			return nil, fmt.Errorf(
				"%w: duplicate or foreign local leaf", ErrInvalidWrite,
			)
		}
		if err := tabletAnchorHandleValidateRef(
			leaf.Ref, leaf.Bucket, leafKind,
		); err != nil {
			return nil, err
		}
		binary.LittleEndian.PutUint16(
			locators[int(localID)*2:], uint16(ordinal),
		)
		tabletAnchorHandleEncode(
			handles[ordinal*TabletAnchorHandleHandleSize:],
			leaf.Ref, leaf.Zone,
		)
	}
	tabletAnchorHandleSeal(image)
	return image, nil
}

// OpenTabletAnchorHandles binds a compact handle image to the exact
// checksum-admitted fence map and validates the complete dense inverse map.
func OpenTabletAnchorHandles(
	src []byte,
	anchors TabletAnchorMapView,
) (TabletAnchorHandleView, error) {
	if len(src) < TabletAnchorHandleHeaderSize+
		TabletAnchorHandleTrailerSize ||
		string(src[0:8]) != tabletAnchorHandleMagic ||
		binary.LittleEndian.Uint32(src[8:12]) !=
			tabletAnchorHandleVersion ||
		binary.LittleEndian.Uint16(src[12:14]) !=
			TabletAnchorHandleHeaderSize ||
		binary.LittleEndian.Uint16(src[22:24]) !=
			TabletAnchorHandleHandleSize ||
		!allZero(src[40:TabletAnchorHandleHeaderSize]) {
		return TabletAnchorHandleView{},
			tabletAnchorHandleCorrupt("header")
	}
	localBits := src[14]
	leafKind := PageKind(src[15])
	tabletID := binary.LittleEndian.Uint32(src[16:20])
	count := int(binary.LittleEndian.Uint16(src[20:22]))
	generation := binary.LittleEndian.Uint64(src[24:32])
	imageBytes := int(binary.LittleEndian.Uint32(src[32:36]))
	anchorChecksum := binary.LittleEndian.Uint32(src[36:40])
	if localBits < 12 || localBits > 13 || !validPageKind(leafKind) ||
		imageBytes != len(src) || len(anchors.image) == 0 ||
		uint64(tabletID) != anchors.header.TabletID ||
		generation != anchors.header.Generation ||
		count != anchors.BucketCount() ||
		anchorChecksum != PageChecksum(anchors.image) {
		return TabletAnchorHandleView{},
			tabletAnchorHandleCorrupt("identity or binding")
	}
	locatorBytes := (1 << localBits) * 2
	trailer := TabletAnchorHandleHeaderSize + locatorBytes +
		count*TabletAnchorHandleHandleSize
	if trailer+TabletAnchorHandleTrailerSize != len(src) {
		return TabletAnchorHandleView{},
			tabletAnchorHandleCorrupt("section geometry")
	}
	checksum := binary.LittleEndian.Uint32(src[trailer:])
	if binary.LittleEndian.Uint32(src[trailer+4:]) != ^checksum ||
		PageChecksum(src[:trailer]) != checksum {
		return TabletAnchorHandleView{},
			tabletAnchorHandleCorrupt("checksum")
	}
	view := TabletAnchorHandleView{
		anchors:   anchors,
		image:     src,
		locators:  src[TabletAnchorHandleHeaderSize : TabletAnchorHandleHeaderSize+locatorBytes],
		handles:   src[TabletAnchorHandleHeaderSize+locatorBytes : trailer],
		tabletID:  tabletID,
		localBits: localBits,
		leafKind:  leafKind,
	}
	live := 0
	for localID := 0; localID < 1<<localBits; localID++ {
		ordinal := binary.LittleEndian.Uint16(view.locators[localID*2:])
		if ordinal == tabletAnchorHandleMissing {
			continue
		}
		if int(ordinal) >= count {
			return TabletAnchorHandleView{},
				tabletAnchorHandleCorrupt("locator ordinal")
		}
		live++
	}
	if live != count {
		return TabletAnchorHandleView{},
			tabletAnchorHandleCorrupt("locator cardinality")
	}
	for ordinal := range count {
		bucket := anchors.bucketAt(ordinal)
		bucketTablet, localID, ok := SplitTabletAnchorBucketID(
			bucket, localBits,
		)
		if !ok || bucketTablet != tabletID ||
			binary.LittleEndian.Uint16(view.locators[int(localID)*2:]) !=
				uint16(ordinal) {
			return TabletAnchorHandleView{},
				tabletAnchorHandleCorrupt("locator binding")
		}
		ref, _ := view.handleAt(ordinal, bucket)
		if err := tabletAnchorHandleValidateRef(
			ref, bucket, leafKind,
		); err != nil {
			return TabletAnchorHandleView{},
				tabletAnchorHandleCorrupt("leaf reference")
		}
	}
	return view, nil
}

// Route resolves key through the lexical fences and binds the result to the
// current leaf PageRef and zone in one pass, hashing the primary key only once.
func (v TabletAnchorHandleView) Route(
	seed [16]byte, key []byte,
) TabletAnchorHandleRoute {
	return v.route(v.anchors.Route(seed, key))
}

// RouteHashed is Route for a caller that already holds the primary-key hash and
// so avoids rehashing it.
func (v TabletAnchorHandleView) RouteHashed(
	hash uint64, key []byte,
) TabletAnchorHandleRoute {
	return v.route(v.anchors.RouteHashed(hash, key))
}

func (v TabletAnchorHandleView) route(
	route TabletAnchorMapRoute,
) TabletAnchorHandleRoute {
	ref, zone := v.handleAt(int(route.Ordinal), route.Bucket)
	return TabletAnchorHandleRoute{
		TabletAnchorMapRoute: route, Ref: ref, Zone: zone,
	}
}

// ResolveBucketID is the posting-driven route. Production interprets the
// 16-bit locator as stable anchor-page ID plus stable row slot, asks the tablet
// root for that page's current PageRef, and decodes this same handle.
func (v TabletAnchorHandleView) ResolveBucketID(
	bucket BucketID,
) (PageRef, BucketZone, bool) {
	tabletID, localID, ok := SplitTabletAnchorBucketID(
		bucket, v.localBits,
	)
	if !ok || tabletID != v.tabletID {
		return PageRef{}, BucketZone{}, false
	}
	ordinal := binary.LittleEndian.Uint16(v.locators[int(localID)*2:])
	if ordinal == tabletAnchorHandleMissing ||
		int(ordinal) >= v.anchors.BucketCount() ||
		v.anchors.bucketAt(int(ordinal)) != bucket {
		return PageRef{}, BucketZone{}, false
	}
	ref, zone := v.handleAt(int(ordinal), bucket)
	return ref, zone, true
}

func (v TabletAnchorHandleView) handleAt(
	ordinal int, bucket BucketID,
) (PageRef, BucketZone) {
	start := ordinal * TabletAnchorHandleHandleSize
	src := v.handles[start : start+TabletAnchorHandleHandleSize]
	page := tabletAnchorHandleGetUint48(src[0:6])
	generation := tabletAnchorHandleGetUint48(src[6:12])
	length := uint32(4096) << src[12]
	var zone BucketZone
	copy(zone[:], src[13:17])
	return PageRef{
		Offset:     page << 12,
		LogicalID:  uint64(bucket) + 1,
		Generation: generation,
		Length:     length,
		Kind:       v.leafKind,
	}, zone
}

// CombinedBytesPerAnchor projects the canonical interleaved codec: local IDs
// are two bytes rather than the comparison codec's four-byte global IDs.
func (v TabletAnchorHandleView) CombinedBytesPerAnchor() float64 {
	count := v.anchors.BucketCount()
	if count == 0 {
		return 0
	}
	projected := len(v.anchors.image) - count*2 + len(v.image)
	return float64(projected) / float64(count)
}

func tabletAnchorHandleValidateRef(
	ref PageRef, bucket BucketID, leafKind PageKind,
) error {
	if ref.Offset == 0 || ref.Offset&4095 != 0 ||
		ref.Offset>>12 >= tabletAnchorHandleMaxPage ||
		ref.Generation == 0 ||
		ref.Generation >= tabletAnchorHandleMaxPage ||
		ref.LogicalID != uint64(bucket)+1 ||
		ref.Kind != leafKind ||
		tabletAnchorHandleExtentClass(ref.Length) < 0 {
		return fmt.Errorf("%w: non-canonical compact leaf ref", ErrInvalidWrite)
	}
	return nil
}

func tabletAnchorHandleExtentClass(length uint32) int {
	switch length {
	case 4 << 10:
		return 0
	case 8 << 10:
		return 1
	case 16 << 10:
		return 2
	case 32 << 10:
		return 3
	case 64 << 10:
		return 4
	default:
		return -1
	}
}

func tabletAnchorHandleEncode(
	dst []byte, ref PageRef, zone BucketZone,
) {
	tabletAnchorHandlePutUint48(dst[0:6], ref.Offset>>12)
	tabletAnchorHandlePutUint48(dst[6:12], ref.Generation)
	dst[12] = byte(tabletAnchorHandleExtentClass(ref.Length))
	copy(dst[13:17], zone[:])
}

func tabletAnchorHandleGetUint48(src []byte) uint64 {
	return uint64(src[0]) |
		uint64(src[1])<<8 |
		uint64(src[2])<<16 |
		uint64(src[3])<<24 |
		uint64(src[4])<<32 |
		uint64(src[5])<<40
}

func tabletAnchorHandlePutUint48(dst []byte, value uint64) {
	dst[0] = byte(value)
	dst[1] = byte(value >> 8)
	dst[2] = byte(value >> 16)
	dst[3] = byte(value >> 24)
	dst[4] = byte(value >> 32)
	dst[5] = byte(value >> 40)
}

func tabletAnchorHandleSeal(image []byte) {
	trailer := len(image) - TabletAnchorHandleTrailerSize
	checksum := PageChecksum(image[:trailer])
	binary.LittleEndian.PutUint32(image[trailer:trailer+4], checksum)
	binary.LittleEndian.PutUint32(image[trailer+4:], ^checksum)
}

func tabletAnchorHandleCorrupt(reason string) error {
	return fmt.Errorf("%w: %s", ErrTabletAnchorHandleCorrupt, reason)
}
