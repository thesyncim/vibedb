package storeio

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
)

func EncodeGlobalTabletCatalogNode(
	dst []byte,
	header GlobalTabletCatalogNodeHeader,
	entries []GlobalTabletCatalogNodeEntry,
) ([]byte, error) {
	pageBytes, err := globalTabletCatalogNodePageBytes(header.Level)
	if header.Level == GlobalTabletCatalogRoot && len(entries) == 1 && len(dst) == GlobalTabletCatalogSingleRootBytes {
		pageBytes = len(dst)
	}
	if err != nil || len(dst) < pageBytes || len(entries) == 0 ||
		len(entries[0].Floor) != 0 ||
		header.StoreID == ([16]byte{}) ||
		header.Generation == 0 || header.Generation >= uint64(1)<<48 ||
		header.StoreID != header.Bounds.StoreID ||
		header.Generation > header.Bounds.SelectedRootGeneration ||
		!validPageKind(header.Kind) || !validPageKind(header.ChildKind) ||
		header.LogicalID == 0 || !header.Bounds.valid() {
		return nil, fmt.Errorf("%w: catalog node identity or geometry", ErrInvalidWrite)
	}
	childLevel, childLevelOK := globalTabletCatalogChildLevel(
		header.Level, header.RootChildLevel,
	)
	childKind := PagePrimaryCatalog
	if header.Level == GlobalTabletCatalogLeaf {
		childKind = PageTabletRoute
	}
	wantLogicalID, wantChildLength, ok := globalTabletCatalogNodeIdentity(
		header.Level, header.PageID,
	)
	if !ok || !childLevelOK || header.LogicalID != wantLogicalID ||
		header.Kind != PagePrimaryCatalog || header.ChildKind != childKind ||
		header.ChildLength != wantChildLength {
		return nil, fmt.Errorf("%w: catalog node namespace", ErrInvalidWrite)
	}
	anchors := make([]TabletAnchorMapAnchor, len(entries)-1)
	for at, entry := range entries {
		bucket, ok := globalTabletCatalogNodeBucket(
			header.Level, childLevel, entry.ID,
		)
		if !ok || at != 0 && len(entry.Floor) == 0 ||
			at != 0 && bytes.Compare(entries[at-1].Floor, entry.Floor) >= 0 {
			return nil, fmt.Errorf("%w: catalog node floor or child ID", ErrInvalidWrite)
		}
		for prior := range at {
			if entries[prior].ID == entry.ID {
				return nil, fmt.Errorf("%w: duplicate catalog child ID", ErrInvalidWrite)
			}
		}
		wantChild, ok := globalTabletCatalogChildLogicalID(
			header.Level, childLevel, entry.ID,
		)
		if !ok || globalTabletCatalogValidatePackedRef(
			entry.Ref, wantChild, header.ChildKind, header.ChildLength,
			header.Generation, header.Bounds,
		) != nil {
			return nil, fmt.Errorf("%w: catalog child reference", ErrInvalidWrite)
		}
		if at != 0 {
			anchors[at-1] = TabletAnchorMapAnchor{
				Fence: entry.Floor, Bucket: bucket,
			}
		}
	}
	common, _, keyBytes, err := tabletAnchorMapMeasure(anchors)
	if err != nil {
		return nil, err
	}
	mapBytes := tabletAnchorMapImageBytes(len(anchors), common, keyBytes)
	basePayloadBytes := GlobalTabletCatalogNodePayloadHeaderBytes + mapBytes +
		len(entries)*GlobalTabletCatalogHandleBytes
	headBytes := globalTabletCatalogChooseHeadBytes(
		entries, pageBytes-PageHeaderSize-PageTrailerSize-basePayloadBytes,
	)
	payloadBytes := basePayloadBytes + len(entries)*headBytes
	if payloadBytes > pageBytes-PageHeaderSize-PageTrailerSize {
		return nil, ErrGlobalTabletCatalogNoSpace
	}
	payload, err := InitPage(dst[:pageBytes], PageHeader{
		StoreID: header.StoreID, Generation: header.Generation,
		LogicalID: header.LogicalID, PageSize: uint32(pageBytes),
		PayloadLength: uint32(payloadBytes), Kind: header.Kind,
	})
	if err != nil {
		return nil, err
	}
	binary.LittleEndian.PutUint32(payload[0:4], globalTabletCatalogNodeVersion)
	payload[4] = byte(header.Level)
	payload[5] = byte(header.ChildKind)
	payload[6] = byte(childLevel)
	binary.LittleEndian.PutUint32(payload[8:12], header.PageID)
	binary.LittleEndian.PutUint32(payload[12:16], uint32(mapBytes))
	binary.LittleEndian.PutUint32(payload[16:20], header.ChildLength)
	binary.LittleEndian.PutUint16(payload[20:22], GlobalTabletCatalogHandleBytes)
	binary.LittleEndian.PutUint16(payload[22:24], uint16(len(entries)))
	payload[24] = byte(headBytes)
	firstBucket, _ := globalTabletCatalogNodeBucket(
		header.Level, childLevel, entries[0].ID,
	)
	if _, err := EncodeTabletAnchorMap(
		payload[GlobalTabletCatalogNodePayloadHeaderBytes:GlobalTabletCatalogNodePayloadHeaderBytes+mapBytes],
		TabletAnchorMapHeader{
			TabletID: header.LogicalID, Generation: header.Generation,
		},
		firstBucket, anchors,
	); err != nil {
		return nil, err
	}
	handles := payload[GlobalTabletCatalogNodePayloadHeaderBytes+mapBytes : basePayloadBytes]
	for at, entry := range entries {
		globalTabletCatalogEncodePackedRef(
			handles[at*GlobalTabletCatalogHandleBytes:], entry.Ref,
		)
	}
	heads := payload[basePayloadBytes:]
	for at := 1; at < len(entries) && headBytes != 0; at++ {
		copy(heads[at*headBytes:], entries[at].Floor[:headBytes])
	}
	if _, err := sealInitializedPage(dst[:pageBytes]); err != nil {
		return nil, err
	}
	return dst[:pageBytes], nil
}

func OpenGlobalTabletCatalogNode(
	src []byte, expected PageRef, bounds GlobalTabletCatalogBounds,
) (GlobalTabletCatalogNodeView, error) {
	header, payload, err := OpenPage(src)
	if err != nil {
		return GlobalTabletCatalogNodeView{}, globalTabletCatalogCorrupt("node header")
	}
	return openGlobalTabletCatalogNodePayload(header, payload, src[:header.PageSize], expected, bounds)
}

// ValidateGlobalTabletCatalogNodeLoaded validates an already CRC-verified
// catalog node payload during PageCache admission.
func ValidateGlobalTabletCatalogNodeLoaded(
	header PageHeader, payload []byte, expected PageRef, bounds GlobalTabletCatalogBounds,
) error {
	if header.PayloadLength != uint32(len(payload)) {
		return globalTabletCatalogCorrupt("node header")
	}
	_, err := openGlobalTabletCatalogNodePayload(header, payload, nil, expected, bounds)
	return err
}

func openGlobalTabletCatalogNodePayload(
	header PageHeader, payload, image []byte, expected PageRef, bounds GlobalTabletCatalogBounds,
) (GlobalTabletCatalogNodeView, error) {
	var view GlobalTabletCatalogNodeView
	if !bounds.valid() ||
		!globalTabletCatalogHeaderMatchesRef(header, expected, bounds) ||
		len(payload) < GlobalTabletCatalogNodePayloadHeaderBytes ||
		binary.LittleEndian.Uint32(payload[0:4]) != globalTabletCatalogNodeVersion ||
		payload[4] > byte(GlobalTabletCatalogRoot) ||
		payload[6] > byte(GlobalTabletCatalogBranch) ||
		!validPageKind(PageKind(payload[5])) ||
		binary.LittleEndian.Uint16(payload[20:22]) != GlobalTabletCatalogHandleBytes ||
		payload[7] != 0 ||
		payload[24] != 0 && payload[24] != 1 &&
			payload[24] != 2 && payload[24] != 4 ||
		!allZero(payload[25:GlobalTabletCatalogNodePayloadHeaderBytes]) {
		return view, globalTabletCatalogCorrupt("node header")
	}
	level := GlobalTabletCatalogNodeLevel(payload[4])
	childLevel, childLevelOK := globalTabletCatalogChildLevel(
		level, GlobalTabletCatalogNodeLevel(payload[6]),
	)
	childKind := PagePrimaryCatalog
	if level == GlobalTabletCatalogLeaf {
		childKind = PageTabletRoute
	}
	pageID := binary.LittleEndian.Uint32(payload[8:12])
	wantLogicalID, childLength, ok := globalTabletCatalogNodeIdentity(level, pageID)
	count := int(binary.LittleEndian.Uint16(payload[22:24]))
	headBytes := int(payload[24])
	mapBytes := int(binary.LittleEndian.Uint32(payload[12:16]))
	if !ok || !childLevelOK || header.Kind != PagePrimaryCatalog ||
		level == GlobalTabletCatalogRoot && header.PageSize != GlobalTabletCatalogRootBytes && (header.PageSize != GlobalTabletCatalogSingleRootBytes || count != 1) ||
		PageKind(payload[5]) != childKind ||
		header.LogicalID != wantLogicalID || count == 0 ||
		childLength != binary.LittleEndian.Uint32(payload[16:20]) ||
		mapBytes < TabletAnchorMapHeaderSize+TabletAnchorMapTrailerSize ||
		GlobalTabletCatalogNodePayloadHeaderBytes+mapBytes+
			count*(GlobalTabletCatalogHandleBytes+headBytes) != len(payload) {
		return GlobalTabletCatalogNodeView{},
			globalTabletCatalogCorrupt("node identity or sections")
	}
	floors, err := OpenTabletAnchorMap(
		payload[GlobalTabletCatalogNodePayloadHeaderBytes : GlobalTabletCatalogNodePayloadHeaderBytes+mapBytes],
	)
	if err != nil || floors.Header().TabletID != header.LogicalID ||
		floors.Header().Generation != header.Generation ||
		floors.BucketCount() != count {
		return GlobalTabletCatalogNodeView{},
			globalTabletCatalogCorrupt("node floor map")
	}
	handleAt := GlobalTabletCatalogNodePayloadHeaderBytes + mapBytes
	headAt := handleAt + count*GlobalTabletCatalogHandleBytes
	view = GlobalTabletCatalogNodeView{
		image: image, payload: payload,
		handles: payload[handleAt:headAt],
		heads:   payload[headAt:],
		floors:  floors, header: header, level: level, pageID: pageID,
		childLevel: childLevel, childKind: PageKind(payload[5]),
		childLength: childLength, headBytes: uint8(headBytes), bounds: bounds,
	}
	if headBytes != 0 && !allZero(view.heads[:headBytes]) {
		return GlobalTabletCatalogNodeView{},
			globalTabletCatalogCorrupt("node first head")
	}
	for ordinal := range count {
		bucket := floors.bucketAt(ordinal)
		id, ok := globalTabletCatalogNodeID(level, childLevel, bucket)
		wantChild, childOK := globalTabletCatalogChildLogicalID(
			level, childLevel, id,
		)
		ref, refOK := view.refAt(ordinal, id)
		if !ok || !childOK || !refOK ||
			ref.LogicalID != wantChild {
			return GlobalTabletCatalogNodeView{},
				globalTabletCatalogCorrupt("node child binding")
		}
		for prior := 0; prior < ordinal; prior++ {
			if floors.bucketAt(prior) == bucket {
				return GlobalTabletCatalogNodeView{},
					globalTabletCatalogCorrupt("duplicate node child ID")
			}
		}
		if ordinal != 0 && headBytes != 0 {
			common, restart, suffix, floorOK := floors.FenceAt(ordinal - 1)
			if !floorOK || len(common)+len(restart)+len(suffix) < headBytes ||
				!globalTabletCatalogHeadMatches(
					view.heads[ordinal*headBytes:], headBytes,
					common, restart, suffix,
				) {
				return GlobalTabletCatalogNodeView{},
					globalTabletCatalogCorrupt("node head accelerator")
			}
		}
	}
	return view, nil
}

// AdmittedGlobalTabletCatalogNode reconstructs a node whose common envelope,
// exact floor map, child handles, identities, and bounds were already checked
// by PageCache admission. Calling it on arbitrary bytes is invalid.
func AdmittedGlobalTabletCatalogNode(
	src []byte, bounds GlobalTabletCatalogBounds,
) GlobalTabletCatalogNodeView {
	header, _ := decodePageHeader(src)
	payloadEnd := PageHeaderSize + int(header.PayloadLength)
	payload := src[PageHeaderSize:payloadEnd:payloadEnd]
	level := GlobalTabletCatalogNodeLevel(payload[4])
	childLevel, _ := globalTabletCatalogChildLevel(
		level, GlobalTabletCatalogNodeLevel(payload[6]),
	)
	mapBytes := int(binary.LittleEndian.Uint32(payload[12:16]))
	count := int(binary.LittleEndian.Uint16(payload[22:24]))
	headBytes := int(payload[24])
	handleAt := GlobalTabletCatalogNodePayloadHeaderBytes + mapBytes
	headAt := handleAt + count*GlobalTabletCatalogHandleBytes
	return GlobalTabletCatalogNodeView{
		image: src[:header.PageSize], payload: payload,
		handles: payload[handleAt:headAt], heads: payload[headAt:],
		floors: AdmittedTabletAnchorMap(
			payload[GlobalTabletCatalogNodePayloadHeaderBytes:handleAt],
		),
		header: header, level: level, childLevel: childLevel,
		pageID:      binary.LittleEndian.Uint32(payload[8:12]),
		childKind:   PageKind(payload[5]),
		childLength: binary.LittleEndian.Uint32(payload[16:20]),
		headBytes:   uint8(headBytes),
		bounds:      bounds,
	}
}

// AdmittedCachedGlobalTabletCatalogNode reconstructs a read-only catalog node
// view from an already-admitted PageLease's Header and Payload without
// re-hashing the enclosing page CRC32C.
func AdmittedCachedGlobalTabletCatalogNode(
	header PageHeader, payload []byte, bounds GlobalTabletCatalogBounds,
) (GlobalTabletCatalogNodeView, bool) {
	if !bounds.valid() || header.StoreID != bounds.StoreID ||
		header.Kind != PagePrimaryCatalog || header.Generation == 0 ||
		header.Generation > bounds.SelectedRootGeneration ||
		header.PayloadLength != uint32(len(payload)) ||
		len(payload) < GlobalTabletCatalogNodePayloadHeaderBytes ||
		payload[4] > byte(GlobalTabletCatalogRoot) ||
		payload[6] > byte(GlobalTabletCatalogBranch) {
		return GlobalTabletCatalogNodeView{}, false
	}
	level := GlobalTabletCatalogNodeLevel(payload[4])
	childLevel, childLevelOK := globalTabletCatalogChildLevel(
		level, GlobalTabletCatalogNodeLevel(payload[6]),
	)
	mapBytes := int(binary.LittleEndian.Uint32(payload[12:16]))
	count := int(binary.LittleEndian.Uint16(payload[22:24]))
	headBytes := int(payload[24])
	if !childLevelOK || count == 0 ||
		headBytes != 0 && headBytes != 1 && headBytes != 2 && headBytes != 4 ||
		mapBytes < TabletAnchorMapHeaderSize+TabletAnchorMapTrailerSize ||
		GlobalTabletCatalogNodePayloadHeaderBytes+mapBytes+
			count*(GlobalTabletCatalogHandleBytes+headBytes) != len(payload) {
		return GlobalTabletCatalogNodeView{}, false
	}
	handleAt := GlobalTabletCatalogNodePayloadHeaderBytes + mapBytes
	headAt := handleAt + count*GlobalTabletCatalogHandleBytes
	return GlobalTabletCatalogNodeView{
		payload: payload,
		handles: payload[handleAt:headAt], heads: payload[headAt:],
		floors: AdmittedTabletAnchorMap(
			payload[GlobalTabletCatalogNodePayloadHeaderBytes:handleAt],
		),
		header: header, level: level, childLevel: childLevel,
		pageID:      binary.LittleEndian.Uint32(payload[8:12]),
		childKind:   PageKind(payload[5]),
		childLength: binary.LittleEndian.Uint32(payload[16:20]),
		headBytes:   uint8(headBytes),
		bounds:      bounds,
	}, true
}

func (v *GlobalTabletCatalogNodeView) Level() GlobalTabletCatalogNodeLevel {
	if v == nil {
		return GlobalTabletCatalogLeaf
	}
	return v.level
}

// ChildLevel reports whether this node routes to tablets, catalog leaves, or
// catalog branches. Leaf nodes report GlobalTabletCatalogLeaf because their
// children are tablet routes rather than another catalog node level.
func (v *GlobalTabletCatalogNodeView) ChildLevel() GlobalTabletCatalogNodeLevel {
	if v == nil {
		return GlobalTabletCatalogLeaf
	}
	return v.childLevel
}

// PageID returns the stable ID encoded by this catalog node.
func (v *GlobalTabletCatalogNodeView) PageID() uint32 {
	if v == nil {
		return 0
	}
	return v.pageID
}

// Header returns the admitted common-page identity.
func (v *GlobalTabletCatalogNodeView) Header() PageHeader {
	if v == nil {
		return PageHeader{}
	}
	return v.header
}

func (v *GlobalTabletCatalogNodeView) Count() int {
	if v == nil {
		return 0
	}
	return v.floors.BucketCount()
}

// GlobalTabletCatalogNextNodeIDs reconstructs the monotonic catalog leaf and
// branch identity high-waters from one authenticated root. It touches catalog
// metadata only (never tablet anchors or data leaves), so Open can recover
// allocator state without another durable counter or a data-cardinality scan.
func GlobalTabletCatalogNextNodeIDs(
	cache *PageCache,
	root PageRef,
	bounds GlobalTabletCatalogBounds,
) (nextLeaf, nextBranch uint32, err error) {
	if cache == nil || root == (PageRef{}) || !bounds.valid() {
		return 0, 0, fmt.Errorf("%w: catalog identity high-water", ErrInvalidWrite)
	}
	if root.Kind == PagePrimaryLeaf {
		return 0, 0, nil
	}
	var highLeaf, highBranch uint32
	var sawLeaf, sawBranch bool
	var walk func(PageRef, GlobalTabletCatalogNodeLevel) error
	walk = func(ref PageRef, want GlobalTabletCatalogNodeLevel) error {
		lease, acquireErr := cache.Acquire(ref)
		if acquireErr != nil {
			return acquireErr
		}
		node := AdmittedGlobalTabletCatalogNode(lease.Page(), bounds)
		if node.Level() != want || node.Count() == 0 {
			lease.Release()
			return ErrGlobalTabletCatalogCorrupt
		}
		switch want {
		case GlobalTabletCatalogLeaf:
			if !sawLeaf || node.PageID() > highLeaf {
				highLeaf = node.PageID()
			}
			sawLeaf = true
			lease.Release()
			return nil
		case GlobalTabletCatalogBranch:
			if !sawBranch || node.PageID() > highBranch {
				highBranch = node.PageID()
			}
			sawBranch = true
		}
		childLevel := node.ChildLevel()
		children := make([]PageRef, 0, node.Count())
		cursor := node.LowerBound(nil)
		for {
			route, ok := cursor.Route()
			if !ok {
				lease.Release()
				return ErrGlobalTabletCatalogCorrupt
			}
			children = append(children, route.Ref)
			if !cursor.Next() {
				break
			}
		}
		lease.Release()
		for _, child := range children {
			if walkErr := walk(child, childLevel); walkErr != nil {
				return walkErr
			}
		}
		return nil
	}
	if err := walk(root, GlobalTabletCatalogRoot); err != nil {
		return 0, 0, err
	}
	if !sawLeaf {
		return 0, 0, ErrGlobalTabletCatalogCorrupt
	}
	nextLeaf = highLeaf + 1
	if nextLeaf >= GlobalTabletCatalogMaxLeafPages {
		nextLeaf = GlobalTabletCatalogMaxLeafPages
	}
	if sawBranch {
		nextBranch = highBranch + 1
	}
	if nextBranch >= GlobalTabletCatalogMaxBranchPages {
		nextBranch = GlobalTabletCatalogMaxBranchPages
	}
	return nextLeaf, nextBranch, nil
}

func (v *GlobalTabletCatalogNodeView) upperBound(key []byte) int {
	if v == nil {
		return 0
	}
	if v.headBytes == 0 || len(key) < int(v.headBytes) {
		return v.floors.upperBound(key)
	}
	headBytes := int(v.headBytes)
	low, high := 1, v.Count()
	for low < high {
		mid := int(uint(low+high) >> 1)
		order := bytes.Compare(
			v.heads[mid*headBytes:(mid+1)*headBytes],
			key[:headBytes],
		)
		if order == 0 {
			// Equal shortened heads are not identities. The exact admitted
			// floor map has a first-byte accelerator and is faster for the
			// remaining collision class than reconstructing every midpoint.
			return v.floors.upperBound(key)
		}
		if order < 0 {
			low = mid + 1
		} else {
			high = mid
		}
	}
	return low - 1
}

func (v *GlobalTabletCatalogNodeView) Route(key []byte) GlobalTabletCatalogNodeRoute {
	if v == nil || len(v.payload) == 0 {
		return GlobalTabletCatalogNodeRoute{}
	}
	ordinal := v.upperBound(key)
	bucket := v.floors.bucketAt(ordinal)
	id, ok := globalTabletCatalogNodeID(v.level, v.childLevel, bucket)
	ref, refOK := v.refAt(ordinal, id)
	if !ok || !refOK {
		return GlobalTabletCatalogNodeRoute{}
	}
	return GlobalTabletCatalogNodeRoute{ID: id, Ordinal: uint16(ordinal), Ref: ref}
}

// RouteAt returns one child in lexical floor order. It is the rooted-scan
// counterpart of Route: a cursor records the selected ordinal, then reacquires
// this immutable node to reconstruct successors without following physical
// sibling references.
func (v *GlobalTabletCatalogNodeView) RouteAt(
	ordinal int,
) (GlobalTabletCatalogNodeRoute, bool) {
	if v == nil || ordinal < 0 || ordinal >= v.Count() {
		return GlobalTabletCatalogNodeRoute{}, false
	}
	bucket := v.floors.bucketAt(ordinal)
	id, idOK := globalTabletCatalogNodeID(v.level, v.childLevel, bucket)
	ref, refOK := v.refAt(ordinal, id)
	if !idOK || !refOK {
		return GlobalTabletCatalogNodeRoute{}, false
	}
	return GlobalTabletCatalogNodeRoute{
		ID: id, Ordinal: uint16(ordinal), Ref: ref,
	}, true
}

func (v *GlobalTabletCatalogNodeView) LowerBound(
	key []byte,
) GlobalTabletCatalogNodeCursor {
	if v == nil {
		return GlobalTabletCatalogNodeCursor{}
	}
	return GlobalTabletCatalogNodeCursor{
		node: v, cursor: v.floors.LowerBound(key),
	}
}

func (c *GlobalTabletCatalogNodeCursor) Route() (GlobalTabletCatalogNodeRoute, bool) {
	if c == nil {
		return GlobalTabletCatalogNodeRoute{}, false
	}
	bucket, ok := c.cursor.Bucket()
	ordinal, ordinalOK := c.cursor.Ordinal()
	if c.node == nil {
		return GlobalTabletCatalogNodeRoute{}, false
	}
	id, idOK := globalTabletCatalogNodeID(
		c.node.level, c.node.childLevel, bucket,
	)
	ref, refOK := c.node.refAt(ordinal, id)
	if !ok || !ordinalOK || !idOK || !refOK {
		return GlobalTabletCatalogNodeRoute{}, false
	}
	return GlobalTabletCatalogNodeRoute{
		ID: id, Ordinal: uint16(ordinal), Ref: ref,
	}, true
}

func (c *GlobalTabletCatalogNodeCursor) Next() bool {
	return c != nil && c.cursor.Next()
}

// RewriteHandle performs an immutable non-structural catalog update. Bounds
// are the destination snapshot's allocation bounds and must monotonically
// extend the source view. A tablet root replacement rewrites its 8 KiB catalog
// leaf, every selected 8 KiB branch (if present), and the 64 KiB catalog root.
// Floors are unchanged.
func (v *GlobalTabletCatalogNodeView) RewriteHandle(
	dst []byte, generation uint64, bounds GlobalTabletCatalogBounds,
	id uint32, replacement PageRef,
) ([]byte, error) {
	return v.rewriteHandles(
		dst, generation, bounds,
		[]GlobalTabletCatalogNodeHandleRewrite{{
			ID: id, Ref: replacement,
		}},
		false,
	)
}

// RewriteHandleSameGeneration rewrites one handle within an unrooted staged
// generation (such as online compaction dirty-leaf catchup) where the
// replacement pages carry the same build generation as the source staged view.
func (v *GlobalTabletCatalogNodeView) RewriteHandleSameGeneration(
	dst []byte, generation uint64, bounds GlobalTabletCatalogBounds,
	id uint32, replacement PageRef,
) ([]byte, error) {
	return v.rewriteHandles(
		dst, generation, bounds,
		[]GlobalTabletCatalogNodeHandleRewrite{{
			ID: id, Ref: replacement,
		}},
		true,
	)
}

// InsertChild performs one immutable structural insertion into a catalog node.
// Existing stable child IDs, floors, and handles remain byte-equivalent; the
// caller supplies the exact new lexical floor and a previously unused stable
// ID. The operation is canonical across source generations because it rebuilds
// the node from its admitted logical entries rather than patching encoded
// offsets. A full node reports ErrGlobalTabletCatalogNoSpace without changing
// dst so its caller can split the catalog level first.
func (v *GlobalTabletCatalogNodeView) InsertChild(
	dst []byte,
	generation uint64,
	bounds GlobalTabletCatalogBounds,
	floor []byte,
	id uint32,
	ref PageRef,
) ([]byte, error) {
	return v.insertChild(dst, generation, bounds, floor, id, ref, nil)
}

// InsertChildReplacing is InsertChild plus a bounded set of existing child
// handle replacements in the same canonical node image. Macro-tablet split
// uses this to publish the left replacement and right sibling without an
// intermediate catalog generation.
func (v *GlobalTabletCatalogNodeView) InsertChildReplacing(
	dst []byte,
	generation uint64,
	bounds GlobalTabletCatalogBounds,
	floor []byte,
	id uint32,
	ref PageRef,
	rewrites []GlobalTabletCatalogNodeHandleRewrite,
) ([]byte, error) {
	if len(rewrites) == 0 || len(rewrites) > v.Count() {
		return nil, fmt.Errorf("%w: catalog insert rewrites", ErrInvalidWrite)
	}
	return v.insertChild(dst, generation, bounds, floor, id, ref, rewrites)
}

func (v *GlobalTabletCatalogNodeView) insertChild(
	dst []byte,
	generation uint64,
	bounds GlobalTabletCatalogBounds,
	floor []byte,
	id uint32,
	ref PageRef,
	rewrites []GlobalTabletCatalogNodeHandleRewrite,
) ([]byte, error) {
	if v == nil || len(v.image) == 0 || len(floor) == 0 ||
		generation <= v.header.Generation || generation >= uint64(1)<<48 ||
		len(dst) < len(v.image) || !bounds.extends(v.bounds) ||
		globalTabletCatalogSlicesOverlap(dst[:len(v.image)], v.image) {
		return nil, fmt.Errorf("%w: catalog insert generation or destination", ErrInvalidWrite)
	}
	entries, err := v.entriesWithInsertedChild(floor, id, ref, rewrites)
	if err != nil {
		return nil, err
	}
	return EncodeGlobalTabletCatalogNode(
		dst,
		GlobalTabletCatalogNodeHeader{
			StoreID: v.bounds.StoreID, Generation: generation,
			LogicalID: v.header.LogicalID, PageID: v.pageID,
			Level: v.level, RootChildLevel: v.childLevel,
			Bounds: bounds, Kind: PagePrimaryCatalog,
			ChildKind: v.childKind, ChildLength: v.childLength,
		},
		entries,
	)
}

func (v *GlobalTabletCatalogNodeView) entriesWithInsertedChild(
	floor []byte,
	id uint32,
	ref PageRef,
	rewrites []GlobalTabletCatalogNodeHandleRewrite,
) ([]GlobalTabletCatalogNodeEntry, error) {
	for at := range rewrites {
		for prior := 0; prior < at; prior++ {
			if rewrites[prior].ID == rewrites[at].ID {
				return nil, fmt.Errorf("%w: duplicate catalog insert rewrite", ErrInvalidWrite)
			}
		}
	}
	type floorSpan struct{ start, end int }
	spans := make([]floorSpan, v.Count())
	arena := make([]byte, 0, len(v.floors.image)+len(floor))
	for ordinal := 1; ordinal < v.Count(); ordinal++ {
		common, restart, suffix, ok := v.floors.FenceAt(ordinal - 1)
		if !ok {
			return nil, fmt.Errorf("%w: catalog insert source floor", ErrInvalidWrite)
		}
		start := len(arena)
		arena = append(arena, common...)
		arena = append(arena, restart...)
		arena = append(arena, suffix...)
		spans[ordinal] = floorSpan{start: start, end: len(arena)}
	}
	lo, hi := 0, v.Count()
	for lo < hi {
		ordinal := int(uint(lo+hi) >> 1)
		if ordinal == 0 {
			lo = ordinal + 1
			continue
		}
		span := spans[ordinal]
		if bytes.Compare(arena[span.start:span.end], floor) >= 0 {
			hi = ordinal
		} else {
			lo = ordinal + 1
		}
	}
	insertAt := lo
	if insertAt < v.Count() {
		span := spans[insertAt]
		if bytes.Equal(arena[span.start:span.end], floor) {
			return nil, fmt.Errorf("%w: duplicate catalog insert floor", ErrInvalidWrite)
		}
	}
	entries := make([]GlobalTabletCatalogNodeEntry, 0, v.Count()+1)
	matched := make([]bool, len(rewrites))
	for ordinal := 0; ordinal <= v.Count(); ordinal++ {
		if ordinal == insertAt {
			entries = append(entries, GlobalTabletCatalogNodeEntry{Floor: floor, ID: id, Ref: ref})
		}
		if ordinal == v.Count() {
			break
		}
		route, ok := v.RouteAt(ordinal)
		if !ok {
			return nil, fmt.Errorf("%w: catalog insert source route", ErrInvalidWrite)
		}
		var oldFloor []byte
		if ordinal != 0 {
			span := spans[ordinal]
			oldFloor = arena[span.start:span.end]
		}
		oldRef := route.Ref
		for at, rewrite := range rewrites {
			if rewrite.ID == route.ID {
				matched[at], oldRef = true, rewrite.Ref
			}
		}
		entries = append(entries, GlobalTabletCatalogNodeEntry{Floor: oldFloor, ID: route.ID, Ref: oldRef})
	}
	for _, ok := range matched {
		if !ok {
			return nil, fmt.Errorf("%w: missing catalog insert rewrite", ErrInvalidWrite)
		}
	}
	return entries, nil
}

// SplitInsertChildReplacing applies one structural insertion plus handle
// rewrites while splitting a full leaf or branch into two canonical nodes.
// The source keeps its stable ID; Right receives the caller-authorized ID.
func (v *GlobalTabletCatalogNodeView) SplitInsertChildReplacing(
	leftDst, rightDst []byte,
	generation uint64,
	bounds GlobalTabletCatalogBounds,
	floor []byte,
	id uint32,
	ref PageRef,
	rewrites []GlobalTabletCatalogNodeHandleRewrite,
	rightPageID uint32,
) (GlobalTabletCatalogNodeSplitResult, error) {
	var result GlobalTabletCatalogNodeSplitResult
	if v == nil || len(v.image) == 0 || v.level == GlobalTabletCatalogRoot ||
		len(floor) == 0 || generation <= v.header.Generation ||
		generation >= uint64(1)<<48 || len(leftDst) < len(v.image) ||
		len(rightDst) < len(v.image) || !bounds.extends(v.bounds) ||
		globalTabletCatalogSlicesOverlap(leftDst[:len(v.image)], v.image) ||
		globalTabletCatalogSlicesOverlap(rightDst[:len(v.image)], v.image) ||
		globalTabletCatalogSlicesOverlap(leftDst[:len(v.image)], rightDst[:len(v.image)]) {
		return result, fmt.Errorf("%w: catalog split destination", ErrInvalidWrite)
	}
	rightLogicalID, rightBytes, ok := globalTabletCatalogNodeIdentity(v.level, rightPageID)
	if !ok || int(rightBytes) != len(v.image) || rightPageID == v.pageID {
		return result, fmt.Errorf("%w: catalog split right identity", ErrInvalidWrite)
	}
	entries, err := v.entriesWithInsertedChild(floor, id, ref, rewrites)
	if err != nil || len(entries) < 2 {
		return result, errors.Join(err, fmt.Errorf("%w: catalog split entries", ErrInvalidWrite))
	}
	header := func(pageID uint32, logicalID uint64) GlobalTabletCatalogNodeHeader {
		return GlobalTabletCatalogNodeHeader{
			StoreID: v.bounds.StoreID, Generation: generation,
			LogicalID: logicalID, PageID: pageID,
			Level: v.level, RootChildLevel: v.childLevel,
			Bounds: bounds, Kind: PagePrimaryCatalog,
			ChildKind: v.childKind, ChildLength: v.childLength,
		}
	}
	leftScratch := make([]byte, len(v.image))
	rightScratch := make([]byte, len(v.image))
	middle := len(entries) / 2
	for distance := 0; distance < len(entries); distance++ {
		cuts := [...]int{middle - distance, middle + distance}
		for side, cut := range cuts {
			if side == 1 && cuts[0] == cuts[1] || cut <= 0 || cut >= len(entries) {
				continue
			}
			rightEntries := append([]GlobalTabletCatalogNodeEntry(nil), entries[cut:]...)
			promoted := bytes.Clone(rightEntries[0].Floor)
			rightEntries[0].Floor = nil
			left, leftErr := EncodeGlobalTabletCatalogNode(
				leftScratch, header(v.pageID, v.header.LogicalID), entries[:cut],
			)
			if errors.Is(leftErr, ErrGlobalTabletCatalogNoSpace) {
				continue
			}
			if leftErr != nil {
				return result, leftErr
			}
			right, rightErr := EncodeGlobalTabletCatalogNode(
				rightScratch, header(rightPageID, rightLogicalID), rightEntries,
			)
			if errors.Is(rightErr, ErrGlobalTabletCatalogNoSpace) {
				continue
			}
			if rightErr != nil {
				return result, rightErr
			}
			copy(leftDst, left)
			copy(rightDst, right)
			return GlobalTabletCatalogNodeSplitResult{
				Left: leftDst[:len(left)], Right: rightDst[:len(right)],
				PromotedFloor: promoted,
			}, nil
		}
	}
	return result, ErrGlobalTabletCatalogNoSpace
}

// PromoteRootInsertChildReplacing converts a full root->leaf catalog into a
// root->branch->leaf catalog while applying the triggering leaf insertion and
// handle rewrites. The old leaf pages remain untouched. All three destinations
// remain unchanged unless both branches and the new root encode canonically.
func (v *GlobalTabletCatalogNodeView) PromoteRootInsertChildReplacing(
	rootDst, leftBranchDst, rightBranchDst []byte,
	generation uint64,
	bounds GlobalTabletCatalogBounds,
	floor []byte,
	id uint32,
	ref PageRef,
	rewrites []GlobalTabletCatalogNodeHandleRewrite,
	leftBranchID uint32,
	leftBranchRef PageRef,
	rightBranchID uint32,
	rightBranchRef PageRef,
) (GlobalTabletCatalogRootPromotion, error) {
	var result GlobalTabletCatalogRootPromotion
	if v == nil || len(v.image) == 0 || v.level != GlobalTabletCatalogRoot ||
		v.childLevel != GlobalTabletCatalogLeaf || len(floor) == 0 ||
		generation <= v.header.Generation || generation >= uint64(1)<<48 ||
		len(rootDst) < len(v.image) ||
		len(leftBranchDst) < GlobalTabletCatalogNodeBytes ||
		len(rightBranchDst) < GlobalTabletCatalogNodeBytes ||
		!bounds.extends(v.bounds) || leftBranchID == rightBranchID {
		return result, fmt.Errorf("%w: catalog root promotion", ErrInvalidWrite)
	}
	leftLogical, leftOK := GlobalTabletCatalogCatalogBranchLogicalID(leftBranchID)
	rightLogical, rightOK := GlobalTabletCatalogCatalogBranchLogicalID(rightBranchID)
	if !leftOK || !rightOK || leftBranchRef.LogicalID != leftLogical ||
		rightBranchRef.LogicalID != rightLogical {
		return result, fmt.Errorf("%w: catalog root promotion identities", ErrInvalidWrite)
	}
	entries, err := v.entriesWithInsertedChild(floor, id, ref, rewrites)
	if err != nil || len(entries) < 2 {
		return result, errors.Join(err, fmt.Errorf("%w: catalog root promotion entries", ErrInvalidWrite))
	}
	branchHeader := func(pageID uint32, logicalID uint64) GlobalTabletCatalogNodeHeader {
		return GlobalTabletCatalogNodeHeader{
			StoreID: v.bounds.StoreID, Generation: generation,
			LogicalID: logicalID, PageID: pageID,
			Level: GlobalTabletCatalogBranch, Bounds: bounds,
			Kind: PagePrimaryCatalog, ChildKind: PagePrimaryCatalog,
			ChildLength: GlobalTabletCatalogNodeBytes,
		}
	}
	leftScratch := make([]byte, GlobalTabletCatalogNodeBytes)
	rightScratch := make([]byte, GlobalTabletCatalogNodeBytes)
	rootScratch := make([]byte, len(v.image))
	middle := len(entries) / 2
	for distance := 0; distance < len(entries); distance++ {
		cuts := [...]int{middle - distance, middle + distance}
		for side, cut := range cuts {
			if side == 1 && cuts[0] == cuts[1] || cut <= 0 || cut >= len(entries) {
				continue
			}
			rightEntries := append([]GlobalTabletCatalogNodeEntry(nil), entries[cut:]...)
			promoted := bytes.Clone(rightEntries[0].Floor)
			rightEntries[0].Floor = nil
			left, leftErr := EncodeGlobalTabletCatalogNode(
				leftScratch, branchHeader(leftBranchID, leftLogical), entries[:cut],
			)
			if errors.Is(leftErr, ErrGlobalTabletCatalogNoSpace) {
				continue
			}
			if leftErr != nil {
				return result, leftErr
			}
			right, rightErr := EncodeGlobalTabletCatalogNode(
				rightScratch, branchHeader(rightBranchID, rightLogical), rightEntries,
			)
			if errors.Is(rightErr, ErrGlobalTabletCatalogNoSpace) {
				continue
			}
			if rightErr != nil {
				return result, rightErr
			}
			root, rootErr := EncodeGlobalTabletCatalogNode(
				rootScratch,
				GlobalTabletCatalogNodeHeader{
					StoreID: v.bounds.StoreID, Generation: generation,
					LogicalID: v.header.LogicalID, PageID: v.pageID,
					Level:          GlobalTabletCatalogRoot,
					RootChildLevel: GlobalTabletCatalogBranch,
					Bounds:         bounds, Kind: PagePrimaryCatalog,
					ChildKind:   PagePrimaryCatalog,
					ChildLength: GlobalTabletCatalogNodeBytes,
				},
				[]GlobalTabletCatalogNodeEntry{
					{ID: leftBranchID, Ref: leftBranchRef},
					{Floor: promoted, ID: rightBranchID, Ref: rightBranchRef},
				},
			)
			if rootErr != nil {
				return result, rootErr
			}
			copy(leftBranchDst, left)
			copy(rightBranchDst, right)
			copy(rootDst, root)
			result.LeftBranch = leftBranchDst[:GlobalTabletCatalogNodeBytes]
			result.RightBranch = rightBranchDst[:GlobalTabletCatalogNodeBytes]
			result.Root = rootDst[:len(v.image)]
			return result, nil
		}
	}
	return result, ErrGlobalTabletCatalogNoSpace
}

// RewriteHandles performs one immutable node rewrite containing every listed
// child replacement. It is the checkpoint counterpart of RewriteHandle:
// floors and all untouched handles are copied once, and duplicate child IDs
// are rejected rather than depending on caller order.
func (v *GlobalTabletCatalogNodeView) RewriteHandles(
	dst []byte,
	generation uint64,
	bounds GlobalTabletCatalogBounds,
	rewrites []GlobalTabletCatalogNodeHandleRewrite,
) ([]byte, error) {
	return v.rewriteHandles(dst, generation, bounds, rewrites, false)
}

func (v *GlobalTabletCatalogNodeView) rewriteHandles(
	dst []byte,
	generation uint64,
	bounds GlobalTabletCatalogBounds,
	rewrites []GlobalTabletCatalogNodeHandleRewrite,
	allowSameGeneration bool,
) ([]byte, error) {
	genInvalid := generation <= v.header.Generation
	if allowSameGeneration {
		genInvalid = generation < v.header.Generation
	}
	if v == nil || len(v.image) == 0 || genInvalid ||
		generation >= uint64(1)<<48 || len(dst) < len(v.image) ||
		!bounds.extends(v.bounds) || len(rewrites) == 0 ||
		len(rewrites) > v.Count() {
		return nil, fmt.Errorf("%w: catalog COW generation or destination", ErrInvalidWrite)
	}
	if globalTabletCatalogSlicesOverlap(dst[:len(v.image)], v.image) {
		return nil, fmt.Errorf("%w: catalog COW source/destination overlap", ErrInvalidWrite)
	}
	// Prove the complete batch before InitPage clears dst. Callers may reuse
	// that arena after an eligibility error, and the point RewriteHandle API
	// has always left it untouched on rejection.
	var ordStack [16]int
	var ordinals []int
	if len(rewrites) <= len(ordStack) {
		ordinals = ordStack[:len(rewrites)]
	} else {
		ordinals = make([]int, len(rewrites))
	}
	count := v.Count()
	for rank, rewrite := range rewrites {
		for prior := range rank {
			if rewrites[prior].ID == rewrite.ID {
				return nil, fmt.Errorf(
					"%w: duplicate catalog COW child",
					ErrInvalidWrite,
				)
			}
		}
		wantChild, ok := globalTabletCatalogChildLogicalID(
			v.level, v.childLevel, rewrite.ID,
		)
		if !ok || globalTabletCatalogValidatePackedRef(
			rewrite.Ref, wantChild, v.childKind, v.childLength,
			generation, bounds,
		) != nil {
			return nil, fmt.Errorf(
				"%w: catalog COW child", ErrInvalidWrite,
			)
		}
		ordinal := -1
		for at := range count {
			candidate, valid := globalTabletCatalogNodeID(
				v.level, v.childLevel, v.floors.bucketAt(at),
			)
			if valid && candidate == rewrite.ID {
				ordinal = at
				break
			}
		}
		if ordinal < 0 {
			return nil, fmt.Errorf(
				"%w: catalog COW child not found",
				ErrInvalidWrite,
			)
		}
		ordinals[rank] = ordinal
	}
	payload, err := InitPage(dst[:len(v.image)], PageHeader{
		StoreID: v.header.StoreID, Generation: generation,
		LogicalID: v.header.LogicalID, PageSize: v.header.PageSize,
		PayloadLength: v.header.PayloadLength, Kind: v.header.Kind,
	})
	if err != nil {
		return nil, err
	}
	copy(payload, v.payload)
	mapBytes := int(binary.LittleEndian.Uint32(payload[12:16]))
	mapStart := GlobalTabletCatalogNodePayloadHeaderBytes
	mapEnd := mapStart + mapBytes
	if mapBytes < TabletAnchorMapHeaderSize+TabletAnchorMapTrailerSize ||
		mapEnd > len(payload) {
		return nil, globalTabletCatalogCorrupt("COW floor-map geometry")
	}
	// The floor map is embedded, so its identity is the enclosing node's
	// physical birth. Refreshing it makes equal COW nodes byte-identical even
	// when their unchanged floors came from different ancestors.
	binary.LittleEndian.PutUint64(
		payload[mapStart+24:mapStart+32], generation,
	)
	tabletAnchorMapSeal(payload[mapStart:mapEnd])
	refBase := GlobalTabletCatalogNodePayloadHeaderBytes + len(v.floors.image)
	for rank, rewrite := range rewrites {
		globalTabletCatalogEncodePackedRef(
			payload[refBase+ordinals[rank]*GlobalTabletCatalogHandleBytes:],
			rewrite.Ref,
		)
	}
	if _, err := sealInitializedPage(dst[:len(v.image)]); err != nil {
		return nil, err
	}
	return dst[:len(v.image)], nil
}

func (v *GlobalTabletCatalogNodeView) refAt(
	ordinal int, id uint32,
) (PageRef, bool) {
	if v == nil || ordinal < 0 || ordinal >= v.Count() {
		return PageRef{}, false
	}
	logicalID, ok := globalTabletCatalogChildLogicalID(
		v.level, v.childLevel, id,
	)
	if !ok {
		return PageRef{}, false
	}
	src := v.handles[ordinal*GlobalTabletCatalogHandleBytes:]
	ref := PageRef{
		Offset:     segmentedTabletRouterGetUint48(src) << 3,
		LogicalID:  logicalID,
		Generation: segmentedTabletRouterGetUint48(src[6:]),
		Length:     v.childLength, Kind: v.childKind,
	}
	return ref, globalTabletCatalogValidatePackedRef(
		ref, logicalID, v.childKind, v.childLength,
		v.bounds.SelectedRootGeneration, v.bounds,
	) == nil
}
