package storeio

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math/bits"
)

const (
	CompactPrimaryStripeMaxRows = 4 << 10
	compactPrimaryHeaderBytes   = 40
	compactPrimaryShapeHeader   = 16
	compactPrimaryMagic         = "VCS1"
	compactPrimaryHasOverflow   = 1 << 0
	compactPrimaryHasStamps     = 1 << 1
	compactPrimaryHasStructural = 1 << 3
	compactPrimaryHasTableDict  = 1 << 4
	compactPrimaryHasVCC1       = 1 << 5
	compactShapeDictTpl         = 2
)

type compactPrimaryTemplateView struct {
	raw    []byte
	holes  int
	ends   []byte
	static []byte
}

type compactPrimaryShapeView struct {
	rows      int
	template  compactPrimaryTemplateView
	streamRaw []byte
	dict      *TableDict
}

type CompactPrimaryStripeView struct {
	header       CommonPrimaryLeafHeader
	page         []byte
	payload      []byte
	rows         int
	shapeCount   int
	shapeWidth   int
	key          compactStreamView
	shapeCodes   []byte
	rankTable    []byte
	shapeDir     []byte
	slots        []byte
	overflow     []byte
	overflowRef  []byte
	shapeData    []byte
	shapeStart   int
	summaryRaw   []byte
	summaryCount int
	stamps       compactPrimaryStampView
	stamped      bool
	hasUnion     bool
	hasTableDict bool
	dict         *TableDict
	stampBytes   int
	learned      *learnedStripeIndex
	bloom        *stripeBloomFilter
}

// HasStamps reports whether every row of the stripe carries a stamp.
func (v *CompactPrimaryStripeView) HasStamps() bool { return v != nil && v.stamped }

// MayContainKey reports whether key may belong to this stripe using its cached
// RAM-only 128-byte Bloom filter and exact 8-byte prefix bounds. It never
// returns a false negative and fails open (returns true) when uncached.
func (v *CompactPrimaryStripeView) MayContainKey(key []byte) bool {
	if v == nil || v.bloom == nil {
		return true
	}
	return v.bloom.MayContainKey(key)
}

// StampAt returns the stamp of the row at rank, or false when the stripe is
// unstamped or rank is out of range. It decodes two fixed-width fields.
func (v *CompactPrimaryStripeView) StampAt(rank int) (RowStamp, bool) {
	if v == nil || !v.stamped || rank < 0 || rank >= v.rows {
		return RowStamp{}, false
	}
	return v.stamps.at(rank), true
}

func OpenCompactPrimaryStripe(
	src []byte,
	storeID [16]byte,
	bucket BucketID,
	expected PageRef,
	selectingGeneration uint64,
	bounds CommonPrimaryLeafBounds,
) (CompactPrimaryStripeView, error) {
	return OpenCompactPrimaryStripeWithDict(src, storeID, bucket, expected, selectingGeneration, bounds, nil)
}

// OpenCompactPrimaryStripeWithDict opens and validates a compact primary stripe
// page against dict. Fails closed if compactPrimaryHasTableDict is set and
// dict is nil or any referenced template/FSST ID is missing or corrupt.
func OpenCompactPrimaryStripeWithDict(
	src []byte,
	storeID [16]byte,
	bucket BucketID,
	expected PageRef,
	selectingGeneration uint64,
	bounds CommonPrimaryLeafBounds,
	dict *TableDict,
) (CompactPrimaryStripeView, error) {
	corrupt := func(what string) (CompactPrimaryStripeView, error) {
		return CompactPrimaryStripeView{}, fmt.Errorf("%w: compact stripe %s", ErrCommonPrimaryLeafCorrupt, what)
	}
	if storeID == ([16]byte{}) ||
		!commonPrimaryLeafValidateExpectedRef(expected, bucket, selectingGeneration, bounds) {
		return corrupt("selector")
	}
	pageHeader, payload, err := OpenPage(src)
	if err != nil {
		return CompactPrimaryStripeView{}, fmt.Errorf("%w: %w", ErrCommonPrimaryLeafCorrupt, err)
	}
	if !pageHeader.matches(storeID, expected) || len(payload) < compactPrimaryHeaderBytes ||
		string(payload[:4]) != compactPrimaryMagic {
		return corrupt("identity or magic")
	}
	view, openErr := openCompactPrimaryStripePayloadWithDict(
		payload, pageHeader, storeID, bucket, bounds, true,
		expected.Offset < bounds.FileEnd, dict,
	)
	view.page = src[:pageHeader.PageSize:pageHeader.PageSize]
	return view, openErr
}

// ValidateCompactPrimaryStripeLoaded validates an already CRC-verified compact
// primary stripe payload during PageCache admission without re-hashing the page.
func ValidateCompactPrimaryStripeLoaded(
	pageHeader PageHeader,
	payload []byte,
	storeID [16]byte,
	bucket BucketID,
	expected PageRef,
	selectingGeneration uint64,
	bounds CommonPrimaryLeafBounds,
) error {
	corrupt := func(what string) error {
		return fmt.Errorf("%w: compact stripe %s", ErrCommonPrimaryLeafCorrupt, what)
	}
	if storeID == ([16]byte{}) ||
		!commonPrimaryLeafValidateExpectedRef(expected, bucket, selectingGeneration, bounds) {
		return corrupt("selector")
	}
	if !pageHeader.matches(storeID, expected) ||
		pageHeader.PayloadLength != uint32(len(payload)) ||
		len(payload) < compactPrimaryHeaderBytes ||
		string(payload[:4]) != compactPrimaryMagic {
		return corrupt("identity or magic")
	}
	_, err := openCompactPrimaryStripePayload(
		payload, pageHeader, storeID, bucket, bounds, true,
		expected.Offset < bounds.FileEnd,
	)
	return err
}

func hasValidCompactHeader(pageHeader PageHeader, payload []byte, storeID [16]byte, bucket BucketID) bool {
	logicalID, logicalOK := CommonPrimaryLeafLogicalID(bucket)
	return logicalOK && pageHeader.StoreID == storeID &&
		pageHeader.LogicalID == logicalID && pageHeader.Kind == PagePrimaryLeaf &&
		pageHeader.Generation != 0 && len(payload) >= compactPrimaryHeaderBytes &&
		string(payload[:4]) == compactPrimaryMagic
}

// AdmittedCompactPrimaryStripe opens a page already selected and checksum-
// admitted by the page cache. Selection bounds remain enforced by the cache;
// this function validates the complete compact payload and page identity.
func AdmittedCompactPrimaryStripe(
	src []byte,
	storeID [16]byte,
	bucket BucketID,
) (CompactPrimaryStripeView, bool) {
	pageHeader, payload, err := OpenPage(src)
	if err != nil || !hasValidCompactHeader(pageHeader, payload, storeID, bucket) {
		return CompactPrimaryStripeView{}, false
	}
	view, err := openCompactPrimaryStripePayloadWithDict(
		payload, pageHeader, storeID, bucket, CommonPrimaryLeafBounds{}, false, false, nil,
	)
	view.page = src[:pageHeader.PageSize:pageHeader.PageSize]
	return view, err == nil
}

// AdmittedCachedCompactPrimaryStripe opens a payload whose enclosing page was
// already checksum- and identity-validated by PageCache. It repeats the compact
// grammar and logical-identity checks but deliberately does not hash the whole
// page again on every warmed point read.
func AdmittedCachedCompactPrimaryStripe(
	pageHeader PageHeader,
	payload []byte,
	storeID [16]byte,
	bucket BucketID,
) (CompactPrimaryStripeView, bool) {
	return cachedCompactStripe(pageHeader, payload, storeID, bucket, false)
}

// compactStripeHeaderCacheEntry holds pointer-free pre-parsed geometry and key
// stream metadata for one immutable PageCache frame. Every slice returned in
// CompactPrimaryStripeView is re-sliced directly from the caller's live
// l.Payload() so cached entries contain zero heap pointers and never alias a
// recycled page buffer.
type compactStripeHeaderCacheEntry struct {
	epoch        uint64
	storeID      [16]byte
	logicalID    uint64
	generation   uint64
	pageSize     uint32
	payloadLen   uint32
	bucket       BucketID
	rows         uint32
	shapeCount   uint32
	shapeWidth   uint32
	slotOff      uint32
	slotLen      uint32
	overflowOff  uint32
	overflowLen  uint32
	overRefOff   uint32
	overRefLen   uint32
	shapeCodeOff uint32
	shapeCodeLen uint32
	rankOff      uint32
	rankLen      uint32
	shapeStart   uint32
	shapeLen     uint32
	summaryOff   uint32
	summaryLen   uint32
	summaryCount uint32
	stampBytes   uint32
	stamped      bool
	hasUnion     bool
	keyKind      uint8
	keyWidth     uint8
	keyCount     uint32
	keyDictCount uint32
	keyEncoded   uint32
	keyDirOff    uint32
	keyDirLen    uint32
	keyDictOff   uint32
	keyDictLen   uint32
	keyDataOff   uint32
	keyDataLen   uint32
	stampBase    RowStamp
	stampWallW   uint32
	stampLogW    uint32
	stampIdxW    uint32
	stampEntries uint32
	stampWallOff uint32
	stampWallLen uint32
	stampLogOff  uint32
	stampLogLen  uint32
	stampIdxOff  uint32
	stampIdxLen  uint32
	learned      learnedStripeIndex
	bloom        stripeBloomFilter
}

func (e *compactStripeHeaderCacheEntry) matches(
	epoch uint64,
	pageHeader PageHeader,
	payloadLen int,
	storeID [16]byte,
	bucket BucketID,
) bool {
	return e != nil &&
		e.epoch == epoch &&
		e.storeID == storeID &&
		e.logicalID == pageHeader.LogicalID &&
		e.generation == pageHeader.Generation &&
		e.pageSize == pageHeader.PageSize &&
		e.payloadLen == uint32(payloadLen) &&
		e.bucket == bucket
}

func (e *compactStripeHeaderCacheEntry) materializeInto(
	v *CompactPrimaryStripeView,
	payload []byte,
	pageHeader PageHeader,
	storeID [16]byte,
	bucket BucketID,
) {
	// Every offset and length was validated against len(payload) when the entry
	// was published, and matches() verified len(payload) == e.payloadLen.
	p := payload[:e.payloadLen]
	v.header = CommonPrimaryLeafHeader{
		StoreID:    storeID,
		Generation: pageHeader.Generation,
		Bucket:     bucket,
		PageSize:   pageHeader.PageSize,
	}
	v.payload = p
	v.rows = int(e.rows)
	v.shapeCount = int(e.shapeCount)
	v.shapeWidth = int(e.shapeWidth)
	v.key.kind = e.keyKind
	v.key.width = e.keyWidth
	v.key.count = int(e.keyCount)
	v.key.dictCount = int(e.keyDictCount)
	v.key.encoded = int(e.keyEncoded)
	v.key.dictDir = p[e.keyDirOff : e.keyDirOff+e.keyDirLen]
	v.key.dictData = p[e.keyDictOff : e.keyDictOff+e.keyDictLen]
	v.key.data = p[e.keyDataOff : e.keyDataOff+e.keyDataLen]
	v.slots = p[e.slotOff : e.slotOff+e.slotLen]
	v.overflow = p[e.overflowOff : e.overflowOff+e.overflowLen]
	v.overflowRef = p[e.overRefOff : e.overRefOff+e.overRefLen]
	v.shapeCodes = p[e.shapeCodeOff : e.shapeCodeOff+e.shapeCodeLen]
	v.rankTable = p[e.rankOff : e.rankOff+e.rankLen]
	v.shapeDir = p[compactPrimaryHeaderBytes : compactPrimaryHeaderBytes+4*e.shapeCount]
	v.shapeData = p[e.shapeStart : e.shapeStart+e.shapeLen]
	v.shapeStart = int(e.shapeStart)
	v.summaryRaw = p[e.summaryOff : e.summaryOff+e.summaryLen]
	v.summaryCount = int(e.summaryCount)
	v.hasUnion = e.hasUnion
	v.stampBytes = int(e.stampBytes)
	if e.stamped {
		v.stamped = true
		v.stamps.base = e.stampBase
		v.stamps.wallWidth = int(e.stampWallW)
		v.stamps.logicalWidth = int(e.stampLogW)
		v.stamps.indexWidth = int(e.stampIdxW)
		v.stamps.entries = int(e.stampEntries)
		v.stamps.walls = p[e.stampWallOff : e.stampWallOff+e.stampWallLen]
		v.stamps.logicals = p[e.stampLogOff : e.stampLogOff+e.stampLogLen]
		v.stamps.indexes = p[e.stampIdxOff : e.stampIdxOff+e.stampIdxLen]
	}
	if e.learned.valid() {
		v.learned = &e.learned
	} else {
		v.learned = nil
	}
	if e.bloom.valid() {
		v.bloom = &e.bloom
	} else {
		v.bloom = nil
	}
}

func (c *PageCache) buildCompactStripeHeaderCacheEntry(
	epoch uint64,
	payload []byte,
	pageHeader PageHeader,
	storeID [16]byte,
	bucket BucketID,
	v *CompactPrimaryStripeView,
) (*compactStripeHeaderCacheEntry, bool) {
	if v.hasTableDict || len(payload) < compactPrimaryHeaderBytes {
		return nil, false
	}
	// Compute exact offsets from the validated header layout (zero unsafe).
	kOff := compactPrimaryHeaderBytes + 4*v.shapeCount
	kDirOff := kOff + compactStreamHeader
	kDirLen := len(v.key.dictDir)
	kDictOff := kDirOff + kDirLen
	kDictLen := len(v.key.dictData)
	kDataOff := kDictOff + kDictLen
	kDataLen := len(v.key.data)
	slotOff := kOff + v.key.encoded
	slotLen := len(v.slots)
	ovOff := slotOff + slotLen
	ovLen := len(v.overflow)
	ovRefOff := ovOff + ovLen
	ovRefLen := len(v.overflowRef)
	scOff := ovRefOff + ovRefLen
	scLen := len(v.shapeCodes)
	rkOff := scOff + scLen
	rkLen := len(v.rankTable)
	smOff := v.shapeStart + len(v.shapeData)
	smLen := len(v.summaryRaw)
	if kDataOff+kDataLen != slotOff || rkOff+rkLen != v.shapeStart || smOff+smLen+v.stampBytes != len(payload) {
		return nil, false
	}
	var wOff, wLen, lOff, lLen, iOff, iLen int
	if v.stamped {
		body := len(payload) - v.stampBytes + compactPrimaryStampHeader
		if v.stamps.entries != 0 {
			body += compactPrimaryStampCountBytes
		}
		wOff, wLen = body, len(v.stamps.walls)
		lOff, lLen = wOff+wLen, len(v.stamps.logicals)
		iOff, iLen = lOff+lLen, len(v.stamps.indexes)
		if iOff+iLen != len(payload) {
			return nil, false
		}
	}
	e := c.takeStripe()
	*e = compactStripeHeaderCacheEntry{
		epoch:        epoch,
		storeID:      storeID,
		logicalID:    pageHeader.LogicalID,
		generation:   pageHeader.Generation,
		pageSize:     pageHeader.PageSize,
		payloadLen:   uint32(len(payload)),
		bucket:       bucket,
		rows:         uint32(v.rows),
		shapeCount:   uint32(v.shapeCount),
		shapeWidth:   uint32(v.shapeWidth),
		slotOff:      uint32(slotOff),
		slotLen:      uint32(slotLen),
		overflowOff:  uint32(ovOff),
		overflowLen:  uint32(ovLen),
		overRefOff:   uint32(ovRefOff),
		overRefLen:   uint32(ovRefLen),
		shapeCodeOff: uint32(scOff),
		shapeCodeLen: uint32(scLen),
		rankOff:      uint32(rkOff),
		rankLen:      uint32(rkLen),
		shapeStart:   uint32(v.shapeStart),
		shapeLen:     uint32(len(v.shapeData)),
		summaryOff:   uint32(smOff),
		summaryLen:   uint32(smLen),
		summaryCount: uint32(v.summaryCount),
		stampBytes:   uint32(v.stampBytes),
		stamped:      v.stamped,
		hasUnion:     v.hasUnion,
		keyKind:      v.key.kind,
		keyWidth:     v.key.width,
		keyCount:     uint32(v.key.count),
		keyDictCount: uint32(v.key.dictCount),
		keyEncoded:   uint32(v.key.encoded),
		keyDirOff:    uint32(kDirOff),
		keyDirLen:    uint32(kDirLen),
		keyDictOff:   uint32(kDictOff),
		keyDictLen:   uint32(kDictLen),
		keyDataOff:   uint32(kDataOff),
		keyDataLen:   uint32(kDataLen),
	}
	if v.stamped {
		e.stampBase = v.stamps.base
		e.stampWallW = uint32(v.stamps.wallWidth)
		e.stampLogW = uint32(v.stamps.logicalWidth)
		e.stampIdxW = uint32(v.stamps.indexWidth)
		e.stampEntries = uint32(v.stamps.entries)
		e.stampWallOff = uint32(wOff)
		e.stampWallLen = uint32(wLen)
		e.stampLogOff = uint32(lOff)
		e.stampLogLen = uint32(lLen)
		e.stampIdxOff = uint32(iOff)
		e.stampIdxLen = uint32(iLen)
	}
	if v.rows >= learnedStripeMinRows {
		e.learned = buildLearnedStripeIndex(v)
	} else {
		e.learned = learnedStripeIndex{}
	}
	if bf, ok := buildStripeBloomFromStripe(v); ok {
		e.bloom = bf
	} else {
		e.bloom = stripeBloomFilter{}
	}
	return e, true
}

// CompactPrimaryStripe validates the key stream once per immutable frame.
// A lease pins its bytes, and assigning an extent clears all frame flags.
// Identity and section bounds are checked even on a hit.
func (l *PageLease) CompactPrimaryStripe(storeID [16]byte, bucket BucketID) (CompactPrimaryStripeView, bool) {
	if l == nil || l.cache == nil {
		return CompactPrimaryStripeView{}, false
	}
	frame := l.cache.frameAt(l.frame)
	header := l.Header()
	payload := l.Payload()
	if len(payload) < compactPrimaryHeaderBytes ||
		header.StoreID != storeID ||
		header.Kind != PagePrimaryLeaf ||
		header.Generation == 0 ||
		header.PayloadLength != uint32(len(payload)) {
		return CompactPrimaryStripeView{}, false
	}
	epoch := frame.epoch.Load()
	checked := frame.flags.Load()&pageCacheFrameCompactKeyChecked != 0
	if checked {
		if e := l.cache.stripeAt(l.frame); e.matches(epoch, header, len(payload), storeID, bucket) {
			var view CompactPrimaryStripeView
			e.materializeInto(&view, payload, header, storeID, bucket)
			return view, true
		}
	}
	v, ok := cachedCompactStripe(header, payload, storeID, bucket, checked)
	if !ok {
		return CompactPrimaryStripeView{}, false
	}
	if !checked {
		// The first reader of these bytes. A second one makes the header worth
		// keeping.
		frame.flags.Or(pageCacheFrameCompactKeyChecked)
	} else if e, ok := l.cache.buildCompactStripeHeaderCacheEntry(epoch, payload, header, storeID, bucket, &v); ok {
		l.cache.keepStripe(l.frame, e)
	}
	return v, true
}

func cachedCompactStripe(pageHeader PageHeader, payload []byte, storeID [16]byte, bucket BucketID, checked bool) (CompactPrimaryStripeView, bool) {
	if pageHeader.PayloadLength != uint32(len(payload)) ||
		!hasValidCompactHeader(pageHeader, payload, storeID, bucket) {
		return CompactPrimaryStripeView{}, false
	}
	view, err := decodeCompactStripeWithDict(payload, pageHeader, storeID, bucket, CommonPrimaryLeafBounds{}, false, false, checked, nil)
	return view, err == nil
}

// AdmittedCachedCompactPrimaryStripePage is AdmittedCachedCompactPrimaryStripe
// for callers that also invoke COW page-level operations such as
// PatchCompactPrimaryStripeReplacements against an already-admitted PageLease.
func AdmittedCachedCompactPrimaryStripePage(
	pageHeader PageHeader,
	page []byte,
	storeID [16]byte,
	bucket BucketID,
) (CompactPrimaryStripeView, bool) {
	if int(pageHeader.PageSize) != len(page) ||
		PageHeaderSize+int(pageHeader.PayloadLength)+PageTrailerSize > len(page) {
		return CompactPrimaryStripeView{}, false
	}
	payloadEnd := PageHeaderSize + int(pageHeader.PayloadLength)
	payload := page[PageHeaderSize:payloadEnd:payloadEnd]
	view, ok := AdmittedCachedCompactPrimaryStripe(pageHeader, payload, storeID, bucket)
	if !ok {
		return CompactPrimaryStripeView{}, false
	}
	view.page = page[:pageHeader.PageSize:pageHeader.PageSize]
	return view, true
}

func openCompactPrimaryStripePayload(
	payload []byte,
	pageHeader PageHeader,
	storeID [16]byte,
	bucket BucketID,
	bounds CommonPrimaryLeafBounds,
	validate bool,
	validateOverflowBounds bool,
) (CompactPrimaryStripeView, error) {
	return decodeCompactStripeWithDict(payload, pageHeader, storeID, bucket, bounds, validate, validateOverflowBounds, false, nil)
}

func openCompactPrimaryStripePayloadWithDict(
	payload []byte,
	pageHeader PageHeader,
	storeID [16]byte,
	bucket BucketID,
	bounds CommonPrimaryLeafBounds,
	validate bool,
	validateOverflowBounds bool,
	dict *TableDict,
) (CompactPrimaryStripeView, error) {
	return decodeCompactStripeWithDict(payload, pageHeader, storeID, bucket, bounds, validate, validateOverflowBounds, false, dict)
}

func decodeCompactStripe(payload []byte, pageHeader PageHeader, storeID [16]byte, bucket BucketID, bounds CommonPrimaryLeafBounds, validate, validateOverflowBounds, checked bool) (CompactPrimaryStripeView, error) {
	return decodeCompactStripeWithDict(payload, pageHeader, storeID, bucket, bounds, validate, validateOverflowBounds, checked, nil)
}

func decodeCompactStripeWithDict(payload []byte, pageHeader PageHeader, storeID [16]byte, bucket BucketID, bounds CommonPrimaryLeafBounds, validate, validateOverflowBounds, checked bool, dict *TableDict) (CompactPrimaryStripeView, error) {
	corrupt := func(what string) (CompactPrimaryStripeView, error) {
		return CompactPrimaryStripeView{}, fmt.Errorf("%w: compact stripe %s", ErrCommonPrimaryLeafCorrupt, what)
	}
	rows := int(binary.LittleEndian.Uint32(payload[4:]))
	shapeCount := int(binary.LittleEndian.Uint16(payload[8:]))
	shapeWidth := int(payload[10])
	flags := payload[11]
	hasOverflow := flags&compactPrimaryHasOverflow != 0
	hasStamps := flags&compactPrimaryHasStamps != 0
	hasUnion := flags&compactPrimaryHasUnion != 0
	hasTableDict := flags&compactPrimaryHasTableDict != 0
	if hasTableDict && dict == nil {
		return corrupt("missing table dictionary")
	}
	if flags&^(compactPrimaryHasOverflow|compactPrimaryHasStamps|compactPrimaryHasUnion|compactPrimaryHasStructural|compactPrimaryHasTableDict|compactPrimaryHasVCC1) != 0 ||
		rows < 0 || rows > CompactPrimaryStripeMaxRows ||
		(rows == 0 && (shapeCount != 0 || shapeWidth != 0)) ||
		shapeCount > rows ||
		(!hasOverflow && rows != 0 && (shapeCount < 1 ||
			shapeWidth != bits.Len(uint(shapeCount-1)))) ||
		(hasOverflow && (rows == 0 || shapeWidth != bits.Len(uint(shapeCount)))) {
		return corrupt("header geometry")
	}
	keyBytes := int(binary.LittleEndian.Uint32(payload[12:]))
	shapeCodeBytes := int(binary.LittleEndian.Uint32(payload[16:]))
	rankBytes := int(binary.LittleEndian.Uint32(payload[20:]))
	shapeBytes := int(binary.LittleEndian.Uint32(payload[24:]))
	slotBytes := int(binary.LittleEndian.Uint32(payload[28:]))
	summaryCount := int(binary.LittleEndian.Uint16(payload[32:]))
	summaryBytes := int(binary.LittleEndian.Uint32(payload[36:]))
	if binary.LittleEndian.Uint16(payload[34:]) != 0 ||
		summaryCount > PageCatalogMaxSkipIndexes ||
		(summaryCount == 0) != (summaryBytes == 0) ||
		summaryBytes > CompactPrimarySummaryMaxBytes {
		return corrupt("summary header")
	}
	wantShapeCodes := (rows*shapeWidth + 7) / 8
	restarts := (rows + compactStreamRestart - 1) / compactStreamRestart
	wantRanks := restarts * shapeCount * 2
	overflowBitmapBytes := 0
	if hasOverflow {
		overflowBitmapBytes = (rows + 7) / 8
	}
	prefix64 := uint64(compactPrimaryHeaderBytes) + uint64(4*shapeCount) +
		uint64(keyBytes) + uint64(slotBytes) + uint64(overflowBitmapBytes)
	if prefix64 > uint64(len(payload)) {
		return corrupt("overflow bitmap bounds")
	}
	overflowBitmap := payload[int(prefix64)-overflowBitmapBytes : int(prefix64)]
	overflowCount := 0
	for _, word := range overflowBitmap {
		overflowCount += bits.OnesCount8(word)
	}
	if hasOverflow && (overflowCount == 0 ||
		rows&7 != 0 && overflowBitmap[len(overflowBitmap)-1]>>uint(rows&7) != 0) {
		return corrupt("overflow bitmap")
	}
	overflowRefBytes := overflowCount * PageRefSize
	fixed64 := prefix64 + uint64(overflowRefBytes) +
		uint64(shapeCodeBytes) + uint64(rankBytes) + uint64(shapeBytes) +
		uint64(summaryBytes)
	stampBytes, stampOK := compactPrimaryStampSectionBytes(payload, rows, hasStamps, fixed64)
	if !stampOK {
		return corrupt("stamp section")
	}
	fixed64 += uint64(stampBytes)
	if shapeCodeBytes != wantShapeCodes || rankBytes != wantRanks ||
		(slotBytes != 0 && (slotBytes != rows || rows > CommonPrimaryLeafWideSlots)) ||
		fixed64 != uint64(len(payload)) {
		return corrupt("section lengths")
	}
	shapeDir := payload[compactPrimaryHeaderBytes : compactPrimaryHeaderBytes+4*shapeCount]
	cursor := compactPrimaryHeaderBytes + 4*shapeCount
	var key compactStreamView
	rawKey := payload[cursor : cursor+keyBytes]
	if checked {
		var ok bool
		key, ok = admittedCompactStream(rawKey)
		if !ok {
			return corrupt("key stream")
		}
	} else {
		var err error
		key, err = openCompactStream(rawKey)
		if err != nil {
			return corrupt("key stream")
		}
	}
	if key.encoded != keyBytes || key.count != rows || key.kind == compactStreamRankAffine || key.kind == compactStreamStructural || key.kind == compactStreamDictFSST || key.kind == compactStreamCrossDelta || key.kind == compactStreamCrossFD {
		return corrupt("key stream")
	}
	cursor += keyBytes
	slots := payload[cursor : cursor+slotBytes]
	cursor += slotBytes
	overflowBitmap = payload[cursor : cursor+overflowBitmapBytes]
	cursor += overflowBitmapBytes
	overflowRefs := payload[cursor : cursor+overflowRefBytes]
	cursor += overflowRefBytes
	shapeCodes := payload[cursor : cursor+shapeCodeBytes]
	cursor += shapeCodeBytes
	rankTable := payload[cursor : cursor+rankBytes]
	cursor += rankBytes
	shapeData := payload[cursor : cursor+shapeBytes]
	summaryRaw := payload[cursor+shapeBytes : len(payload)-stampBytes]
	var stamps compactPrimaryStampView
	if hasStamps {
		var ok bool
		if stamps, ok = openCompactPrimaryStamps(payload[len(payload)-stampBytes:], rows); !ok {
			return corrupt("stamp section")
		}
	}
	if err := validateCompactPrimarySummaries(summaryRaw, summaryCount); err != nil {
		return CompactPrimaryStripeView{}, err
	}
	v := CompactPrimaryStripeView{
		header: CommonPrimaryLeafHeader{
			StoreID: storeID, Generation: pageHeader.Generation,
			Bucket: bucket, PageSize: pageHeader.PageSize,
		},
		payload: payload, rows: rows, shapeCount: shapeCount, shapeWidth: shapeWidth,
		key: key, slots: slots, overflow: overflowBitmap, overflowRef: overflowRefs,
		shapeCodes: shapeCodes, rankTable: rankTable,
		shapeDir: shapeDir, shapeData: shapeData, shapeStart: cursor,
		summaryRaw: summaryRaw, summaryCount: summaryCount,
		stamps: stamps, stamped: hasStamps, hasUnion: hasUnion, hasTableDict: hasTableDict, dict: dict, stampBytes: stampBytes,
	}
	if validate {
		if err := v.validate(bounds, validateOverflowBounds); err != nil {
			return CompactPrimaryStripeView{}, err
		}
	}
	return v, nil
}

func (v *CompactPrimaryStripeView) validate(
	bounds CommonPrimaryLeafBounds,
	validateOverflowBounds bool,
) error {
	corrupt := func(what string) error {
		return fmt.Errorf("%w: compact stripe %s", ErrCommonPrimaryLeafCorrupt, what)
	}
	var shapeRowsScratch [64]int
	var shapeRows []int
	if v.shapeCount <= len(shapeRowsScratch) {
		shapeRows = shapeRowsScratch[:v.shapeCount]
	} else {
		shapeRows = make([]int, v.shapeCount)
	}
	var usedSlots [4]uint64
	if v.stamped && !v.stamps.validateEntries() {
		return corrupt("stamp dictionary")
	}
	for row := 0; row < v.rows; row++ {
		if v.stamped {
			if stamp := v.stamps.at(row); stamp.IsZero() || !stamp.valid() {
				return corrupt("row stamp")
			}
		}
		if len(v.slots) != 0 {
			slot := v.slots[row]
			bit := uint64(1) << uint(slot&63)
			if usedSlots[slot>>6]&bit != 0 {
				return corrupt("posting slot")
			}
			usedSlots[slot>>6] |= bit
		}
		shape := v.rowShape(row)
		if row%compactStreamRestart == 0 {
			block := row / compactStreamRestart
			for id := range v.shapeCount {
				got := int(binary.LittleEndian.Uint16(v.rankTable[(block*v.shapeCount+id)*2:]))
				if got != shapeRows[id] {
					return corrupt("shape rank checkpoint")
				}
			}
		}
		if v.IsOverflow(row) {
			if shape != v.shapeCount {
				return corrupt("overflow shape code")
			}
			ref, ok := v.OverflowRef(row)
			logicalID, logicalOK := CommonPrimaryLeafLogicalID(v.header.Bucket)
			validRef := ok && logicalOK && ref.Kind == PageOverflow &&
				ref.LogicalID >= CommonPrimaryLeafFirstDynamicLogicalID &&
				ref.LogicalID != logicalID && ref.Generation != 0 &&
				ref.Generation <= v.header.Generation &&
				validPageExtentSize(PageOverflow, ref.Length)
			if validateOverflowBounds {
				validRef = validRef && commonPrimaryLeafValidateOverflow(
					ref, logicalID, v.header.Generation, bounds,
				)
			}
			if !validRef {
				return corrupt(fmt.Sprintf(
					"overflow reference row=%d ref=%+v leaf_generation=%d bounds=%+v",
					row, ref, v.header.Generation, bounds,
				))
			}
			continue
		}
		if shape < 0 || shape >= v.shapeCount {
			return corrupt("shape code")
		}
		shapeRows[shape]++
	}
	previous := uint32(0)
	anyUnion := false
	for shape := 0; shape < v.shapeCount; shape++ {
		end := binary.LittleEndian.Uint32(v.shapeDir[shape*4:])
		if end <= previous || uint64(end) > uint64(len(v.shapeData)) {
			return corrupt("shape directory")
		}
		if v.isUnionShape(shape) {
			anyUnion = true
			if err := v.validateUnionShape(shape, shapeRows[shape]); err != nil {
				return err
			}
			previous = end
			continue
		}
		entry, ok := v.shapeEntry(shape)
		if !ok || entry.rows != shapeRows[shape] {
			return corrupt("shape entry")
		}
		streamRaw := entry.streamRaw
		var vccRefs [vccMaxRefHoles]compactStreamView
		hasVCC1Flag := v.payload[11]&compactPrimaryHasVCC1 != 0
		for hole := range entry.template.holes {
			stream, err := openCompactStreamWithDict(streamRaw, v.dict)
			if err != nil || !stream.matchesShapeRows(entry.rows, v.rows) ||
				(stream.kind == compactStreamStructural && v.payload[11]&compactPrimaryHasStructural == 0) ||
				(stream.kind == compactStreamDictFSST && v.payload[11]&compactPrimaryHasTableDict == 0) ||
				((stream.kind == compactStreamCrossDelta || stream.kind == compactStreamCrossFD) && !hasVCC1Flag) {
				return corrupt("shape stream")
			}
			if stream.kind == compactStreamCrossDelta {
				refHole := int(binary.LittleEndian.Uint16(stream.data[0:]))
				if refHole >= hole || refHole >= vccMaxRefHoles || !stream.validateCrossDeltaRef(hole, &vccRefs[refHole]) {
					return corrupt("cross-delta ref")
				}
			} else if stream.kind == compactStreamCrossFD {
				refHole := int(binary.LittleEndian.Uint16(stream.data[0:]))
				if refHole >= hole || refHole >= vccMaxRefHoles || !stream.validateCrossFDRef(hole, &vccRefs[refHole]) {
					return corrupt("cross-fd ref")
				}
			}
			if hasVCC1Flag && hole < vccMaxRefHoles {
				vccRefs[hole] = stream
			}
			streamRaw = streamRaw[stream.encoded:]
		}
		if len(streamRaw) != 0 {
			return corrupt("shape stream length")
		}
		previous = end
	}
	if anyUnion != v.hasUnion {
		return corrupt("union header flag")
	}
	if int(previous) != len(v.shapeData) {
		return corrupt("shape section length")
	}
	var previousKey [CommonPrimaryLeafMaxKeyBytes]byte
	previousLength := 0
	var keyScratch [CommonPrimaryLeafMaxKeyBytes]byte
	for row := 0; row < v.rows; row++ {
		key, ok := v.key.appendValue(keyScratch[:0], row)
		if !ok || len(key) == 0 || len(key) > CommonPrimaryLeafMaxKeyBytes ||
			row != 0 && bytes.Compare(previousKey[:previousLength], key) >= 0 {
			return corrupt("key order")
		}
		previousLength = copy(previousKey[:], key)
	}
	return nil
}

func (v *CompactPrimaryStripeView) shapeRawSlice(shape int) ([]byte, bool) {
	if v == nil || shape < 0 || shape >= v.shapeCount {
		return nil, false
	}
	start := uint32(0)
	if shape != 0 {
		start = binary.LittleEndian.Uint32(v.shapeDir[(shape-1)*4:])
	}
	end := binary.LittleEndian.Uint32(v.shapeDir[shape*4:])
	if end <= start || uint64(end) > uint64(len(v.shapeData)) {
		return nil, false
	}
	return v.shapeData[start:end], true
}

func validateTemplateEnds(holes int, ends, static []byte) bool {
	if len(ends) < (holes+1)*4 {
		return false
	}
	previous := uint32(0)
	for segment := 0; segment <= holes; segment++ {
		value := binary.LittleEndian.Uint32(ends[segment*4:])
		if value < previous || uint64(value) > uint64(len(static)) {
			return false
		}
		previous = value
	}
	return int(previous) == len(static)
}

func (v *CompactPrimaryStripeView) shapeEntry(shape int) (compactPrimaryShapeView, bool) {
	raw, ok := v.shapeRawSlice(shape)
	if !ok || len(raw) < compactPrimaryShapeHeader || (raw[6] != 0 && raw[6] != compactShapeDictTpl) || raw[7] != 0 {
		return compactPrimaryShapeView{}, false
	}
	rows := int(binary.LittleEndian.Uint32(raw))
	holes := int(binary.LittleEndian.Uint16(raw[4:]))
	templateBytes := int(binary.LittleEndian.Uint32(raw[8:]))
	streamBytes := int(binary.LittleEndian.Uint32(raw[12:]))
	if holes < 1 || compactPrimaryShapeHeader+templateBytes+streamBytes != len(raw) {
		return compactPrimaryShapeView{}, false
	}
	var template []byte
	if raw[6] == compactShapeDictTpl {
		if !v.hasTableDict || v.dict == nil || templateBytes != 2 {
			return compactPrimaryShapeView{}, false
		}
		tplID := binary.LittleEndian.Uint16(raw[compactPrimaryShapeHeader : compactPrimaryShapeHeader+2])
		var ok bool
		template, ok = v.dict.Template(tplID)
		if !ok || len(template) < 8+(holes+1)*4 {
			return compactPrimaryShapeView{}, false
		}
	} else {
		if templateBytes < 8+(holes+1)*4 {
			return compactPrimaryShapeView{}, false
		}
		template = raw[compactPrimaryShapeHeader : compactPrimaryShapeHeader+templateBytes]
	}
	if int(binary.LittleEndian.Uint16(template)) != holes || template[2] != 0 || template[3] != 0 {
		return compactPrimaryShapeView{}, false
	}
	staticBytes := int(binary.LittleEndian.Uint32(template[4:]))
	endsBytes := (holes + 1) * 4
	if 8+endsBytes+staticBytes != len(template) {
		return compactPrimaryShapeView{}, false
	}
	ends := template[8 : 8+endsBytes]
	static := template[8+endsBytes:]
	if !validateTemplateEnds(holes, ends, static) {
		return compactPrimaryShapeView{}, false
	}
	return compactPrimaryShapeView{
		rows:      rows,
		template:  compactPrimaryTemplateView{raw: template, holes: holes, ends: ends, static: static},
		streamRaw: raw[compactPrimaryShapeHeader+templateBytes:],
		dict:      v.dict,
	}, true
}

func (v *CompactPrimaryStripeView) rowShape(row int) int {
	if v == nil || row < 0 || row >= v.rows {
		return -1
	}
	// A shape-identical stripe has the canonical zero-bit shape code. It is the
	// overwhelmingly common layout for table- and log-like tables, and it
	// does not need to enter the general bit reservoir just to recover zero.
	if v.shapeCount == 1 && len(v.overflow) == 0 {
		return 0
	}
	return int(compactReadBits(v.shapeCodes, row*v.shapeWidth, v.shapeWidth))
}

func (v *CompactPrimaryStripeView) shapeOrdinal(row, shape int) int {
	// With one shape and no overflow, every preceding row contributes exactly
	// one to that shape's ordinal. Avoid rescanning the row's restart block;
	// unlike a stored rank cache this costs no resident or durable bytes.
	if v.shapeCount == 1 && len(v.overflow) == 0 {
		return row
	}
	block := row / compactStreamRestart
	ordinal := int(binary.LittleEndian.Uint16(v.rankTable[(block*v.shapeCount+shape)*2:]))
	if v.shapeWidth == 2 {
		return ordinal + compactCountTwoBitShapePrefix(
			v.shapeCodes, block*compactStreamRestart, row%compactStreamRestart, shape,
		)
	}
	for at := block * compactStreamRestart; at < row; at++ {
		if v.rowShape(at) == shape {
			ordinal++
		}
	}
	return ordinal
}

// compactCountTwoBitShapePrefix counts one shape in a prefix that starts at a
// 64-row restart boundary. Two-bit codes are the common two-to-four-shape
// layout; comparing all four codes in each byte avoids up to 63 independent
// compactReadBits calls on every random point read.
func compactCountTwoBitShapePrefix(
	codes []byte,
	startRow, count, shape int,
) int {
	if count <= 0 {
		return 0
	}
	packed := codes[startRow/4:]
	target := byte(shape) * 0x55
	matched := 0
	whole := count / 4
	if whole >= 8 {
		const lanes = uint64(0x5555555555555555)
		different := binary.LittleEndian.Uint64(packed) ^ uint64(shape)*lanes
		matched += bits.OnesCount64(^(different | different>>1) & lanes)
		packed = packed[8:]
		whole -= 8
	}
	for _, value := range packed[:whole] {
		different := value ^ target
		matched += bits.OnesCount8(^(different | different>>1) & 0x55)
	}
	if trailing := count & 3; trailing != 0 {
		mask := byte(1<<uint(trailing*2)) - 1
		different := (packed[whole] ^ target) & mask
		matched += bits.OnesCount8(
			^(different | different>>1) & 0x55 & mask,
		)
	}
	return matched
}

func (v *CompactPrimaryStripeView) Len() int {
	if v == nil {
		return 0
	}
	return v.rows
}

func (v *CompactPrimaryStripeView) ShapeCount() int {
	if v == nil {
		return 0
	}
	return v.shapeCount
}

func (v *CompactPrimaryStripeView) Header() CommonPrimaryLeafHeader {
	if v == nil {
		return CommonPrimaryLeafHeader{}
	}
	return v.header
}

// SummaryCount is the table-catalog ordered min/max entry count carried
// by this stripe.
func (v *CompactPrimaryStripeView) SummaryCount() int {
	if v == nil {
		return 0
	}
	return v.summaryCount
}

// Summary returns one borrowed canonical ordered scalar interval. false means
// the entry was deliberately made unprunable by a container, oversized value,
// overflow row, or bounded metadata admission.
func (v *CompactPrimaryStripeView) Summary(index int) (
	minTerm, maxTerm []byte,
	valid bool,
) {
	if v == nil || index < 0 || index >= v.summaryCount {
		return nil, nil, false
	}
	return compactPrimarySummaryAt(v.summaryRaw, index)
}

// RowAt returns the borrowed-through-scratch key at lexical rank.
func (v *CompactPrimaryStripeView) RowAt(rank int) ([]byte, bool) {
	var scratch [CommonPrimaryLeafMaxKeyBytes]byte
	return v.AppendKey(scratch[:0], rank)
}

// RankAtSlot maps indexed compact stripes' posting ordinal to lexical rank.
func (v *CompactPrimaryStripeView) RankAtSlot(slot uint8) (int, bool) {
	if v == nil {
		return 0, false
	}
	if len(v.slots) == 0 {
		if int(slot) >= v.rows {
			return 0, false
		}
		return int(slot), true
	}
	if rank := bytes.IndexByte(v.slots, slot); rank >= 0 {
		return rank, true
	}
	return 0, false
}

func (v *CompactPrimaryStripeView) PostingSlot(rank int) (uint8, bool) {
	if v == nil || rank < 0 || rank >= v.rows || v.rows > CommonPrimaryLeafWideSlots {
		return 0, false
	}
	if len(v.slots) != 0 {
		return v.slots[rank], true
	}
	return uint8(rank), true
}

func (v *CompactPrimaryStripeView) IsOverflow(row int) bool {
	return v != nil && row >= 0 && row < v.rows && len(v.overflow) != 0 &&
		v.overflow[row>>3]&(byte(1)<<uint(row&7)) != 0
}

// HasOverflowRows reports whether any compact row refers to an out-of-line
// value. A false result certifies that cloning or column-patching the stripe
// cannot preserve a volatile overflow reference across a checkpoint.
func (v *CompactPrimaryStripeView) HasOverflowRows() bool {
	return v != nil && len(v.overflow) != 0
}

// OverflowRef returns the out-of-line descriptor at row. Overflow values are
// exceptional, so deriving their compact ordinal with a bitmap popcount keeps
// the common inline format free of another rank table.
func (v *CompactPrimaryStripeView) OverflowRef(row int) (PageRef, bool) {
	if !v.IsOverflow(row) {
		return PageRef{}, false
	}
	ordinal := 0
	whole := row >> 3
	for _, word := range v.overflow[:whole] {
		ordinal += bits.OnesCount8(word)
	}
	ordinal += bits.OnesCount8(v.overflow[whole] & (byte(1)<<uint(row&7) - 1))
	start := ordinal * PageRefSize
	if start < 0 || start+PageRefSize > len(v.overflowRef) {
		return PageRef{}, false
	}
	return decodePageRef(v.overflowRef[start : start+PageRefSize]), true
}

// ChooseInsertSlotHashed selects a temporary posting slot for a delta-overlay
// insert. Base rows occupy their current lexical ordinals; additional carries
// slots already reserved by newer inserts. A checkpoint rebuilds final
// ordinals and exact postings together.
func (v *CompactPrimaryStripeView) ChooseInsertSlotHashed(
	hash uint64,
	additional [4]uint64,
) (uint8, bool) {
	if v == nil || v.rows >= CommonPrimaryLeafWideSlots {
		return 0, false
	}
	start := uint8(hash)
	for step := 0; step < CommonPrimaryLeafWideSlots; step++ {
		slot := start + uint8(step)
		_, baseOccupied := v.RankAtSlot(slot)
		if baseOccupied || additional[slot>>6]&(uint64(1)<<uint(slot&63)) != 0 {
			continue
		}
		return slot, true
	}
	return 0, false
}

func (v *CompactPrimaryStripeView) EncodedPayloadBytes() int {
	if v == nil {
		return 0
	}
	return len(v.payload)
}
