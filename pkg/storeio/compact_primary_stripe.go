package storeio

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math/bits"
	"sync"

	"github.com/thesyncim/vibecodec/compactprimary"
	"github.com/thesyncim/vibecodec/primaryleaf"
	"github.com/thesyncim/vibecodec/storeframe"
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
}

// HasStamps reports whether every row of the stripe carries a stamp.
func (v *CompactPrimaryStripeView) HasStamps() bool { return v != nil && v.stamped }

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
	return primaryleaf.HasValidCompactHeader(toStoreFramePageHeader(pageHeader), payload, storeID, bucket)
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

// compactStripeHeaderCacheEntry guards one frame's pre-parsed geometry and
// key-stream metadata so concurrent readers and invalidations never race.
type compactStripeHeaderCacheEntry struct {
	mu sync.RWMutex
	primaryleaf.StripeHeaderData
}

// compactStripeHeaderData aliases primaryleaf.StripeHeaderData. Every slice
// materialized into CompactPrimaryStripeView is re-sliced directly from the
// caller's live l.Payload() so cached entries contain zero heap pointers.
type compactStripeHeaderData = primaryleaf.StripeHeaderData

func toStoreFramePageHeader(h PageHeader) storeframe.PageHeader {
	return storeframe.PageHeader{
		StoreID:       h.StoreID,
		Generation:    h.Generation,
		LogicalID:     h.LogicalID,
		PageSize:      h.PageSize,
		PayloadLength: h.PayloadLength,
		Kind:          storeframe.PageKind(h.Kind),
	}
}

func materializeStripeHeaderInto(
	e *compactStripeHeaderData,
	v *CompactPrimaryStripeView,
	payload []byte,
	pageHeader PageHeader,
	storeID [16]byte,
	bucket BucketID,
) {
	// Every offset and length was validated against len(payload) when the entry
	// was published, and Matches() verified len(payload) == e.PayloadLen.
	p := payload[:e.PayloadLen]
	v.header = CommonPrimaryLeafHeader{
		StoreID:    storeID,
		Generation: pageHeader.Generation,
		Bucket:     bucket,
		PageSize:   pageHeader.PageSize,
	}
	v.payload = p
	v.rows = int(e.Rows)
	v.shapeCount = int(e.ShapeCount)
	v.shapeWidth = int(e.ShapeWidth)
	v.key.kind = e.KeyKind
	v.key.width = e.KeyWidth
	v.key.count = int32(e.KeyCount)
	v.key.dictCount = int32(e.KeyDictCount)
	v.key.encoded = int32(e.KeyEncoded)
	v.key.dictDir = p[e.KeyDirOff : e.KeyDirOff+e.KeyDirLen]
	v.key.dictData = p[e.KeyDictOff : e.KeyDictOff+e.KeyDictLen]
	v.key.data = p[e.KeyDataOff : e.KeyDataOff+e.KeyDataLen]
	v.slots = p[e.SlotOff : e.SlotOff+e.SlotLen]
	v.overflow = p[e.OverflowOff : e.OverflowOff+e.OverflowLen]
	v.overflowRef = p[e.OverRefOff : e.OverRefOff+e.OverRefLen]
	v.shapeCodes = p[e.ShapeCodeOff : e.ShapeCodeOff+e.ShapeCodeLen]
	v.rankTable = p[e.RankOff : e.RankOff+e.RankLen]
	v.shapeDir = p[compactPrimaryHeaderBytes : compactPrimaryHeaderBytes+4*e.ShapeCount]
	v.shapeData = p[e.ShapeStart : e.ShapeStart+e.ShapeLen]
	v.shapeStart = int(e.ShapeStart)
	v.summaryRaw = p[e.SummaryOff : e.SummaryOff+e.SummaryLen]
	v.summaryCount = int(e.SummaryCount)
	v.hasUnion = e.HasUnion
	v.stampBytes = int(e.StampBytes)
	if e.Stamped {
		v.stamped = true
		v.stamps.base = e.StampBase
		v.stamps.wallWidth = uint8(e.StampWallW)
		v.stamps.logicalWidth = uint8(e.StampLogW)
		v.stamps.indexWidth = uint8(e.StampIdxW)
		v.stamps.entries = int32(e.StampEntries)
		v.stamps.walls = p[e.StampWallOff : e.StampWallOff+e.StampWallLen]
		v.stamps.logicals = p[e.StampLogOff : e.StampLogOff+e.StampLogLen]
		v.stamps.indexes = p[e.StampIdxOff : e.StampIdxOff+e.StampIdxLen]
	}
}

func buildCompactStripeHeaderData(
	epoch uint64,
	payload []byte,
	pageHeader PageHeader,
	storeID [16]byte,
	bucket BucketID,
	v *CompactPrimaryStripeView,
) (compactStripeHeaderData, bool) {
	if v.hasTableDict || len(payload) < compactPrimaryHeaderBytes {
		return compactStripeHeaderData{}, false
	}
	// Compute exact offsets from the validated header layout (zero unsafe).
	kOff := compactPrimaryHeaderBytes + 4*v.shapeCount
	kDirOff := kOff + compactStreamHeader
	kDirLen := len(v.key.dictDir)
	kDictOff := kDirOff + kDirLen
	kDictLen := len(v.key.dictData)
	kDataOff := kDictOff + kDictLen
	kDataLen := len(v.key.data)
	slotOff := kOff + int(v.key.encoded)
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
		return compactStripeHeaderData{}, false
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
			return compactStripeHeaderData{}, false
		}
	}
	e := compactStripeHeaderData{
		Valid:        true,
		Epoch:        epoch,
		StoreID:      storeID,
		LogicalID:    pageHeader.LogicalID,
		Generation:   pageHeader.Generation,
		PageSize:     pageHeader.PageSize,
		PayloadLen:   uint32(len(payload)),
		Bucket:       bucket,
		Rows:         uint32(v.rows),
		ShapeCount:   uint32(v.shapeCount),
		ShapeWidth:   uint32(v.shapeWidth),
		SlotOff:      uint32(slotOff),
		SlotLen:      uint32(slotLen),
		OverflowOff:  uint32(ovOff),
		OverflowLen:  uint32(ovLen),
		OverRefOff:   uint32(ovRefOff),
		OverRefLen:   uint32(ovRefLen),
		ShapeCodeOff: uint32(scOff),
		ShapeCodeLen: uint32(scLen),
		RankOff:      uint32(rkOff),
		RankLen:      uint32(rkLen),
		ShapeStart:   uint32(v.shapeStart),
		ShapeLen:     uint32(len(v.shapeData)),
		SummaryOff:   uint32(smOff),
		SummaryLen:   uint32(smLen),
		SummaryCount: uint32(v.summaryCount),
		StampBytes:   uint32(v.stampBytes),
		Stamped:      v.stamped,
		HasUnion:     v.hasUnion,
		KeyKind:      v.key.kind,
		KeyWidth:     v.key.width,
		KeyCount:     uint32(v.key.count),
		KeyDictCount: uint32(v.key.dictCount),
		KeyEncoded:   uint32(v.key.encoded),
		KeyDirOff:    uint32(kDirOff),
		KeyDirLen:    uint32(kDirLen),
		KeyDictOff:   uint32(kDictOff),
		KeyDictLen:   uint32(kDictLen),
		KeyDataOff:   uint32(kDataOff),
		KeyDataLen:   uint32(kDataLen),
	}
	if v.stamped {
		e.StampBase = v.stamps.base
		e.StampWallW = uint32(v.stamps.wallWidth)
		e.StampLogW = uint32(v.stamps.logicalWidth)
		e.StampIdxW = uint32(v.stamps.indexWidth)
		e.StampEntries = uint32(v.stamps.entries)
		e.StampWallOff = uint32(wOff)
		e.StampWallLen = uint32(wLen)
		e.StampLogOff = uint32(lOff)
		e.StampLogLen = uint32(lLen)
		e.StampIdxOff = uint32(iOff)
		e.StampIdxLen = uint32(iLen)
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
		if e := l.cache.stripeAt(l.frame); e != nil {
			e.mu.RLock()
			if e.Matches(epoch, toStoreFramePageHeader(header), len(payload), storeID, bucket) {
				var view CompactPrimaryStripeView
				materializeStripeHeaderInto(&e.StripeHeaderData, &view, payload, header, storeID, bucket)
				e.mu.RUnlock()
				return view, true
			}
			e.mu.RUnlock()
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
	} else if d, ok := buildCompactStripeHeaderData(epoch, payload, header, storeID, bucket, &v); ok {
		l.cache.keepStripe(l.frame, &d)
	}
	return v, true
}

func cachedCompactStripe(pageHeader PageHeader, payload []byte, storeID [16]byte, bucket BucketID, checked bool) (CompactPrimaryStripeView, bool) {
	pv, ok := primaryleaf.AdmittedCachedCompactPrimaryStripeChecked(toStoreFramePageHeader(pageHeader), payload, storeID, bucket, checked)
	if !ok {
		return CompactPrimaryStripeView{}, false
	}
	var out CompactPrimaryStripeView
	copyPrimaryLeafStripeView(&out, &pv, nil)
	return out, true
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

func copyPrimaryLeafStripeView(dst *CompactPrimaryStripeView, pv *primaryleaf.CompactPrimaryStripeView, dict *TableDict) {
	k := pv.KeyStream()
	sv := pv.Stamps()
	dst.header = pv.Header()
	dst.page = pv.Page()
	dst.payload = pv.Payload()
	dst.rows = pv.Rows()
	dst.shapeCount = pv.ShapeCount()
	dst.shapeWidth = pv.ShapeWidth()
	dst.key.kind = k.Kind()
	dst.key.width = k.Width()
	dst.key.count = int32(k.Count())
	dst.key.dictCount = int32(k.DictCount())
	dst.key.dictDir = k.DictDir()
	dst.key.dictData = k.DictData()
	dst.key.data = k.Data()
	dst.key.encoded = int32(k.Encoded())
	dst.slots = pv.ExplicitSlots()
	dst.overflow = pv.OverflowBitmap()
	dst.overflowRef = pv.OverflowRefs()
	dst.shapeCodes = pv.ShapeCodes()
	dst.rankTable = pv.RankTable()
	dst.shapeDir = pv.ShapeDir()
	dst.shapeData = pv.ShapeData()
	dst.shapeStart = pv.ShapeStart()
	dst.summaryRaw = pv.SummaryRaw()
	dst.summaryCount = pv.SummaryCount()
	dst.stamps.base = RowStamp(sv.Base())
	dst.stamps.wallWidth = uint8(sv.WallWidth())
	dst.stamps.logicalWidth = uint8(sv.LogicalWidth())
	dst.stamps.indexWidth = uint8(sv.IndexWidth())
	dst.stamps.entries = int32(sv.Entries())
	dst.stamps.walls = sv.Walls()
	dst.stamps.logicals = sv.Logicals()
	dst.stamps.indexes = sv.Indexes()
	dst.stamped = pv.HasStamps()
	dst.hasUnion = pv.HasUnion()
	dst.hasTableDict = pv.HasTableDict()
	dst.dict = dict
	dst.stampBytes = pv.StampBytes()
}

func decodeCompactStripeWithDict(payload []byte, pageHeader PageHeader, storeID [16]byte, bucket BucketID, bounds CommonPrimaryLeafBounds, validate, validateOverflowBounds, checked bool, dict *TableDict) (CompactPrimaryStripeView, error) {
	pv, err := primaryleaf.DecodeCompactStripeWithDictSummary(
		payload,
		toStoreFramePageHeader(pageHeader),
		storeID,
		bucket,
		bounds,
		validate,
		validateOverflowBounds,
		checked,
		dict.rawTableDict(),
		ValidIndexTermKey,
	)
	if err != nil {
		return CompactPrimaryStripeView{}, mapPrimaryLeafErr(err)
	}
	var out CompactPrimaryStripeView
	copyPrimaryLeafStripeView(&out, &pv, dict)
	return out, nil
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

func (v *CompactPrimaryStripeView) cpShapeGeometry() compactprimary.StripeShapeGeometry {
	return compactprimary.StripeShapeGeometry{
		Rows:       v.rows,
		ShapeCount: v.shapeCount,
		ShapeWidth: v.shapeWidth,
		ShapeCodes: v.shapeCodes,
		RankTable:  v.rankTable,
		Overflow:   v.overflow,
	}
}

func validateTemplateEnds(holes int, ends, static []byte) bool {
	return compactprimary.ValidateTemplateEnds(holes, ends, static)
}

func (v *CompactPrimaryStripeView) shapeEntry(shape int) (compactPrimaryShapeView, bool) {
	raw, ok := v.shapeRawSlice(shape)
	if !ok {
		return compactPrimaryShapeView{}, false
	}
	entry, ok := compactprimary.OpenShapeEntry(raw, v.dict.rawTableDict(), v.hasTableDict)
	if !ok {
		return compactPrimaryShapeView{}, false
	}
	return compactPrimaryShapeView{
		rows: entry.Rows,
		template: compactPrimaryTemplateView{
			raw:    entry.Template.Raw,
			holes:  entry.Template.Holes,
			ends:   entry.Template.Ends,
			static: entry.Template.Static,
		},
		streamRaw: entry.StreamRaw,
		dict:      v.dict,
	}, true
}

func (v *CompactPrimaryStripeView) rowShape(row int) int {
	if v == nil {
		return -1
	}
	g := v.cpShapeGeometry()
	return g.RowShape(row)
}

func (v *CompactPrimaryStripeView) shapeOrdinal(row, shape int) int {
	g := v.cpShapeGeometry()
	return g.ShapeOrdinal(row, shape)
}

// compactCountTwoBitShapePrefix counts one shape in a prefix that starts at a
// 64-row restart boundary.
func compactCountTwoBitShapePrefix(
	codes []byte,
	startRow, count, shape int,
) int {
	return compactprimary.CountTwoBitShapePrefix(codes, startRow, count, shape)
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

func (v *CompactPrimaryStripeView) ExplicitSlots() []byte {
	if v == nil {
		return nil
	}
	return v.slots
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

func (v *CompactPrimaryStripeView) FirstRankFrom(key []byte) int {
	if v == nil {
		return 0
	}
	k := v.cpKeyIndex()
	return k.FirstRankFrom(key)
}

// SeekKey returns the rank that key has among the rows, or would have, and
// whether it is there.
func (v *CompactPrimaryStripeView) SeekKey(key []byte) (rank int, found bool) {
	if v == nil {
		return 0, false
	}
	k := v.cpKeyIndex()
	return k.SeekKey(key)
}

func (v *CompactPrimaryStripeView) FindKey(key []byte) (int, bool) {
	if v == nil {
		return 0, false
	}
	k := v.cpKeyIndex()
	return k.FindKey(key)
}

func (v *CompactPrimaryStripeView) frontLowerBound(key []byte) (int, bool) {
	return v.frontLowerBoundFast(key, nil)
}

func (v *CompactPrimaryStripeView) findAlphabetKey(key []byte) (int, bool) {
	if rank, found, handled := v.findAlphabetKeyFast(key, nil); handled {
		return rank, found
	}
	return v.findRestartKey(key)
}

func (v *CompactPrimaryStripeView) findRestartKey(key []byte) (int, bool) {
	k := v.cpKeyIndex()
	return k.FindRestartKey(key)
}

func (v *CompactPrimaryStripeView) cpKeyIndex() compactprimary.KeyIndex {
	return compactprimary.KeyIndex{
		Key:  v.key.toCodec(),
		Rows: v.rows,
	}
}

func (v *CompactPrimaryStripeView) FindKeyPoint(key []byte) (int, bool) {
	return v.FindKeyPointScratch(key, nil)
}

func (v *CompactPrimaryStripeView) FindKeyPointScratch(key []byte, sc *CompactPointScratch) (int, bool) {
	if v == nil || v.rows == 0 {
		return 0, false
	}
	k := v.cpKeyIndex()
	var cpScratch *compactprimary.PointLookupScratch
	if sc != nil {
		cpScratch = &sc.lookup
	}
	return k.FindKeyPointScratch(key, cpScratch)
}

func (v *CompactPrimaryStripeView) frontLowerBoundFast(key []byte, sc *CompactPointScratch) (int, bool) {
	k := v.cpKeyIndex()
	var cpScratch *compactprimary.PointLookupScratch
	if sc != nil {
		cpScratch = &sc.lookup
	}
	return k.FrontLowerBoundFast(key, cpScratch)
}

func (v *CompactPrimaryStripeView) findAlphabetKeyFast(key []byte, sc *CompactPointScratch) (rank int, found bool, handled bool) {
	k := v.cpKeyIndex()
	var cpScratch *compactprimary.PointLookupScratch
	if sc != nil {
		cpScratch = &sc.lookup
	}
	return k.FindAlphabetKeyFast(key, cpScratch)
}
