package storeio

import (
	"encoding/binary"
	"fmt"
)

// CommonPrimaryUnifiedLeafView is the borrowed, allocation-free read view over
// one class-5 leaf. env is the succinct envelope view constructed at the wide
// slot geometry with its heap start advanced past the unified sections, so
// every slot lookup, rank walk, and boundary select is the proven envelope
// machinery verbatim; the unified fields resolve templates and dictionary
// entries for the row-body splice.
type CommonPrimaryUnifiedLeafView struct {
	env             CommonPrimaryLeafView
	templateCount   int
	dictionaryCount int
	templateDir     int
	templateData    int
	dictionaryDir   int
	dictionaryData  int
	heapStart       int
	trivialBytes    int
}

// unifiedSectionOffsets derives the section offsets from an already
// bounds-checked unified header. It fails when any section falls outside the
// payload or the arithmetic is inconsistent.
func unifiedSectionOffsets(
	payload []byte, unifiedStart int,
) (v CommonPrimaryUnifiedLeafView, ok bool) {
	if unifiedStart <= 0 ||
		unifiedStart+commonPrimaryUnifiedHeaderBytes > len(payload) {
		return v, false
	}
	templateCount := int(binary.LittleEndian.Uint16(payload[unifiedStart:]))
	dictionaryCount := int(binary.LittleEndian.Uint16(payload[unifiedStart+2:]))
	templateBytes := int(binary.LittleEndian.Uint32(payload[unifiedStart+4:]))
	dictionaryBytes := int(binary.LittleEndian.Uint32(payload[unifiedStart+8:]))
	trivialBytes := int(binary.LittleEndian.Uint32(payload[unifiedStart+12:]))
	if templateCount > unifiedMaxTemplates ||
		dictionaryCount > unifiedTokenDictLimit ||
		trivialBytes < commonPrimaryUnifiedHeaderBytes ||
		templateBytes < 4*templateCount || dictionaryBytes < 4*dictionaryCount ||
		templateBytes > len(payload) || dictionaryBytes > len(payload) {
		return v, false
	}
	v.templateCount = templateCount
	v.dictionaryCount = dictionaryCount
	v.templateDir = unifiedStart + commonPrimaryUnifiedHeaderBytes
	v.templateData = v.templateDir + 4*templateCount
	v.dictionaryDir = v.templateDir + templateBytes
	v.dictionaryData = v.dictionaryDir + 4*dictionaryCount
	v.heapStart = v.dictionaryDir + dictionaryBytes
	v.trivialBytes = trivialBytes
	if v.heapStart > len(payload) {
		return v, false
	}
	return v, true
}

// OpenCommonPrimaryUnifiedLeaf validates common framing, the selecting
// PageRef, the full envelope (slots, ranks, stash directory, key lengths,
// lexical order, boundaries, checkpoints, overflow refs), and every unified
// section — template directory and entries, dictionary directory, and each
// row body's complete token walk. Every section is independently fail-closed:
// a violation anywhere rejects the leaf.
func OpenCommonPrimaryUnifiedLeaf(
	src []byte,
	seed [16]byte,
	bucket BucketID,
	expected PageRef,
	selectingGeneration uint64,
	bounds CommonPrimaryLeafBounds,
) (CommonPrimaryUnifiedLeafView, error) {
	if seed == ([16]byte{}) ||
		!commonPrimaryLeafValidateExpectedRef(
			expected, bucket, selectingGeneration, bounds,
		) {
		return CommonPrimaryUnifiedLeafView{}, fmt.Errorf(
			"%w: selector", ErrCommonPrimaryLeafCorrupt,
		)
	}
	pageHeader, payload, err := OpenPage(src)
	if err != nil {
		return CommonPrimaryUnifiedLeafView{}, fmt.Errorf(
			"%w: %w", ErrCommonPrimaryLeafCorrupt, err,
		)
	}
	logicalID, _ := CommonPrimaryLeafLogicalID(bucket)
	if len(payload) < commonPrimaryLeafPayloadHeader ||
		payload[2]&0x7f != byte(CommonPrimaryLeafUnified) ||
		len(src) < int(pageHeader.PageSize) ||
		pageHeader.LogicalID != logicalID ||
		pageHeader.LogicalID != expected.LogicalID ||
		pageHeader.Generation != expected.Generation ||
		pageHeader.PageSize != expected.Length ||
		pageHeader.Kind != expected.Kind {
		return CommonPrimaryUnifiedLeafView{}, fmt.Errorf(
			"%w: common identity or unified header", ErrCommonPrimaryLeafCorrupt,
		)
	}
	count := 0
	if payload[2]&0x80 == 0 {
		count = int(payload[0]) + 1
	} else if payload[0] != 0 {
		return CommonPrimaryUnifiedLeafView{}, fmt.Errorf(
			"%w: unified empty count encoding", ErrCommonPrimaryLeafCorrupt,
		)
	}
	stashCount := int(payload[1])
	layout := commonPrimaryLeafLayoutFor(
		CommonPrimaryLeafWide, count, int(pageHeader.PageSize),
	)
	if layout.heapStart == 0 ||
		stashCount > CommonPrimaryLeafWideSlots-CommonPrimaryLeafNormalSlots {
		return CommonPrimaryUnifiedLeafView{}, fmt.Errorf(
			"%w: unified layout", ErrCommonPrimaryLeafCorrupt,
		)
	}
	view, ok := unifiedSectionOffsets(payload, layout.heapStart)
	if !ok {
		return CommonPrimaryUnifiedLeafView{}, fmt.Errorf(
			"%w: unified sections", ErrCommonPrimaryLeafCorrupt,
		)
	}
	// The envelope validator checks the terminal boundary against
	// layout.heapStart, which for class 5 is the record heap after the unified
	// sections — patch it before handing the layout to the envelope machinery.
	layout.heapStart = view.heapStart
	view.env = CommonPrimaryLeafView{
		header: CommonPrimaryLeafHeader{
			StoreID: pageHeader.StoreID, Generation: pageHeader.Generation,
			Bucket: bucket, PageSize: pageHeader.PageSize,
		},
		// The envelope machinery keys its slot arithmetic on the class field;
		// the unified class shares the wide slot geometry exactly.
		class: CommonPrimaryLeafWide, seed: seed,
		page:    src[:int(pageHeader.PageSize):int(pageHeader.PageSize)],
		payload: payload, count: uint16(count), stashCount: uint8(stashCount),
		layout: layout, bounds: bounds,
	}
	if err := view.env.validate(logicalID); err != nil {
		return CommonPrimaryUnifiedLeafView{}, err
	}
	if err := view.validateSections(); err != nil {
		return CommonPrimaryUnifiedLeafView{}, err
	}
	return view, nil
}

// AdmittedCommonPrimaryUnifiedLeaf reconstructs a class-5 leaf whose framing
// and sections were already fully validated by PageCache admission. It only
// re-derives offsets (never trusting them past arithmetic bounds) and
// allocates nothing; calling it on arbitrary bytes is invalid.
func AdmittedCommonPrimaryUnifiedLeaf(
	src []byte,
	seed [16]byte,
	bucket BucketID,
	bounds CommonPrimaryLeafBounds,
) (CommonPrimaryUnifiedLeafView, bool) {
	pageHeader, ok := decodePageHeader(src)
	if !ok {
		return CommonPrimaryUnifiedLeafView{}, false
	}
	payloadEnd := PageHeaderSize + int(pageHeader.PayloadLength)
	if int(pageHeader.PageSize) > len(src) ||
		payloadEnd > len(src) ||
		int(pageHeader.PayloadLength) < commonPrimaryLeafPayloadHeader {
		return CommonPrimaryUnifiedLeafView{}, false
	}
	payload := src[PageHeaderSize:payloadEnd:payloadEnd]
	if payload[2]&0x7f != byte(CommonPrimaryLeafUnified) {
		return CommonPrimaryUnifiedLeafView{}, false
	}
	count := 0
	if payload[2]&0x80 == 0 {
		count = int(payload[0]) + 1
	}
	layout := commonPrimaryLeafLayoutFor(
		CommonPrimaryLeafWide, count, int(pageHeader.PageSize),
	)
	if layout.heapStart == 0 {
		return CommonPrimaryUnifiedLeafView{}, false
	}
	view, ok := unifiedSectionOffsets(payload, layout.heapStart)
	if !ok {
		return CommonPrimaryUnifiedLeafView{}, false
	}
	layout.heapStart = view.heapStart
	view.env = CommonPrimaryLeafView{
		header: CommonPrimaryLeafHeader{
			StoreID: pageHeader.StoreID, Generation: pageHeader.Generation,
			Bucket: bucket, PageSize: pageHeader.PageSize,
		},
		class: CommonPrimaryLeafWide, seed: seed,
		page:    src[:int(pageHeader.PageSize):int(pageHeader.PageSize)],
		payload: payload, count: uint16(count), stashCount: payload[1],
		layout: layout, bounds: bounds,
	}
	return view, true
}

// unifiedTemplateView resolves one template entry: hole count, the cumulative
// static-segment end table, and the static bytes.
type unifiedTemplateView struct {
	holes  int
	ends   []byte
	static []byte
}

func (v *CommonPrimaryUnifiedLeafView) templateEntry(id int) (unifiedTemplateView, bool) {
	if id < 0 || id >= v.templateCount {
		return unifiedTemplateView{}, false
	}
	payload := v.env.payload
	previous := uint32(0)
	if id != 0 {
		previous = binary.LittleEndian.Uint32(payload[v.templateDir+(id-1)*4:])
	}
	end := binary.LittleEndian.Uint32(payload[v.templateDir+id*4:])
	if end <= previous || uint64(end) > uint64(v.dictionaryDir-v.templateData) {
		return unifiedTemplateView{}, false
	}
	entry := payload[v.templateData+int(previous) : v.templateData+int(end)]
	if len(entry) < 8 || entry[2] != 0 || entry[3] != 0 {
		return unifiedTemplateView{}, false
	}
	holes := int(binary.LittleEndian.Uint16(entry[0:2]))
	staticBytes := int(binary.LittleEndian.Uint32(entry[4:8]))
	endsBytes := (holes + 1) * 4
	if 8+endsBytes > len(entry) || staticBytes != len(entry)-8-endsBytes {
		return unifiedTemplateView{}, false
	}
	return unifiedTemplateView{
		holes: holes, ends: entry[8 : 8+endsBytes], static: entry[8+endsBytes:],
	}, true
}

func (v *CommonPrimaryUnifiedLeafView) dictionaryEntry(id int) ([]byte, bool) {
	if id < 0 || id >= v.dictionaryCount {
		return nil, false
	}
	payload := v.env.payload
	previous := uint32(0)
	if id != 0 {
		previous = binary.LittleEndian.Uint32(payload[v.dictionaryDir+(id-1)*4:])
	}
	end := binary.LittleEndian.Uint32(payload[v.dictionaryDir+id*4:])
	if end <= previous || uint64(end) > uint64(v.heapStart-v.dictionaryData) {
		return nil, false
	}
	at := v.dictionaryData
	return payload[at+int(previous) : at+int(end) : at+int(end)], true
}

// admittedTemplateEntry is the PageCache-admitted counterpart of
// templateEntry. OpenCommonPrimaryUnifiedLeaf already proved the directory,
// entry header, hole table, and static byte bounds before the frame became
// reader-visible, so a lease over that immutable frame does not need to repeat
// those branches for every row it renders.
func (v *CommonPrimaryUnifiedLeafView) admittedTemplateEntry(id int) unifiedTemplateView {
	payload := v.env.payload
	previous := uint32(0)
	if id != 0 {
		previous = binary.LittleEndian.Uint32(payload[v.templateDir+(id-1)*4:])
	}
	end := binary.LittleEndian.Uint32(payload[v.templateDir+id*4:])
	entry := payload[v.templateData+int(previous) : v.templateData+int(end)]
	holes := int(binary.LittleEndian.Uint16(entry[0:2]))
	endsBytes := (holes + 1) * 4
	return unifiedTemplateView{
		holes: holes, ends: entry[8 : 8+endsBytes], static: entry[8+endsBytes:],
	}
}

// admittedDictionaryEntry is the PageCache-admitted counterpart of
// dictionaryEntry. The id and cumulative directory were validated together
// with every row token at frame admission.
func (v *CommonPrimaryUnifiedLeafView) admittedDictionaryEntry(id int) []byte {
	payload := v.env.payload
	previous := uint32(0)
	if id != 0 {
		previous = binary.LittleEndian.Uint32(payload[v.dictionaryDir+(id-1)*4:])
	}
	end := binary.LittleEndian.Uint32(payload[v.dictionaryDir+id*4:])
	at := v.dictionaryData
	return payload[at+int(previous) : at+int(end) : at+int(end)]
}

// validateSections proves every unified section independently: the template
// directory and each entry's segment table, the dictionary directory, and —
// per row — the body classification and a complete bounds-checked token walk
// that must consume the body exactly. Every violation fails closed.
func (v *CommonPrimaryUnifiedLeafView) validateSections() error {
	corrupt := func(what string) error {
		return fmt.Errorf("%w: unified %s", ErrCommonPrimaryLeafCorrupt, what)
	}
	previous := uint32(0)
	for id := 0; id < v.templateCount; id++ {
		entry, ok := v.templateEntry(id)
		if !ok {
			return corrupt("template entry")
		}
		segPrevious := uint32(0)
		for segment := 0; segment <= entry.holes; segment++ {
			end := binary.LittleEndian.Uint32(entry.ends[segment*4:])
			if end < segPrevious || int(end) > len(entry.static) {
				return corrupt("template segment table")
			}
			segPrevious = end
		}
		if int(segPrevious) != len(entry.static) {
			return corrupt("template static length")
		}
		end := binary.LittleEndian.Uint32(v.env.payload[v.templateDir+id*4:])
		if end <= previous {
			return corrupt("template directory order")
		}
		previous = end
	}
	if v.templateCount != 0 &&
		v.templateData+int(previous) != v.dictionaryDir {
		return corrupt("template section length")
	}
	if v.templateCount == 0 && v.templateData != v.dictionaryDir {
		return corrupt("empty template section length")
	}
	previous = 0
	for id := 0; id < v.dictionaryCount; id++ {
		if _, ok := v.dictionaryEntry(id); !ok {
			return corrupt("dictionary entry")
		}
		end := binary.LittleEndian.Uint32(v.env.payload[v.dictionaryDir+id*4:])
		if end <= previous {
			return corrupt("dictionary directory order")
		}
		previous = end
	}
	if v.dictionaryData+int(previous) != v.heapStart {
		return corrupt("dictionary section length")
	}
	trivialBytes := commonPrimaryUnifiedHeaderBytes
	for rank := 0; rank < v.env.Len(); rank++ {
		key, valueStart, end, ok := v.env.keyBounds(rank)
		if !ok {
			return corrupt("row bounds")
		}
		trivialBytes += len(key)
		if len(key) >= commonPrimaryLeafEscapeLength {
			trivialBytes++
		}
		if v.env.rankOverflow(rank) {
			trivialBytes += CommonPrimaryLeafOverflowBytes
			continue // the envelope validator already proved the PageRef
		}
		body := v.env.payload[valueStart:end]
		if len(body) == 0 {
			return corrupt("empty row body")
		}
		if body[0] == unifiedRowTrivial {
			if len(body) < 2 {
				return corrupt("trivial row body")
			}
			trivialBytes += len(body)
			continue
		}
		entry, ok := v.templateEntry(int(body[0]))
		if !ok {
			return corrupt("row template id")
		}
		renderBytes, valid := v.tokenStreamRenderBytes(
			body[1:], entry.holes,
		)
		if !valid {
			return corrupt("row token stream")
		}
		trivialBytes += 1 + len(entry.static) + renderBytes
	}
	if trivialBytes != v.trivialBytes ||
		!CommonPrimaryUnifiedTrivialFits(v.env.Len(), trivialBytes) {
		return corrupt("trivial content length")
	}
	return nil
}

// tokenStreamRenderBytes walks the hole tokens over body and reports their
// exact canonical render length while proving bounds and exact termination.
func (v *CommonPrimaryUnifiedLeafView) tokenStreamRenderBytes(
	body []byte, holes int,
) (int, bool) {
	cursor := 0
	renderBytes := 0
	for range holes {
		if cursor >= len(body) {
			return 0, false
		}
		tag := body[cursor]
		cursor++
		switch {
		case tag < unifiedTokenDictLimit:
			if int(tag) >= v.dictionaryCount {
				return 0, false
			}
			entry, ok := v.dictionaryEntry(int(tag))
			if !ok {
				return 0, false
			}
			renderBytes += len(entry)
		case tag >= unifiedTokenShortBase && tag < unifiedTokenShortBase+unifiedTokenShortMax:
			length := int(tag-unifiedTokenShortBase) + 1
			if length > len(body)-cursor {
				return 0, false
			}
			cursor += length
			renderBytes += length
		case tag == unifiedTokenLongLiteral:
			length, n, ok := readUnifiedTokenUvarint(body[cursor:])
			if !ok || length == 0 || uint64(length) > uint64(len(body)-cursor-n) {
				return 0, false
			}
			cursor += n + int(length)
			renderBytes += int(length)
		case tag == unifiedTokenTrue, tag == unifiedTokenNull:
			renderBytes += 4
		case tag == unifiedTokenFalse:
			renderBytes += 5
		case tag == unifiedTokenInt:
			value, n := DecodeZigzagVarint(body[cursor:])
			if n == 0 {
				return 0, false
			}
			cursor += n
			var integer [24]byte
			renderBytes += len(AppendCanonicalInt(integer[:0], value))
		default:
			// 0xFD/0xFE unassigned; 0xFF never appears inside a token stream.
			return 0, false
		}
	}
	return renderBytes, cursor == len(body)
}

// Len returns the number of live rows.
func (v *CommonPrimaryUnifiedLeafView) Len() int {
	if v == nil {
		return 0
	}
	return v.env.Len()
}

// Header returns the leaf's stable identity.
func (v *CommonPrimaryUnifiedLeafView) Header() CommonPrimaryLeafHeader {
	if v == nil {
		return CommonPrimaryLeafHeader{}
	}
	return v.env.Header()
}

// RowAt returns the borrowed key at lexical rank.
func (v *CommonPrimaryUnifiedLeafView) RowAt(rank int) ([]byte, bool) {
	if v == nil {
		return nil, false
	}
	key, _, ok := v.env.keyAt(rank)
	return key, ok
}

// RowRawAt returns the borrowed key and raw row body at lexical rank;
// overflow reports whether the body is the encoded 32-byte chain descriptor
// rather than a templated/trivial body.
func (v *CommonPrimaryUnifiedLeafView) RowRawAt(rank int) (key, body []byte, overflow, ok bool) {
	if v == nil {
		return nil, nil, false, false
	}
	key, valueStart, end, ok := v.env.keyBounds(rank)
	if !ok || valueStart < 0 || end < valueStart || end > len(v.env.payload) {
		return nil, nil, false, false
	}
	return key, v.env.payload[valueStart:end:end], v.env.rankOverflow(rank), true
}

// AllRows returns a sequential iterator over the admitted leaf's borrowed raw
// rows. Inline bodies remain encoded for
// [CommonPrimaryUnifiedLeafView.AppendAdmittedRowBody]; overflow bodies are
// fixed-size chain descriptors. The iterator and every slice it yields borrow
// the page lease that admitted v and must not outlive it.
func (v *CommonPrimaryUnifiedLeafView) AllRows() CommonPrimaryLeafIterator {
	if v == nil {
		return CommonPrimaryLeafIterator{}
	}
	return v.env.AllRows()
}

// PostingSlots returns the stable posting slot for every lexical row rank.
// Callers that walk a whole leaf compute the directory inversion once and
// index the returned fixed array by rank.
func (v *CommonPrimaryUnifiedLeafView) PostingSlots() (
	[CommonPrimaryLeafWideSlots]uint8, bool,
) {
	if v == nil {
		return [CommonPrimaryLeafWideSlots]uint8{}, false
	}
	return v.env.rankSlots()
}

// AppendRowBody splices the canonical document a templated or trivial row
// body encodes onto dst: trivial rows are one memcpy, templated rows
// interleave the template's static segments with the token renders. It
// fails closed (dst unchanged, false) on any structural violation rather than
// emitting partial bytes, and never reads outside the admitted payload.
func (v *CommonPrimaryUnifiedLeafView) AppendRowBody(dst, body []byte) ([]byte, bool) {
	if v == nil || len(body) == 0 {
		return dst, false
	}
	if body[0] == unifiedRowTrivial {
		if len(body) < 2 {
			return dst, false
		}
		return append(dst, body[1:]...), true
	}
	entry, ok := v.templateEntry(int(body[0]))
	if !ok {
		return dst, false
	}
	start := len(dst)
	cursor := 1
	segPrevious := uint32(0)
	for hole := 0; hole < entry.holes; hole++ {
		segEnd := binary.LittleEndian.Uint32(entry.ends[hole*4:])
		if segEnd < segPrevious || int(segEnd) > len(entry.static) {
			return dst[:start], false
		}
		dst = append(dst, entry.static[segPrevious:segEnd]...)
		segPrevious = segEnd
		if cursor >= len(body) {
			return dst[:start], false
		}
		tag := body[cursor]
		cursor++
		switch {
		case tag < unifiedTokenDictLimit:
			value, found := v.dictionaryEntry(int(tag))
			if !found {
				return dst[:start], false
			}
			dst = append(dst, value...)
		case tag >= unifiedTokenShortBase && tag < unifiedTokenShortBase+unifiedTokenShortMax:
			length := int(tag-unifiedTokenShortBase) + 1
			if length > len(body)-cursor {
				return dst[:start], false
			}
			dst = append(dst, body[cursor:cursor+length]...)
			cursor += length
		case tag == unifiedTokenLongLiteral:
			length, n, okLength := readUnifiedTokenUvarint(body[cursor:])
			if !okLength || uint64(length) > uint64(len(body)-cursor-n) {
				return dst[:start], false
			}
			cursor += n
			dst = append(dst, body[cursor:cursor+int(length)]...)
			cursor += int(length)
		case tag == unifiedTokenTrue:
			dst = append(dst, "true"...)
		case tag == unifiedTokenFalse:
			dst = append(dst, "false"...)
		case tag == unifiedTokenNull:
			dst = append(dst, "null"...)
		case tag == unifiedTokenInt:
			value, n := DecodeZigzagVarint(body[cursor:])
			if n == 0 {
				return dst[:start], false
			}
			cursor += n
			// Regeneration is byte-identical for every admitted spelling, as
			// pinned by the canonical-integer differential tests.
			dst = AppendCanonicalInt(dst, value)
		default:
			return dst[:start], false
		}
	}
	if cursor != len(body) {
		return dst[:start], false
	}
	return append(dst, entry.static[segPrevious:]...), true
}

// AppendAdmittedRowBody is the zero-allocation render path for a row body
// borrowed from this view's admitted envelope. PageCache admission has already
// performed AppendRowBody's complete structural walk: template ids, segment
// ends, dictionary ids, literal lengths, varints, and exact token-stream
// termination. A page lease keeps those immutable bytes stable for the call.
//
// Keeping the checked AppendRowBody entry is important for arbitrary-byte
// tests, verification, and defensive callers. Store read cursors use this
// admitted entry so whole-document reads do not repay the corruption proof for
// every row.
func (v *CommonPrimaryUnifiedLeafView) AppendAdmittedRowBody(dst, body []byte) []byte {
	if body[0] == unifiedRowTrivial {
		return append(dst, body[1:]...)
	}
	entry := v.admittedTemplateEntry(int(body[0]))
	cursor := 1
	segPrevious := 0
	for hole := 0; hole < entry.holes; hole++ {
		segEnd := int(binary.LittleEndian.Uint32(entry.ends[hole*4:]))
		dst = append(dst, entry.static[segPrevious:segEnd]...)
		segPrevious = segEnd
		tag := body[cursor]
		cursor++
		switch {
		case tag < unifiedTokenDictLimit:
			dst = append(dst, v.admittedDictionaryEntry(int(tag))...)
		case tag >= unifiedTokenShortBase && tag < unifiedTokenShortBase+unifiedTokenShortMax:
			length := int(tag-unifiedTokenShortBase) + 1
			dst = append(dst, body[cursor:cursor+length]...)
			cursor += length
		case tag == unifiedTokenLongLiteral:
			length, n, _ := readUnifiedTokenUvarint(body[cursor:])
			cursor += n
			dst = append(dst, body[cursor:cursor+int(length)]...)
			cursor += int(length)
		case tag == unifiedTokenTrue:
			dst = append(dst, "true"...)
		case tag == unifiedTokenFalse:
			dst = append(dst, "false"...)
		case tag == unifiedTokenNull:
			dst = append(dst, "null"...)
		case tag == unifiedTokenInt:
			value, n := DecodeZigzagVarint(body[cursor:])
			cursor += n
			dst = AppendCanonicalInt(dst, value)
		}
	}
	return append(dst, entry.static[segPrevious:]...)
}

// AppendRawRank splices the canonical document at lexical rank onto dst. It
// reports false for overflow rows (whose canonical bytes live in the chain)
// and on structural corruption.
func (v *CommonPrimaryUnifiedLeafView) AppendRawRank(dst []byte, rank int) ([]byte, bool) {
	_, body, overflow, ok := v.RowRawAt(rank)
	if !ok || overflow {
		return dst, false
	}
	return v.AppendRowBody(dst, body)
}

// RankAtSlot resolves one admitted stable slot to its lexical base rank.
// Overlay scans use it once per final edit; ordinary row iteration should keep
// using AllRows rather than inverting the slot directory per row.
func (v *CommonPrimaryUnifiedLeafView) RankAtSlot(slot uint8) (int, bool) {
	if v == nil {
		return 0, false
	}
	return v.env.slotRank(slot)
}

// ChooseInsertSlotHashed returns the stable slot a new row may claim while
// preserving every slot already present in the durable envelope and every bit
// set in additional. additional represents overlay-native inserts that are not
// in the durable envelope yet.
func (v *CommonPrimaryUnifiedLeafView) ChooseInsertSlotHashed(
	hash uint64, additional [4]uint64,
) (uint8, bool) {
	if v == nil || v.env.class != CommonPrimaryLeafWide {
		return 0, false
	}
	occupied := func(slot uint8) bool {
		return additional[slot>>6]&(uint64(1)<<uint(slot&63)) != 0
	}
	first, second := commonPrimaryLeafGroups(hash)
	groups := [2]uint8{first, second}
	homes := [2]uint8{
		uint8(hash>>16) & (commonPrimaryLeafGroupSize - 1),
		uint8(hash>>20) & (commonPrimaryLeafGroupSize - 1),
	}
	for groupIndex := range 2 {
		base := groups[groupIndex] * commonPrimaryLeafGroupSize
		for ordinal := range uint8(commonPrimaryLeafGroupSize) {
			slot := base + (homes[groupIndex]+ordinal)&
				(commonPrimaryLeafGroupSize-1)
			if v.env.payload[v.env.layout.controlStart+int(slot)] == 0 &&
				!occupied(slot) {
				return slot, true
			}
		}
	}
	mask := v.env.stashMask()
	for stash := 0; stash < v.env.class.stashSlots(); stash++ {
		slot := uint8(CommonPrimaryLeafNormalSlots + stash)
		if mask&(uint64(1)<<uint(stash)) == 0 && !occupied(slot) {
			return slot, true
		}
	}
	return 0, false
}

// FirstRankFrom returns the first lexical rank whose key is >= lower (0 for
// an empty lower), for ordered scans.
func (v *CommonPrimaryUnifiedLeafView) FirstRankFrom(lower []byte) int {
	if v == nil || len(lower) == 0 {
		return 0
	}
	return v.env.LowerBound(lower)
}

// renderRecordsInto borrows the key from the leaf and decodes each
// body once. The fixed workspace must fit every inline body together.
func (v *CommonPrimaryUnifiedLeafView) renderRecordsInto(
	s *PrimaryLeafMutationScratch,
) error {
	if v == nil || !s.reset(v.env.Len()) {
		return ErrCommonPrimaryLeafCorrupt
	}
	n := v.env.Len()
	slots, slotsOK := v.env.rankSlots()
	if !slotsOK {
		return ErrCommonPrimaryLeafCorrupt
	}
	for rank := 0; rank < n; rank++ {
		key, body, overflow, ok := v.RowRawAt(rank)
		if !ok {
			return ErrCommonPrimaryLeafCorrupt
		}
		var value CommonPrimaryLeafValue
		if overflow {
			value.Overflow = decodePageRef(body)
		} else {
			start := len(s.heap)
			out := v.AppendAdmittedRowBody(s.heap, body)
			if len(out) > cap(s.heap) {
				return ErrCommonPrimaryLeafCorrupt
			}
			s.heap = out
			value.Inline = out[start:len(out):len(out)]
		}
		s.records = append(s.records, CommonPrimaryLeafRecord{Slot: slots[rank], Key: key, Value: value})
	}
	return nil
}

// RenderRecordsWithScratch reconstructs the leaf's canonical row set into one
// retained mutation workspace. The returned records borrow both the admitted
// page (keys) and scratch (values) until the next scratch use.
func (v *CommonPrimaryUnifiedLeafView) RenderRecordsWithScratch(
	scratch *PrimaryLeafMutationScratch,
) ([]CommonPrimaryLeafRecord, error) {
	if err := v.renderRecordsInto(scratch); err != nil {
		return nil, err
	}
	return scratch.records, nil
}
