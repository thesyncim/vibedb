package storeio

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"unsafe"

	"github.com/thesyncim/vibedb/internal/crc32c"
)

const (
	// IndexTermLeafMaxBytes keeps every internal offset bounded to sixteen
	// bits. The codec is intentionally independent of today's physical page
	// size: a caller may place a leaf in one page or in a bounded extent.
	IndexTermLeafMaxBytes = 1<<16 - 1

	// Restarting every eight terms bounds an exact binary-search comparison to
	// eight suffix copies while retaining most adjacent-key prefix savings.
	IndexTermLeafRestartInterval = 8

	indexTermLeafHeaderBytes     = 32
	indexTermLeafDescriptorBytes = 12
	indexTermLeafDictionaryBytes = 8

	indexTermLeafVersion = byte(DevelopmentFormatVersion)

	indexTermLeafDirect1 = byte(iota)
	indexTermLeafDirectN
	indexTermLeafAdaptiveInline
	indexTermLeafAdaptiveDictionary
	indexTermLeafDirect1Contiguous
	indexTermLeafDirectN1Contiguous
	indexTermLeafDirectN2Contiguous
	indexTermLeafDirectN1SameChunk
	indexTermLeafDirect1SameRow
	indexTermLeafDirectN1SameMask

	indexTermLeafNoDirectBlock = byte(0xff)

	indexTermLeafFlagGlobalDirect1  = uint16(1)
	indexTermLeafFlagGlobalDirectN1 = uint16(2)
	indexTermLeafFlagGlobalDirectN2 = uint16(3)
	indexTermLeafFlagGlobalSameN1   = uint16(4)
	indexTermLeafFlagGlobalSameRow  = uint16(8)
	indexTermLeafFlagGlobalSameMask = uint16(16)
	indexTermLeafKnownFlags         = uint16(31)
)

var (
	indexTermLeafMagic              = [4]byte{'V', 'J', 'T', 'L'}
	indexTermLeafCRC                = crc32c.Table
	indexTermLeafNativeLittleEndian = func() bool {
		var b [2]byte
		binary.NativeEndian.PutUint16(b[:], 1)
		return b[0] == 1
	}()

	// ErrIndexTermLeafCorrupt reports a checksum-valid but structurally or
	// semantically invalid exact-term leaf as well as checksum damage.
	ErrIndexTermLeafCorrupt = errors.New("vibedb: corrupt exact-term index leaf")
)

// IndexTermLeafLiveLookup resolves the immutable stable-slot liveness tile
// that was used to build a posting. It is retained by an admitted leaf view;
// callers must therefore keep both the function and returned masks valid for
// the view's lifetime.
type IndexTermLeafLiveLookup func(tileID uint32) *[TermPostingTileChunks]uint64

// IndexTermLeafPosting is one already canonical adaptive posting supplied to
// the leaf builder. Component is empty for inline TermPosting records and is
// the exact content-addressed payload for manifest records. Live is required
// so the builder admits the TermPosting before selecting a leaf-local direct
// representation.
type IndexTermLeafPosting struct {
	Posting   TermPosting
	Component []byte
	Live      *[TermPostingTileChunks]uint64
	// Chunk0Bits/Chunk0Only let a builder that just derived Posting from a
	// single chunk-0 mask — the ordered primary graph's whole posting
	// universe (slots are uint8: tile = bucket<<2 | slot>>6, bit = slot&63)
	// — hand that mask straight back, skipping the per-posting payload
	// re-decode and codec re-selection OpenTermPosting would repeat on bytes
	// BuildTermPosting produced in the same call chain. Foreign postings (device
	// reads, other chunks) leave Chunk0Only false and keep the full admission; a
	// mismatched caller mask is still caught by the built leaf's own admission,
	// which re-validates every posting against liveness. The measured reason for
	// preserving this handoff lives in docs/performance.md.
	Chunk0Bits uint64
	Chunk0Only bool
}

// IndexTermLeafTerm groups all non-empty tile postings for one exact canonical
// scalar tuple. Terms must be strictly ordered by Key.Canonical. Postings must
// be strictly ordered by TileID.
type IndexTermLeafTerm struct {
	Key      IndexTermKeyRecord
	Postings []IndexTermLeafPosting
}

// IndexTermLeafView is a fully admitted immutable exact-term leaf. It borrows
// encoded and the liveness masks returned by live for its lifetime.
type IndexTermLeafView struct {
	encoded          []byte
	storeID          [16]byte
	live             IndexTermLeafLiveLookup
	termCount        uint16
	postingCount     uint16
	descriptorAt     uint16
	equalityAt       uint16
	equalitySlots    uint16
	keyAt            uint16
	postingAt        uint16
	dictionaryAt     uint16
	dictionaryN      uint16
	dictionaryDataAt uint16
	flags            uint16
	globalPayloadAt  uint16
	globalBase       uint32
	globalStride     uint8
	globalChunk      uint8
	globalRow        uint16
	globalMask       uint64
}

// IndexTermLeafMatch is the posting aggregate for one exact term. Its iterator
// starts directly at the term's first posting; equality never scans an
// unrelated posting.
type IndexTermLeafMatch struct {
	leaf  IndexTermLeafView
	first uint16
	count uint16
}

// IndexTermLeafIterator streams distinct exact terms in canonical order. Key
// borrows iterator-owned scratch and is valid until the next Next call.
type IndexTermLeafIterator struct {
	leaf        IndexTermLeafView
	next        uint16
	end         uint16
	prevLen     uint16
	densePrefix uint16
	denseMidLen uint16
	denseRadix  uint8
	haveKey     bool
	denseBitmap bool
	key         [IndexTermMaxKeyBytes]byte
}

// IndexTermLeafPostingIterator streams one exact term's tile postings.
type IndexTermLeafPostingIterator struct {
	leaf          IndexTermLeafView
	position      int
	remaining     uint16
	previousTile  uint32
	havePrevious  bool
	sequenceKind  byte
	sequenceTile  uint32
	sequenceChunk uint8
	sequenceRow   uint16
	sequenceMask  uint64
	haveBP        bool
	bp            bp128IterCursor
}

// IndexTermLeafAggregateIterator fuses tile-posting and mask traversal for
// equality probes. Direct1 returns after one trusted record decode and DirectN
// retains its remaining mask bytes in the cursor; neither constructs an
// intermediate posting view or TermPosting iterator.
type IndexTermLeafAggregateIterator struct {
	leaf          IndexTermLeafView
	position      int
	remaining     uint16
	previousTile  uint32
	havePrevious  bool
	pendingTile   uint32
	pending       []byte
	pendingAt     int
	adaptive      TermPostingIterator
	haveAdaptive  bool
	sequenceKind  byte
	sequenceTile  uint32
	sequenceChunk uint8
	sequenceRow   uint16
	sequenceMask  uint64
	haveBP        bool
	bp            bp128IterCursor
}

// IndexTermLeafPostingView is one trusted tile posting obtained from an
// admitted leaf. Direct encodings avoid reconstructing or validating a
// TermPosting on the hot path; adaptive encodings reuse TermPosting's iterator.
type IndexTermLeafPostingView struct {
	tileID      uint32
	rows        uint16
	kind        byte
	direct      []byte
	directChunk uint8
	directRow   uint16
	bpMask      TermPostingMask
	adaptive    TermPosting
	component   []byte
	live        *[TermPostingTileChunks]uint64
}

// IndexTermLeafMaskIterator streams ordered non-empty 64-row masks.
type IndexTermLeafMaskIterator struct {
	kind     byte
	direct   []byte
	position int
	one      TermPostingMask
	haveOne  bool
	adaptive TermPostingIterator
}

// IndexTermLeafDirectBlockView is a contiguous tile run whose postings all
// have the same direct physical shape.
type IndexTermLeafDirectBlockView struct {
	payload []byte
	base    uint32
	count   uint16
	kind    byte
	chunk   uint8
	row     uint16
	mask    uint64
}

// IndexTermLeafDirectBlockIterator stays separate from the adaptive union
// cursor so its fixed-format Next method remains small enough to inline.
type IndexTermLeafDirectBlockIterator struct {
	payload   []byte
	tile      uint32
	remaining uint16
	kind      byte
	chunk     uint8
	row       uint16
	mask      uint64
	second    bool
	haveBP    bool
	bp        bp128IterCursor
}

type indexTermLeafDerivedPosting struct {
	tileID uint32
	rows   uint16
	kind   byte
	codec  TermPostingCodec
	// Adaptive postings refer to the caller's validated input by ordinal.
	// The large direct posting slab stays pointer-free and can be reused
	// without a clearing pass. The leaf format bounds both counts to uint16.
	direct                  [2]TermPostingMask
	payloadHash             uint64
	inputTerm, inputPosting uint16
	payloadBytes            uint16
	dictionary              uint16
	directCount             uint8
}

type indexTermLeafDerivedTerm struct {
	key          []byte
	shared       uint16
	suffixAt     uint16
	firstPosting uint16
	postings     []indexTermLeafDerivedPosting
	directBlock  byte
}

type indexTermLeafDictionary struct {
	codec   TermPostingCodec
	rows    uint16
	payload []byte
}

type indexTermLeafDecodedPosting struct {
	kind       byte
	tileID     uint32
	rows       uint16
	codec      TermPostingCodec
	payload    []byte
	dictionary uint16
	direct     []byte
	next       int
}

// OpenIndexTermLeaf validates checksum, exact section layout, restart-front
// coding, canonical keys and ordering, posting order and adaptive codec,
// live-slot containment, and profitable deterministic dictionary selection.
// It allocates nothing on success.
func OpenIndexTermLeaf(
	encoded []byte,
	storeID [16]byte,
	live IndexTermLeafLiveLookup,
) (IndexTermLeafView, error) {
	return openIndexTermLeaf(encoded, storeID, live, true)
}

// OpenBuiltIndexTermLeaf opens a leaf that the caller has just encoded, whose
// bytes no other code has held. It checks the layout but not the checksum,
// the keys or the postings.
func OpenBuiltIndexTermLeaf(
	encoded []byte, storeID [16]byte, live IndexTermLeafLiveLookup,
) (IndexTermLeafView, error) {
	return openIndexTermLeaf(encoded, storeID, live, false)
}

func openIndexTermLeaf(
	encoded []byte, storeID [16]byte, live IndexTermLeafLiveLookup, admit bool,
) (IndexTermLeafView, error) {
	if len(encoded) >= indexTermLeafHeaderBytes && len(encoded) <= IndexTermLeafMaxBytes && string(encoded[:4]) == denseLeafMagic {
		return openDenseLeaf(encoded, storeID, live, admit)
	}
	if len(encoded) < indexTermLeafHeaderBytes ||
		len(encoded) > IndexTermLeafMaxBytes ||
		!bytes.Equal(encoded[0:4], indexTermLeafMagic[:]) ||
		encoded[4] != indexTermLeafVersion ||
		encoded[5] != IndexTermLeafRestartInterval ||
		binary.LittleEndian.Uint16(encoded[6:8])&^indexTermLeafKnownFlags != 0 ||
		int(binary.LittleEndian.Uint32(encoded[8:12])) != len(encoded) ||
		admit && binary.LittleEndian.Uint32(encoded[28:32]) != indexTermLeafChecksum(encoded) {
		return IndexTermLeafView{}, indexTermLeafCorrupt("header or checksum")
	}
	termCount := binary.LittleEndian.Uint16(encoded[12:14])
	postingCount := binary.LittleEndian.Uint16(encoded[14:16])
	descriptorAt := binary.LittleEndian.Uint16(encoded[16:18])
	keyAt := binary.LittleEndian.Uint16(encoded[18:20])
	postingAt := binary.LittleEndian.Uint16(encoded[20:22])
	dictionaryAt := binary.LittleEndian.Uint16(encoded[22:24])
	dictionaryN := binary.LittleEndian.Uint16(encoded[24:26])
	dictionaryDataAt := binary.LittleEndian.Uint16(encoded[26:28])
	flags := binary.LittleEndian.Uint16(encoded[6:8])
	equalityAt := uint32(descriptorAt) +
		uint32(termCount)*indexTermLeafDescriptorBytes
	equalitySlots := indexTermLeafEqualitySlots(int(termCount))
	if termCount == 0 || postingCount < termCount || live == nil ||
		descriptorAt != indexTermLeafHeaderBytes ||
		uint32(keyAt) != equalityAt+uint32(equalitySlots)*2 ||
		keyAt > postingAt || postingAt > dictionaryAt ||
		uint32(dictionaryDataAt) != uint32(dictionaryAt)+
			uint32(dictionaryN)*indexTermLeafDictionaryBytes ||
		int(dictionaryDataAt) > len(encoded) {
		return IndexTermLeafView{}, indexTermLeafCorrupt("section layout")
	}
	view := IndexTermLeafView{
		encoded: encoded, storeID: storeID, live: live, termCount: termCount,
		postingCount: postingCount, descriptorAt: descriptorAt,
		equalityAt: uint16(equalityAt), equalitySlots: uint16(equalitySlots),
		keyAt: keyAt, postingAt: postingAt, dictionaryAt: dictionaryAt,
		dictionaryN: dictionaryN, dictionaryDataAt: dictionaryDataAt,
		flags: flags,
	}
	if flags != 0 {
		if postingAt >= dictionaryAt {
			return IndexTermLeafView{}, indexTermLeafCorrupt(
				"global direct extent",
			)
		}
		base, n := canonicalTermPostingUvarint(
			encoded[int(postingAt)+1 : int(dictionaryAt)],
		)
		if n <= 0 || base > uint64(^uint32(0)) {
			return IndexTermLeafView{}, indexTermLeafCorrupt(
				"global direct base",
			)
		}
		view.globalPayloadAt = uint16(int(postingAt) + 1 + n)
		view.globalBase = uint32(base)
		view.globalStride = 2
		switch indexTermLeafGlobalDirectKind(flags) {
		case indexTermLeafDirectN1Contiguous:
			view.globalStride = 9
		case indexTermLeafDirectN2Contiguous:
			view.globalStride = 18
		case indexTermLeafDirectN1SameChunk:
			if view.globalPayloadAt >= dictionaryAt {
				return IndexTermLeafView{}, indexTermLeafCorrupt(
					"global direct chunk",
				)
			}
			view.globalChunk = encoded[view.globalPayloadAt]
			view.globalPayloadAt++
			padding := indexTermLeafAlign8Padding(int(view.globalPayloadAt))
			if int(view.globalPayloadAt)+padding > int(dictionaryAt) {
				return IndexTermLeafView{}, indexTermLeafCorrupt(
					"global direct alignment",
				)
			}
			view.globalPayloadAt += uint16(padding)
			view.globalStride = 8
		case indexTermLeafDirect1SameRow:
			if int(view.globalPayloadAt)+2 > int(dictionaryAt) {
				return IndexTermLeafView{}, indexTermLeafCorrupt(
					"global direct row",
				)
			}
			view.globalRow = binary.LittleEndian.Uint16(
				encoded[view.globalPayloadAt : view.globalPayloadAt+2],
			)
			view.globalStride = 0
		case indexTermLeafDirectN1SameMask:
			if int(view.globalPayloadAt)+9 > int(dictionaryAt) {
				return IndexTermLeafView{}, indexTermLeafCorrupt(
					"global direct mask",
				)
			}
			view.globalChunk = encoded[view.globalPayloadAt]
			view.globalMask = binary.LittleEndian.Uint64(
				encoded[view.globalPayloadAt+1 : view.globalPayloadAt+9],
			)
			view.globalStride = 0
		}
	}
	if !admit {
		return view, nil
	}
	if err := view.admitDictionaries(); err != nil {
		return IndexTermLeafView{}, err
	}
	if err := view.admitTermsAndPostings(); err != nil {
		return IndexTermLeafView{}, err
	}
	if err := view.admitEqualityTable(); err != nil {
		return IndexTermLeafView{}, err
	}
	if err := view.admitCanonicalDictionaryChoice(); err != nil {
		return IndexTermLeafView{}, err
	}
	return view, nil
}

// WithLive returns a copy of an already admitted view bound to a different
// liveness lookup. It re-validates nothing: the caller asserts that every
// posting in the leaf is still contained by the new lookup's masks at its
// generation. The spanned checkpoint fold carries untouched leaves across
// index epochs with exactly this call — an untouched leaf's terms received no
// records in the fold window, so no bit its postings reference was cleared
// (a delete or value move always records the affected term, dirtying its
// leaf), and the probe's per-mask liveness recheck still fails closed if the
// assertion is ever violated.
func (v IndexTermLeafView) WithLive(
	live IndexTermLeafLiveLookup,
) IndexTermLeafView {
	v.live = live
	return v
}

func (v IndexTermLeafView) Len() int           { return int(v.termCount) }
func (v IndexTermLeafView) PostingLen() int    { return int(v.postingCount) }
func (v IndexTermLeafView) DictionaryLen() int { return int(v.dictionaryN) }
func (v IndexTermLeafView) EncodedBytes() int  { return len(v.encoded) }

// FirstCanonical aliases the first term's restart key inside the admitted
// encoded image. Term 0 is always a restart, so the full canonical bytes live
// in the key stream. The leaf image is immutable after Open; callers must not
// mutate the returned slice.
func (v IndexTermLeafView) FirstCanonical() []byte {
	if v.termCount == 0 {
		return nil
	}
	if v.descriptorAt == 0 {
		return v.encoded[indexTermLeafHeaderBytes : indexTermLeafHeaderBytes+int(binary.LittleEndian.Uint16(v.encoded[8:]))]
	}
	record := v.descriptor(0)
	start := int(v.keyAt) + int(binary.LittleEndian.Uint16(record[0:2]))
	length := int(binary.LittleEndian.Uint16(record[4:6]))
	end := start + length
	if length == 0 || start < int(v.keyAt) || end > int(v.postingAt) || end > len(v.encoded) {
		return nil
	}
	return v.encoded[start:end]
}

// FirstPostingTile returns the first live posting tile of term 0.
func (v IndexTermLeafView) FirstPostingTile() (uint32, bool) {
	if v.termCount == 0 {
		return 0, false
	}
	it := v.matchAt(0).MaskIterator()
	tileID, _, more := it.Next()
	return tileID, more
}

func (b IndexTermLeafDirectBlockView) Len() int { return int(b.count) }

// SingletonRows exposes count little-endian uint16 row ids for a contiguous
// tile run. The byte slice borrows the admitted leaf.
func (b IndexTermLeafDirectBlockView) SingletonRows() (
	baseTile uint32,
	rows []byte,
	ok bool,
) {
	if b.kind != indexTermLeafDirect1Contiguous {
		return 0, nil, false
	}
	return b.base, b.payload, true
}

// SingletonRun exposes a repeated row shared by every tile in the contiguous
// run. This removes both per-posting row bytes and variable shifts in scans.
func (b IndexTermLeafDirectBlockView) SingletonRun() (
	baseTile uint32,
	row uint16,
	count int,
	ok bool,
) {
	if b.kind != indexTermLeafDirect1SameRow {
		return 0, 0, 0, false
	}
	return b.base, b.row, int(b.count), true
}

// OneMasks exposes count packed (chunk byte, little-endian uint64 mask)
// records for a contiguous tile run.
func (b IndexTermLeafDirectBlockView) OneMasks() (
	baseTile uint32,
	masks []byte,
	ok bool,
) {
	if b.kind != indexTermLeafDirectN1Contiguous {
		return 0, nil, false
	}
	return b.base, b.payload, true
}

// OneMaskBits exposes a shared chunk id and count contiguous little-endian
// uint64 masks. It is the scan-optimized global one-mask representation.
func (b IndexTermLeafDirectBlockView) OneMaskBits() (
	baseTile uint32,
	chunk uint8,
	masks []byte,
	ok bool,
) {
	if b.kind != indexTermLeafDirectN1SameChunk {
		return 0, 0, nil, false
	}
	return b.base, b.chunk, b.payload, true
}

// OneMaskRun exposes one repeated chunk/mask pair shared by every tile.
func (b IndexTermLeafDirectBlockView) OneMaskRun() (
	baseTile uint32,
	mask TermPostingMask,
	count int,
	ok bool,
) {
	if b.kind != indexTermLeafDirectN1SameMask {
		return 0, TermPostingMask{}, 0, false
	}
	return b.base, TermPostingMask{
		Chunk: b.chunk, Bits: b.mask,
	}, int(b.count), true
}

// OneMaskWords exposes the aligned mask column as native uint64 words on
// little-endian hosts. Callers that need portable encoded bytes can use
// OneMaskBits instead.
func (b IndexTermLeafDirectBlockView) OneMaskWords() (
	baseTile uint32,
	chunk uint8,
	masks []uint64,
	ok bool,
) {
	if b.kind != indexTermLeafDirectN1SameChunk ||
		!indexTermLeafNativeLittleEndian || len(b.payload)%8 != 0 {
		return 0, 0, nil, false
	}
	if len(b.payload) == 0 {
		return b.base, b.chunk, nil, true
	}
	pointer := unsafe.Pointer(&b.payload[0])
	if uintptr(pointer)%unsafe.Alignof(uint64(0)) != 0 {
		return 0, 0, nil, false
	}
	return b.base, b.chunk, unsafe.Slice(
		(*uint64)(pointer),
		len(b.payload)/8,
	), true
}

func (b IndexTermLeafDirectBlockView) Iterator() IndexTermLeafDirectBlockIterator {
	if isIndexTermLeafBP128Block(b.kind) {
		return IndexTermLeafDirectBlockIterator{
			payload: b.payload, tile: b.base, remaining: b.count, kind: b.kind,
			haveBP: true, bp: newBP128IterCursor(b.payload, 0, int(b.count)),
		}
	}
	return IndexTermLeafDirectBlockIterator{
		payload: b.payload, tile: b.base, remaining: b.count, kind: b.kind,
		chunk: b.chunk, row: b.row, mask: b.mask,
	}
}

func commonIndexTermLeafPrefix(left, right []byte) int {
	return compactCommonPrefix(left, right)
}

func putIndexTermLeafUvarint(dst []byte, value uint64) int {
	return putCompactUvarint(dst, value)
}

func indexTermLeafUvarintBytes(value uint64) int {
	return compactUvarintLen(value)
}

func indexTermLeafAlign8Padding(position int) int {
	return -position & 7
}

func indexTermLeafEqualitySlots(terms int) int {
	slots := 2
	for terms*4 > slots*3 {
		slots <<= 1
	}
	return slots
}

var indexTermLeafChecksumZero [4]byte

func indexTermLeafChecksum(encoded []byte) uint32 {
	checksum := crc32.Update(0, indexTermLeafCRC, encoded[:28])
	checksum = crc32.Update(checksum, indexTermLeafCRC, indexTermLeafChecksumZero[:])
	return crc32.Update(checksum, indexTermLeafCRC, encoded[32:])
}

func indexTermLeafCorrupt(what string) error {
	return fmt.Errorf("%w: %s", ErrIndexTermLeafCorrupt, what)
}
