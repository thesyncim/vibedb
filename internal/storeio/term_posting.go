package storeio

import (
	"crypto/sha256"
	"encoding/binary"
	"fmt"

	"github.com/thesyncim/vibecodec/termposting"
)

const (
	// TermPostingTileChunks and TermPostingTileRows define the stable universe
	// of one independently replaceable posting component. The tile preserves
	// the Store's 64-row chunk currency while bounding a dense representation
	// to 512 bytes.
	TermPostingTileChunks = termposting.TileChunks
	TermPostingTileRows   = termposting.TileRows

	// TermPostingInlineBytes is the maximum encoded payload owned directly by
	// a term leaf. Larger payloads are named by the leaf's manifest entry and
	// supplied to OpenTermPosting as one immutable content-addressed component.
	TermPostingInlineBytes     = termposting.InlineBytes
	TermPostingDenseBytes      = termposting.DenseBytes
	TermPostingMaxPayloadBytes = termposting.MaxPayloadBytes

	// These are packed-format accounting constants for comparison and layout
	// planning. An inline owner is tile/rows/codec/length plus its variable
	// bytes. A manifest entry additionally stores a 128-bit ComponentID plus
	// compact flags/reserved bytes around the bounded 16-bit component length.
	TermPostingInlineHeaderBytes  = termposting.InlineHeaderBytes
	TermPostingManifestEntryBytes = termposting.ManifestEntryBytes

	// termPostingComponentDomain binds content identities to this component
	// type and format version. A future incompatible payload cannot alias a
	// component admitted by this decoder even when its trailing bytes match.
	termPostingComponentDomain = "VJTP\x00"
)

// TermPostingCodec is the canonical physical encoding of one term in one
// 4,096-row tile. BuildTermPosting chooses the smallest encoded payload.
// Equal-size encodings use a fixed read-cost tie break.
type TermPostingCodec = termposting.Codec

const (
	TermPostingEmpty       = termposting.Empty
	TermPostingAllLive     = termposting.AllLive
	TermPostingDense       = termposting.Dense
	TermPostingRuns        = termposting.Runs
	TermPostingSparseMasks = termposting.SparseMasks
	TermPostingSparseRows  = termposting.SparseRows
)

// TermPostingPlacement says whether the term leaf owns the encoded bytes or
// owns a direct manifest entry for one immutable component.
type TermPostingPlacement = termposting.Placement

const (
	TermPostingInline   = termposting.Inline
	TermPostingManifest = termposting.Manifest
)

// TermPostingComponentID is a deterministic content identity.
type TermPostingComponentID = termposting.ComponentID

// TermPosting is the value stored by a term leaf for one tile.
type TermPosting = termposting.Posting

// TermPostingMask is one non-empty 64-row chunk relative to a posting tile.
type TermPostingMask = termposting.Mask

// TermPostingView is an admitted immutable posting.
type TermPostingView = termposting.View

// ErrTermPostingCorrupt reports an invalid or non-canonical term posting.
var ErrTermPostingCorrupt = termposting.ErrCorrupt

// BuildTermPosting constructs the one canonical representation for posting.
// posting must be a subset of live. When the selected payload fits inline,
// componentBytes is zero and dst is untouched. Otherwise exactly
// componentBytes bytes at the start of dst contain the immutable component.
// The successful path performs no allocation.
func BuildTermPosting(
	dst []byte,
	tileID uint32,
	posting, live *[TermPostingTileChunks]uint64,
) (TermPosting, int, error) {
	record, componentBytes, err := termposting.Build(dst, tileID, posting, live)
	if err != nil {
		return TermPosting{}, 0, fmt.Errorf("%w: %v", ErrInvalidWrite, err)
	}
	return record, componentBytes, nil
}

// OpenTermPosting validates placement, content identity, canonical codec,
// canonical varints/runs, row count, and live-slot containment once. It does
// not allocate and does not retain any temporary expanded bitmap.
func OpenTermPosting(
	posting TermPosting,
	component []byte,
	live *[TermPostingTileChunks]uint64,
) (TermPostingView, error) {
	return termposting.Open(posting, component, live)
}

// TermPostingIterator streams ordered non-empty chunk masks without
// allocation or expansion into an intermediate bitmap.
// Retained locally because vibecodec/termposting does not yet export a trusted
// iterator constructor for already-admitted leaf postings.
type TermPostingIterator struct {
	posting   TermPosting
	component []byte
	live      *[TermPostingTileChunks]uint64

	position    int
	chunk       int
	previousRow int
	pendingRow  int
	previousEnd int
	runStart    int
	runEnd      int
	haveRun     bool
}

// Next returns the next ordered non-empty chunk mask.
func (it *TermPostingIterator) Next() (TermPostingMask, bool) {
	if it == nil {
		return TermPostingMask{}, false
	}
	switch it.posting.Codec {
	case TermPostingEmpty:
		return TermPostingMask{}, false
	case TermPostingAllLive:
		for it.chunk++; it.chunk < TermPostingTileChunks; it.chunk++ {
			if mask := it.live[it.chunk]; mask != 0 {
				return TermPostingMask{Chunk: uint8(it.chunk), Bits: mask}, true
			}
		}
		return TermPostingMask{}, false
	case TermPostingDense:
		payload := it.payload()
		for it.chunk++; it.chunk < TermPostingTileChunks; it.chunk++ {
			start := it.chunk * 8
			if mask := binary.LittleEndian.Uint64(payload[start : start+8]); mask != 0 {
				return TermPostingMask{Chunk: uint8(it.chunk), Bits: mask}, true
			}
		}
		return TermPostingMask{}, false
	case TermPostingSparseMasks:
		return it.nextSparseMask()
	case TermPostingSparseRows:
		return it.nextSparseRowsMask()
	case TermPostingRuns:
		return it.nextRunsMask()
	default:
		return TermPostingMask{}, false
	}
}

func (it *TermPostingIterator) payload() []byte {
	if it.posting.Placement == TermPostingInline {
		n := int(it.posting.EncodedBytes)
		return it.posting.Inline[:n:n]
	}
	return it.component
}

func (it *TermPostingIterator) nextSparseMask() (TermPostingMask, bool) {
	payload := it.payload()
	if it.position >= len(payload) {
		return TermPostingMask{}, false
	}
	token, n := trustedTermPostingUvarint(payload[it.position:])
	it.position += n
	var delta, mask uint64
	if token&1 == 0 {
		delta = token >> 7
		mask = uint64(1) << ((token >> 1) & 63)
	} else {
		delta = token >> 1
		mask = binary.LittleEndian.Uint64(payload[it.position : it.position+8])
		it.position += 8
	}
	if it.chunk < 0 {
		it.chunk = int(delta)
	} else {
		it.chunk += int(delta)
	}
	return TermPostingMask{Chunk: uint8(it.chunk), Bits: mask}, true
}

func (it *TermPostingIterator) nextSparseRowsMask() (TermPostingMask, bool) {
	row, ok := it.nextSparseRow()
	if !ok {
		return TermPostingMask{}, false
	}
	chunk := row >> 6
	mask := uint64(1) << (row & 63)
	for {
		row, ok = it.readSparseRow()
		if !ok {
			break
		}
		if row>>6 != chunk {
			it.pendingRow = row
			break
		}
		mask |= uint64(1) << (row & 63)
	}
	return TermPostingMask{Chunk: uint8(chunk), Bits: mask}, true
}

func (it *TermPostingIterator) nextSparseRow() (int, bool) {
	if it.pendingRow >= 0 {
		row := it.pendingRow
		it.pendingRow = -1
		return row, true
	}
	return it.readSparseRow()
}

func (it *TermPostingIterator) readSparseRow() (int, bool) {
	payload := it.payload()
	if it.position >= len(payload) {
		return 0, false
	}
	delta, n := trustedTermPostingUvarint(payload[it.position:])
	it.position += n
	it.previousRow += int(delta)
	return it.previousRow, true
}

func (it *TermPostingIterator) nextRunsMask() (TermPostingMask, bool) {
	if !it.haveRun && !it.loadRun() {
		return TermPostingMask{}, false
	}
	chunk := it.runStart >> 6
	mask := uint64(0)
	for {
		chunkEnd := min((chunk+1)<<6, it.runEnd)
		mask |= termPostingRangeMask(it.runStart&63, chunkEnd-(chunk<<6))
		it.runStart = chunkEnd
		if it.runStart < it.runEnd {
			break
		}
		it.haveRun = false
		if !it.loadRun() || it.runStart>>6 != chunk {
			break
		}
	}
	return TermPostingMask{Chunk: uint8(chunk), Bits: mask}, true
}

func (it *TermPostingIterator) loadRun() bool {
	payload := it.payload()
	if it.position >= len(payload) {
		return false
	}
	gap, n := trustedTermPostingUvarint(payload[it.position:])
	it.position += n
	lengthMinusOne, n := trustedTermPostingUvarint(payload[it.position:])
	it.position += n
	it.runStart = it.previousEnd + int(gap)
	it.runEnd = it.runStart + int(lengthMinusOne) + 1
	it.previousEnd = it.runEnd
	it.haveRun = true
	return true
}

func termPostingRangeMask(start, end int) uint64 {
	if start < 0 || end <= start || end > 64 {
		return 0
	}
	upper := ^uint64(0)
	if end != 64 {
		upper = uint64(1)<<end - 1
	}
	lower := uint64(0)
	if start != 0 {
		lower = uint64(1)<<start - 1
	}
	return upper &^ lower
}

func canonicalTermPostingUvarint(src []byte) (uint64, int) {
	if len(src) > 0 && src[0] < 0x80 {
		return uint64(src[0]), 1
	}
	value, n := binary.Uvarint(src)
	if n <= 0 || n != termPostingUvarintSize(value) {
		return 0, 0
	}
	return value, n
}

// trustedTermPostingUvarint is used only after OpenTermPosting has admitted
// the complete payload. Posting deltas overwhelmingly fit one byte; keeping
// that path inline avoids paying the general decoder on every emitted mask.
func trustedTermPostingUvarint(src []byte) (uint64, int) {
	if src[0] < 0x80 {
		return uint64(src[0]), 1
	}
	return binary.Uvarint(src)
}

func termPostingUvarintSize(value uint64) int {
	size := 1
	for value >= 0x80 {
		value >>= 7
		size++
	}
	return size
}

func termPostingComponentID(
	codec TermPostingCodec,
	rows uint16,
	payload []byte,
) TermPostingComponentID {
	const headerBytes = len(termPostingComponentDomain) + 1 + 2 + 2
	var material [headerBytes + TermPostingMaxPayloadBytes]byte
	copy(material[:], termPostingComponentDomain)
	offset := len(termPostingComponentDomain)
	material[offset] = byte(codec)
	binary.LittleEndian.PutUint16(material[offset+1:offset+3], rows)
	binary.LittleEndian.PutUint16(material[offset+3:offset+5], uint16(len(payload)))
	copy(material[headerBytes:], payload)
	sum := sha256.Sum256(material[:headerBytes+len(payload)])
	var id TermPostingComponentID
	copy(id[:], sum[:len(id)])
	return id
}
