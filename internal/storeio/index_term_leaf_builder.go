package storeio

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math/bits"

	"github.com/thesyncim/vibedb/internal/memlife"
)

// AppendIndexTermLeaf appends one deterministic exact-term leaf. Keys are
// prefix-compressed once per distinct term. The descriptor's first/count pair
// is the leaf-local posting aggregate used by equality. Repeated adaptive
// payloads larger than TermPostingInlineBytes enter a leaf dictionary iff
// (uses-1)*payloadBytes exceeds the eight-byte dictionary descriptor.
//
// On failure dst is returned unchanged.
func AppendIndexTermLeaf(
	dst []byte,
	storeID [16]byte,
	terms []IndexTermLeafTerm,
) ([]byte, error) {
	var scratch *IndexTermLeafBuilder
	select {
	case scratch = <-indexTermLeafBuilderCache:
	default:
		scratch = indexTermLeafBuilderPool.Get()
	}
	defer scratch.release()
	return scratch.appendTermLeaf(dst, storeID, terms, nil)
}

// Append uses the caller's workspace. The output only borrows dst, so the
// next call can reuse the workspace even when a snapshot pins this leaf.
func (scratch *IndexTermLeafBuilder) Append(
	dst []byte, storeID [16]byte, terms []IndexTermLeafTerm,
) ([]byte, error) {
	defer scratch.reset(-1)
	return scratch.appendTermLeaf(dst, storeID, terms, nil)
}

// AppendReusing selects one retired, exclusively owned buffer after the
// dense encoding size is known. Unused buffers remain available for the
// rest of this fold. The caller supplies only disjoint writable images.
func (scratch *IndexTermLeafBuilder) AppendReusing(spares *[][]byte, storeID [16]byte, terms []IndexTermLeafTerm) ([]byte, error) {
	defer scratch.reset(-1)
	return scratch.appendTermLeaf(nil, storeID, terms, spares)
}

// deriveTerms validates the input, sizes the shared posting slab and
// counts repeated dictionary candidates. It returns the compressed key size.
func (scratch *IndexTermLeafBuilder) deriveTerms(storeID [16]byte, terms []IndexTermLeafTerm) (int, error) {
	if len(terms) == 0 || len(terms) > int(^uint16(0)) {
		return 0, fmt.Errorf("%w: exact-term leaf term count", ErrInvalidWrite)
	}

	totalPostings := 0
	for i := range terms {
		if totalPostings > int(^uint16(0))-len(terms[i].Postings) {
			return 0, fmt.Errorf("%w: exact-term leaf posting count", ErrInvalidWrite)
		}
		totalPostings += len(terms[i].Postings)
	}
	derived := scratch.derivedTerms(len(terms))
	postingSlab := scratch.derivedPostings(totalPostings)
	haveDictionaryCandidates := false

	keyBytes := 0
	slabAt := 0
	for i := range terms {
		term := &terms[i]
		key := term.Key.Canonical
		if !term.Key.canonical && !ValidIndexTermKey(key) ||
			term.Key.RouteHash != IndexTermRouteHash(storeID, key) ||
			i != 0 && bytes.Compare(terms[i-1].Key.Canonical, key) >= 0 ||
			len(term.Postings) == 0 {
			return 0, fmt.Errorf("%w: exact-term leaf key or order", ErrInvalidWrite)
		}
		shared := 0
		if i%IndexTermLeafRestartInterval != 0 {
			restart := i - i%IndexTermLeafRestartInterval
			shared = commonIndexTermLeafPrefix(
				terms[restart].Key.Canonical, key,
			)
		}
		derived[i] = indexTermLeafDerivedTerm{
			key: key, shared: uint16(shared),
			postings:    postingSlab[slabAt : slabAt+len(term.Postings) : slabAt+len(term.Postings)],
			directBlock: indexTermLeafNoDirectBlock,
		}
		keyBytes += len(key) - shared

		var previousTile uint32
		for j := range term.Postings {
			input := &term.Postings[j]
			if input.Live == nil ||
				j != 0 && input.Posting.TileID <= previousTile ||
				input.Posting.Rows == 0 {
				return 0, fmt.Errorf("%w: exact-term leaf posting order", ErrInvalidWrite)
			}
			if input.Chunk0Only {
				// The caller derived this record from a single chunk-0 mask
				// in this same call chain (the primary graph's whole posting
				// universe); re-decoding, re-selecting the codec, and
				// scanning all 64 chunks here would repeat work whose
				// outcome is fixed — a single-chunk posting always lands on
				// a direct representation. The row-count cross-check plus
				// the built leaf's admission keep a mismatched mask
				// fail-closed. The specialized derive also skips the
				// per-posting 512-byte mask-array zeroing, which was a
				// measured slice of the checkpoint fold at the 10k shape.
				if input.Posting.Rows != uint16(bits.OnesCount64(input.Chunk0Bits)) {
					return 0, fmt.Errorf("%w: exact-term leaf posting masks", ErrInvalidWrite)
				}
				derived[i].postings[j] = deriveChunk0IndexTermLeafPosting(
					input.Posting.TileID, input.Posting.Rows, input.Chunk0Bits,
				)
			} else {
				var masks [TermPostingTileChunks]uint64
				view, err := OpenTermPosting(input.Posting, input.Component, input.Live)
				if err != nil {
					return 0, fmt.Errorf("%w: exact-term leaf posting: %v", ErrInvalidWrite, err)
				}
				if !view.MasksInto(&masks) {
					return 0, fmt.Errorf("%w: exact-term leaf posting masks", ErrInvalidWrite)
				}
				posting := &derived[i].postings[j]
				*posting = input.derive(&masks)
				if posting.kind == indexTermLeafAdaptiveInline {
					posting.inputTerm, posting.inputPosting = uint16(i), uint16(j)
				}
				if posting.payloadBytes > TermPostingInlineBytes {
					if !haveDictionaryCandidates {
						scratch.resetUses(totalPostings)
						haveDictionaryCandidates = true
					}
					scratch.countUse(terms, posting, int32(slabAt+j))
				}
			}
			previousTile = input.Posting.TileID
		}
		slabAt += len(term.Postings)
		derived[i].directBlock = selectIndexTermLeafDirectBlock(
			derived[i].postings,
		)
	}
	return keyBytes, nil
}

func (scratch *IndexTermLeafBuilder) appendTermLeaf(dst []byte, storeID [16]byte, terms []IndexTermLeafTerm, spares *[][]byte) ([]byte, error) {
	original := dst
	keyBytes, err := scratch.deriveTerms(storeID, terms)
	if err != nil {
		return original, err
	}
	derived := scratch.derived
	totalPostings := len(scratch.postings)
	globalDirect := selectIndexTermLeafGlobalDirect(derived)
	if globalDirect == indexTermLeafNoDirectBlock {
		if out, ok := appendDenseLeaf(dst, derived, keyBytes, spares); ok {
			return out, nil
		}
	}

	if spares != nil && len(*spares) > 0 {
		dst = takeRetiredLeaf(spares, len(*spares)-1)
	}
	dictionaries := scratch.dictionaries[:0]
	postingBytes := 0
	for i := range derived {
		if globalDirect != indexTermLeafNoDirectBlock {
			if i == 0 {
				postingBytes = indexTermLeafGlobalDirectBytes(
					globalDirect, derived,
				)
			}
			continue
		}
		if derived[i].directBlock != indexTermLeafNoDirectBlock {
			postingBytes += indexTermLeafDirectBlockBytes(
				derived[i].directBlock, derived[i].postings,
			)
			continue
		}
		var previousTile uint32
		for j := range derived[i].postings {
			posting := &derived[i].postings[j]
			if posting.payloadBytes > TermPostingInlineBytes {
				use := scratch.lookupUse(terms, posting)
				if int(use.uses-1)*int(posting.payloadBytes) >
					indexTermLeafDictionaryBytes {
					if !use.assigned {
						use.assigned = true
						use.dictionary = uint16(len(dictionaries))
						dictionaries = append(dictionaries, indexTermLeafDictionary{
							codec: posting.codec, rows: posting.rows, payload: posting.payload(terms),
						})
					}
					posting.kind = indexTermLeafAdaptiveDictionary
					posting.dictionary = use.dictionary
				}
			}
			delta := uint64(posting.tileID)
			if j != 0 {
				delta = uint64(posting.tileID - previousTile - 1)
			}
			postingBytes += posting.encodedBytes(delta)
			previousTile = posting.tileID
		}
	}
	scratch.dictionaries = dictionaries

	dictionaryPayloadBytes := 0
	for i := range dictionaries {
		dictionaryPayloadBytes += len(dictionaries[i].payload)
	}
	descriptorAt := indexTermLeafHeaderBytes
	equalityAt := descriptorAt + len(derived)*indexTermLeafDescriptorBytes
	equalitySlots := indexTermLeafEqualitySlots(len(derived))
	keyAt := equalityAt + equalitySlots*2
	postingAt := keyAt + keyBytes
	if globalDirect == indexTermLeafDirectN1SameChunk {
		prefixBytes := 1 + indexTermLeafUvarintBytes(
			uint64(derived[0].postings[0].tileID),
		) + 1
		postingBytes += indexTermLeafAlign8Padding(postingAt + prefixBytes)
	}
	dictionaryAt := postingAt + postingBytes
	dictionaryDataAt := dictionaryAt + len(dictionaries)*indexTermLeafDictionaryBytes
	totalBytes := dictionaryDataAt + dictionaryPayloadBytes
	if totalBytes > IndexTermLeafMaxBytes {
		return original, fmt.Errorf("%w: exact-term leaf size", ErrInvalidWrite)
	}

	// Carve the output straight out of dst (zeroed: alignment padding and
	// the equality table's untouched tails are admitted as all-zero), so a
	// caller reusing its buffer pays no intermediate 64 KiB copy per build.
	dstLen := len(dst)
	if cap(dst)-dstLen < totalBytes {
		grown := make([]byte, dstLen, dstLen+totalBytes)
		copy(grown, dst)
		dst = grown
	}
	dst = dst[:dstLen+totalBytes]
	encoded := dst[dstLen:]
	clear(encoded)
	copy(encoded[0:4], indexTermLeafMagic[:])
	encoded[4] = indexTermLeafVersion
	encoded[5] = IndexTermLeafRestartInterval
	binary.LittleEndian.PutUint16(
		encoded[6:8], indexTermLeafGlobalDirectFlag(globalDirect),
	)
	binary.LittleEndian.PutUint32(encoded[8:12], uint32(totalBytes))
	binary.LittleEndian.PutUint16(encoded[12:14], uint16(len(derived)))
	binary.LittleEndian.PutUint16(encoded[14:16], uint16(totalPostings))
	binary.LittleEndian.PutUint16(encoded[16:18], uint16(descriptorAt))
	binary.LittleEndian.PutUint16(encoded[18:20], uint16(keyAt))
	binary.LittleEndian.PutUint16(encoded[20:22], uint16(postingAt))
	binary.LittleEndian.PutUint16(encoded[22:24], uint16(dictionaryAt))
	binary.LittleEndian.PutUint16(encoded[24:26], uint16(len(dictionaries)))
	binary.LittleEndian.PutUint16(encoded[26:28], uint16(dictionaryDataAt))
	for position := equalityAt; position < keyAt; position += 2 {
		binary.LittleEndian.PutUint16(encoded[position:position+2], ^uint16(0))
	}
	for i := range terms {
		slot := int(terms[i].Key.RouteHash & uint64(equalitySlots-1))
		for binary.LittleEndian.Uint16(
			encoded[equalityAt+slot*2:equalityAt+slot*2+2],
		) != ^uint16(0) {
			slot = (slot + 1) & (equalitySlots - 1)
		}
		binary.LittleEndian.PutUint16(
			encoded[equalityAt+slot*2:equalityAt+slot*2+2], uint16(i),
		)
	}

	keyPosition := keyAt
	postingPosition := postingAt
	if globalDirect != indexTermLeafNoDirectBlock {
		postingPosition = appendIndexTermLeafGlobalDirect(
			encoded, postingPosition, globalDirect, derived,
		)
	}
	for i := range derived {
		term := &derived[i]
		term.suffixAt = uint16(keyPosition - keyAt)
		if globalDirect != indexTermLeafNoDirectBlock {
			term.firstPosting = uint16(i)
		} else {
			term.firstPosting = uint16(postingPosition - postingAt)
		}
		suffix := term.key[int(term.shared):]
		copy(encoded[keyPosition:], suffix)
		keyPosition += len(suffix)

		if globalDirect != indexTermLeafNoDirectBlock {
			// The leaf-wide direct column was emitted once above.
		} else if term.directBlock != indexTermLeafNoDirectBlock {
			postingPosition = appendIndexTermLeafDirectBlock(
				encoded, postingPosition, term.directBlock, term.postings,
			)
		} else {
			var previousTile uint32
			for j := range term.postings {
				posting := &term.postings[j]
				delta := uint64(posting.tileID)
				if j != 0 {
					delta = uint64(posting.tileID - previousTile - 1)
				}
				postingPosition = appendIndexTermLeafPosting(
					encoded, postingPosition, posting, delta, terms,
				)
				previousTile = posting.tileID
			}
		}
		record := encoded[descriptorAt+i*indexTermLeafDescriptorBytes:]
		binary.LittleEndian.PutUint16(record[0:2], term.suffixAt)
		binary.LittleEndian.PutUint16(record[2:4], term.firstPosting)
		binary.LittleEndian.PutUint16(record[4:6], uint16(len(term.key)))
		binary.LittleEndian.PutUint16(record[6:8], term.shared)
		binary.LittleEndian.PutUint16(record[8:10], uint16(len(suffix)))
		binary.LittleEndian.PutUint16(record[10:12], uint16(len(term.postings)))
	}

	dictionaryPosition := dictionaryDataAt
	for i := range dictionaries {
		dictionary := &dictionaries[i]
		record := encoded[dictionaryAt+i*indexTermLeafDictionaryBytes:]
		binary.LittleEndian.PutUint16(record[0:2], uint16(dictionaryPosition-dictionaryDataAt))
		binary.LittleEndian.PutUint16(record[2:4], uint16(len(dictionary.payload)))
		binary.LittleEndian.PutUint16(record[4:6], dictionary.rows)
		record[6] = byte(dictionary.codec)
		copy(encoded[dictionaryPosition:], dictionary.payload)
		dictionaryPosition += len(dictionary.payload)
	}
	binary.LittleEndian.PutUint32(encoded[28:32], indexTermLeafChecksum(encoded))
	return dst, nil
}

// IndexTermLeafBuilder retains a flat posting slab and dictionary census
// for a single writer. Its zero value is ready to use. It clears borrowed
// keys and payloads on every return, including errors.
type IndexTermLeafBuilder struct {
	derived      []indexTermLeafDerivedTerm
	postings     []indexTermLeafDerivedPosting
	dictionaries []indexTermLeafDictionary
	uses         []indexTermLeafPayloadUse
	useTable     []int32
}

type indexTermLeafPayloadUse struct {
	hash       uint64
	first      int32
	uses       int32
	dictionary uint16
	assigned   bool
}

const indexTermLeafMaxRetainedPostings = 1024

var (
	indexTermLeafBuilderPool = memlife.NewPool[IndexTermLeafBuilder](nil, nil)
	// Small bounded cache keeps hot pointer-free derivedPostings slabs alive
	// across GC cycles without retaining oversized buffers.
	indexTermLeafBuilderCache = make(chan *IndexTermLeafBuilder, 4)
)

func (s *IndexTermLeafBuilder) derivedTerms(
	n int,
) []indexTermLeafDerivedTerm {
	if cap(s.derived) < n {
		s.derived = make([]indexTermLeafDerivedTerm, n)
	}
	s.derived = s.derived[:n]
	return s.derived
}

func (s *IndexTermLeafBuilder) derivedPostings(
	n int,
) []indexTermLeafDerivedPosting {
	if cap(s.postings) < n {
		// Occupancy changes as commits move rows between indexed terms.
		// Geometric growth avoids replacing the slab at each checkpoint.
		// Cap unused space at one 256-entry block (16 KiB on 64-bit).
		size := min(1<<bits.Len(uint(n-1)), (n+255)&^255)
		s.postings = make([]indexTermLeafDerivedPosting, n, size)
	}
	s.postings = s.postings[:n]
	return s.postings
}

func (s *IndexTermLeafBuilder) resetUses(totalPostings int) {
	size := 8
	for size < 2*totalPostings {
		size <<= 1
	}
	if cap(s.useTable) < size {
		s.useTable = make([]int32, size)
	}
	s.useTable = s.useTable[:size]
	for i := range s.useTable {
		s.useTable[i] = -1
	}
	s.uses = s.uses[:0]
}

// countUse records one dictionary-eligible payload occurrence, resolving
// hash collisions by full identity comparison against the representative
// posting already in the slab.
func (s *IndexTermLeafBuilder) countUse(
	terms []IndexTermLeafTerm, posting *indexTermLeafDerivedPosting, slabIndex int32,
) {
	mask := uint64(len(s.useTable) - 1)
	for at := posting.payloadHash & mask; ; at = (at + 1) & mask {
		index := s.useTable[at]
		if index < 0 {
			s.useTable[at] = int32(len(s.uses))
			s.uses = append(s.uses, indexTermLeafPayloadUse{
				hash: posting.payloadHash, first: slabIndex, uses: 1,
			})
			return
		}
		use := &s.uses[index]
		if use.hash == posting.payloadHash &&
			indexTermLeafPayloadIdentityEqual(
				terms, &s.postings[use.first], posting,
			) {
			use.uses++
			return
		}
	}
}

func (s *IndexTermLeafBuilder) lookupUse(
	terms []IndexTermLeafTerm, posting *indexTermLeafDerivedPosting,
) *indexTermLeafPayloadUse {
	mask := uint64(len(s.useTable) - 1)
	for at := posting.payloadHash & mask; ; at = (at + 1) & mask {
		index := s.useTable[at]
		if index < 0 {
			// Unreachable by construction: every eligible posting was
			// counted in the first pass.
			return &indexTermLeafPayloadUse{}
		}
		use := &s.uses[index]
		if use.hash == posting.payloadHash &&
			indexTermLeafPayloadIdentityEqual(
				terms, &s.postings[use.first], posting,
			) {
			return use
		}
	}
}

// reset clears borrowed keys, posting slices and dictionary payloads even
// on partial failure. Caller-owned workspaces keep their own capacity.
func (s *IndexTermLeafBuilder) reset(limit int) {
	s.derived = memlife.ResetSlice(s.derived[:cap(s.derived)], limit)
	s.dictionaries = memlife.ResetSlice(s.dictionaries[:cap(s.dictionaries)], limit)
	s.postings = memlife.ReuseCap(s.postings, limit)
	s.uses = memlife.ReuseCap(s.uses, limit)
	s.useTable = memlife.ReuseCap(s.useTable, 2*limit)
}

// release applies the same bounds to the channel cache and the pool.
func (s *IndexTermLeafBuilder) release() {
	s.reset(indexTermLeafMaxRetainedPostings)
	select {
	case indexTermLeafBuilderCache <- s:
	default:
		indexTermLeafBuilderPool.Put(s)
	}
}

func (p *indexTermLeafDerivedPosting) payload(terms []IndexTermLeafTerm) []byte {
	return terms[p.inputTerm].Postings[p.inputPosting].payload()
}

func (input *IndexTermLeafPosting) payload() []byte {
	if input.Posting.Placement == TermPostingInline {
		n := input.Posting.EncodedBytes
		return input.Posting.Inline[:n:n]
	}
	return input.Component
}

func (input *IndexTermLeafPosting) derive(
	masks *[TermPostingTileChunks]uint64,
) indexTermLeafDerivedPosting {
	posting := &input.Posting
	derived := indexTermLeafDerivedPosting{
		tileID: posting.TileID, rows: posting.Rows,
		codec: posting.Codec, kind: indexTermLeafAdaptiveInline,
	}
	for chunk, mask := range masks {
		if mask == 0 {
			continue
		}
		if derived.directCount < 2 {
			derived.direct[derived.directCount] = TermPostingMask{
				Chunk: uint8(chunk), Bits: mask,
			}
		}
		derived.directCount++
	}
	if posting.Rows == 1 {
		derived.kind = indexTermLeafDirect1
		return derived
	}
	if derived.directCount <= 2 {
		derived.kind = indexTermLeafDirectN
		return derived
	}
	payload := input.payload()
	derived.payloadBytes = uint16(len(payload))
	if len(payload) > TermPostingInlineBytes {
		derived.payloadHash = indexTermLeafPayloadHash(posting.Codec, posting.Rows, payload)
	}
	return derived
}

// deriveChunk0IndexTermLeafPosting selects the direct encoding for a posting
// confined to chunk 0. This skips the 64-chunk scan and mask array.
func deriveChunk0IndexTermLeafPosting(
	tileID uint32, rows uint16, chunk0 uint64,
) indexTermLeafDerivedPosting {
	derived := indexTermLeafDerivedPosting{
		tileID: tileID, rows: rows,
		kind: indexTermLeafAdaptiveInline,
	}
	if chunk0 != 0 {
		derived.direct[0] = TermPostingMask{Chunk: 0, Bits: chunk0}
		derived.directCount = 1
	}
	if rows == 1 {
		derived.kind = indexTermLeafDirect1
		return derived
	}
	derived.kind = indexTermLeafDirectN
	return derived
}

// indexTermLeafPayloadHash fingerprints one dictionary-candidate payload
// identity (codec, rows, payload bytes) for the builder's use-counting
// table. Collisions are resolved by full byte comparison, never trusted.
func indexTermLeafPayloadHash(
	codec TermPostingCodec, rows uint16, payload []byte,
) uint64 {
	const offset, prime = 0xcbf29ce484222325, 0x100000001b3
	h := uint64(offset)
	h = (h ^ uint64(codec)) * prime
	h = (h ^ uint64(rows)) * prime
	for _, b := range payload {
		h = (h ^ uint64(b)) * prime
	}
	return h
}

func indexTermLeafPayloadIdentityEqual(
	terms []IndexTermLeafTerm, a, b *indexTermLeafDerivedPosting,
) bool {
	return a.codec == b.codec && a.rows == b.rows &&
		bytes.Equal(a.payload(terms), b.payload(terms))
}

func (posting *indexTermLeafDerivedPosting) encodedBytes(
	tileDelta uint64,
) int {
	base := 1 + indexTermLeafUvarintBytes(tileDelta)
	switch posting.kind {
	case indexTermLeafDirect1:
		return base + 2
	case indexTermLeafDirectN:
		return base + 1 + int(posting.directCount)*9
	case indexTermLeafAdaptiveInline:
		return base + 5 + int(posting.payloadBytes)
	case indexTermLeafAdaptiveDictionary:
		return base + 5
	default:
		panic("invalid derived exact-term posting")
	}
}

func selectIndexTermLeafDirectBlock(
	postings []indexTermLeafDerivedPosting,
) byte {
	if len(postings) == 0 {
		return indexTermLeafNoDirectBlock
	}
	first := &postings[0]
	var block byte
	switch {
	case first.kind == indexTermLeafDirect1:
		block = indexTermLeafDirect1Contiguous
	case first.kind == indexTermLeafDirectN && first.directCount == 1:
		block = indexTermLeafDirectN1Contiguous
	case first.kind == indexTermLeafDirectN && first.directCount == 2:
		block = indexTermLeafDirectN2Contiguous
	default:
		return indexTermLeafNoDirectBlock
	}
	contiguous := true
	for i := 1; i < len(postings); i++ {
		posting := &postings[i]
		if posting.tileID != postings[i-1].tileID+1 {
			contiguous = false
		}
		switch block {
		case indexTermLeafDirect1Contiguous:
			if posting.kind != indexTermLeafDirect1 {
				return indexTermLeafNoDirectBlock
			}
		case indexTermLeafDirectN1Contiguous:
			if posting.kind != indexTermLeafDirectN ||
				posting.directCount != 1 {
				return indexTermLeafNoDirectBlock
			}
		case indexTermLeafDirectN2Contiguous:
			if posting.kind != indexTermLeafDirectN ||
				posting.directCount != 2 {
				return indexTermLeafNoDirectBlock
			}
		}
	}
	if !contiguous {
		return selectIndexTermLeafBP128Block(postings)
	}
	if block == indexTermLeafDirect1Contiguous {
		row := int(first.direct[0].Chunk)*64 +
			bits.TrailingZeros64(first.direct[0].Bits)
		sameRow := true
		for i := 1; i < len(postings); i++ {
			postingRow := int(postings[i].direct[0].Chunk)*64 +
				bits.TrailingZeros64(postings[i].direct[0].Bits)
			if postingRow != row {
				sameRow = false
				break
			}
		}
		if sameRow {
			return indexTermLeafDirect1SameRow
		}
	}
	if block == indexTermLeafDirectN1Contiguous {
		firstMask := first.direct[0]
		sameMask := true
		for i := 1; i < len(postings); i++ {
			if postings[i].direct[0] != firstMask {
				sameMask = false
				break
			}
		}
		if sameMask {
			return indexTermLeafDirectN1SameMask
		}
	}
	return block
}

func selectIndexTermLeafGlobalDirect(
	terms []indexTermLeafDerivedTerm,
) byte {
	if len(terms) == 0 {
		return indexTermLeafNoDirectBlock
	}
	postings := terms[0].postings
	if len(postings) != 1 {
		return indexTermLeafNoDirectBlock
	}
	block := selectIndexTermLeafDirectBlock(postings)
	if block == indexTermLeafNoDirectBlock || isIndexTermLeafBP128Block(block) {
		return indexTermLeafNoDirectBlock
	}
	previousTile := postings[0].tileID
	for i := 1; i < len(terms); i++ {
		if len(terms[i].postings) != 1 ||
			terms[i].postings[0].tileID != previousTile+1 {
			return indexTermLeafNoDirectBlock
		}
		postingBlock := selectIndexTermLeafDirectBlock(terms[i].postings)
		if postingBlock != block {
			return indexTermLeafNoDirectBlock
		}
		previousTile = terms[i].postings[0].tileID
	}
	if block == indexTermLeafDirect1SameRow {
		row := int(terms[0].postings[0].direct[0].Chunk)*64 +
			bits.TrailingZeros64(terms[0].postings[0].direct[0].Bits)
		for i := 1; i < len(terms); i++ {
			posting := &terms[i].postings[0]
			postingRow := int(posting.direct[0].Chunk)*64 +
				bits.TrailingZeros64(posting.direct[0].Bits)
			if postingRow != row {
				return indexTermLeafDirect1Contiguous
			}
		}
		return indexTermLeafDirect1SameRow
	}
	if block == indexTermLeafDirectN1SameMask {
		first := terms[0].postings[0].direct[0]
		sameChunk := true
		for i := 1; i < len(terms); i++ {
			mask := terms[i].postings[0].direct[0]
			if mask.Chunk != first.Chunk {
				return indexTermLeafDirectN1Contiguous
			}
			if mask.Bits != first.Bits {
				sameChunk = false
			}
		}
		if sameChunk {
			return indexTermLeafDirectN1SameMask
		}
		return indexTermLeafDirectN1SameChunk
	}
	if block == indexTermLeafDirectN1Contiguous {
		chunk := terms[0].postings[0].direct[0].Chunk
		sameChunk := true
		for i := 1; i < len(terms); i++ {
			if terms[i].postings[0].direct[0].Chunk != chunk {
				sameChunk = false
				break
			}
		}
		if sameChunk {
			return indexTermLeafDirectN1SameChunk
		}
	}
	return block
}

func indexTermLeafGlobalDirectFlag(kind byte) uint16 {
	switch kind {
	case indexTermLeafDirect1Contiguous:
		return indexTermLeafFlagGlobalDirect1
	case indexTermLeafDirectN1Contiguous:
		return indexTermLeafFlagGlobalDirectN1
	case indexTermLeafDirectN2Contiguous:
		return indexTermLeafFlagGlobalDirectN2
	case indexTermLeafDirectN1SameChunk:
		return indexTermLeafFlagGlobalSameN1
	case indexTermLeafDirect1SameRow:
		return indexTermLeafFlagGlobalSameRow
	case indexTermLeafDirectN1SameMask:
		return indexTermLeafFlagGlobalSameMask
	default:
		return 0
	}
}

func indexTermLeafGlobalDirectKind(flags uint16) byte {
	switch flags {
	case indexTermLeafFlagGlobalDirect1:
		return indexTermLeafDirect1Contiguous
	case indexTermLeafFlagGlobalDirectN1:
		return indexTermLeafDirectN1Contiguous
	case indexTermLeafFlagGlobalDirectN2:
		return indexTermLeafDirectN2Contiguous
	case indexTermLeafFlagGlobalSameN1:
		return indexTermLeafDirectN1SameChunk
	case indexTermLeafFlagGlobalSameRow:
		return indexTermLeafDirect1SameRow
	case indexTermLeafFlagGlobalSameMask:
		return indexTermLeafDirectN1SameMask
	default:
		return indexTermLeafNoDirectBlock
	}
}

func indexTermLeafGlobalDirectBytes(
	kind byte,
	terms []indexTermLeafDerivedTerm,
) int {
	bytesPerTerm := 2
	switch kind {
	case indexTermLeafDirectN1Contiguous:
		bytesPerTerm = 9
	case indexTermLeafDirectN2Contiguous:
		bytesPerTerm = 18
	case indexTermLeafDirectN1SameChunk:
		return 1 + indexTermLeafUvarintBytes(
			uint64(terms[0].postings[0].tileID),
		) + 1 + len(terms)*8
	case indexTermLeafDirect1SameRow:
		return 1 + indexTermLeafUvarintBytes(
			uint64(terms[0].postings[0].tileID),
		) + 2
	case indexTermLeafDirectN1SameMask:
		return 1 + indexTermLeafUvarintBytes(
			uint64(terms[0].postings[0].tileID),
		) + 9
	}
	return 1 + indexTermLeafUvarintBytes(
		uint64(terms[0].postings[0].tileID),
	) + len(terms)*bytesPerTerm
}

func appendIndexTermLeafGlobalDirect(
	dst []byte,
	position int,
	kind byte,
	terms []indexTermLeafDerivedTerm,
) int {
	dst[position] = kind
	position++
	position += putIndexTermLeafUvarint(
		dst[position:], uint64(terms[0].postings[0].tileID),
	)
	if kind == indexTermLeafDirectN1SameChunk {
		dst[position] = terms[0].postings[0].direct[0].Chunk
		position++
		position += indexTermLeafAlign8Padding(position)
		for i := range terms {
			binary.LittleEndian.PutUint64(
				dst[position:position+8],
				terms[i].postings[0].direct[0].Bits,
			)
			position += 8
		}
		return position
	}
	if kind == indexTermLeafDirect1SameRow {
		posting := &terms[0].postings[0]
		row := int(posting.direct[0].Chunk)*64 +
			bits.TrailingZeros64(posting.direct[0].Bits)
		binary.LittleEndian.PutUint16(
			dst[position:position+2], uint16(row),
		)
		return position + 2
	}
	if kind == indexTermLeafDirectN1SameMask {
		mask := terms[0].postings[0].direct[0]
		dst[position] = mask.Chunk
		binary.LittleEndian.PutUint64(
			dst[position+1:position+9], mask.Bits,
		)
		return position + 9
	}
	for i := range terms {
		posting := &terms[i].postings[0]
		switch kind {
		case indexTermLeafDirect1Contiguous:
			row := int(posting.direct[0].Chunk)*64 +
				bits.TrailingZeros64(posting.direct[0].Bits)
			binary.LittleEndian.PutUint16(
				dst[position:position+2], uint16(row),
			)
			position += 2
		case indexTermLeafDirectN1Contiguous,
			indexTermLeafDirectN2Contiguous:
			for mask := 0; mask < int(posting.directCount); mask++ {
				dst[position] = posting.direct[mask].Chunk
				binary.LittleEndian.PutUint64(
					dst[position+1:position+9], posting.direct[mask].Bits,
				)
				position += 9
			}
		}
	}
	return position
}

func indexTermLeafDirectBlockBytes(
	kind byte,
	postings []indexTermLeafDerivedPosting,
) int {
	if isIndexTermLeafBP128Block(kind) {
		return indexTermLeafBP128BlockBytes(kind, postings)
	}
	bytesPerPosting := 2
	switch kind {
	case indexTermLeafDirectN1Contiguous:
		bytesPerPosting = 9
	case indexTermLeafDirectN2Contiguous:
		bytesPerPosting = 18
	case indexTermLeafDirectN1SameChunk:
		return 1 + indexTermLeafUvarintBytes(
			uint64(postings[0].tileID),
		) + 1 + len(postings)*8
	case indexTermLeafDirect1SameRow:
		return 1 + indexTermLeafUvarintBytes(
			uint64(postings[0].tileID),
		) + 2
	case indexTermLeafDirectN1SameMask:
		return 1 + indexTermLeafUvarintBytes(
			uint64(postings[0].tileID),
		) + 9
	}
	return 1 + indexTermLeafUvarintBytes(uint64(postings[0].tileID)) +
		len(postings)*bytesPerPosting
}

func appendIndexTermLeafDirectBlock(
	dst []byte,
	position int,
	kind byte,
	postings []indexTermLeafDerivedPosting,
) int {
	if isIndexTermLeafBP128Block(kind) {
		return appendIndexTermLeafBP128Block(dst, position, kind, postings)
	}
	dst[position] = kind
	position++
	position += putIndexTermLeafUvarint(
		dst[position:], uint64(postings[0].tileID),
	)
	if kind == indexTermLeafDirect1SameRow {
		posting := &postings[0]
		row := int(posting.direct[0].Chunk)*64 +
			bits.TrailingZeros64(posting.direct[0].Bits)
		binary.LittleEndian.PutUint16(
			dst[position:position+2], uint16(row),
		)
		return position + 2
	}
	if kind == indexTermLeafDirectN1SameMask {
		mask := postings[0].direct[0]
		dst[position] = mask.Chunk
		binary.LittleEndian.PutUint64(
			dst[position+1:position+9], mask.Bits,
		)
		return position + 9
	}
	for i := range postings {
		posting := &postings[i]
		switch kind {
		case indexTermLeafDirect1Contiguous:
			row := int(posting.direct[0].Chunk)*64 +
				bits.TrailingZeros64(posting.direct[0].Bits)
			binary.LittleEndian.PutUint16(
				dst[position:position+2], uint16(row),
			)
			position += 2
		case indexTermLeafDirectN1Contiguous,
			indexTermLeafDirectN2Contiguous:
			for mask := 0; mask < int(posting.directCount); mask++ {
				dst[position] = posting.direct[mask].Chunk
				binary.LittleEndian.PutUint64(
					dst[position+1:position+9], posting.direct[mask].Bits,
				)
				position += 9
			}
		}
	}
	return position
}

func appendIndexTermLeafPosting(
	dst []byte,
	position int,
	posting *indexTermLeafDerivedPosting,
	tileDelta uint64,
	terms []IndexTermLeafTerm,
) int {
	dst[position] = posting.kind
	position++
	position += putIndexTermLeafUvarint(dst[position:], tileDelta)
	switch posting.kind {
	case indexTermLeafDirect1:
		row := 0
		for _, mask := range posting.direct {
			if mask.Bits != 0 {
				row = int(mask.Chunk)*64 + bits.TrailingZeros64(mask.Bits)
				break
			}
		}
		binary.LittleEndian.PutUint16(dst[position:position+2], uint16(row))
		return position + 2
	case indexTermLeafDirectN:
		dst[position] = posting.directCount
		position++
		for i := 0; i < int(posting.directCount); i++ {
			dst[position] = posting.direct[i].Chunk
			binary.LittleEndian.PutUint64(dst[position+1:position+9], posting.direct[i].Bits)
			position += 9
		}
		return position
	case indexTermLeafAdaptiveInline:
		binary.LittleEndian.PutUint16(dst[position:position+2], posting.rows)
		dst[position+2] = byte(posting.codec)
		binary.LittleEndian.PutUint16(dst[position+3:position+5], posting.payloadBytes)
		return position + 5 + copy(dst[position+5:], posting.payload(terms))
	case indexTermLeafAdaptiveDictionary:
		binary.LittleEndian.PutUint16(dst[position:position+2], posting.rows)
		dst[position+2] = byte(posting.codec)
		binary.LittleEndian.PutUint16(dst[position+3:position+5], posting.dictionary)
		return position + 5
	default:
		panic("invalid derived exact-term posting")
	}
}
