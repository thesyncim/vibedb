package tin

import (
	"io"

	"github.com/thesyncim/vibedb/internal/memlife"
)

// Streaming on-disk sealed index format ("tinF") and io.ReaderAt reader.
//
// Unlike Index (which holds all posting lists in RAM), SealedReader maps a
// serialized .tinF file via io.ReaderAt and loads ONLY the fixed footer,
// pointer-free term directory, and compact doc-length table into RAM.
// Posting blocks stay on disk/backing storage and are read on demand per
// block; Block-Max WAND checks each block's exact (maxTF, minDocLen) upper
// bound BEFORE issuing ReadAt, skipping threshold-cold blocks with zero I/O
// and zero decoding.
//
// Format highlights:
//   - Hardware-accelerated CRC32C (Castagnoli) full-file integrity checksum
//     verified on OpenSealedAt (streaming with a 32 KiB pooled buffer, 0
//     retained posting heap) PLUS per-block payloadCRC verified on ReadAt.
//   - d-1 docID delta coding (idW == 0 fast-path for contiguous runs, 0 bytes)
//     and tf-1 frequency coding (cntW == 0 fast-path for tf == 1 blocks, 0
//     bytes), matching postings_sealed.go.
//   - Positional streams (bases + pos deltas) stored after ids+cnts per block,
//     so non-positional queries read only ids+cnts while phrase queries and
//     MaterializeIndex() decode positions on demand from io.ReaderAt.
//   - Concurrent read safety with 0 allocs/op via pooled SealedReadScratch.
//   - O(1)/O(log V) TermStats, GlobalStats, ParseTINQL, TopKAnd, TopKPhrase,
//     Score, and MaterializeIndex.
//
// File layout (little-endian), written front to back in one pass so a writer
// never holds more than one term's encoded blocks plus the term directory:
//
//	Per-term block headers + packed payloads (from offset 0, terms by hash):
//	  blockHeaders[nBlocks] (40 bytes each):
//	    firstDocID u64 | rows u8 | idW u8 | cntW u8 | baseW u8 | posW u8 | flags u8 |
//	    idsWords u16 | cntsWords u16 | basesWords u16 |
//	    maxTF u32 | minDocLen u32 | payloadRelOff u32 | posWords u32 | payloadCRC u32
//	  packed block payloads: [ids | cnts | bases | pos] (little-endian uint32 words)
//	Term directory (at dirOff, nTerms * 24 bytes, sorted by hash):
//	  hash u64 | termMetaOff u64 | docFreq u32 | nBlocks u32
//	  When nBlocks == streamTermInlineHapax (bit 31 set, docFreq == 1, and
//	  footer flags carry streamFileFlagInlineHapax), the term is a single-doc,
//	  single-occurrence hapax whose (docID, pos) fits in u32+u32: 0 bytes are
//	  written in the posting section and termMetaOff packs
//	  uint64(docID) | (uint64(pos) << 32).
//	Doc-length table (at docLenOff):
//	  count u32 | mode u8 (0=contiguous u64 base + []uint32, 1=sorted []u64 ids + []uint32 lens)
//	CompactDict (at dictOff):
//	  nDict u32 | hashes[nDict] u64 | offsets[nDict+1] u32 | arenaBytes
//	Footer (64 bytes at size-64):
//	  magic "tinF" (4) | version u32 (=1) | flags u32 | minDocLen u32
//	  nDocs u64 | tokens u64 | nTerms u32
//	  dirOff u64 | docLenOff u64 | dictOff u64
//	  fileCRC32C u32 (Castagnoli CRC32C over [0 : size-4])
//
// The sections tile [0, size-64) exactly, in that order; a reader rejects any
// gap, overlap, or trailing byte. The directory follows the postings so a
// writer never buffers a term's blocks beyond the one it is encoding.
const (
	streamMagic       = "tinF"
	streamVersion     = 1
	streamFooterSize  = 64
	streamTermDirSize = 24
	streamBlkHdrSize  = 40
	streamCRCSize     = 4

	streamFileFlagHasPositions = 1 << 0
	streamFileFlagInlineHapax  = 1 << 1
	streamFileFlagsKnown       = streamFileFlagHasPositions | streamFileFlagInlineHapax

	streamBlkFlagHasPos = 1 << 0

	// streamTermInlineHapax is stored in streamTermEntry.nBlocks (exact bit 31)
	// for df==1, occ==1 terms whose (docID, pos) fit in u32+u32.
	streamTermInlineHapax = uint32(1) << 31

	// streamWriteChunk bounds the writer's staging between CRC updates and
	// writes of the directory, doc-length, and dictionary sections.
	streamWriteChunk = 32 << 10
)

const (
	maxPooledSealedReadBytes = 1 << 20
	maxPooledSealedReadWords = 256 << 10
)

var (
	sealedReadScratchPool = memlife.NewPool(nil, func(sc *SealedReadScratch) bool {
		sc.releaseLeases()
		sc.pooled = false
		return cap(sc.hdrBytes) <= maxPooledSealedReadBytes &&
			cap(sc.rawBytes) <= maxPooledSealedReadBytes &&
			cap(sc.words) <= maxPooledSealedReadWords
	})

	streamCRCBufPool = memlife.NewBytePool(32*1024, 32*1024)
)

// CompactDict is a pointer-free, GC-invisible term dictionary backed by three
// flat value slices: sorted hashes, byte offsets, and a single byte arena.
type CompactDict struct {
	Hashes  []uint64
	Offsets []uint32
	Arena   []byte
}

// Len returns the number of terms in the dictionary.
func (d *CompactDict) Len() int { return len(d.Hashes) }

// Lookup returns the folded spelling bytes for hash, or nil if absent.
func (d *CompactDict) Lookup(hash uint64) []byte {
	lo, hi := 0, len(d.Hashes)
	for lo < hi {
		m := lo + (hi-lo)/2
		if d.Hashes[m] < hash {
			lo = m + 1
		} else {
			hi = m
		}
	}
	if lo < len(d.Hashes) && d.Hashes[lo] == hash {
		return d.Arena[d.Offsets[lo]:d.Offsets[lo+1]]
	}
	return nil
}

// RAMBytes returns the approximate heap footprint of the dictionary.
func (d *CompactDict) RAMBytes() uint64 {
	return uint64(len(d.Hashes))*8 + uint64(len(d.Offsets))*4 + uint64(len(d.Arena))
}

// StreamStats records block-level I/O and pruning statistics for a streaming
// query over SealedReader.
type StreamStats struct {
	BlocksTotal   int
	BlocksRead    int
	BlocksSkipped int
	BytesRead     int64
}

type streamTermMeta struct {
	termMetaOff uint64
	docFreq     uint32
	nBlocks     uint32
}

type streamTermEntry struct {
	hash        uint64
	termMetaOff uint64
	docFreq     uint32
	nBlocks     uint32
}

func makeInlineHapaxEntry(hash uint64, doc DocID, pos uint32) streamTermEntry {
	return streamTermEntry{
		hash:        hash,
		termMetaOff: uint64(uint32(doc)) | (uint64(pos) << 32),
		docFreq:     1,
		nBlocks:     streamTermInlineHapax,
	}
}

func (e streamTermEntry) isInlineHapax() bool {
	return e.nBlocks == streamTermInlineHapax
}

func (e streamTermEntry) inlineDocID() DocID {
	return DocID(uint32(e.termMetaOff))
}

func (e streamTermEntry) inlinePos() uint32 {
	return uint32(e.termMetaOff >> 32)
}

type streamBlockHeader struct {
	firstDocID    uint64
	rows          uint8
	idW           uint8
	cntW          uint8
	baseW         uint8
	posW          uint8
	flags         uint8
	idsWords      uint16
	cntsWords     uint16
	basesWords    uint16
	maxTF         uint32
	minDocLen     uint32
	payloadRelOff uint32
	posWords      uint32
	payloadCRC    uint32
}

// SealedReadScratch holds reusable, pointer-free staging buffers for
// zero-allocation streaming queries against a SealedReader.
type SealedReadScratch struct {
	hdrBytes []byte
	blkHdrs  []streamBlockHeader
	rawBytes []byte
	words    []uint32
	deltas   [sealedBlockRows]uint32
	cnts     [sealedBlockRows]uint32
	ids      [sealedBlockRows]DocID
	tf       []float64
	dl       []float64
	sc       []float64
	heap     []Scored
	// Pointer-free flat multi-term WAND / AND staging.
	wandHdrs  []streamBlockHeader
	wandCurs  []streamWandCursor
	wandOrder []int
	andKids   []Query
	kidDF     []int
	// Phrase staging shared by TopKPhrase and the generic phrase leaf: one
	// positional cache per distinct alternative, plus candidate, slot,
	// and position lanes.
	posCaches  []streamPosTermCache
	phHashes   []uint64
	phIndex    u64Map[int32]
	phAlt      []int32
	phAltOff   []int32
	phCands    []DocID
	phSlotDocs []DocID
	phMatched  []DocID
	phLists    [][]uint32
	phStage    []uint32
	// spanCache decodes one term's positional blocks for span leaves.
	spanCache streamPosTermCache
	// qs is the generic evaluators' staging and src the per-query source
	// view binding this scratch to a reader (sealed_source.go).
	qs  queryScratch
	src sealedSource
	// lay stages a layered query (layered_source.go): its source views and the
	// delta layer's runs before they merge with the base layer's.
	lay layeredScratch
	// pooled marks a scratch borrowed from sealedReadScratchPool so large
	// (>= 64 KiB) hdrBytes/rawBytes can use off-heap slabs released in release().
	pooled   bool
	hdrLease memlife.SlabLease
	rawLease memlife.SlabLease
}

type streamWandCursor struct {
	kidIdx   int
	hdrStart int
	hdrLen   int
	idfV     float64
	boost    float64
	avg      float64
	blk      int
	wrow     int
	nRows    int
	loaded   int // block index currently unpacked into ids/cnts, or -1
	doc      DocID
	ub       float64
	blkEnd   DocID
	ids      [sealedBlockRows]DocID
	cnts     [sealedBlockRows]uint32
	payBase  uint64
}

// OpenSealedOptions configures OpenSealedAtWithOptions.
type OpenSealedOptions struct {
	// SkipFileCRC skips the full-file CRC32C scan during open. Only set this
	// when the caller has already verified the exact bytes (for example,
	// immediately after writing a fresh .tinF stream whose footer CRC was
	// computed during the write pass). Structural footer, directory,
	// doc-length, and dictionary validation and per-block payloadCRC
	// verification on every ReadAt always remain active.
	SkipFileCRC bool
}

// SealedReader queries a serialized streaming .tinF index directly via
// io.ReaderAt without loading posting lists into RAM. All query methods are
// safe for concurrent use by multiple goroutines.
type SealedReader struct {
	r                io.ReaderAt
	size             int64
	postEnd          uint64 // term directory offset: bounds every block read
	nDocs            uint64
	tokens           uint64
	minDocLen        uint32
	hasPositions     bool
	dictSharedHashes bool // true when dict.Hashes aliases termHashes
	termHashes       []uint64
	termMeta         []streamTermMeta
	dict             CompactDict

	// Compact pointer-free doc-length table.
	lenContig bool
	lenBase   uint64
	lenIDs    []uint64 // nil when lenContig == true
	lenVals   []uint32
}

func getSealedReadScratch() *SealedReadScratch {
	sc := sealedReadScratchPool.Get()
	sc.pooled = true
	return sc
}

func (sc *SealedReadScratch) ensureHdrBytes(n int) []byte {
	if cap(sc.hdrBytes) >= n {
		sc.hdrBytes = sc.hdrBytes[:n]
		return sc.hdrBytes
	}
	if sc.pooled && n >= tinSlabMinBytes {
		sc.hdrBytes = growTinSlab(&sc.hdrLease, n)
		return sc.hdrBytes
	}
	sc.hdrBytes = extendN(sc.hdrBytes[:0], n)
	return sc.hdrBytes
}

func (sc *SealedReadScratch) ensureRawBytes(n int) []byte {
	if cap(sc.rawBytes) >= n {
		sc.rawBytes = sc.rawBytes[:n]
		return sc.rawBytes
	}
	if sc.pooled && n >= tinSlabMinBytes {
		sc.rawBytes = growTinSlab(&sc.rawLease, n)
		return sc.rawBytes
	}
	sc.rawBytes = extendN(sc.rawBytes[:0], n)
	return sc.rawBytes
}

func (sc *SealedReadScratch) releaseLeases() {
	if sc == nil {
		return
	}
	if sc.hdrLease.Bytes() != nil {
		sc.hdrLease.Release()
		sc.hdrBytes = nil
	}
	if sc.rawLease.Bytes() != nil {
		sc.rawLease.Release()
		sc.rawBytes = nil
	}
}

// borrow uses the caller's scratch when available. Only a nil receiver
// borrows a buffer that release must return to the pool.
func (scratch *SealedReadScratch) borrow() (*SealedReadScratch, bool) {
	if scratch != nil {
		return scratch, false
	}
	return getSealedReadScratch(), true
}

func (scratch *SealedReadScratch) release(pooled bool) {
	if pooled && scratch != nil {
		scratch.releaseLeases()
		scratch.pooled = false
		sealedReadScratchPool.Put(scratch)
	}
}

// Docs returns the indexed document count.
func (sr *SealedReader) Docs() uint64 { return sr.nDocs }

// Tokens returns the total indexed token count.
func (sr *SealedReader) Tokens() uint64 { return sr.tokens }

// HasPositions reports whether the backing .tinF stream includes positional
// streams (bases + pos) for phrase evaluation and full index materialization.
func (sr *SealedReader) HasPositions() bool { return sr.hasPositions }

// GlobalStats returns (docCount, totalTokens) in O(1) directly from the
// resident header without touching postings.
func (sr *SealedReader) GlobalStats() (docCount uint64, totalTokens uint64) {
	return sr.nDocs, sr.tokens
}

// TermStats returns the document frequency for term and whether it exists in
// O(log V) directly from the resident term directory without reading postings.
func (sr *SealedReader) TermStats(term uint64) (df uint64, ok bool) {
	if e, found := sr.findTerm(term); found {
		return uint64(e.docFreq), true
	}
	return 0, false
}

// CollectShardStatsFromSealed populates dst with corpus and per-term DF stats
// directly from sr's resident metadata (zero posting I/O).
func CollectShardStatsFromSealed(shardID uint32, sr *SealedReader, terms []uint64, dst *ShardStats) {
	dst.Reset(shardID)
	if sr == nil {
		return
	}
	dst.DocCount = sr.nDocs
	dst.TotalDocLen = sr.tokens
	dst.TermDFs = extendN(dst.TermDFs[:0], len(terms))
	for i, t := range terms {
		df, _ := sr.TermStats(t)
		dst.TermDFs[i] = TermDF{Term: t, DF: df}
	}
}

// AvgDocLen returns the average document length.
func (sr *SealedReader) AvgDocLen() float64 {
	if sr.nDocs == 0 {
		return 0
	}
	return float64(sr.tokens) / float64(sr.nDocs)
}

// Dict returns the pointer-free CompactDict.
func (sr *SealedReader) Dict() *CompactDict { return &sr.dict }

// RAMBytes reports the exact resident memory footprint of SealedReader
// (term directory + doc lengths + compact dictionary; 0 posting bytes!).
func (sr *SealedReader) RAMBytes() uint64 {
	const streamTermMetaMemSize = 16
	n := uint64(len(sr.termHashes))*8 +
		uint64(len(sr.termMeta))*streamTermMetaMemSize +
		uint64(len(sr.lenIDs))*8 +
		uint64(len(sr.lenVals))*4 +
		uint64(len(sr.dict.Offsets))*4 +
		uint64(len(sr.dict.Arena))
	if !sr.dictSharedHashes {
		n += uint64(len(sr.dict.Hashes)) * 8
	}
	return n
}

// FileSize returns the total serialized .tinF size in bytes.
func (sr *SealedReader) FileSize() int64 { return sr.size }

// DocFreq returns the document frequency for term, or 0 if absent.
func (sr *SealedReader) DocFreq(term uint64) uint32 {
	if e, ok := sr.findTerm(term); ok {
		return e.docFreq
	}
	return 0
}

// ParseTINQL compiles a TINQL query string against sr's resident CompactDict,
// supporting exact terms, prefixes, wildcards, fuzzy, ranges, MATCHES,
// boolean operators, and phrases without loading postings into RAM.
func (sr *SealedReader) ParseTINQL(input string) (Query, error) {
	return parseTINQLWithDict(sr, input)
}

// ParseNaturalQuery builds a BM25 OR query from free-text input using the
// standard TIN tokenizer, matching Index.ParseNaturalQuery under AnalyzerDefault.
func (sr *SealedReader) ParseNaturalQuery(text string) Query {
	return parseNaturalDefault(text)
}

func parseNaturalDefault(text string) Query {
	var kids []Query
	scanString(text, func(h uint64, _ uint32) {
		kids = append(kids, Query{Op: OpTerm, Term: h})
	})
	switch len(kids) {
	case 0:
		return Query{Op: OpOr}
	case 1:
		return kids[0]
	default:
		return Query{Op: OpOr, Kids: kids}
	}
}

func (sr *SealedReader) findTermIndex(term uint64) (int, bool) {
	hashes := sr.termHashes
	lo, hi := 0, len(hashes)
	for lo < hi {
		m := int(uint(lo+hi) >> 1)
		if hashes[m] < term {
			lo = m + 1
		} else {
			hi = m
		}
	}
	if lo < len(hashes) && hashes[lo] == term {
		return lo, true
	}
	return -1, false
}

func (sr *SealedReader) termEntryAt(i int) streamTermEntry {
	m := sr.termMeta[i]
	return streamTermEntry{
		hash:        sr.termHashes[i],
		termMetaOff: m.termMetaOff,
		docFreq:     m.docFreq,
		nBlocks:     m.nBlocks,
	}
}

func (sr *SealedReader) findTerm(term uint64) (streamTermEntry, bool) {
	if i, ok := sr.findTermIndex(term); ok {
		return sr.termEntryAt(i), true
	}
	return streamTermEntry{}, false
}

func (sr *SealedReader) docLength(id DocID) uint32 {
	length, _ := sr.docLen(id)
	return length
}
