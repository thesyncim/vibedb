package sparsevec

import (
	"encoding/binary"
	"fmt"
	"math"
	"sync"
	"sync/atomic"
	"unsafe"

	"github.com/thesyncim/vibedb/internal/filterset"
	"github.com/thesyncim/vibedb/internal/idxutil"
	"github.com/thesyncim/vibedb/internal/idxutil/sealed"
	"github.com/thesyncim/vibedb/internal/memlife"
	"github.com/thesyncim/vibedb/internal/storeio"
)

// VSPV002Magic identifies 64 KiB-aligned sealed v2 sparse vector mmap sidecars.
var VSPV002Magic = [8]byte{'V', 'S', 'P', 'V', '0', '0', '2', 0}

const (
	vspvSecExtIDs    uint32 = 1
	vspvSecDeleted   uint32 = 2
	vspvSecTermDict  uint32 = 3
	vspvSecBlkMaxDoc uint32 = 4
	vspvSecBlkMaxW   uint32 = 5
	vspvSecBlkScale  uint32 = 6
	vspvSecPostDocs  uint32 = 7
	vspvSecPostW16   uint32 = 8
	vspvSecPostW8    uint32 = 9
	vspvSecPostWF32  uint32 = 10

	vspvV2MetaSize    = 64
	vspvTermEntrySize = 48

	vspvTermFlagSigned uint32 = 1 << 0
)

// SealedRecordMarker opts vspvTermEntry into storeio.ViewRecords pointer-free record views.
func (vspvTermEntry) SealedRecordMarker() {}

// vspvV2Meta is the fixed 64-byte little-endian sidecar metadata block stored
// inside page 0 of a VSPV002 container. Identical layout on 64-bit and 386.
type vspvV2Meta struct {
	Dim            uint32
	NumDocs        uint32
	DeletedCount   uint32
	NumTerms       uint32
	TotalPostings  uint64
	TotalBlocks    uint64
	SignedPostings uint64
	QuantPostings  uint64
	Quantization   uint8
	BlockSize      uint8
	HasNegative    uint8
	Pad0           uint8
	Reserved0      uint32
	Reserved1      uint64
}

// vspvTermEntry is a fixed 48-byte little-endian sorted term dictionary record
// referencing slices within the flat block-max and postings slabs.
type vspvTermEntry struct {
	TermID        uint32
	Flags         uint32
	MaxWeight     float32
	PostingCount  uint32
	PostingOffset uint64
	WeightOffset  uint64
	BlockOffset   uint64
	BlockCount    uint32
	Pad0          uint32
}

// Compile-time layout assertions guaranteeing identical geometry on 64-bit and 386.
const (
	_ uint = vspvV2MetaSize - uint(unsafe.Sizeof(vspvV2Meta{}))
	_ uint = uint(unsafe.Sizeof(vspvV2Meta{})) - vspvV2MetaSize
	_ uint = 16 - uint(unsafe.Offsetof(vspvV2Meta{}.TotalPostings))
	_ uint = uint(unsafe.Offsetof(vspvV2Meta{}.TotalPostings)) - 16
	_ uint = 24 - uint(unsafe.Offsetof(vspvV2Meta{}.TotalBlocks))
	_ uint = uint(unsafe.Offsetof(vspvV2Meta{}.TotalBlocks)) - 24
	_ uint = 32 - uint(unsafe.Offsetof(vspvV2Meta{}.SignedPostings))
	_ uint = uint(unsafe.Offsetof(vspvV2Meta{}.SignedPostings)) - 32
	_ uint = 40 - uint(unsafe.Offsetof(vspvV2Meta{}.QuantPostings))
	_ uint = uint(unsafe.Offsetof(vspvV2Meta{}.QuantPostings)) - 40
	_ uint = 56 - uint(unsafe.Offsetof(vspvV2Meta{}.Reserved1))
	_ uint = uint(unsafe.Offsetof(vspvV2Meta{}.Reserved1)) - 56

	_ uint = vspvTermEntrySize - uint(unsafe.Sizeof(vspvTermEntry{}))
	_ uint = uint(unsafe.Sizeof(vspvTermEntry{})) - vspvTermEntrySize
	_ uint = 0 - uint(unsafe.Offsetof(vspvTermEntry{}.TermID))
	_ uint = uint(unsafe.Offsetof(vspvTermEntry{}.TermID)) - 0
	_ uint = 4 - uint(unsafe.Offsetof(vspvTermEntry{}.Flags))
	_ uint = uint(unsafe.Offsetof(vspvTermEntry{}.Flags)) - 4
	_ uint = 8 - uint(unsafe.Offsetof(vspvTermEntry{}.MaxWeight))
	_ uint = uint(unsafe.Offsetof(vspvTermEntry{}.MaxWeight)) - 8
	_ uint = 12 - uint(unsafe.Offsetof(vspvTermEntry{}.PostingCount))
	_ uint = uint(unsafe.Offsetof(vspvTermEntry{}.PostingCount)) - 12
	_ uint = 16 - uint(unsafe.Offsetof(vspvTermEntry{}.PostingOffset))
	_ uint = uint(unsafe.Offsetof(vspvTermEntry{}.PostingOffset)) - 16
	_ uint = 24 - uint(unsafe.Offsetof(vspvTermEntry{}.WeightOffset))
	_ uint = uint(unsafe.Offsetof(vspvTermEntry{}.WeightOffset)) - 24
	_ uint = 32 - uint(unsafe.Offsetof(vspvTermEntry{}.BlockOffset))
	_ uint = uint(unsafe.Offsetof(vspvTermEntry{}.BlockOffset)) - 32
	_ uint = 40 - uint(unsafe.Offsetof(vspvTermEntry{}.BlockCount))
	_ uint = uint(unsafe.Offsetof(vspvTermEntry{}.BlockCount)) - 40
	_ uint = 44 - uint(unsafe.Offsetof(vspvTermEntry{}.Pad0))
	_ uint = uint(unsafe.Offsetof(vspvTermEntry{}.Pad0)) - 44
)

// SealV2Option configures SealV2 container metadata.
type SealV2Option func(*sealV2Config)

type sealV2Config struct {
	generation    uint64
	tierACount    uint32
	hasTierACount bool
}

// WithSealGeneration records the generation ID in the sealed v2 ordinal table.
func WithSealGeneration(gen uint64) SealV2Option {
	return func(c *sealV2Config) { c.generation = gen }
}

// WithSealTierACount sets the Tier-A ordinal prefix length [0, tierACount).
func WithSealTierACount(tierACount uint32) SealV2Option {
	return func(c *sealV2Config) {
		c.tierACount = tierACount
		c.hasTierACount = true
	}
}

// OpenV2Option configures OpenSealedV2 verification and OS page hints.
type OpenV2Option func(*openV2Config)

type openV2Config struct {
	storeio.SealedOpenOptions
	hasExpectedFingerprint bool
	expectedFingerprint    storeio.OrdinalFingerprint
}

// WithVerifyFullSHA256 enables full-file SHA-256 verification on OpenSealedV2.
func WithVerifyFullSHA256(verify bool) OpenV2Option {
	return func(c *openV2Config) { c.VerifyFullSHA256 = verify }
}

// WithPrewarm issues OS prefetch hints (MADV_WILLNEED) on the mapped file.
func WithPrewarm(prewarm bool) OpenV2Option {
	return func(c *openV2Config) { c.Prewarm = prewarm }
}

// WithMlock attempts best-effort physical memory locking on the mapped file.
func WithMlock(mlock bool) OpenV2Option {
	return func(c *openV2Config) { c.Mlock = mlock }
}

// WithExpectedGeneration fails closed with storeio.ErrOrdinalSpaceMismatch if
// the sidecar header's generation does not equal gen.
func WithExpectedGeneration(gen uint64) OpenV2Option {
	return func(c *openV2Config) {
		c.HasExpectedGeneration = true
		c.ExpectedGeneration = gen
	}
}

// WithExpectedOrdinalFingerprint fails closed with storeio.ErrOrdinalSpaceMismatch
// if the sidecar's dense ordinal space does not match fp.
func WithExpectedOrdinalFingerprint(fp storeio.OrdinalFingerprint) OpenV2Option {
	return func(c *openV2Config) {
		c.hasExpectedFingerprint = true
		c.expectedFingerprint = fp
	}
}

// SealedIndexV2 is an immutable, 64 KiB-aligned, read-only mmap-backed sparse
// vector Block-Max MaxScore / WAND inverted index with dense uint32 ordinals
// and zero-allocation hot search.
//
// Concurrency and fault semantics:
//   - Concurrent Close() versus active searches is memory-safe via lock-free
//     reader pinning on the underlying MmapRegion; Close drains in-flight
//     readers before unmapping and rejects new calls with storeio.ErrSealedClosed.
//   - Open-time validation runs inside storeio.WithPanicOnFaultRegion. Hot-path
//     searches do not install per-call SetPanicOnFault guards so they stay
//     0 B/op; sealed backing files must remain immutable while mapped.
type SealedIndexV2 struct {
	container *storeio.SealedContainerV2

	closeMu      sync.Mutex
	closed       bool
	closeErr     error
	trackID      uint64
	trackedBytes uint64

	cfg          Config
	quant        Quantization
	hasNegative  bool
	ordinals     storeio.OrdinalTable
	ordinalFP    storeio.OrdinalFingerprint
	deleted      []uint64
	deletedCount int

	idMapMu sync.Mutex
	idMode  atomic.Uint32 // 0=unknown, 1=identity, 2=map
	idToOrd idxutil.FlatMap

	terms      []vspvTermEntry
	blkMaxDoc  []uint32
	blkMaxW    []float32
	blkScale   []float32
	postDocIDs []uint32
	postW16    []uint16
	postW8     []uint8
	postWF32   []float32
}

func (idx *SealedIndexV2) pin() bool {
	if idx == nil || idx.container == nil {
		return false
	}
	return idx.container.Region().Pin()
}

func (idx *SealedIndexV2) unpin() {
	idx.container.Region().Unpin()
}

// Close drains in-flight pinned readers and unmaps the underlying VSPV002 file.
// Idempotent and safe to invoke concurrently with readers.
func (idx *SealedIndexV2) Close() error {
	if idx == nil || idx.container == nil {
		return nil
	}
	idx.closeMu.Lock()
	defer idx.closeMu.Unlock()
	if idx.closed {
		return idx.closeErr
	}
	err := idx.container.Close()
	idx.idMapMu.Lock()
	idx.idToOrd = idxutil.FlatMap{}
	idx.idMode.Store(0)
	idx.idMapMu.Unlock()
	if err == nil && idx.trackedBytes > 0 {
		memlife.RecordFree(memlife.TagVGraph, idx.trackID, idx.trackedBytes)
		idx.trackID = 0
		idx.trackedBytes = 0
	}
	idx.closed = true
	idx.closeErr = err
	return err
}

// Config returns the index configuration recorded in the sealed sidecar.
func (idx *SealedIndexV2) Config() Config { return idx.cfg }

// OrdinalMeta returns a copy of the generation-scoped dense ordinal metadata.
// Safe to call concurrently with or after Close (value copy, 0 allocs).
func (idx *SealedIndexV2) OrdinalMeta() storeio.OrdinalMeta {
	if idx == nil {
		return storeio.OrdinalMeta{}
	}
	return idx.ordinals.Meta()
}

// OrdinalFingerprint returns the cached ordinal-space fingerprint computed at
// Open time. Safe to call concurrently with or after Close (0 allocs).
func (idx *SealedIndexV2) OrdinalFingerprint() storeio.OrdinalFingerprint {
	if idx == nil {
		return storeio.OrdinalFingerprint{}
	}
	return idx.ordinalFP
}

// SameOrdinalSpace reports whether idx and other share an identical dense
// ordinal space (generation, count, Tier-A prefix, and external IDs).
// Safe to call concurrently with or after Close (0 allocs).
func (idx *SealedIndexV2) SameOrdinalSpace(other interface {
	OrdinalFingerprint() storeio.OrdinalFingerprint
}) bool {
	return idx != nil && other != nil && idx.ordinalFP == other.OrdinalFingerprint()
}

// ExternalID resolves dense ordinal ord to its external uint64 ID while
// holding a lock-free reader pin on the mapped region (0 allocs).
// Returns (0, false) if ord is out of range or idx has been closed.
func (idx *SealedIndexV2) ExternalID(ord uint32) (uint64, bool) {
	if !idx.pin() {
		return 0, false
	}
	id, ok := idx.ordinals.ExternalID(ord)
	idx.unpin()
	return id, ok
}

// WithOrdinals pins the underlying mmap region for the duration of fn and
// invokes fn with the dense OrdinalTable view. Returns storeio.ErrSealedClosed
// if idx has been closed. Callers must not retain the OrdinalTable or slices
// derived from it after fn returns.
func (idx *SealedIndexV2) WithOrdinals(fn func(storeio.OrdinalTable) error) error {
	if fn == nil {
		return nil
	}
	if !idx.pin() {
		return storeio.ErrSealedClosed
	}
	defer idx.unpin()
	return fn(idx.ordinals)
}

// Len returns the number of live (non-deleted) documents.
func (idx *SealedIndexV2) Len() int {
	if idx == nil {
		return 0
	}
	return int(idx.ordinals.Count()) - idx.deletedCount
}

// TotalDocs returns total dense ordinals including tombstones.
func (idx *SealedIndexV2) TotalDocs() int { return int(idx.ordinals.Count()) }

// ActiveTerms returns the number of active posting lists in the dictionary.
func (idx *SealedIndexV2) ActiveTerms() int { return len(idx.terms) }

// lookupTerm performs an allocation-free binary search over the sorted mmapped
// term dictionary.
func (idx *SealedIndexV2) lookupTerm(termID uint32) (int, bool) {
	terms := idx.terms
	lo, hi := 0, len(terms)
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if terms[mid].TermID < termID {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	if lo < len(terms) && terms[lo].TermID == termID {
		return lo, true
	}
	return -1, false
}

// Search finds the top-k highest inner-product documents matching query.
func (idx *SealedIndexV2) Search(query SparseVec, k int) ([]Hit, error) {
	scratch := NewSearchScratch()
	hits, err := idx.SearchInto(query, k, nil, scratch)
	if err != nil {
		return nil, err
	}
	out := make([]Hit, len(hits))
	copy(out, hits)
	return out, nil
}

// SearchInto finds the top-k highest inner-product documents matching query
// (and optional filter) using exact SIMD Windowed Block-Max MaxScore / WAND.
// Warm calls with a caller-owned scratch execute with 0 B/op, 0 allocs/op and
// exact score/top-k parity against in-memory SparseIndex.
func (idx *SealedIndexV2) SearchInto(query SparseVec, k int, filter func(docID uint64) bool, scratch *SearchScratch) ([]Hit, error) {
	return idx.SearchWithOptionsInto(query, k, filter, SearchOptions{}, scratch)
}

// ResolveOrdinal resolves an external uint64 docID to its live dense uint32
// ordinal while holding a lock-free reader pin on the mapped region. Identity
// detection and reverse map construction happen lazily on first use (zero eager
// page faults at OpenSealedV2). For identity-mapped ordinal tables
// (extIDs[i] == i), this runs in O(1) with zero map construction and zero allocs.
func (idx *SealedIndexV2) ResolveOrdinal(docID uint64) (uint32, bool) {
	if !idx.pin() {
		return 0, false
	}
	defer idx.unpin()
	mode := idx.idMode.Load()
	if mode == 0 {
		mode = idx.initIDModePinned()
	}
	if mode == 1 {
		if docID >= uint64(idx.ordinals.Count()) {
			return 0, false
		}
		ord := uint32(docID)
		if idx.deletedCount > 0 && (idx.deleted[ord>>6]&(uint64(1)<<(ord&63))) != 0 {
			return 0, false
		}
		return ord, true
	}
	return idx.idToOrd.Get(docID)
}

func (idx *SealedIndexV2) initIDModePinned() uint32 {
	idx.idMapMu.Lock()
	defer idx.idMapMu.Unlock()
	if m := idx.idMode.Load(); m != 0 {
		return m
	}
	extIDs := idx.ordinals.ExternalIDs()
	if idxutil.IdentityIDs(extIDs) {
		idx.idMode.Store(1)
		return 1
	}
	count := len(extIDs)
	live := count - idx.deletedCount
	m := idxutil.NewFlatMap(live)
	hasDel := idx.deletedCount > 0
	for u := 0; u < count; u++ {
		if hasDel && (idx.deleted[u>>6]&(uint64(1)<<(u&63))) != 0 {
			continue
		}
		m.Set(extIDs[u], uint32(u))
	}
	idx.idToOrd = m
	idx.idMode.Store(2)
	return 2
}

// WithOrdinalView pins the underlying mmap region for the duration of fn and
// invokes fn with read-only views of the dense external IDs and tombstone bitset
// (nil when no tombstones exist) without copying. Callers must not retain the
// slices after fn returns.
func (idx *SealedIndexV2) WithOrdinalView(fn func(extIDs []uint64, deleted []uint64) error) error {
	if fn == nil {
		return nil
	}
	if idx == nil {
		return storeio.ErrSealedClosed
	}
	return sealed.WithOrdinalView(idx.container, &idx.ordinals, idx.deleted, idx.deletedCount, fn)
}

// OrdinalSnapshot returns defensive copies of the sealed index's dense external
// DocID table and tombstone bitmap (nil when no tombstones exist) while pinned,
// so callers never retain mmap-aliasing slices.
func (idx *SealedIndexV2) OrdinalSnapshot() (extIDs []uint64, deleted []uint64) {
	if idx == nil {
		return nil, nil
	}
	return sealed.OrdinalSnapshot(idx.container, &idx.ordinals, idx.deleted, idx.deletedCount)
}

// SearchWithOptionsInto runs Block-Max MaxScore / WAND search with opts and
// 0 allocs/op on warm calls.
func (idx *SealedIndexV2) SearchWithOptionsInto(query SparseVec, k int, filter func(docID uint64) bool, opts SearchOptions, scratch *SearchScratch) ([]Hit, error) {
	return idx.SearchFilterSetWithOptionsInto(query, k, nil, filter, opts, scratch)
}

// SearchFilterSetInto runs Block-Max MaxScore / WAND search pushing fs directly
// into the 4096-doc window loop and 128-doc block skipper at 0 B/op, 0 allocs/op.
func (idx *SealedIndexV2) SearchFilterSetInto(query SparseVec, k int, fs *filterset.FilterSet, scratch *SearchScratch) ([]Hit, error) {
	return idx.SearchFilterSetWithOptionsInto(query, k, fs, nil, SearchOptions{}, scratch)
}

// SearchFilterSetWithOptionsInto runs Block-Max MaxScore / WAND search pushing
// fs into the 4096-doc window loop alongside optional legacy filter and opts.
func (idx *SealedIndexV2) SearchFilterSetWithOptionsInto(query SparseVec, k int, fs *filterset.FilterSet, filter func(docID uint64) bool, opts SearchOptions, scratch *SearchScratch) ([]Hit, error) {
	if !idx.pin() {
		return nil, storeio.ErrSealedClosed
	}
	defer idx.unpin()
	if k < 1 {
		return nil, ErrInvalidK
	}
	if query.Dim != idx.cfg.Dim {
		return nil, fmt.Errorf("%w: got %d, want %d", ErrDimMismatch, query.Dim, idx.cfg.Dim)
	}
	if len(query.Indices) != len(query.Values) {
		return nil, ErrInvalidSparseVec
	}
	if scratch == nil {
		scratch = NewSearchScratch()
	}

	scratch.hits = scratch.hits[:0]
	numDocs := idx.ordinals.Count()
	if int(numDocs)-idx.deletedCount <= 0 || len(query.Indices) == 0 || (fs != nil && fs.Popcount() == 0) {
		return scratch.hits, nil
	}

	// Pre-size scratch.sealedLists BEFORE taking &scratch.sealedLists[ci]
	// pointers so the backing slice never reallocates mid-loop.
	needLists := len(query.Indices)
	if cap(scratch.sealedLists) < needLists {
		scratch.sealedLists = make([]postingList, needLists)
	} else {
		scratch.sealedLists = scratch.sealedLists[:needLists]
	}
	defer scratch.clearSealedRefs()

	cursors := scratch.cursors[:0]
	queryHasNeg := false
	var totalQMass float32

	for i, termID := range query.Indices {
		qv := query.Values[i]
		if qv == 0 {
			continue
		}
		if !isFiniteF32(qv) {
			return nil, ErrInvalidValue
		}
		if qv < 0 {
			queryHasNeg = true
		}
		ti, ok := idx.lookupTerm(termID)
		if !ok {
			continue
		}
		te := idx.terms[ti]
		pStart := int(te.PostingOffset)
		pEnd := pStart + int(te.PostingCount)
		wStart := int(te.WeightOffset)
		wEnd := wStart + int(te.PostingCount)
		bStart := int(te.BlockOffset)
		bEnd := bStart + int(te.BlockCount)

		pl := &scratch.sealedLists[len(cursors)]
		pl.termID = te.TermID
		pl.maxWeight = te.MaxWeight
		pl.docIDs = idx.postDocIDs[pStart:pEnd:pEnd]
		pl.w16 = nil
		pl.w8 = nil
		pl.wF32 = nil
		if (te.Flags & vspvTermFlagSigned) != 0 {
			pl.wF32 = idx.postWF32[wStart:wEnd:wEnd]
		} else if idx.quant == QuantU8 {
			pl.w8 = idx.postW8[wStart:wEnd:wEnd]
		} else {
			pl.w16 = idx.postW16[wStart:wEnd:wEnd]
		}
		pl.blockMaxDoc = idx.blkMaxDoc[bStart:bEnd:bEnd]
		pl.blockMaxW = idx.blkMaxW[bStart:bEnd:bEnd]
		pl.blockScale = idx.blkScale[bStart:bEnd:bEnd]

		var c listCursor
		c.init(pl, qv)
		cursors = append(cursors, c)
		if qv > 0 {
			totalQMass += qv
		}
	}
	scratch.cursors = cursors

	return searchCursorsInto(
		numDocs,
		idx.ordinals.ExternalIDs(),
		idx.deleted,
		idx.deletedCount > 0,
		idx.quant,
		idx.hasNegative,
		queryHasNeg,
		totalQMass,
		k,
		fs,
		filter,
		opts,
		scratch,
	), nil
}

func encodeVSPVMetaV2(dst []byte, m vspvV2Meta) {
	binary.LittleEndian.PutUint32(dst[0:4], m.Dim)
	binary.LittleEndian.PutUint32(dst[4:8], m.NumDocs)
	binary.LittleEndian.PutUint32(dst[8:12], m.DeletedCount)
	binary.LittleEndian.PutUint32(dst[12:16], m.NumTerms)
	binary.LittleEndian.PutUint64(dst[16:24], m.TotalPostings)
	binary.LittleEndian.PutUint64(dst[24:32], m.TotalBlocks)
	binary.LittleEndian.PutUint64(dst[32:40], m.SignedPostings)
	binary.LittleEndian.PutUint64(dst[40:48], m.QuantPostings)
	dst[48] = m.Quantization
	dst[49] = m.BlockSize
	dst[50] = m.HasNegative
	dst[51] = m.Pad0
	binary.LittleEndian.PutUint32(dst[52:56], m.Reserved0)
	binary.LittleEndian.PutUint64(dst[56:64], m.Reserved1)
}

func decodeVSPVMetaV2(src []byte) vspvV2Meta {
	return vspvV2Meta{
		Dim:            binary.LittleEndian.Uint32(src[0:4]),
		NumDocs:        binary.LittleEndian.Uint32(src[4:8]),
		DeletedCount:   binary.LittleEndian.Uint32(src[8:12]),
		NumTerms:       binary.LittleEndian.Uint32(src[12:16]),
		TotalPostings:  binary.LittleEndian.Uint64(src[16:24]),
		TotalBlocks:    binary.LittleEndian.Uint64(src[24:32]),
		SignedPostings: binary.LittleEndian.Uint64(src[32:40]),
		QuantPostings:  binary.LittleEndian.Uint64(src[40:48]),
		Quantization:   src[48],
		BlockSize:      src[49],
		HasNegative:    src[50],
		Pad0:           src[51],
		Reserved0:      binary.LittleEndian.Uint32(src[52:56]),
		Reserved1:      binary.LittleEndian.Uint64(src[56:64]),
	}
}

func encodeVSPVTermEntry(dst []byte, e vspvTermEntry) {
	binary.LittleEndian.PutUint32(dst[0:4], e.TermID)
	binary.LittleEndian.PutUint32(dst[4:8], e.Flags)
	binary.LittleEndian.PutUint32(dst[8:12], math.Float32bits(e.MaxWeight))
	binary.LittleEndian.PutUint32(dst[12:16], e.PostingCount)
	binary.LittleEndian.PutUint64(dst[16:24], e.PostingOffset)
	binary.LittleEndian.PutUint64(dst[24:32], e.WeightOffset)
	binary.LittleEndian.PutUint64(dst[32:40], e.BlockOffset)
	binary.LittleEndian.PutUint32(dst[40:44], e.BlockCount)
	binary.LittleEndian.PutUint32(dst[44:48], e.Pad0)
}
