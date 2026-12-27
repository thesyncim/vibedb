package colbert

import (
	"encoding/binary"
	"sync"
	"unsafe"

	"github.com/thesyncim/vibedb/internal/idxutil"
	"github.com/thesyncim/vibedb/internal/idxutil/sealed"
	"github.com/thesyncim/vibedb/internal/memlife"
	"github.com/thesyncim/vibedb/internal/storeio"
)

// VCOLB002Magic identifies 64 KiB-aligned sealed v2 ColBERT mmap sidecars.
var VCOLB002Magic = [8]byte{'V', 'C', 'O', 'L', 'B', '0', '0', '2'}

const (
	vcolbSecExtIDs     uint32 = 1
	vcolbSecDocOffsets uint32 = 2
	vcolbSecDeleted    uint32 = 3
	vcolbSecTokenData  uint32 = 4
	vcolbSecTokenMeta  uint32 = 5

	vcolbV2MetaSize = 48
)

// SealedRecordMarker opts SQ8Meta into storeio.ViewRecords pointer-free record views.
func (SQ8Meta) SealedRecordMarker() {}

// SealedRecordMarker opts Q2Meta into storeio.ViewRecords pointer-free record views.
func (Q2Meta) SealedRecordMarker() {}

// vcolbV2Meta is the fixed 48-byte little-endian sidecar metadata block stored
// inside page 0 of a VCOLB002 container. Identical layout on 64-bit and 386.
type vcolbV2Meta struct {
	Dim             uint32
	NumDocs         uint32
	DeletedCount    uint32
	TokenStride     uint32
	TotalTokens     uint64
	Quantization    uint8
	AsymmetricQuery uint8
	Pad0            uint16
	Reserved0       uint32
	Reserved1       uint64
	Reserved2       uint64
}

// Compile-time layout assertions guaranteeing identical geometry on 64-bit and 386.
const (
	_ uint = vcolbV2MetaSize - uint(unsafe.Sizeof(vcolbV2Meta{}))
	_ uint = uint(unsafe.Sizeof(vcolbV2Meta{})) - vcolbV2MetaSize
	_ uint = 16 - uint(unsafe.Offsetof(vcolbV2Meta{}.TotalTokens))
	_ uint = uint(unsafe.Offsetof(vcolbV2Meta{}.TotalTokens)) - 16
	_ uint = 32 - uint(unsafe.Offsetof(vcolbV2Meta{}.Reserved1))
	_ uint = uint(unsafe.Offsetof(vcolbV2Meta{}.Reserved1)) - 32
	_ uint = 40 - uint(unsafe.Offsetof(vcolbV2Meta{}.Reserved2))
	_ uint = uint(unsafe.Offsetof(vcolbV2Meta{}.Reserved2)) - 40

	_ uint = 12 - uint(unsafe.Sizeof(SQ8Meta{}))
	_ uint = uint(unsafe.Sizeof(SQ8Meta{})) - 12
	_ uint = 0 - uint(unsafe.Offsetof(SQ8Meta{}.Offset))
	_ uint = uint(unsafe.Offsetof(SQ8Meta{}.Offset)) - 0
	_ uint = 4 - uint(unsafe.Offsetof(SQ8Meta{}.Scale))
	_ uint = uint(unsafe.Offsetof(SQ8Meta{}.Scale)) - 4
	_ uint = 8 - uint(unsafe.Offsetof(SQ8Meta{}.SumR))
	_ uint = uint(unsafe.Offsetof(SQ8Meta{}.SumR)) - 8

	_ uint = 12 - uint(unsafe.Sizeof(Q2Meta{}))
	_ uint = uint(unsafe.Sizeof(Q2Meta{})) - 12
	_ uint = 0 - uint(unsafe.Offsetof(Q2Meta{}.Offset))
	_ uint = uint(unsafe.Offsetof(Q2Meta{}.Offset)) - 0
	_ uint = 4 - uint(unsafe.Offsetof(Q2Meta{}.Scale))
	_ uint = uint(unsafe.Offsetof(Q2Meta{}.Scale)) - 4
	_ uint = 8 - uint(unsafe.Offsetof(Q2Meta{}.SumCode))
	_ uint = uint(unsafe.Offsetof(Q2Meta{}.SumCode)) - 8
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

// SealedIndexV2 is an immutable, 64 KiB-aligned, read-only mmap-backed ColBERT
// multi-vector index indexed directly by dense uint32 ordinals.
// Warm ScoreOrdinal and RerankOrdinalsInto calls execute with 0 B/op, 0 allocs/op
// and bit-exact MaxSim parity against in-memory Index.
//
// Concurrency and fault semantics:
//   - Concurrent Close() versus active scoring is memory-safe via lock-free
//     reader pinning on the underlying MmapRegion; Close drains in-flight
//     readers before unmapping and rejects new calls with storeio.ErrSealedClosed.
//   - Open-time validation runs inside storeio.WithPanicOnFaultRegion. Hot-path
//     scoring does not install per-call SetPanicOnFault guards so it stays
//     0 B/op; sealed backing files must remain immutable while mapped.
type SealedIndexV2 struct {
	container *storeio.SealedContainerV2

	closeMu      sync.Mutex
	closed       bool
	closeErr     error
	trackID      uint64
	trackedBytes uint64

	tokenStore

	ordinals     storeio.OrdinalTable
	ordinalFP    storeio.OrdinalFingerprint
	docOffsets   []uint64
	deleted      []uint64
	deletedCount int
	totalTokens  int64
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

// Close drains in-flight pinned readers and unmaps the underlying VCOLB002 file.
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

// WithOrdinalView pins the underlying mmap region for the duration of fn and
// invokes fn with read-only views of the dense external DocIDs and tombstone
// bitset (nil when no tombstones exist) without copying. Returns
// storeio.ErrSealedClosed if idx has been closed. Callers must not retain the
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

// IsLiveOrdinal reports whether dense ordinal ord exists and is not tombstoned,
// holding a lock-free reader pin on the mapped region (0 allocs). Returns false
// if ord is out of range or idx has been closed.
func (idx *SealedIndexV2) IsLiveOrdinal(ord uint32) bool {
	if !idx.pin() {
		return false
	}
	defer idx.unpin()
	if ord >= idx.ordinals.Count() {
		return false
	}
	if idx.deletedCount == 0 {
		return true
	}
	w := int(ord >> 6)
	if w >= len(idx.deleted) {
		return true
	}
	return (idx.deleted[w] & (uint64(1) << (ord & 63))) == 0
}

// Len returns the number of live (non-deleted) documents.
func (idx *SealedIndexV2) Len() int { return int(idx.ordinals.Count()) - idx.deletedCount }

// TotalDocs returns total dense ordinals including tombstones.
func (idx *SealedIndexV2) TotalDocs() int { return int(idx.ordinals.Count()) }

// TotalTokens returns the total number of indexed tokens across all documents.
func (idx *SealedIndexV2) TotalTokens() int64 { return idx.totalTokens }

// ScoreOrdinal computes the bit-exact MaxSim late-interaction score between
// queryTokens (length nQ * Dim) and dense ordinal ord, reporting ok=false if
// ord is out of range or tombstoned. Warm calls with a caller-owned scratch
// execute with 0 B/op, 0 allocs/op.
func (idx *SealedIndexV2) ScoreOrdinal(queryTokens []float32, ord uint32, scratch *SearchScratch) (score float32, ok bool, err error) {
	if !idx.pin() {
		return 0, false, storeio.ErrSealedClosed
	}
	defer idx.unpin()
	nQ, err := validateTokens(queryTokens, idx.dim)
	if err != nil {
		return 0, false, err
	}
	if ord >= idx.ordinals.Count() {
		return 0, false, nil
	}
	if idx.deletedCount > 0 && (idx.deleted[ord>>6]&(uint64(1)<<(ord&63))) != 0 {
		return 0, false, nil
	}
	if scratch == nil {
		scratch = NewSearchScratch()
	}
	idx.prepareQuery(queryTokens, nQ, scratch)
	return idx.scoreTokens(queryTokens, nQ, int(idx.docOffsets[ord]), int(idx.docOffsets[ord+1]), scratch), true, nil
}

// RerankOrdinalsInto scores candidateOrdinals against queryTokens (flat nQ * Dim)
// using register-blocked SIMD MaxSim, returning up to k top hits ordered by
// descending Score (ties broken by ascending DocID).
//
// The returned slice aliases scratch.hits. Warm calls execute with 0 B/op, 0 allocs/op
// and zero hash lookups.
func (idx *SealedIndexV2) RerankOrdinalsInto(queryTokens []float32, candidateOrdinals []uint32, k int, scratch *SearchScratch) ([]Hit, error) {
	if !idx.pin() {
		return nil, storeio.ErrSealedClosed
	}
	defer idx.unpin()
	if k < 1 {
		return nil, ErrInvalidK
	}
	nQ, err := validateTokens(queryTokens, idx.dim)
	if err != nil {
		return nil, err
	}
	if scratch == nil {
		scratch = NewSearchScratch()
	}

	scratch.hits = scratch.hits[:0]
	count := idx.ordinals.Count()
	if len(candidateOrdinals) == 0 || int(count)-idx.deletedCount <= 0 {
		return scratch.hits, nil
	}

	idx.prepareQuery(queryTokens, nQ, scratch)

	heap := scratch.heap[:0]
	hasDel := idx.deletedCount > 0
	deleted := idx.deleted
	for _, ord := range candidateOrdinals {
		if ord >= count {
			continue
		}
		if hasDel && (deleted[ord>>6]&(uint64(1)<<(ord&63))) != 0 {
			continue
		}
		score := idx.scoreTokens(queryTokens, nQ, int(idx.docOffsets[ord]), int(idx.docOffsets[ord+1]), scratch)
		cand := Hit{DocID: idx.ordinals.MustExternalID(ord), Score: score}
		if len(heap) < k {
			heap = idxutil.NaNLast.Push(heap, cand)
		} else if idxutil.NaNLast.Better(cand, heap[0]) {
			idxutil.NaNLast.ReplaceRoot(heap, cand)
		}
	}

	scratch.hits = idxutil.NaNLast.DrainInto(scratch.hits, heap)
	scratch.heap = heap[:0]
	return scratch.hits, nil
}

func expectedTokenStride(dim int, quant Quantization) int {
	switch quant {
	case QuantF32:
		return align8(dim)
	case QuantSQ8:
		return align16(dim)
	case Quant2Bit, QuantBinary:
		return bitplaneBytesForDim(dim)
	default:
		return 0
	}
}

func encodeVCOLBMetaV2(dst []byte, m vcolbV2Meta) {
	binary.LittleEndian.PutUint32(dst[0:4], m.Dim)
	binary.LittleEndian.PutUint32(dst[4:8], m.NumDocs)
	binary.LittleEndian.PutUint32(dst[8:12], m.DeletedCount)
	binary.LittleEndian.PutUint32(dst[12:16], m.TokenStride)
	binary.LittleEndian.PutUint64(dst[16:24], m.TotalTokens)
	dst[24] = m.Quantization
	dst[25] = m.AsymmetricQuery
	binary.LittleEndian.PutUint16(dst[26:28], m.Pad0)
	binary.LittleEndian.PutUint32(dst[28:32], m.Reserved0)
	binary.LittleEndian.PutUint64(dst[32:40], m.Reserved1)
	binary.LittleEndian.PutUint64(dst[40:48], m.Reserved2)
}

func decodeVCOLBMetaV2(src []byte) vcolbV2Meta {
	return vcolbV2Meta{
		Dim:             binary.LittleEndian.Uint32(src[0:4]),
		NumDocs:         binary.LittleEndian.Uint32(src[4:8]),
		DeletedCount:    binary.LittleEndian.Uint32(src[8:12]),
		TokenStride:     binary.LittleEndian.Uint32(src[12:16]),
		TotalTokens:     binary.LittleEndian.Uint64(src[16:24]),
		Quantization:    src[24],
		AsymmetricQuery: src[25],
		Pad0:            binary.LittleEndian.Uint16(src[26:28]),
		Reserved0:       binary.LittleEndian.Uint32(src[28:32]),
		Reserved1:       binary.LittleEndian.Uint64(src[32:40]),
		Reserved2:       binary.LittleEndian.Uint64(src[40:48]),
	}
}
