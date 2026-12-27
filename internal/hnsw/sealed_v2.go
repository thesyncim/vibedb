package hnsw

import (
	"encoding/binary"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"unsafe"

	"github.com/thesyncim/vibedb/internal/idxutil"
	"github.com/thesyncim/vibedb/internal/memlife"
	"github.com/thesyncim/vibedb/internal/storeio"
)

// VHNSW002Magic identifies 64 KiB-aligned sealed v2 HNSW mmap sidecars.
var VHNSW002Magic = [8]byte{'V', 'H', 'N', 'S', 'W', '0', '0', '2'}

// ErrDocIDLookupNotBuilt reports calling ScoreExactBatchWithScratch on a
// SealedIndexV2 before explicitly building the external-ID lookup table via
// BuildDocIDLookup. Hot callers should prefer ScoreExactOrdinalsBatchWithScratch.
var ErrDocIDLookupNotBuilt = errors.New("hnsw: external docID lookup table not built; call BuildDocIDLookup or use ScoreExactOrdinalsBatchWithScratch")

const (
	vhnswSecExtIDs         uint32 = 1
	vhnswSecDeleted        uint32 = 2
	vhnswSecNodeLevels     uint32 = 3
	vhnswSecL0Count        uint32 = 4
	vhnswSecL0Neighbors    uint32 = 5
	vhnswSecUpperOffset    uint32 = 6
	vhnswSecUpperCounts    uint32 = 7
	vhnswSecUpperNeighbors uint32 = 8
	vhnswSecSQ8Vectors     uint32 = 9
	vhnswSecSQ8Meta        uint32 = 10
	vhnswSecSQ4Vectors     uint32 = 11
	vhnswSecSQ4Meta        uint32 = 12
	vhnswSecF32Vectors     uint32 = 13

	vhnswV2MetaSize        = 64
	maxAllowedEf           = 1 << 20
	maxAllowedRerankFactor = 1 << 16
)

// SealedRecordMarker opts sq8Meta into storeio.ViewRecords pointer-free record views.
func (sq8Meta) SealedRecordMarker() {}

// SealedRecordMarker opts sq4Meta into storeio.ViewRecords pointer-free record views.
func (sq4Meta) SealedRecordMarker() {}

// vhnswV2Meta is the fixed 64-byte little-endian sidecar metadata block stored
// inside page 0 of a VHNSW002 container. Identical layout on 64-bit and 386.
type vhnswV2Meta struct {
	Dim            uint32
	MaxM           uint32
	MaxM0          uint32
	EfConstruction uint32
	EfSearch       uint32
	RerankFactor   uint32
	NodeCount      uint32
	DeletedCount   uint32
	EntryPoint     int32
	MaxLevel       int32
	UpperSlotCount uint32
	Metric         uint8
	Quantization   uint8
	KeepFloat32    uint8
	Pad0           uint8
	Seed           uint64
	Reserved       uint64
}

// Compile-time layout assertions guaranteeing identical geometry on 64-bit and 386.
const (
	_ uint = vhnswV2MetaSize - uint(unsafe.Sizeof(vhnswV2Meta{}))
	_ uint = uint(unsafe.Sizeof(vhnswV2Meta{})) - vhnswV2MetaSize
	_ uint = 48 - uint(unsafe.Offsetof(vhnswV2Meta{}.Seed))
	_ uint = uint(unsafe.Offsetof(vhnswV2Meta{}.Seed)) - 48
	_ uint = 56 - uint(unsafe.Offsetof(vhnswV2Meta{}.Reserved))
	_ uint = uint(unsafe.Offsetof(vhnswV2Meta{}.Reserved)) - 56

	_ uint = sq8MetaBytes - uint(unsafe.Sizeof(sq8Meta{}))
	_ uint = uint(unsafe.Sizeof(sq8Meta{})) - sq8MetaBytes
	_ uint = 0 - uint(unsafe.Offsetof(sq8Meta{}.offset))
	_ uint = uint(unsafe.Offsetof(sq8Meta{}.offset)) - 0
	_ uint = 4 - uint(unsafe.Offsetof(sq8Meta{}.scale))
	_ uint = uint(unsafe.Offsetof(sq8Meta{}.scale)) - 4
	_ uint = 8 - uint(unsafe.Offsetof(sq8Meta{}.sumR))
	_ uint = uint(unsafe.Offsetof(sq8Meta{}.sumR)) - 8
	_ uint = 12 - uint(unsafe.Offsetof(sq8Meta{}.normSqR))
	_ uint = uint(unsafe.Offsetof(sq8Meta{}.normSqR)) - 12

	_ uint = sq4MetaBytes - uint(unsafe.Sizeof(sq4Meta{}))
	_ uint = uint(unsafe.Sizeof(sq4Meta{})) - sq4MetaBytes
	_ uint = 0 - uint(unsafe.Offsetof(sq4Meta{}.minVal))
	_ uint = uint(unsafe.Offsetof(sq4Meta{}.minVal)) - 0
	_ uint = 4 - uint(unsafe.Offsetof(sq4Meta{}.scale))
	_ uint = uint(unsafe.Offsetof(sq4Meta{}.scale)) - 4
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
// When unset, TierACount defaults to the total node count.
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

// WithVerifyFullSHA256 enables full-file SHA-256 verification on OpenSealedV2
// in addition to header and per-section CRC32C checks.
func WithVerifyFullSHA256(verify bool) OpenV2Option {
	return func(c *openV2Config) { c.VerifyFullSHA256 = verify }
}

// WithPrewarm issues OS prefetch hints (MADV_WILLNEED) on hot mapped slabs.
func WithPrewarm(prewarm bool) OpenV2Option {
	return func(c *openV2Config) { c.Prewarm = prewarm }
}

// WithMlock attempts best-effort physical memory locking on mapped slabs
// (failures are non-fatal).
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

// OrdinalResult represents one nearest-neighbor hit carrying both its dense
// uint32 ordinal and resolved external uint64 DocID.
type OrdinalResult struct {
	Ordinal  uint32
	DocID    uint64
	Distance float32
}

// SealedIndexV2 is an immutable, 64 KiB-aligned, read-only mmap-backed HNSW
// index with dense uint32 ordinals, flat vector/SQ8Meta/graph slabs, and
// zero-allocation hot-path search.
//
// Concurrency and fault semantics:
//   - Concurrent Close() versus active queries is memory-safe via lock-free
//     reader pinning on the underlying MmapRegion; Close drains in-flight
//     readers before unmapping and rejects new calls with storeio.ErrSealedClosed.
//   - Open-time header and slab validation runs inside storeio.WithPanicOnFaultRegion.
//     Hot-path queries do not install per-call SetPanicOnFault guards so they
//     remain 0 B/op; sealed backing files must remain immutable while mapped.
type SealedIndexV2 struct {
	container *storeio.SealedContainerV2

	closeMu      sync.Mutex
	closed       bool
	closeErr     error
	trackID      uint64
	trackedBytes uint64

	searchGraph
	ordinals  storeio.OrdinalTable
	ordinalFP storeio.OrdinalFingerprint

	idMapMu sync.Mutex
	idMode  atomic.Uint32 // 0=unknown, 1=identity, 2=map
	idToOrd atomic.Pointer[idxutil.IDMap]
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

// Close drains in-flight pinned readers and unmaps the underlying VHNSW002 file.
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
	idx.idToOrd.Store(nil)
	idx.idMode.Store(0)
	idx.idMapMu.Unlock()
	idx.fastScratch.Store(nil)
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

// Len returns the number of live (non-deleted) vectors.
func (idx *SealedIndexV2) Len() int { return idx.store.count - idx.deletedCount }

// TotalNodes returns total dense ordinals including tombstones.
func (idx *SealedIndexV2) TotalNodes() int { return idx.store.count }

// SQ8MetaAt returns the bit-exact affine quantization metadata for ord.
func (idx *SealedIndexV2) SQ8MetaAt(ord uint32) (offset, scale, sumR, normSqR float32, ok bool) {
	if !idx.pin() {
		return 0, 0, 0, 0, false
	}
	defer idx.unpin()
	if idx.store.quant != QuantSQ8 || uint64(ord) >= uint64(len(idx.store.meta)) {
		return 0, 0, 0, 0, false
	}
	m := idx.store.meta[ord]
	return m.offset, m.scale, m.sumR, m.normSqR, true
}

// BuildDocIDLookup explicitly builds the in-RAM external docID -> ordinal map
// required by ScoreExactBatchWithScratch. Rejects duplicate live external IDs
// fail-closed. Hot callers using ScoreExactOrdinalsBatchWithScratch never need
// to call BuildDocIDLookup.
func (idx *SealedIndexV2) BuildDocIDLookup() error {
	if !idx.pin() {
		return storeio.ErrSealedClosed
	}
	defer idx.unpin()

	if idx.idToOrd.Load() != nil {
		return nil
	}
	idx.idMapMu.Lock()
	defer idx.idMapMu.Unlock()
	if idx.idToOrd.Load() != nil {
		return nil
	}
	if id, duplicate := idx.buildDocIDLookupLocked(idx.ordinals.ExternalIDs()); duplicate {
		return fmt.Errorf("%w: duplicate live external docID %d", ErrCorruptFile, id)
	}
	return nil
}

// buildDocIDLookupLocked publishes the table only after validating all live
// IDs. The caller holds idMapMu and a region pin.
func (idx *SealedIndexV2) buildDocIDLookupLocked(ids []uint64) (uint64, bool) {
	m := idxutil.NewIDMap(len(ids) - idx.deletedCount)
	for u, id := range ids {
		if idx.deletedCount > 0 && idx.deleted[u>>6]&(uint64(1)<<(u&63)) != 0 {
			continue
		}
		if _, dup := m.Set(id, uint32(u)); dup {
			return id, true
		}
	}
	idx.idToOrd.Store(m)
	return 0, false
}

// SearchInto finds up to k approximate nearest neighbors to query, appending
// results into dst[:0]. Warm calls with cap(dst) >= k execute with 0 allocs/op.
func (idx *SealedIndexV2) SearchInto(query []float32, k, ef int, dst []SearchResult) ([]SearchResult, error) {
	return idx.SearchFilteredWithScratch(query, k, ef, nil, nil, dst)
}

// SearchFilteredInto finds up to k approximate nearest neighbors matching filter
// (or all live vectors if filter == nil), appending results into dst[:0].
func (idx *SealedIndexV2) SearchFilteredInto(query []float32, k, ef int, filter func(docID uint64) bool, dst []SearchResult) ([]SearchResult, error) {
	return idx.SearchFilteredWithScratch(query, k, ef, filter, nil, dst)
}

// SearchFilteredWithScratch runs HNSW search using caller-owned scratch memory
// (or pooled scratch when scratch == nil) with 0 allocs/op on warm calls.
func (idx *SealedIndexV2) SearchFilteredWithScratch(query []float32, k, ef int, filter func(docID uint64) bool, scratch *SearchScratch, dst []SearchResult) ([]SearchResult, error) {
	if !idx.pin() {
		return nil, storeio.ErrSealedClosed
	}
	defer idx.unpin()
	if k < 1 {
		return nil, ErrInvalidK
	}
	if err := validateVector(query, idx.dim); err != nil {
		return nil, err
	}

	return idx.searchDocs(query, k, ef, idx.ordinals.ExternalIDs(), nil, filter, FilterSearchOptions{}, false, scratch, dst), nil
}

// SearchOrdinalsInto runs HNSW search returning dense uint32 ordinals and
// resolved external IDs directly into dst[:0] with 0 allocs/op on warm calls.
func (idx *SealedIndexV2) SearchOrdinalsInto(query []float32, k, ef int, filter func(ord uint32) bool, scratch *SearchScratch, dst []OrdinalResult) ([]OrdinalResult, error) {
	if !idx.pin() {
		return nil, storeio.ErrSealedClosed
	}
	defer idx.unpin()
	if k < 1 {
		return nil, ErrInvalidK
	}
	if err := validateVector(query, idx.dim); err != nil {
		return nil, err
	}

	return idx.searchOrdinals(query, k, ef, idx.ordinals.ExternalIDs(), nil, filter, FilterSearchOptions{}, scratch, dst), nil
}

// ScoreExactOrdinalsBatchWithScratch computes exact distances (float32 when
// KeepFloat32 is true, or asymmetric SQ8/SQ4 scoring otherwise) for a batch of
// dense uint32 ordinals in O(1) per ordinal with zero hash maps and 0 allocs/op.
func (idx *SealedIndexV2) ScoreExactOrdinalsBatchWithScratch(
	query []float32,
	ordinals []uint32,
	scratch *SearchScratch,
	outDists []float32,
	outFound []bool,
) error {
	if !idx.pin() {
		return storeio.ErrSealedClosed
	}
	defer idx.unpin()
	if err := validateVector(query, idx.dim); err != nil {
		return err
	}
	if len(outDists) < len(ordinals) || len(outFound) < len(ordinals) {
		return ErrInvalidConfig
	}
	if len(ordinals) == 0 {
		return nil
	}

	idx.scoreOrdinals(query, ordinals, scratch, outDists, outFound)
	return nil
}

// ScoreExactBatchWithScratch provides external-ID batch scoring parity with
// Index.ScoreExactBatchWithScratch after the caller explicitly opts in via
// BuildDocIDLookup. Returns ErrDocIDLookupNotBuilt if BuildDocIDLookup has not
// been called (no silent O(N) heap allocation on hot paths). Warm calls execute
// with 0 allocs/op.
func (idx *SealedIndexV2) ScoreExactBatchWithScratch(
	query []float32,
	docIDs []uint64,
	scratch *SearchScratch,
	outDists []float32,
	outFound []bool,
) error {
	if !idx.pin() {
		return storeio.ErrSealedClosed
	}
	defer idx.unpin()
	idMap := idx.idToOrd.Load()
	if idMap == nil {
		return ErrDocIDLookupNotBuilt
	}
	if err := validateVector(query, idx.dim); err != nil {
		return err
	}
	if len(outDists) < len(docIDs) || len(outFound) < len(docIDs) {
		return ErrInvalidConfig
	}
	if len(docIDs) == 0 {
		return nil
	}

	idx.scoreDocs(query, idMap, docIDs, scratch, outDists, outFound)
	return nil
}

func sortOrdinalResults(items []OrdinalResult) {
	n := len(items)
	if n <= 1 {
		return
	}
	if n <= 24 {
		for i := 1; i < n; i++ {
			cur := items[i]
			j := i - 1
			for j >= 0 && ordinalResultLess(cur, items[j]) {
				items[j+1] = items[j]
				j--
			}
			items[j+1] = cur
		}
		return
	}
	for i := n/2 - 1; i >= 0; i-- {
		siftDownOrdinalResultMax(items, i, n)
	}
	for end := n - 1; end > 0; end-- {
		items[0], items[end] = items[end], items[0]
		siftDownOrdinalResultMax(items, 0, end)
	}
}

func siftDownOrdinalResultMax(items []OrdinalResult, root, n int) {
	i := root
	for {
		left := (i << 1) + 1
		if left >= n {
			break
		}
		largest := left
		if right := left + 1; right < n && ordinalResultLess(items[left], items[right]) {
			largest = right
		}
		if !ordinalResultLess(items[i], items[largest]) {
			break
		}
		items[i], items[largest] = items[largest], items[i]
		i = largest
	}
}

func ordinalResultLess(a, b OrdinalResult) bool {
	if a.Distance != b.Distance {
		return a.Distance < b.Distance
	}
	if a.DocID != b.DocID {
		return a.DocID < b.DocID
	}
	return a.Ordinal < b.Ordinal
}

func encodeVHNSWMetaV2(dst []byte, m vhnswV2Meta) {
	binary.LittleEndian.PutUint32(dst[0:4], m.Dim)
	binary.LittleEndian.PutUint32(dst[4:8], m.MaxM)
	binary.LittleEndian.PutUint32(dst[8:12], m.MaxM0)
	binary.LittleEndian.PutUint32(dst[12:16], m.EfConstruction)
	binary.LittleEndian.PutUint32(dst[16:20], m.EfSearch)
	binary.LittleEndian.PutUint32(dst[20:24], m.RerankFactor)
	binary.LittleEndian.PutUint32(dst[24:28], m.NodeCount)
	binary.LittleEndian.PutUint32(dst[28:32], m.DeletedCount)
	binary.LittleEndian.PutUint32(dst[32:36], uint32(m.EntryPoint))
	binary.LittleEndian.PutUint32(dst[36:40], uint32(m.MaxLevel))
	binary.LittleEndian.PutUint32(dst[40:44], m.UpperSlotCount)
	dst[44] = m.Metric
	dst[45] = m.Quantization
	dst[46] = m.KeepFloat32
	dst[47] = m.Pad0
	binary.LittleEndian.PutUint64(dst[48:56], m.Seed)
	binary.LittleEndian.PutUint64(dst[56:64], m.Reserved)
}

func decodeVHNSWMetaV2(src []byte) vhnswV2Meta {
	return vhnswV2Meta{
		Dim:            binary.LittleEndian.Uint32(src[0:4]),
		MaxM:           binary.LittleEndian.Uint32(src[4:8]),
		MaxM0:          binary.LittleEndian.Uint32(src[8:12]),
		EfConstruction: binary.LittleEndian.Uint32(src[12:16]),
		EfSearch:       binary.LittleEndian.Uint32(src[16:20]),
		RerankFactor:   binary.LittleEndian.Uint32(src[20:24]),
		NodeCount:      binary.LittleEndian.Uint32(src[24:28]),
		DeletedCount:   binary.LittleEndian.Uint32(src[28:32]),
		EntryPoint:     int32(binary.LittleEndian.Uint32(src[32:36])),
		MaxLevel:       int32(binary.LittleEndian.Uint32(src[36:40])),
		UpperSlotCount: binary.LittleEndian.Uint32(src[40:44]),
		Metric:         src[44],
		Quantization:   src[45],
		KeepFloat32:    src[46],
		Pad0:           src[47],
		Seed:           binary.LittleEndian.Uint64(src[48:56]),
		Reserved:       binary.LittleEndian.Uint64(src[56:64]),
	}
}
