package hnsw

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"math/bits"
	"sync"
	"sync/atomic"
	"unsafe"

	"github.com/thesyncim/vibedb/internal/filterset"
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
	verifyFullSHA256       bool
	prewarm                bool
	mlock                  bool
	hasExpectedGeneration  bool
	expectedGeneration     uint64
	hasExpectedFingerprint bool
	expectedFingerprint    storeio.OrdinalFingerprint
}

// WithVerifyFullSHA256 enables full-file SHA-256 verification on OpenSealedV2
// in addition to header and per-section CRC32C checks.
func WithVerifyFullSHA256(verify bool) OpenV2Option {
	return func(c *openV2Config) { c.verifyFullSHA256 = verify }
}

// WithPrewarm issues OS prefetch hints (MADV_WILLNEED) on hot mapped slabs.
func WithPrewarm(prewarm bool) OpenV2Option {
	return func(c *openV2Config) { c.prewarm = prewarm }
}

// WithMlock attempts best-effort physical memory locking on mapped slabs
// (failures are non-fatal).
func WithMlock(mlock bool) OpenV2Option {
	return func(c *openV2Config) { c.mlock = mlock }
}

// WithExpectedGeneration fails closed with storeio.ErrOrdinalSpaceMismatch if
// the sidecar header's generation does not equal gen.
func WithExpectedGeneration(gen uint64) OpenV2Option {
	return func(c *openV2Config) {
		c.hasExpectedGeneration = true
		c.expectedGeneration = gen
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

	cfg   Config
	dim   int
	maxM  int
	maxM0 int

	ordinals  storeio.OrdinalTable
	ordinalFP storeio.OrdinalFingerprint
	store     vectorStore

	l0Neighbors    []uint32
	l0Count        []uint16
	nodeLevels     []uint8
	upperOffset    []uint32
	upperNeighbors []uint32
	upperCounts    []uint16

	entryPoint   int32
	maxLevel     int32
	deleted      []uint64
	deletedCount int

	idMapMu sync.Mutex
	idMode  atomic.Uint32 // 0=unknown, 1=identity, 2=map
	idToOrd atomic.Pointer[u64ToU32Table]

	fastScratch atomic.Pointer[SearchScratch]
	scratchPool sync.Pool
}

// SealV2 atomically serializes idx into a 64 KiB-aligned VHNSW002 mmap sidecar
// at path (temp file -> chmod 0600 -> write -> fsync -> close -> rename -> dir fsync).
func SealV2(path string, idx *Index, opts ...SealV2Option) error {
	if idx == nil {
		return fmt.Errorf("%w: nil index", ErrInvalidConfig)
	}
	var sc sealV2Config
	for _, opt := range opts {
		if opt != nil {
			opt(&sc)
		}
	}

	idx.mu.RLock()
	defer idx.mu.RUnlock()

	nodeCount := idx.store.count
	if nodeCount < 0 || uint64(nodeCount) > math.MaxUint32 {
		return ErrIndexFull
	}
	tierACount := uint32(nodeCount)
	if sc.hasTierACount {
		tierACount = sc.tierACount
	}
	ordMeta := storeio.OrdinalMeta{
		Generation: sc.generation,
		Count:      uint32(nodeCount),
		TierACount: tierACount,
	}
	if err := ordMeta.Validate(); err != nil {
		return err
	}

	var keepF32 uint8
	if idx.store.keepF32 {
		keepF32 = 1
	}
	if uint64(len(idx.upperCounts)) > math.MaxUint32 {
		return ErrIndexFull
	}
	upperSlotCount := uint32(len(idx.upperCounts))
	meta := vhnswV2Meta{
		Dim:            uint32(idx.dim),
		MaxM:           uint32(idx.maxM),
		MaxM0:          uint32(idx.maxM0),
		EfConstruction: uint32(idx.cfg.EfConstruction),
		EfSearch:       uint32(idx.cfg.EfSearch),
		RerankFactor:   uint32(idx.cfg.RerankFactor),
		NodeCount:      uint32(nodeCount),
		DeletedCount:   uint32(idx.deletedCount),
		EntryPoint:     idx.entryPoint,
		MaxLevel:       idx.maxLevel,
		UpperSlotCount: upperSlotCount,
		Metric:         uint8(idx.cfg.Metric),
		Quantization:   uint8(idx.cfg.Quantization),
		KeepFloat32:    keepF32,
		Seed:           idx.rngState,
	}
	var metaBuf [vhnswV2MetaSize]byte
	encodeVHNSWMetaV2(metaBuf[:], meta)

	sections := make([]storeio.SealedSectionInput, 0, 13)
	if nodeCount > 0 {
		// 1. Dense Ordinal External IDs.
		sections = append(sections, storeio.SealedSectionInput{
			ID:       vhnswSecExtIDs,
			ElemSize: 8,
			Length:   uint64(nodeCount) * 8,
			Write: func(w io.Writer) error {
				return writeUint64SliceLE(w, idx.docIDs[:nodeCount])
			},
		})

		// 2. Tombstone bitmap (omitted when DeletedCount == 0).
		if idx.deletedCount > 0 {
			words := int((uint64(nodeCount) + 63) / 64)
			sections = append(sections, storeio.SealedSectionInput{
				ID:       vhnswSecDeleted,
				ElemSize: 8,
				Length:   uint64(words) * 8,
				Write: func(w io.Writer) error {
					return writeUint64SliceLE(w, idx.deleted[:words])
				},
			})
		}

		// 3. Node levels.
		sections = append(sections, storeio.SealedSectionInput{
			ID:       vhnswSecNodeLevels,
			ElemSize: 1,
			Length:   uint64(nodeCount),
			Write: func(w io.Writer) error {
				_, err := w.Write(idx.nodeLevels[:nodeCount])
				return err
			},
		})

		// 4. Layer-0 degree counts.
		sections = append(sections, storeio.SealedSectionInput{
			ID:       vhnswSecL0Count,
			ElemSize: 2,
			Length:   uint64(nodeCount) * 2,
			Write: func(w io.Writer) error {
				return writeUint16SliceLE(w, idx.l0Count[:nodeCount])
			},
		})

		// 5. Layer-0 fixed-stride neighbor slab (zero unused trailing slots for determinism).
		sections = append(sections, storeio.SealedSectionInput{
			ID:       vhnswSecL0Neighbors,
			ElemSize: 4,
			Length:   uint64(nodeCount) * uint64(idx.maxM0) * 4,
			Write: func(w io.Writer) error {
				buf := make([]byte, 0, 64<<10)
				flush := func() error {
					if len(buf) == 0 {
						return nil
					}
					_, err := w.Write(buf)
					buf = buf[:0]
					return err
				}
				rowBytes := idx.maxM0 * 4
				for u := 0; u < nodeCount; u++ {
					if cap(buf)-len(buf) < rowBytes {
						if err := flush(); err != nil {
							return err
						}
					}
					base := u * idx.maxM0
					deg := int(idx.l0Count[u])
					for j := 0; j < deg; j++ {
						buf = binary.LittleEndian.AppendUint32(buf, idx.l0Neighbors[base+j])
					}
					for j := deg; j < idx.maxM0; j++ {
						buf = binary.LittleEndian.AppendUint32(buf, 0)
					}
				}
				return flush()
			},
		})

		// 6-8. Upper-layer adjacency slabs (present when UpperSlotCount > 0).
		if upperSlotCount > 0 {
			sections = append(sections,
				storeio.SealedSectionInput{
					ID:       vhnswSecUpperOffset,
					ElemSize: 4,
					Length:   uint64(nodeCount) * 4,
					Write: func(w io.Writer) error {
						buf := make([]byte, 0, 64<<10)
						for u := 0; u < nodeCount; u++ {
							if cap(buf)-len(buf) < 4 {
								if _, err := w.Write(buf); err != nil {
									return err
								}
								buf = buf[:0]
							}
							var off uint32
							if idx.nodeLevels[u] > 0 {
								off = idx.upperOffset[u]
							}
							buf = binary.LittleEndian.AppendUint32(buf, off)
						}
						if len(buf) > 0 {
							_, err := w.Write(buf)
							return err
						}
						return nil
					},
				},
				storeio.SealedSectionInput{
					ID:       vhnswSecUpperCounts,
					ElemSize: 2,
					Length:   uint64(upperSlotCount) * 2,
					Write: func(w io.Writer) error {
						return writeUint16SliceLE(w, idx.upperCounts[:upperSlotCount])
					},
				},
				storeio.SealedSectionInput{
					ID:       vhnswSecUpperNeighbors,
					ElemSize: 4,
					Length:   uint64(upperSlotCount) * uint64(idx.maxM) * 4,
					Write: func(w io.Writer) error {
						buf := make([]byte, 0, 64<<10)
						flush := func() error {
							if len(buf) == 0 {
								return nil
							}
							_, err := w.Write(buf)
							buf = buf[:0]
							return err
						}
						rowBytes := idx.maxM * 4
						for s := 0; s < int(upperSlotCount); s++ {
							if cap(buf)-len(buf) < rowBytes {
								if err := flush(); err != nil {
									return err
								}
							}
							base := s * idx.maxM
							deg := int(idx.upperCounts[s])
							for j := 0; j < deg; j++ {
								buf = binary.LittleEndian.AppendUint32(buf, idx.upperNeighbors[base+j])
							}
							for j := deg; j < idx.maxM; j++ {
								buf = binary.LittleEndian.AppendUint32(buf, 0)
							}
						}
						return flush()
					},
				},
			)
		}

		// 9-10. SQ8 vector slab + bit-exact sq8Meta slab (offset, scale, sumR, normSqR).
		if idx.store.quant == QuantSQ8 {
			sections = append(sections,
				storeio.SealedSectionInput{
					ID:       vhnswSecSQ8Vectors,
					ElemSize: 1,
					Length:   uint64(nodeCount) * uint64(idx.dim),
					Write: func(w io.Writer) error {
						_, err := w.Write(idx.store.sq8[:nodeCount*idx.dim])
						return err
					},
				},
				storeio.SealedSectionInput{
					ID:       vhnswSecSQ8Meta,
					ElemSize: sq8MetaBytes,
					Length:   uint64(nodeCount) * sq8MetaBytes,
					Write: func(w io.Writer) error {
						buf := make([]byte, 0, 64<<10)
						flush := func() error {
							if len(buf) == 0 {
								return nil
							}
							_, err := w.Write(buf)
							buf = buf[:0]
							return err
						}
						for i := 0; i < nodeCount; i++ {
							if cap(buf)-len(buf) < sq8MetaBytes {
								if err := flush(); err != nil {
									return err
								}
							}
							m := idx.store.meta[i]
							buf = binary.LittleEndian.AppendUint32(buf, math.Float32bits(m.offset))
							buf = binary.LittleEndian.AppendUint32(buf, math.Float32bits(m.scale))
							buf = binary.LittleEndian.AppendUint32(buf, math.Float32bits(m.sumR))
							buf = binary.LittleEndian.AppendUint32(buf, math.Float32bits(m.normSqR))
						}
						return flush()
					},
				},
			)
		}

		// 11-12. SQ4 vector slab + sq4Meta slab.
		if idx.store.quant == QuantSQ4 {
			sq4Stride := idx.store.sq4Stride
			sections = append(sections,
				storeio.SealedSectionInput{
					ID:       vhnswSecSQ4Vectors,
					ElemSize: 1,
					Length:   uint64(nodeCount) * uint64(sq4Stride),
					Write: func(w io.Writer) error {
						_, err := w.Write(idx.store.sq4[:nodeCount*sq4Stride])
						return err
					},
				},
				storeio.SealedSectionInput{
					ID:       vhnswSecSQ4Meta,
					ElemSize: sq4MetaBytes,
					Length:   uint64(nodeCount) * sq4MetaBytes,
					Write: func(w io.Writer) error {
						buf := make([]byte, 0, 64<<10)
						flush := func() error {
							if len(buf) == 0 {
								return nil
							}
							_, err := w.Write(buf)
							buf = buf[:0]
							return err
						}
						for i := 0; i < nodeCount; i++ {
							if cap(buf)-len(buf) < sq4MetaBytes {
								if err := flush(); err != nil {
									return err
								}
							}
							m := idx.store.sq4Meta[i]
							buf = binary.LittleEndian.AppendUint32(buf, math.Float32bits(m.minVal))
							buf = binary.LittleEndian.AppendUint32(buf, math.Float32bits(m.scale))
						}
						return flush()
					},
				},
			)
		}

		// 13. Float32 vector slab (when KeepFloat32).
		if idx.store.keepF32 {
			sections = append(sections, storeio.SealedSectionInput{
				ID:       vhnswSecF32Vectors,
				ElemSize: 4,
				Length:   uint64(nodeCount) * uint64(idx.dim) * 4,
				Write: func(w io.Writer) error {
					return writeFloat32SliceLE(w, idx.store.f32[:nodeCount*idx.dim])
				},
			})
		}
	}

	return storeio.WriteSealedV2Atomic(path, VHNSW002Magic, 0, ordMeta, metaBuf[:], sections)
}

// OpenSealedV2 opens, memory-maps, and strictly validates a VHNSW002 sidecar.
func OpenSealedV2(path string, opts ...OpenV2Option) (*SealedIndexV2, error) {
	var oc openV2Config
	for _, opt := range opts {
		if opt != nil {
			opt(&oc)
		}
	}
	container, err := storeio.OpenSealedV2(path, VHNSW002Magic, storeio.SealedOpenOptions{
		VerifyFullSHA256:      oc.verifyFullSHA256,
		Prewarm:               oc.prewarm,
		Mlock:                 oc.mlock,
		HasExpectedGeneration: oc.hasExpectedGeneration,
		ExpectedGeneration:    oc.expectedGeneration,
	})
	if err != nil {
		return nil, mapStoreIOErr(err)
	}
	return openSealedV2Container(container, oc)
}

// openSealedV2FromRegion validates a VHNSW002 container backed by an existing
// MmapRegion (used by fuzz and guard-page tests). Closes region on error.
func openSealedV2FromRegion(region *storeio.MmapRegion, opts ...OpenV2Option) (*SealedIndexV2, error) {
	var oc openV2Config
	for _, opt := range opts {
		if opt != nil {
			opt(&oc)
		}
	}
	container, err := storeio.OpenSealedV2Region(region, VHNSW002Magic, storeio.SealedOpenOptions{
		VerifyFullSHA256:      oc.verifyFullSHA256,
		Prewarm:               oc.prewarm,
		Mlock:                 oc.mlock,
		HasExpectedGeneration: oc.hasExpectedGeneration,
		ExpectedGeneration:    oc.expectedGeneration,
	})
	if err != nil {
		return nil, mapStoreIOErr(err)
	}
	return openSealedV2Container(container, oc)
}

func openSealedV2Container(container *storeio.SealedContainerV2, oc openV2Config) (*SealedIndexV2, error) {
	var out *SealedIndexV2
	err := storeio.WithPanicOnFaultRegion(container.Region(), func() error {
		parsed, parseErr := parseSealedHNSWContainer(container, oc)
		if parseErr != nil {
			return parseErr
		}
		out = parsed
		return nil
	})
	if err != nil {
		_ = container.Close()
		return nil, mapStoreIOErr(err)
	}
	if size := container.Region().Size(); size > 0 {
		out.trackedBytes = uint64(size)
		out.trackID = memlife.RecordAlloc(memlife.TagVGraph, out.trackedBytes)
	}
	return out, nil
}

func parseSealedHNSWContainer(container *storeio.SealedContainerV2, oc openV2Config) (*SealedIndexV2, error) {
	hdr := container.Header()
	if hdr.Flags != 0 {
		return nil, fmt.Errorf("%w: unknown container flags 0x%x", ErrUnsupportedFlags, hdr.Flags)
	}

	rawMeta := container.SidecarMeta()
	if len(rawMeta) != vhnswV2MetaSize {
		return nil, fmt.Errorf("%w: invalid sidecar metadata size %d", ErrCorruptFile, len(rawMeta))
	}
	meta := decodeVHNSWMetaV2(rawMeta)
	if meta.Pad0 != 0 || meta.Reserved != 0 {
		return nil, fmt.Errorf("%w: non-zero reserved metadata fields", ErrCorruptFile)
	}
	if meta.KeepFloat32 > 1 {
		return nil, fmt.Errorf("%w: invalid KeepFloat32 %d", ErrCorruptFile, meta.KeepFloat32)
	}
	if meta.Dim == 0 || meta.Dim > maxAllowedDim {
		return nil, fmt.Errorf("%w: dim %d out of range", ErrCorruptFile, meta.Dim)
	}
	metric := Metric(meta.Metric)
	if !metric.Valid() {
		return nil, fmt.Errorf("%w: invalid metric %d", ErrCorruptFile, metric)
	}
	quant := Quantization(meta.Quantization)
	if !quant.Valid() {
		return nil, fmt.Errorf("%w: invalid quantization %d", ErrCorruptFile, quant)
	}
	keepF32 := meta.KeepFloat32 == 1
	if quant == QuantNone && !keepF32 {
		return nil, fmt.Errorf("%w: QuantNone requires float32 vectors", ErrCorruptFile)
	}
	if meta.MaxM < minM || meta.MaxM > maxM || meta.MaxM0 != meta.MaxM*2 {
		return nil, fmt.Errorf("%w: invalid M=%d MaxM0=%d", ErrCorruptFile, meta.MaxM, meta.MaxM0)
	}
	if meta.EfConstruction < meta.MaxM || meta.EfConstruction > maxAllowedEf ||
		meta.EfSearch < 1 || meta.EfSearch > maxAllowedEf ||
		meta.RerankFactor > maxAllowedRerankFactor {
		return nil, fmt.Errorf("%w: invalid efConstruction=%d efSearch=%d rerankFactor=%d", ErrCorruptFile, meta.EfConstruction, meta.EfSearch, meta.RerankFactor)
	}
	if meta.NodeCount != hdr.OrdinalCount {
		return nil, fmt.Errorf("%w: nodeCount %d != ordinalCount %d", ErrCorruptFile, meta.NodeCount, hdr.OrdinalCount)
	}
	if meta.DeletedCount > meta.NodeCount {
		return nil, fmt.Errorf("%w: deletedCount %d > nodeCount %d", ErrCorruptFile, meta.DeletedCount, meta.NodeCount)
	}

	dim := int(meta.Dim)
	maxMVal := int(meta.MaxM)
	maxM0Val := int(meta.MaxM0)
	sq4Stride := sq4PackedLen(dim)

	// Reject unknown section IDs fail-closed.
	for _, d := range container.Sections() {
		if d.ID < vhnswSecExtIDs || d.ID > vhnswSecF32Vectors {
			return nil, fmt.Errorf("%w: unknown section ID %d", ErrCorruptFile, d.ID)
		}
	}

	cfg, err := (Config{
		Dim:            dim,
		Metric:         metric,
		Quantization:   quant,
		KeepFloat32:    keepF32,
		RerankFactor:   int(meta.RerankFactor),
		M:              maxMVal,
		EfConstruction: int(meta.EfConstruction),
		EfSearch:       int(meta.EfSearch),
		Seed:           meta.Seed,
	}).normalize()
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrCorruptFile, err)
	}

	// Empty index: must have zero sections and entryPoint == maxLevel == -1.
	if meta.NodeCount == 0 {
		if meta.EntryPoint != -1 || meta.MaxLevel != -1 || meta.UpperSlotCount != 0 {
			return nil, fmt.Errorf("%w: empty index has entryPoint=%d maxLevel=%d upperSlots=%d", ErrCorruptFile, meta.EntryPoint, meta.MaxLevel, meta.UpperSlotCount)
		}
		if len(container.Sections()) != 0 {
			return nil, fmt.Errorf("%w: empty index must have no sections", ErrCorruptFile)
		}
		ordinals, err := storeio.NewOrdinalTableFromBytes(container.OrdinalMeta(), nil)
		if err != nil {
			return nil, err
		}
		ordinalFP := ordinals.Fingerprint()
		if oc.hasExpectedFingerprint && ordinalFP != oc.expectedFingerprint {
			return nil, fmt.Errorf("%w: ordinal fingerprint mismatch", storeio.ErrOrdinalSpaceMismatch)
		}
		return &SealedIndexV2{
			container: container,
			cfg:       cfg,
			dim:       dim,
			maxM:      maxMVal,
			maxM0:     maxM0Val,
			ordinals:  ordinals,
			ordinalFP: ordinalFP,
			store: vectorStore{
				dim:       dim,
				dimF:      float32(dim),
				sq4Stride: sq4Stride,
				metric:    metric,
				quant:     quant,
				keepF32:   keepF32,
			},
			entryPoint: -1,
			maxLevel:   -1,
		}, nil
	}

	if meta.NodeCount > math.MaxInt32 {
		return nil, fmt.Errorf("%w: nodeCount %d exceeds limit", ErrCorruptFile, meta.NodeCount)
	}
	if meta.EntryPoint < 0 || uint32(meta.EntryPoint) >= meta.NodeCount {
		return nil, fmt.Errorf("%w: entryPoint %d out of range [0, %d)", ErrCorruptFile, meta.EntryPoint, meta.NodeCount)
	}
	if meta.MaxLevel < 0 || meta.MaxLevel > maxAllowedLevel {
		return nil, fmt.Errorf("%w: maxLevel %d out of range", ErrCorruptFile, meta.MaxLevel)
	}

	nodeCount := int(meta.NodeCount)
	if _, ok := storeio.CheckedMulUint64(uint64(nodeCount), uint64(dim), uint64(math.MaxInt)); !ok {
		return nil, fmt.Errorf("%w: vector slab dimensions overflow int", ErrCorruptFile)
	}
	if _, ok := storeio.CheckedMulUint64(uint64(nodeCount), uint64(maxM0Val), uint64(math.MaxInt)); !ok {
		return nil, fmt.Errorf("%w: layer-0 slab dimensions overflow int", ErrCorruptFile)
	}
	if _, ok := storeio.CheckedMulUint64(uint64(meta.UpperSlotCount), uint64(maxMVal), uint64(math.MaxInt)); !ok {
		return nil, fmt.Errorf("%w: upper slab dimensions overflow int", ErrCorruptFile)
	}

	// 1. Dense Ordinal External IDs.
	extDesc, extRaw, ok := container.Section(vhnswSecExtIDs)
	if !ok || extDesc.ElemSize != 8 || !storeio.SectionLenMatches(extRaw, uint64(nodeCount), 8) {
		return nil, fmt.Errorf("%w: invalid external IDs section", ErrCorruptFile)
	}
	ordinals, err := storeio.NewOrdinalTableFromBytes(container.OrdinalMeta(), extRaw)
	if err != nil {
		return nil, err
	}
	ordinalFP := ordinals.Fingerprint()
	if oc.hasExpectedFingerprint && ordinalFP != oc.expectedFingerprint {
		return nil, fmt.Errorf("%w: ordinal fingerprint mismatch", storeio.ErrOrdinalSpaceMismatch)
	}

	// 2. Tombstone bitmap.
	var deleted []uint64
	delDesc, delRaw, hasDelSec := container.Section(vhnswSecDeleted)
	if meta.DeletedCount == 0 {
		if hasDelSec {
			return nil, fmt.Errorf("%w: unexpected tombstone section when deletedCount=0", ErrCorruptFile)
		}
	} else {
		words := (uint64(nodeCount) + 63) / 64
		if !hasDelSec || delDesc.ElemSize != 8 || !storeio.SectionLenMatches(delRaw, words, 8) {
			return nil, fmt.Errorf("%w: invalid tombstone section", ErrCorruptFile)
		}
		deleted, err = storeio.ViewUint64(delRaw)
		if err != nil {
			return nil, err
		}
		var actualDeleted uint64
		for i, w := range deleted {
			if uint64(i) == words-1 && nodeCount%64 != 0 {
				validMask := (uint64(1) << uint(nodeCount%64)) - 1
				if w&^validMask != 0 {
					return nil, fmt.Errorf("%w: non-zero padding bits in tombstone bitmap", ErrCorruptFile)
				}
			}
			actualDeleted += uint64(bits.OnesCount64(w))
		}
		if actualDeleted != uint64(meta.DeletedCount) {
			return nil, fmt.Errorf("%w: tombstone bit count %d != deletedCount %d", ErrCorruptFile, actualDeleted, meta.DeletedCount)
		}
	}

	// 3. Node levels.
	lvlDesc, lvlRaw, ok := container.Section(vhnswSecNodeLevels)
	if !ok || lvlDesc.ElemSize != 1 || !storeio.SectionLenMatches(lvlRaw, uint64(nodeCount), 1) {
		return nil, fmt.Errorf("%w: invalid nodeLevels section", ErrCorruptFile)
	}
	var totalUpper uint64
	var observedMax int32 = -1
	for u := 0; u < nodeCount; u++ {
		lv := int32(lvlRaw[u])
		if lv > maxAllowedLevel {
			return nil, fmt.Errorf("%w: node %d level %d exceeds max %d", ErrCorruptFile, u, lv, maxAllowedLevel)
		}
		if lv > observedMax {
			observedMax = lv
		}
		totalUpper += uint64(lv)
	}
	if observedMax != meta.MaxLevel {
		return nil, fmt.Errorf("%w: maxLevel %d != observed %d", ErrCorruptFile, meta.MaxLevel, observedMax)
	}
	if int32(lvlRaw[meta.EntryPoint]) != meta.MaxLevel {
		return nil, fmt.Errorf("%w: entryPoint %d level %d != maxLevel %d", ErrCorruptFile, meta.EntryPoint, lvlRaw[meta.EntryPoint], meta.MaxLevel)
	}
	if totalUpper != uint64(meta.UpperSlotCount) {
		return nil, fmt.Errorf("%w: upper slot count %d != sum(nodeLevels) %d", ErrCorruptFile, meta.UpperSlotCount, totalUpper)
	}

	// 4 & 5. Layer-0 counts and neighbors.
	l0CntDesc, l0CntRaw, ok := container.Section(vhnswSecL0Count)
	if !ok || l0CntDesc.ElemSize != 2 || !storeio.SectionLenMatches(l0CntRaw, uint64(nodeCount), 2) {
		return nil, fmt.Errorf("%w: invalid l0Count section", ErrCorruptFile)
	}
	l0Count, err := storeio.ViewUint16(l0CntRaw)
	if err != nil {
		return nil, err
	}

	l0NbrDesc, l0NbrRaw, ok := container.Section(vhnswSecL0Neighbors)
	if !ok || l0NbrDesc.ElemSize != 4 || !storeio.SectionLenMatches(l0NbrRaw, uint64(nodeCount)*uint64(maxM0Val), 4) {
		return nil, fmt.Errorf("%w: invalid l0Neighbors section", ErrCorruptFile)
	}
	l0Neighbors, err := storeio.ViewUint32(l0NbrRaw)
	if err != nil {
		return nil, err
	}
	for u := 0; u < nodeCount; u++ {
		deg := int(l0Count[u])
		if deg > maxM0Val {
			return nil, fmt.Errorf("%w: node %d l0 degree %d > maxM0 %d", ErrCorruptFile, u, deg, maxM0Val)
		}
		base := u * maxM0Val
		for j := 0; j < deg; j++ {
			nb := l0Neighbors[base+j]
			if nb >= meta.NodeCount || int(nb) == u {
				return nil, fmt.Errorf("%w: invalid l0 neighbor %d for node %d", ErrCorruptFile, nb, u)
			}
		}
		// Canonical check: trailing unused neighbor slots must be zero.
		for j := deg; j < maxM0Val; j++ {
			if l0Neighbors[base+j] != 0 {
				return nil, fmt.Errorf("%w: non-zero unused l0 neighbor slot for node %d", ErrCorruptFile, u)
			}
		}
	}

	// 6-8. Upper-layer adjacency.
	var upperOffset []uint32
	var upperCounts []uint16
	var upperNeighbors []uint32
	if meta.UpperSlotCount > 0 {
		uOffDesc, uOffRaw, ok := container.Section(vhnswSecUpperOffset)
		if !ok || uOffDesc.ElemSize != 4 || !storeio.SectionLenMatches(uOffRaw, uint64(nodeCount), 4) {
			return nil, fmt.Errorf("%w: invalid upperOffset section", ErrCorruptFile)
		}
		upperOffset, err = storeio.ViewUint32(uOffRaw)
		if err != nil {
			return nil, err
		}
		uCntDesc, uCntRaw, ok := container.Section(vhnswSecUpperCounts)
		if !ok || uCntDesc.ElemSize != 2 || !storeio.SectionLenMatches(uCntRaw, uint64(meta.UpperSlotCount), 2) {
			return nil, fmt.Errorf("%w: invalid upperCounts section", ErrCorruptFile)
		}
		upperCounts, err = storeio.ViewUint16(uCntRaw)
		if err != nil {
			return nil, err
		}
		uNbrDesc, uNbrRaw, ok := container.Section(vhnswSecUpperNeighbors)
		if !ok || uNbrDesc.ElemSize != 4 || !storeio.SectionLenMatches(uNbrRaw, uint64(meta.UpperSlotCount)*uint64(maxMVal), 4) {
			return nil, fmt.Errorf("%w: invalid upperNeighbors section", ErrCorruptFile)
		}
		upperNeighbors, err = storeio.ViewUint32(uNbrRaw)
		if err != nil {
			return nil, err
		}

		// Track every upper slot in [0, UpperSlotCount) to verify zero overlaps
		// and zero unreferenced slots.
		usedSlots := make([]uint64, (uint64(meta.UpperSlotCount)+63)/64)
		for u := 0; u < nodeCount; u++ {
			lv := int(lvlRaw[u])
			if lv == 0 {
				if upperOffset[u] != 0 {
					return nil, fmt.Errorf("%w: level-0 node %d has non-zero upperOffset %d", ErrCorruptFile, u, upperOffset[u])
				}
				continue
			}
			slotStart := uint64(upperOffset[u])
			if _, ok := storeio.CheckedAddUint64(slotStart, uint64(lv), uint64(meta.UpperSlotCount)); !ok {
				return nil, fmt.Errorf("%w: node %d upperOffset %d + level %d out of range", ErrCorruptFile, u, slotStart, lv)
			}
			for l := 1; l <= lv; l++ {
				slot := int(slotStart) + (l - 1)
				wIdx := slot >> 6
				mask := uint64(1) << (uint(slot) & 63)
				if usedSlots[wIdx]&mask != 0 {
					return nil, fmt.Errorf("%w: overlapping upper slot %d for node %d", ErrCorruptFile, slot, u)
				}
				usedSlots[wIdx] |= mask

				deg := int(upperCounts[slot])
				if deg > maxMVal {
					return nil, fmt.Errorf("%w: node %d layer %d degree %d > M %d", ErrCorruptFile, u, l, deg, maxMVal)
				}
				base := slot * maxMVal
				for j := 0; j < deg; j++ {
					nb := upperNeighbors[base+j]
					if nb >= meta.NodeCount || int(nb) == u || int(lvlRaw[nb]) < l {
						return nil, fmt.Errorf("%w: invalid layer-%d neighbor %d for node %d", ErrCorruptFile, l, nb, u)
					}
				}
				for j := deg; j < maxMVal; j++ {
					if upperNeighbors[base+j] != 0 {
						return nil, fmt.Errorf("%w: non-zero unused layer-%d neighbor slot for node %d", ErrCorruptFile, l, u)
					}
				}
			}
		}
		var usedTotal uint64
		for _, w := range usedSlots {
			usedTotal += uint64(bits.OnesCount64(w))
		}
		if usedTotal != uint64(meta.UpperSlotCount) {
			return nil, fmt.Errorf("%w: unreferenced upper slots (%d used != %d total)", ErrCorruptFile, usedTotal, meta.UpperSlotCount)
		}
	} else {
		for _, id := range []uint32{vhnswSecUpperOffset, vhnswSecUpperCounts, vhnswSecUpperNeighbors} {
			if _, _, present := container.Section(id); present {
				return nil, fmt.Errorf("%w: unexpected upper section %d when upperSlotCount=0", ErrCorruptFile, id)
			}
		}
	}

	// 9-13. Vector slabs and metadata slabs.
	var sq8 []byte
	var sq8MetaSlice []sq8Meta
	var sq8VecDesc, sq8MetaDesc storeio.SealedSectionDesc
	if quant == QuantSQ8 {
		var rawVec, rawMetaSec []byte
		sq8VecDesc, rawVec, ok = container.Section(vhnswSecSQ8Vectors)
		if !ok || sq8VecDesc.ElemSize != 1 || !storeio.SectionLenMatches(rawVec, uint64(nodeCount)*uint64(dim), 1) {
			return nil, fmt.Errorf("%w: invalid SQ8 vector section", ErrCorruptFile)
		}
		sq8 = storeio.SliceBytes3(rawVec)
		for i, b := range sq8 {
			if int8(b) == -128 {
				return nil, fmt.Errorf("%w: out-of-range SQ8 code -128 at byte %d", ErrCorruptFile, i)
			}
		}
		sq8MetaDesc, rawMetaSec, ok = container.Section(vhnswSecSQ8Meta)
		if !ok || sq8MetaDesc.ElemSize != sq8MetaBytes || !storeio.SectionLenMatches(rawMetaSec, uint64(nodeCount), sq8MetaBytes) {
			return nil, fmt.Errorf("%w: invalid SQ8 metadata section", ErrCorruptFile)
		}
		sq8MetaSlice, err = storeio.ViewRecords[sq8Meta](rawMetaSec)
		if err != nil {
			return nil, err
		}
		for i, m := range sq8MetaSlice {
			if !isFiniteF32(m.offset) || !isFiniteF32(m.scale) || !isFiniteF32(m.sumR) || !isFiniteF32(m.normSqR) ||
				m.scale < 0 || m.normSqR < 0 {
				return nil, fmt.Errorf("%w: invalid SQ8 metadata at ordinal %d", ErrCorruptFile, i)
			}
		}
	} else {
		for _, id := range []uint32{vhnswSecSQ8Vectors, vhnswSecSQ8Meta} {
			if _, _, present := container.Section(id); present {
				return nil, fmt.Errorf("%w: unexpected SQ8 section %d for quant %v", ErrCorruptFile, id, quant)
			}
		}
	}

	var sq4 []byte
	var sq4MetaSlice []sq4Meta
	var sq4VecDesc, sq4MetaDesc storeio.SealedSectionDesc
	if quant == QuantSQ4 {
		var rawVec, rawMetaSec []byte
		sq4VecDesc, rawVec, ok = container.Section(vhnswSecSQ4Vectors)
		if !ok || sq4VecDesc.ElemSize != 1 || !storeio.SectionLenMatches(rawVec, uint64(nodeCount)*uint64(sq4Stride), 1) {
			return nil, fmt.Errorf("%w: invalid SQ4 vector section", ErrCorruptFile)
		}
		sq4 = storeio.SliceBytes3(rawVec)
		if dim%2 == 1 {
			for u := 0; u < nodeCount; u++ {
				if sq4[u*sq4Stride+sq4Stride-1]&0xF0 != 0 {
					return nil, fmt.Errorf("%w: non-zero padding nibble in SQ4 ordinal %d", ErrCorruptFile, u)
				}
			}
		}
		sq4MetaDesc, rawMetaSec, ok = container.Section(vhnswSecSQ4Meta)
		if !ok || sq4MetaDesc.ElemSize != sq4MetaBytes || !storeio.SectionLenMatches(rawMetaSec, uint64(nodeCount), sq4MetaBytes) {
			return nil, fmt.Errorf("%w: invalid SQ4 metadata section", ErrCorruptFile)
		}
		sq4MetaSlice, err = storeio.ViewRecords[sq4Meta](rawMetaSec)
		if err != nil {
			return nil, err
		}
		for i, m := range sq4MetaSlice {
			if !isFiniteF32(m.minVal) || !isFiniteF32(m.scale) || m.scale < 0 {
				return nil, fmt.Errorf("%w: invalid SQ4 metadata at ordinal %d", ErrCorruptFile, i)
			}
		}
	} else {
		for _, id := range []uint32{vhnswSecSQ4Vectors, vhnswSecSQ4Meta} {
			if _, _, present := container.Section(id); present {
				return nil, fmt.Errorf("%w: unexpected SQ4 section %d for quant %v", ErrCorruptFile, id, quant)
			}
		}
	}

	var f32 []float32
	var f32VecDesc storeio.SealedSectionDesc
	if keepF32 {
		var rawF32 []byte
		f32VecDesc, rawF32, ok = container.Section(vhnswSecF32Vectors)
		if !ok || f32VecDesc.ElemSize != 4 || !storeio.SectionLenMatches(rawF32, uint64(nodeCount)*uint64(dim), 4) {
			return nil, fmt.Errorf("%w: invalid float32 vector section", ErrCorruptFile)
		}
		f32, err = storeio.ViewFloat32(rawF32)
		if err != nil {
			return nil, err
		}
		for i, v := range f32 {
			if !isFiniteF32(v) {
				return nil, fmt.Errorf("%w: non-finite float32 at element %d", ErrCorruptFile, i)
			}
		}
	} else {
		if _, _, present := container.Section(vhnswSecF32Vectors); present {
			return nil, fmt.Errorf("%w: unexpected float32 section when KeepFloat32=false", ErrCorruptFile)
		}
	}

	// Issue MADV_RANDOM hints on hot random-access graph and vector slabs.
	region := container.Region()
	for _, desc := range []storeio.SealedSectionDesc{l0NbrDesc, sq8VecDesc, sq8MetaDesc, sq4VecDesc, sq4MetaDesc, f32VecDesc} {
		if desc.Length > 0 {
			off, al := storeio.SectionAlignedExtent(desc)
			_ = region.MadviseRandomRange(off, al)
		}
	}

	return &SealedIndexV2{
		container: container,
		cfg:       cfg,
		dim:       dim,
		maxM:      maxMVal,
		maxM0:     maxM0Val,
		ordinals:  ordinals,
		ordinalFP: ordinalFP,
		store: vectorStore{
			dim:       dim,
			dimF:      float32(dim),
			sq4Stride: sq4Stride,
			metric:    metric,
			quant:     quant,
			keepF32:   keepF32,
			count:     nodeCount,
			f32:       f32,
			sq8:       sq8,
			meta:      sq8MetaSlice,
			sq4:       sq4,
			sq4Meta:   sq4MetaSlice,
		},
		l0Neighbors:    l0Neighbors,
		l0Count:        l0Count,
		nodeLevels:     storeio.SliceBytes3(lvlRaw),
		upperOffset:    upperOffset,
		upperNeighbors: upperNeighbors,
		upperCounts:    upperCounts,
		entryPoint:     meta.EntryPoint,
		maxLevel:       meta.MaxLevel,
		deleted:        deleted,
		deletedCount:   int(meta.DeletedCount),
	}, nil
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
	live := idx.store.count - idx.deletedCount
	m := newU64ToU32Table(live)
	hasDel := idx.deletedCount > 0
	for u := 0; u < idx.store.count; u++ {
		if hasDel && (idx.deleted[u>>6]&(uint64(1)<<(u&63))) != 0 {
			continue
		}
		did := idx.ordinals.MustExternalID(uint32(u))
		if _, dup := m.set(did, uint32(u)); dup {
			return fmt.Errorf("%w: duplicate live external docID %d", ErrCorruptFile, did)
		}
	}
	idx.idToOrd.Store(m)
	return nil
}

func (idx *SealedIndexV2) acquireScratch(numNodes int) *SearchScratch {
	if s := idx.fastScratch.Swap(nil); s != nil {
		return s
	}
	if v := idx.scratchPool.Get(); v != nil {
		return v.(*SearchScratch)
	}
	return newSearchScratch(idx.dim, idx.cfg.Quantization, numNodes)
}

func (idx *SealedIndexV2) releaseScratch(s *SearchScratch) {
	if !idx.fastScratch.CompareAndSwap(nil, s) {
		idx.scratchPool.Put(s)
	}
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

	dst = dst[:0]
	live := idx.store.count - idx.deletedCount
	if live <= 0 || idx.entryPoint < 0 {
		return dst, nil
	}

	s := scratch
	if s == nil {
		s = idx.acquireScratch(idx.store.count)
		defer idx.releaseScratch(s)
	} else {
		s.ensureQueryBuffers(idx.dim, idx.cfg.Quantization)
	}

	top, outN := idx.runSearchCore(query, k, ef, nil, filter, nil, s)
	if outN == 0 {
		return dst, nil
	}
	if cap(dst) < outN {
		dst = make([]SearchResult, outN)
	} else {
		dst = dst[:outN]
	}
	for i := 0; i < outN; i++ {
		dst[i] = SearchResult{
			ID:       idx.ordinals.MustExternalID(top[i].id),
			Distance: idx.store.finalizeDistance(top[i].dist),
		}
	}
	sortResults(dst)
	return dst, nil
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

	dst = dst[:0]
	live := idx.store.count - idx.deletedCount
	if live <= 0 || idx.entryPoint < 0 {
		return dst, nil
	}

	s := scratch
	if s == nil {
		s = idx.acquireScratch(idx.store.count)
		defer idx.releaseScratch(s)
	} else {
		s.ensureQueryBuffers(idx.dim, idx.cfg.Quantization)
	}

	top, outN := idx.runSearchCore(query, k, ef, nil, nil, filter, s)
	if outN == 0 {
		return dst, nil
	}
	if cap(dst) < outN {
		dst = make([]OrdinalResult, outN)
	} else {
		dst = dst[:outN]
	}
	for i := 0; i < outN; i++ {
		dst[i] = OrdinalResult{
			Ordinal:  top[i].id,
			DocID:    idx.ordinals.MustExternalID(top[i].id),
			Distance: idx.store.finalizeDistance(top[i].dist),
		}
	}
	sortOrdinalResults(dst)
	return dst, nil
}

func (idx *SealedIndexV2) runSearchCore(
	query []float32,
	k, ef int,
	fs *filterset.FilterSet,
	docFilter func(docID uint64) bool,
	ordFilter func(ord uint32) bool,
	s *SearchScratch,
) ([]candidate, int) {
	if ef <= 0 {
		ef = idx.cfg.EfSearch
	}
	if ef < k {
		ef = k
	}

	quant := idx.cfg.Quantization
	rerankF32 := (quant == QuantSQ8 || quant == QuantSQ4) && idx.cfg.KeepFloat32
	rerankAsymSQ8 := quant == QuantSQ8 && !idx.cfg.KeepFloat32
	rerankAsymSQ4Cand := quant == QuantSQ4 && !idx.cfg.KeepFloat32 && idx.cfg.Metric != MetricL2

	rerankK := k
	if rerankF32 {
		if k > math.MaxInt/idx.cfg.RerankFactor {
			rerankK = math.MaxInt
		} else {
			rerankK = k * idx.cfg.RerankFactor
		}
		if ef < rerankK {
			ef = rerankK
		}
	} else if rerankAsymSQ8 {
		if k > math.MaxInt/3 {
			rerankK = math.MaxInt
		} else {
			rerankK = k * 3
		}
		if rerankK < 24 {
			rerankK = 24
		}
		if ef < rerankK {
			ef = rerankK
		}
	} else if rerankAsymSQ4Cand {
		if k > math.MaxInt/4 {
			rerankK = math.MaxInt
		} else {
			rerankK = k * 4
		}
		if rerankK < 32 {
			rerankK = 32
		}
		if ef < rerankK {
			ef = rerankK
		}
	}

	var q searchQuery
	q.dimF = idx.store.dimF
	if idx.cfg.Metric == MetricCosine {
		qf := s.queryF32[:idx.dim]
		normalizeL2Into(query, qf)
		q.f32 = qf
	} else {
		q.f32 = query
	}
	switch quant {
	case QuantSQ8:
		qSQ8 := s.querySQ8[:idx.dim]
		q.meta = quantizeSQ8Signed(q.f32, qSQ8)
		if idx.cfg.Metric == MetricCosine {
			q.meta = q.meta.normalizeUnit(idx.dim)
		}
		q.sq8 = qSQ8
		q.dimOa = q.dimF * q.meta.offset
	case QuantSQ4:
		if idx.cfg.Metric != MetricL2 {
			stride := idx.store.sq4Stride
			qEven := s.querySQ4Even[:stride]
			qOdd := s.querySQ4Odd[:stride]
			scale, sumQ, scaledSumQ8, ok := quantizeQuerySymI8Split(q.f32, qEven, qOdd)
			q.sumQ = sumQ
			if ok {
				q.sq4Even = qEven
				q.sq4Odd = qOdd
				q.sq4QScale = scale
				q.sq4QSum = scaledSumQ8
				q.sq4UseI8 = true
			}
		}
	}

	rerankAsymSQ4 := rerankAsymSQ4Cand && q.sq4UseI8

	currObj := uint32(idx.entryPoint)
	currDist := idx.store.distQuery(&q, currObj)
	for lc := int(idx.maxLevel); lc > 0; lc-- {
		currObj, currDist = idx.greedyDescentLayer(&q, currObj, currDist, lc)
	}

	if fs == nil && docFilter == nil && ordFilter == nil && idx.deletedCount == 0 {
		idx.searchLayer0Fast(&q, currObj, currDist, ef, s)
	} else {
		resCap := rerankK
		if resCap < k {
			resCap = k
		}
		idx.searchLayer0Filtered(&q, currObj, currDist, ef, resCap, fs, docFilter, ordFilter, s)
	}

	items := s.results.items
	n := len(items)
	if n == 0 {
		return nil, 0
	}

	if rerankF32 || rerankAsymSQ8 || rerankAsymSQ4 {
		sortCandidates(items)
		m := n
		if m > rerankK {
			m = rerankK
		}
		top := items[:m]
		if rerankF32 {
			for i := range top {
				top[i].dist = idx.store.distQueryF32(q.f32, top[i].id)
			}
		} else if rerankAsymSQ4 {
			for i := range top {
				top[i].dist = idx.store.distQuerySQ4Asymmetric(q.f32, q.sumQ, top[i].id)
			}
		} else {
			var sumQ float32
			if idx.cfg.Metric != MetricL2 {
				var s64 float64
				for _, v := range q.f32 {
					s64 += float64(v)
				}
				sumQ = float32(s64)
			}
			for i := range top {
				top[i].dist = idx.store.distQuerySQ8Asymmetric(q.f32, sumQ, top[i].id)
			}
		}
		sortCandidates(top)
		outN := m
		if outN > k {
			outN = k
		}
		return top[:outN], outN
	}

	for s.results.len() > k {
		s.results.pop()
	}
	outN := s.results.len()
	if cap(s.rerankBuf) < outN {
		s.rerankBuf = make([]candidate, outN)
	} else {
		s.rerankBuf = s.rerankBuf[:outN]
	}
	for i := outN - 1; i >= 0; i-- {
		s.rerankBuf[i] = s.results.pop()
	}
	return s.rerankBuf[:outN], outN
}

func (idx *SealedIndexV2) greedyDescentLayer(q *searchQuery, currObj uint32, currDist float32, lc int) (uint32, float32) {
	upperOffset := idx.upperOffset
	upperNeighbors := idx.upperNeighbors
	upperCounts := idx.upperCounts
	maxM := idx.maxM
	lcMinus1 := lc - 1

	for {
		changed := false
		slot := int(upperOffset[currObj]) + lcMinus1
		base := slot * maxM
		end := base + int(upperCounts[slot])
		for _, nb := range upperNeighbors[base:end] {
			d := idx.store.distQuery(q, nb)
			if d < currDist {
				currDist = d
				currObj = nb
				changed = true
			}
		}
		if !changed {
			return currObj, currDist
		}
	}
}

func (idx *SealedIndexV2) searchLayer0Fast(q *searchQuery, ep uint32, epDist float32, ef int, s *SearchScratch) {
	gen := s.nextVisitGen(idx.store.count)
	visited := s.visited
	cands := &s.candidates
	res := &s.results
	l0Neighbors := idx.l0Neighbors
	l0Count := idx.l0Count
	maxM0 := idx.maxM0

	cands.reset()
	res.reset()
	visited[ep] = gen
	cands.push(ep, epDist)
	res.push(ep, epDist)

	for cands.len() > 0 {
		c := cands.pop()
		if res.len() >= ef && c.dist > res.topDist() {
			break
		}
		base := int(c.id) * maxM0
		end := base + int(l0Count[c.id])
		for _, nb := range l0Neighbors[base:end] {
			if visited[nb] == gen {
				continue
			}
			visited[nb] = gen
			d := idx.store.distQuery(q, nb)
			if res.len() < ef {
				cands.push(nb, d)
				res.push(nb, d)
			} else if d < res.topDist() {
				cands.push(nb, d)
				res.replaceTop(nb, d)
			}
		}
	}
}

func (idx *SealedIndexV2) searchLayer0Filtered(
	q *searchQuery,
	ep uint32,
	epDist float32,
	ef, resCap int,
	fs *filterset.FilterSet,
	docFilter func(docID uint64) bool,
	ordFilter func(ord uint32) bool,
	s *SearchScratch,
) {
	gen := s.nextVisitGen(idx.store.count)
	visited := s.visited
	cands := &s.candidates
	res := &s.results
	beam := &s.beam
	l0Neighbors := idx.l0Neighbors
	l0Count := idx.l0Count
	maxM0 := idx.maxM0
	deleted := idx.deleted
	hasDeleted := idx.deletedCount > 0

	cands.reset()
	res.reset()
	beam.reset()

	visited[ep] = gen
	cands.push(ep, epDist)
	beam.push(ep, epDist)
	epLive := !hasDeleted || (deleted[ep>>6]&(uint64(1)<<(ep&63))) == 0
	if epLive && (fs == nil || fs.Has(ep)) && (ordFilter == nil || ordFilter(ep)) && (docFilter == nil || docFilter(idx.ordinals.MustExternalID(ep))) {
		res.push(ep, epDist)
	}

	for cands.len() > 0 {
		c := cands.pop()
		if res.len() >= resCap && beam.len() >= ef {
			stopBound := res.topDist()
			if bt := beam.topDist(); bt > stopBound {
				stopBound = bt
			}
			if c.dist > stopBound {
				break
			}
		}
		base := int(c.id) * maxM0
		end := base + int(l0Count[c.id])
		for _, nb := range l0Neighbors[base:end] {
			if visited[nb] == gen {
				continue
			}
			visited[nb] = gen
			d := idx.store.distQuery(q, nb)

			inBeam := beam.len() < ef || d < beam.topDist()
			if inBeam {
				if beam.len() < ef {
					beam.push(nb, d)
				} else {
					beam.replaceTop(nb, d)
				}
			}

			needMoreRes := res.len() < resCap
			betterRes := !needMoreRes && d < res.topDist()
			if needMoreRes || betterRes || inBeam {
				cands.push(nb, d)
				if needMoreRes || betterRes {
					nbLive := !hasDeleted || (deleted[nb>>6]&(uint64(1)<<(nb&63))) == 0
					if nbLive && (fs == nil || fs.Has(nb)) && (ordFilter == nil || ordFilter(nb)) && (docFilter == nil || docFilter(idx.ordinals.MustExternalID(nb))) {
						if res.len() < resCap {
							res.push(nb, d)
						} else {
							res.replaceTop(nb, d)
						}
					}
				}
			}
		}
	}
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

	qf := query
	if idx.cfg.Metric == MetricCosine {
		s := scratch
		if s == nil {
			s = idx.acquireScratch(0)
			defer idx.releaseScratch(s)
		} else {
			s.ensureQueryBuffers(idx.dim, idx.cfg.Quantization)
		}
		normalizeL2Into(query, s.queryF32[:idx.dim])
		qf = s.queryF32[:idx.dim]
	}

	var sumQ float32
	if !idx.store.keepF32 && idx.cfg.Metric != MetricL2 {
		var s64 float64
		for _, v := range qf {
			s64 += float64(v)
		}
		sumQ = float32(s64)
	}
	idx.scoreExactOrdinalsBatchPinned(qf, sumQ, ordinals, outDists, outFound)
	return nil
}

func (idx *SealedIndexV2) scoreExactOrdinalsBatchPinned(
	qf []float32,
	sumQ float32,
	ordinals []uint32,
	outDists []float32,
	outFound []bool,
) {
	count := uint32(idx.store.count)
	hasDeleted := idx.deletedCount > 0
	deleted := idx.deleted
	for i, ord := range ordinals {
		if ord >= count || (hasDeleted && (deleted[ord>>6]&(uint64(1)<<(ord&63))) != 0) {
			outFound[i] = false
			outDists[i] = 0
			continue
		}
		outFound[i] = true
		var raw float32
		if idx.store.keepF32 {
			raw = idx.store.distQueryF32(qf, ord)
		} else if idx.cfg.Quantization == QuantSQ4 {
			raw = idx.store.distQuerySQ4Asymmetric(qf, sumQ, ord)
		} else {
			raw = idx.store.distQuerySQ8Asymmetric(qf, sumQ, ord)
		}
		outDists[i] = idx.store.finalizeDistance(raw)
	}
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

	qf := query
	if idx.cfg.Metric == MetricCosine {
		s := scratch
		if s == nil {
			s = idx.acquireScratch(0)
			defer idx.releaseScratch(s)
		} else {
			s.ensureQueryBuffers(idx.dim, idx.cfg.Quantization)
		}
		normalizeL2Into(query, s.queryF32[:idx.dim])
		qf = s.queryF32[:idx.dim]
	}

	var sumQ float32
	if !idx.store.keepF32 && idx.cfg.Metric != MetricL2 {
		var s64 float64
		for _, v := range qf {
			s64 += float64(v)
		}
		sumQ = float32(s64)
	}

	for i, docID := range docIDs {
		ord, ok := idMap.get(docID)
		if !ok {
			outFound[i] = false
			outDists[i] = 0
			continue
		}
		outFound[i] = true
		var raw float32
		if idx.store.keepF32 {
			raw = idx.store.distQueryF32(qf, ord)
		} else if idx.cfg.Quantization == QuantSQ4 {
			raw = idx.store.distQuerySQ4Asymmetric(qf, sumQ, ord)
		} else {
			raw = idx.store.distQuerySQ8Asymmetric(qf, sumQ, ord)
		}
		outDists[i] = idx.store.finalizeDistance(raw)
	}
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

func mapStoreIOErr(err error) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, storeio.ErrSealedBadMagic):
		return fmt.Errorf("%w: %w", ErrBadMagic, err)
	case errors.Is(err, storeio.ErrSealedBadVersion):
		return fmt.Errorf("%w: %w", ErrBadVersion, err)
	case errors.Is(err, storeio.ErrSealedChecksum):
		return fmt.Errorf("%w: %w", ErrChecksumMismatch, err)
	case errors.Is(err, storeio.ErrTooLarge),
		errors.Is(err, storeio.ErrOrdinalSpaceMismatch),
		errors.Is(err, storeio.ErrSealedEndianUnsupported),
		errors.Is(err, storeio.ErrSealedClosed),
		errors.Is(err, storeio.ErrInvalidOrdinalMeta):
		return err
	case errors.Is(err, storeio.ErrSealedCorrupt), errors.Is(err, storeio.ErrSealedMisaligned), errors.Is(err, storeio.ErrMappedFault):
		return fmt.Errorf("%w: %w", ErrCorruptFile, err)
	default:
		return err
	}
}

func writeUint16SliceLE(w io.Writer, src []uint16) error {
	buf := make([]byte, 0, 64<<10)
	for _, v := range src {
		if cap(buf)-len(buf) < 2 {
			if _, err := w.Write(buf); err != nil {
				return err
			}
			buf = buf[:0]
		}
		buf = binary.LittleEndian.AppendUint16(buf, v)
	}
	if len(buf) > 0 {
		_, err := w.Write(buf)
		return err
	}
	return nil
}

func writeUint64SliceLE(w io.Writer, src []uint64) error {
	buf := make([]byte, 0, 64<<10)
	for _, v := range src {
		if cap(buf)-len(buf) < 8 {
			if _, err := w.Write(buf); err != nil {
				return err
			}
			buf = buf[:0]
		}
		buf = binary.LittleEndian.AppendUint64(buf, v)
	}
	if len(buf) > 0 {
		_, err := w.Write(buf)
		return err
	}
	return nil
}

func writeFloat32SliceLE(w io.Writer, src []float32) error {
	buf := make([]byte, 0, 64<<10)
	for _, v := range src {
		if cap(buf)-len(buf) < 4 {
			if _, err := w.Write(buf); err != nil {
				return err
			}
			buf = buf[:0]
		}
		buf = binary.LittleEndian.AppendUint32(buf, math.Float32bits(v))
	}
	if len(buf) > 0 {
		_, err := w.Write(buf)
		return err
	}
	return nil
}
