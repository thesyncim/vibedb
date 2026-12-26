package sparsevec

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"math/bits"
	"sort"
	"sync"
	"sync/atomic"
	"unsafe"

	"github.com/thesyncim/vibedb/internal/filterset"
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
	verifyFullSHA256       bool
	prewarm                bool
	mlock                  bool
	hasExpectedGeneration  bool
	expectedGeneration     uint64
	hasExpectedFingerprint bool
	expectedFingerprint    storeio.OrdinalFingerprint
}

// WithVerifyFullSHA256 enables full-file SHA-256 verification on OpenSealedV2.
func WithVerifyFullSHA256(verify bool) OpenV2Option {
	return func(c *openV2Config) { c.verifyFullSHA256 = verify }
}

// WithPrewarm issues OS prefetch hints (MADV_WILLNEED) on the mapped file.
func WithPrewarm(prewarm bool) OpenV2Option {
	return func(c *openV2Config) { c.prewarm = prewarm }
}

// WithMlock attempts best-effort physical memory locking on the mapped file.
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
	idToOrd u64U32Map

	terms      []vspvTermEntry
	blkMaxDoc  []uint32
	blkMaxW    []float32
	blkScale   []float32
	postDocIDs []uint32
	postW16    []uint16
	postW8     []uint8
	postWF32   []float32
}

// SealV2 atomically serializes idx into a 64 KiB-aligned VSPV002 mmap sidecar
// at path (temp file -> chmod 0600 -> write -> fsync -> close -> rename -> dir fsync).
func SealV2(path string, idx *SparseIndex, opts ...SealV2Option) error {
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

	numDocs := len(idx.docIDs)
	if uint64(numDocs) > math.MaxUint32 {
		return ErrIndexFull
	}
	tierACount := uint32(numDocs)
	if sc.hasTierACount {
		tierACount = sc.tierACount
	}
	ordMeta := storeio.OrdinalMeta{
		Generation: sc.generation,
		Count:      uint32(numDocs),
		TierACount: tierACount,
	}
	if err := ordMeta.Validate(); err != nil {
		return err
	}

	// Collect non-empty lists sorted strictly ascending by TermID.
	order := make([]int, 0, len(idx.activeLists))
	for i := range idx.activeLists {
		if len(idx.activeLists[i].docIDs) > 0 {
			order = append(order, i)
		}
	}
	sort.Slice(order, func(i, j int) bool {
		return idx.activeLists[order[i]].termID < idx.activeLists[order[j]].termID
	})

	entries := make([]vspvTermEntry, len(order))
	var totalPostings, totalBlocks, quantPostings, signedPostings uint64
	for oi, li := range order {
		pl := &idx.activeLists[li]
		nd := uint64(len(pl.docIDs))
		nb := uint64(len(pl.blockMaxDoc))
		var flags uint32
		var weightOff uint64
		maxW := pl.maxWeight
		if pl.wF32 != nil {
			flags |= vspvTermFlagSigned
			weightOff = signedPostings
			signedPostings += nd
			for _, w := range pl.wF32 {
				if absW := float32(math.Abs(float64(w))); absW > maxW {
					maxW = absW
				}
			}
		} else {
			weightOff = quantPostings
			quantPostings += nd
		}
		entries[oi] = vspvTermEntry{
			TermID:        pl.termID,
			Flags:         flags,
			MaxWeight:     maxW,
			PostingCount:  uint32(nd),
			PostingOffset: totalPostings,
			WeightOffset:  weightOff,
			BlockOffset:   totalBlocks,
			BlockCount:    uint32(nb),
		}
		totalPostings += nd
		totalBlocks += nb
	}

	var hasNeg uint8
	if idx.hasNegative {
		hasNeg = 1
	}
	meta := vspvV2Meta{
		Dim:            idx.cfg.Dim,
		NumDocs:        uint32(numDocs),
		DeletedCount:   uint32(idx.deletedCount),
		NumTerms:       uint32(len(entries)),
		TotalPostings:  totalPostings,
		TotalBlocks:    totalBlocks,
		SignedPostings: signedPostings,
		QuantPostings:  quantPostings,
		Quantization:   uint8(idx.quant),
		BlockSize:      uint8(BlockSize),
		HasNegative:    hasNeg,
	}
	var metaBuf [vspvV2MetaSize]byte
	encodeVSPVMetaV2(metaBuf[:], meta)

	sections := make([]storeio.SealedSectionInput, 0, 10)

	// 1. Dense Ordinal External IDs (omitted when NumDocs == 0).
	if numDocs > 0 {
		sections = append(sections, storeio.SealedSectionInput{
			ID:       vspvSecExtIDs,
			ElemSize: 8,
			Length:   uint64(numDocs) * 8,
			Write: func(w io.Writer) error {
				return writeUint64SliceLE(w, idx.docIDs[:numDocs])
			},
		})
	}

	// 2. Tombstones (omitted when DeletedCount == 0).
	if idx.deletedCount > 0 {
		words := (numDocs + 63) / 64
		sections = append(sections, storeio.SealedSectionInput{
			ID:       vspvSecDeleted,
			ElemSize: 8,
			Length:   uint64(words) * 8,
			Write: func(w io.Writer) error {
				return writeUint64SliceLE(w, idx.deleted[:words])
			},
		})
	}

	// 3-7. Term dictionary, block-max metadata, and postings docIDs (omitted when empty).
	if len(entries) > 0 {
		sections = append(sections,
			storeio.SealedSectionInput{
				ID:       vspvSecTermDict,
				ElemSize: vspvTermEntrySize,
				Length:   uint64(len(entries)) * vspvTermEntrySize,
				Write: func(w io.Writer) error {
					buf := make([]byte, 0, 64<<10)
					for i := range entries {
						if cap(buf)-len(buf) < vspvTermEntrySize {
							if _, err := w.Write(buf); err != nil {
								return err
							}
							buf = buf[:0]
						}
						var rec [vspvTermEntrySize]byte
						encodeVSPVTermEntry(rec[:], entries[i])
						buf = append(buf, rec[:]...)
					}
					if len(buf) > 0 {
						_, err := w.Write(buf)
						return err
					}
					return nil
				},
			},
			storeio.SealedSectionInput{
				ID:       vspvSecBlkMaxDoc,
				ElemSize: 4,
				Length:   totalBlocks * 4,
				Write: func(w io.Writer) error {
					buf := make([]byte, 0, 64<<10)
					for _, li := range order {
						for _, d := range idx.activeLists[li].blockMaxDoc {
							if cap(buf)-len(buf) < 4 {
								if _, err := w.Write(buf); err != nil {
									return err
								}
								buf = buf[:0]
							}
							buf = binary.LittleEndian.AppendUint32(buf, d)
						}
					}
					if len(buf) > 0 {
						_, err := w.Write(buf)
						return err
					}
					return nil
				},
			},
			storeio.SealedSectionInput{
				ID:       vspvSecBlkMaxW,
				ElemSize: 4,
				Length:   totalBlocks * 4,
				Write: func(w io.Writer) error {
					buf := make([]byte, 0, 64<<10)
					for _, li := range order {
						pl := &idx.activeLists[li]
						for b, v := range pl.blockMaxW {
							if pl.wF32 != nil {
								start := b * BlockSize
								end := start + BlockSize
								if end > len(pl.wF32) {
									end = len(pl.wF32)
								}
								for _, fw := range pl.wF32[start:end] {
									if absW := float32(math.Abs(float64(fw))); absW > v {
										v = absW
									}
								}
							}
							if cap(buf)-len(buf) < 4 {
								if _, err := w.Write(buf); err != nil {
									return err
								}
								buf = buf[:0]
							}
							buf = binary.LittleEndian.AppendUint32(buf, math.Float32bits(v))
						}
					}
					if len(buf) > 0 {
						_, err := w.Write(buf)
						return err
					}
					return nil
				},
			},
			storeio.SealedSectionInput{
				ID:       vspvSecBlkScale,
				ElemSize: 4,
				Length:   totalBlocks * 4,
				Write: func(w io.Writer) error {
					buf := make([]byte, 0, 64<<10)
					for _, li := range order {
						pl := &idx.activeLists[li]
						for _, v := range pl.blockScale {
							if pl.wF32 != nil {
								// Canonical scale for signed float32 posting lists.
								v = 1
							}
							if cap(buf)-len(buf) < 4 {
								if _, err := w.Write(buf); err != nil {
									return err
								}
								buf = buf[:0]
							}
							buf = binary.LittleEndian.AppendUint32(buf, math.Float32bits(v))
						}
					}
					if len(buf) > 0 {
						_, err := w.Write(buf)
						return err
					}
					return nil
				},
			},
			storeio.SealedSectionInput{
				ID:       vspvSecPostDocs,
				ElemSize: 4,
				Length:   totalPostings * 4,
				Write: func(w io.Writer) error {
					buf := make([]byte, 0, 64<<10)
					for _, li := range order {
						for _, d := range idx.activeLists[li].docIDs {
							if cap(buf)-len(buf) < 4 {
								if _, err := w.Write(buf); err != nil {
									return err
								}
								buf = buf[:0]
							}
							buf = binary.LittleEndian.AppendUint32(buf, d)
						}
					}
					if len(buf) > 0 {
						_, err := w.Write(buf)
						return err
					}
					return nil
				},
			},
		)
	}

	// 8/9. Quantized Postings Weights slab (QuantU16 or QuantU8).
	if quantPostings > 0 {
		if idx.quant == QuantU8 {
			sections = append(sections, storeio.SealedSectionInput{
				ID:       vspvSecPostW8,
				ElemSize: 1,
				Length:   quantPostings,
				Write: func(w io.Writer) error {
					for _, li := range order {
						pl := &idx.activeLists[li]
						if pl.wF32 != nil {
							continue
						}
						if _, err := w.Write(pl.w8); err != nil {
							return err
						}
					}
					return nil
				},
			})
		} else {
			sections = append(sections, storeio.SealedSectionInput{
				ID:       vspvSecPostW16,
				ElemSize: 2,
				Length:   quantPostings * 2,
				Write: func(w io.Writer) error {
					buf := make([]byte, 0, 64<<10)
					for _, li := range order {
						pl := &idx.activeLists[li]
						if pl.wF32 != nil {
							continue
						}
						for _, v := range pl.w16 {
							if cap(buf)-len(buf) < 2 {
								if _, err := w.Write(buf); err != nil {
									return err
								}
								buf = buf[:0]
							}
							buf = binary.LittleEndian.AppendUint16(buf, v)
						}
					}
					if len(buf) > 0 {
						_, err := w.Write(buf)
						return err
					}
					return nil
				},
			})
		}
	}

	// 10. Signed float32 weights slab (only when negative weights exist).
	if signedPostings > 0 {
		sections = append(sections, storeio.SealedSectionInput{
			ID:       vspvSecPostWF32,
			ElemSize: 4,
			Length:   signedPostings * 4,
			Write: func(w io.Writer) error {
				buf := make([]byte, 0, 64<<10)
				for _, li := range order {
					pl := &idx.activeLists[li]
					if pl.wF32 == nil {
						continue
					}
					for _, v := range pl.wF32 {
						if cap(buf)-len(buf) < 4 {
							if _, err := w.Write(buf); err != nil {
								return err
							}
							buf = buf[:0]
						}
						buf = binary.LittleEndian.AppendUint32(buf, math.Float32bits(v))
					}
				}
				if len(buf) > 0 {
					_, err := w.Write(buf)
					return err
				}
				return nil
			},
		})
	}

	return storeio.WriteSealedV2Atomic(path, VSPV002Magic, 0, ordMeta, metaBuf[:], sections)
}

// OpenSealedV2 opens, memory-maps, and strictly validates a VSPV002 sidecar.
func OpenSealedV2(path string, opts ...OpenV2Option) (*SealedIndexV2, error) {
	var oc openV2Config
	for _, opt := range opts {
		if opt != nil {
			opt(&oc)
		}
	}
	container, err := storeio.OpenSealedV2(path, VSPV002Magic, storeio.SealedOpenOptions{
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

// openSealedV2FromRegion validates a VSPV002 container backed by region.
func openSealedV2FromRegion(region *storeio.MmapRegion, opts ...OpenV2Option) (*SealedIndexV2, error) {
	var oc openV2Config
	for _, opt := range opts {
		if opt != nil {
			opt(&oc)
		}
	}
	container, err := storeio.OpenSealedV2Region(region, VSPV002Magic, storeio.SealedOpenOptions{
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
		parsed, parseErr := parseSealedSparseContainer(container, oc)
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

func parseSealedSparseContainer(container *storeio.SealedContainerV2, oc openV2Config) (*SealedIndexV2, error) {
	hdr := container.Header()
	if hdr.Flags != 0 {
		return nil, fmt.Errorf("%w: unknown container flags 0x%x", ErrUnsupportedFlags, hdr.Flags)
	}

	rawMeta := container.SidecarMeta()
	if len(rawMeta) != vspvV2MetaSize {
		return nil, fmt.Errorf("%w: invalid sidecar metadata size %d", ErrCorruptFile, len(rawMeta))
	}
	meta := decodeVSPVMetaV2(rawMeta)
	if meta.Pad0 != 0 || meta.Reserved0 != 0 || meta.Reserved1 != 0 {
		return nil, fmt.Errorf("%w: non-zero reserved metadata fields", ErrCorruptFile)
	}
	if meta.HasNegative > 1 {
		return nil, fmt.Errorf("%w: invalid HasNegative %d", ErrCorruptFile, meta.HasNegative)
	}
	if meta.Dim == 0 || meta.Dim > MaxDim {
		return nil, fmt.Errorf("%w: dim %d out of range", ErrCorruptFile, meta.Dim)
	}
	quant := Quantization(meta.Quantization)
	if !quant.Valid() {
		return nil, fmt.Errorf("%w: invalid quantization %d", ErrCorruptFile, quant)
	}
	if int(meta.BlockSize) != BlockSize {
		return nil, fmt.Errorf("%w: blockSize %d != %d", ErrCorruptFile, meta.BlockSize, BlockSize)
	}
	if meta.NumDocs != hdr.OrdinalCount {
		return nil, fmt.Errorf("%w: numDocs %d != ordinalCount %d", ErrCorruptFile, meta.NumDocs, hdr.OrdinalCount)
	}
	if meta.DeletedCount > meta.NumDocs || meta.NumTerms > meta.Dim {
		return nil, fmt.Errorf("%w: inconsistent counts in metadata", ErrCorruptFile)
	}
	sumPostings, ok := storeio.CheckedAddUint64(meta.QuantPostings, meta.SignedPostings, ^uint64(0))
	if !ok || sumPostings != meta.TotalPostings {
		return nil, fmt.Errorf("%w: quantPostings + signedPostings != totalPostings", ErrCorruptFile)
	}
	if meta.SignedPostings > 0 && meta.HasNegative == 0 {
		return nil, fmt.Errorf("%w: signed postings present without HasNegative flag", ErrCorruptFile)
	}
	// Physical file-size and structural upper bounds (prevents 64-bit wraparound
	// on forged headers before any section lookup or term loop).
	if meta.TotalPostings > hdr.FileSize/4 {
		return nil, fmt.Errorf("%w: totalPostings %d exceeds physical file capacity", ErrCorruptFile, meta.TotalPostings)
	}
	if meta.TotalBlocks > meta.TotalPostings {
		return nil, fmt.Errorf("%w: totalBlocks %d > totalPostings %d", ErrCorruptFile, meta.TotalBlocks, meta.TotalPostings)
	}
	if uint64(meta.NumTerms) > meta.TotalPostings || uint64(meta.NumTerms) > hdr.FileSize/vspvTermEntrySize {
		return nil, fmt.Errorf("%w: numTerms %d exceeds postings/file capacity", ErrCorruptFile, meta.NumTerms)
	}
	if meta.NumTerms == 0 && (meta.TotalPostings != 0 || meta.TotalBlocks != 0) {
		return nil, fmt.Errorf("%w: non-zero postings/blocks with zero terms", ErrCorruptFile)
	}
	if meta.NumTerms > 0 && (meta.TotalPostings == 0 || meta.TotalBlocks == 0) {
		return nil, fmt.Errorf("%w: zero postings/blocks with %d active terms", ErrCorruptFile, meta.NumTerms)
	}

	// Bounds checks against platform int address space.
	if _, err := storeio.CheckMmapSize(uint64(meta.NumDocs)); err != nil {
		return nil, err
	}
	if _, err := storeio.CheckMmapSize(uint64(meta.NumTerms)); err != nil {
		return nil, err
	}
	if _, err := storeio.CheckMmapSize(meta.TotalPostings); err != nil {
		return nil, err
	}
	if _, err := storeio.CheckMmapSize(meta.TotalBlocks); err != nil {
		return nil, err
	}

	// Reject unknown section IDs fail-closed.
	for _, d := range container.Sections() {
		if d.ID < vspvSecExtIDs || d.ID > vspvSecPostWF32 {
			return nil, fmt.Errorf("%w: unknown section ID %d", ErrCorruptFile, d.ID)
		}
	}

	numDocs := int(meta.NumDocs)

	// 1. Dense Ordinal External IDs.
	var extRaw []byte
	extDesc, rawExt, hasExt := container.Section(vspvSecExtIDs)
	if numDocs == 0 {
		if hasExt {
			return nil, fmt.Errorf("%w: unexpected external IDs section when numDocs=0", ErrCorruptFile)
		}
	} else {
		if !hasExt || extDesc.ElemSize != 8 || !storeio.SectionLenMatches(rawExt, uint64(numDocs), 8) {
			return nil, fmt.Errorf("%w: invalid external IDs section", ErrCorruptFile)
		}
		extRaw = rawExt
	}
	ordinals, err := storeio.NewOrdinalTableFromBytes(container.OrdinalMeta(), extRaw)
	if err != nil {
		return nil, err
	}
	ordinalFP := ordinals.Fingerprint()
	if oc.hasExpectedFingerprint && ordinalFP != oc.expectedFingerprint {
		return nil, fmt.Errorf("%w: ordinal fingerprint mismatch", storeio.ErrOrdinalSpaceMismatch)
	}

	// 2. Tombstones.
	var deleted []uint64
	delDesc, delRaw, hasDel := container.Section(vspvSecDeleted)
	if meta.DeletedCount == 0 {
		if hasDel {
			return nil, fmt.Errorf("%w: unexpected tombstone section when deletedCount=0", ErrCorruptFile)
		}
	} else {
		words := (uint64(numDocs) + 63) / 64
		if !hasDel || delDesc.ElemSize != 8 || !storeio.SectionLenMatches(delRaw, words, 8) {
			return nil, fmt.Errorf("%w: invalid tombstone section", ErrCorruptFile)
		}
		deleted, err = storeio.ViewUint64(delRaw)
		if err != nil {
			return nil, err
		}
		var actualDeleted uint64
		for i, w := range deleted {
			if uint64(i) == words-1 && numDocs%64 != 0 {
				validMask := (uint64(1) << uint(numDocs%64)) - 1
				if w&^validMask != 0 {
					return nil, fmt.Errorf("%w: out-of-range tombstone bits set", ErrCorruptFile)
				}
			}
			actualDeleted += uint64(bits.OnesCount64(w))
		}
		if actualDeleted != uint64(meta.DeletedCount) {
			return nil, fmt.Errorf("%w: tombstone count %d != header %d", ErrCorruptFile, actualDeleted, meta.DeletedCount)
		}
	}

	// 3-7. Term dictionary, block-max slabs, and postings docIDs.
	var (
		terms        []vspvTermEntry
		blkMaxDoc    []uint32
		blkMaxW      []float32
		blkScale     []float32
		postDocIDs   []uint32
		blkDocDesc   storeio.SealedSectionDesc
		blkWDesc     storeio.SealedSectionDesc
		blkScaleDesc storeio.SealedSectionDesc
		postDocsDesc storeio.SealedSectionDesc
	)
	if meta.NumTerms == 0 {
		for _, id := range []uint32{vspvSecTermDict, vspvSecBlkMaxDoc, vspvSecBlkMaxW, vspvSecBlkScale, vspvSecPostDocs} {
			if _, _, present := container.Section(id); present {
				return nil, fmt.Errorf("%w: unexpected section %d when numTerms=0", ErrCorruptFile, id)
			}
		}
	} else {
		termDesc, termRaw, ok := container.Section(vspvSecTermDict)
		if !ok || termDesc.ElemSize != vspvTermEntrySize || !storeio.SectionLenMatches(termRaw, uint64(meta.NumTerms), vspvTermEntrySize) {
			return nil, fmt.Errorf("%w: invalid term dictionary section", ErrCorruptFile)
		}
		terms, err = storeio.ViewRecords[vspvTermEntry](termRaw)
		if err != nil {
			return nil, err
		}

		var blkDocRaw, blkWRaw, blkScaleRaw, postDocsRaw []byte
		blkDocDesc, blkDocRaw, ok = container.Section(vspvSecBlkMaxDoc)
		if !ok || blkDocDesc.ElemSize != 4 || !storeio.SectionLenMatches(blkDocRaw, meta.TotalBlocks, 4) {
			return nil, fmt.Errorf("%w: invalid blockMaxDoc section", ErrCorruptFile)
		}
		blkMaxDoc, err = storeio.ViewUint32(blkDocRaw)
		if err != nil {
			return nil, err
		}

		blkWDesc, blkWRaw, ok = container.Section(vspvSecBlkMaxW)
		if !ok || blkWDesc.ElemSize != 4 || !storeio.SectionLenMatches(blkWRaw, meta.TotalBlocks, 4) {
			return nil, fmt.Errorf("%w: invalid blockMaxW section", ErrCorruptFile)
		}
		blkMaxW, err = storeio.ViewFloat32(blkWRaw)
		if err != nil {
			return nil, err
		}

		blkScaleDesc, blkScaleRaw, ok = container.Section(vspvSecBlkScale)
		if !ok || blkScaleDesc.ElemSize != 4 || !storeio.SectionLenMatches(blkScaleRaw, meta.TotalBlocks, 4) {
			return nil, fmt.Errorf("%w: invalid blockScale section", ErrCorruptFile)
		}
		blkScale, err = storeio.ViewFloat32(blkScaleRaw)
		if err != nil {
			return nil, err
		}

		postDocsDesc, postDocsRaw, ok = container.Section(vspvSecPostDocs)
		if !ok || postDocsDesc.ElemSize != 4 || !storeio.SectionLenMatches(postDocsRaw, meta.TotalPostings, 4) {
			return nil, fmt.Errorf("%w: invalid postings docIDs section", ErrCorruptFile)
		}
		postDocIDs, err = storeio.ViewUint32(postDocsRaw)
		if err != nil {
			return nil, err
		}
	}

	// 8-10. Weight slabs.
	var (
		postW16  []uint16
		postW8   []uint8
		postWF32 []float32
		w16Desc  storeio.SealedSectionDesc
		w8Desc   storeio.SealedSectionDesc
		wf32Desc storeio.SealedSectionDesc
	)
	if meta.QuantPostings > 0 {
		if quant == QuantU8 {
			var raw []byte
			w8Desc, raw, ok = container.Section(vspvSecPostW8)
			if !ok || w8Desc.ElemSize != 1 || !storeio.SectionLenMatches(raw, meta.QuantPostings, 1) {
				return nil, fmt.Errorf("%w: invalid u8 postings weight section", ErrCorruptFile)
			}
			postW8 = storeio.SliceBytes3(raw)
			if _, _, present := container.Section(vspvSecPostW16); present {
				return nil, fmt.Errorf("%w: unexpected u16 weight section for QuantU8", ErrCorruptFile)
			}
		} else {
			var raw []byte
			w16Desc, raw, ok = container.Section(vspvSecPostW16)
			if !ok || w16Desc.ElemSize != 2 || !storeio.SectionLenMatches(raw, meta.QuantPostings, 2) {
				return nil, fmt.Errorf("%w: invalid u16 postings weight section", ErrCorruptFile)
			}
			postW16, err = storeio.ViewUint16(raw)
			if err != nil {
				return nil, err
			}
			if _, _, present := container.Section(vspvSecPostW8); present {
				return nil, fmt.Errorf("%w: unexpected u8 weight section for QuantU16", ErrCorruptFile)
			}
		}
	} else {
		for _, id := range []uint32{vspvSecPostW16, vspvSecPostW8} {
			if _, _, present := container.Section(id); present {
				return nil, fmt.Errorf("%w: unexpected quantized weight section %d", ErrCorruptFile, id)
			}
		}
	}

	if meta.SignedPostings > 0 {
		var raw []byte
		wf32Desc, raw, ok = container.Section(vspvSecPostWF32)
		if !ok || wf32Desc.ElemSize != 4 || !storeio.SectionLenMatches(raw, meta.SignedPostings, 4) {
			return nil, fmt.Errorf("%w: invalid f32 postings weight section", ErrCorruptFile)
		}
		postWF32, err = storeio.ViewFloat32(raw)
		if err != nil {
			return nil, err
		}
		for i, v := range postWF32 {
			if !isFiniteF32(v) {
				return nil, fmt.Errorf("%w: non-finite signed weight at index %d", ErrCorruptFile, i)
			}
		}
	} else {
		if _, _, present := container.Section(vspvSecPostWF32); present {
			return nil, fmt.Errorf("%w: unexpected f32 weight section", ErrCorruptFile)
		}
	}

	// Strictly validate sorted term dictionary, exact offset packing, block-max
	// invariants, and strictly ascending posting docIDs < NumDocs.
	var expPostOff, expQuantOff, expSignedOff, expBlkOff uint64
	for i, te := range terms {
		if te.Pad0 != 0 || te.Flags&^vspvTermFlagSigned != 0 {
			return nil, fmt.Errorf("%w: invalid term entry flags/pad at %d", ErrCorruptFile, i)
		}
		if te.TermID >= meta.Dim {
			return nil, fmt.Errorf("%w: termID %d >= dim %d", ErrCorruptFile, te.TermID, meta.Dim)
		}
		if i > 0 && te.TermID <= terms[i-1].TermID {
			return nil, fmt.Errorf("%w: term dictionary not strictly sorted at %d", ErrCorruptFile, i)
		}
		if te.PostingCount == 0 || te.PostingCount > meta.NumDocs {
			return nil, fmt.Errorf("%w: invalid postingCount %d for term %d", ErrCorruptFile, te.PostingCount, te.TermID)
		}
		wantBlocks := (uint64(te.PostingCount) + BlockSize - 1) / BlockSize
		if uint64(te.BlockCount) != wantBlocks {
			return nil, fmt.Errorf("%w: term %d blockCount %d != expected %d", ErrCorruptFile, te.TermID, te.BlockCount, wantBlocks)
		}
		if !isFiniteF32(te.MaxWeight) || te.MaxWeight < 0 {
			return nil, fmt.Errorf("%w: invalid maxWeight for term %d", ErrCorruptFile, te.TermID)
		}
		if te.PostingOffset != expPostOff || te.BlockOffset != expBlkOff {
			return nil, fmt.Errorf("%w: non-contiguous posting/block offset for term %d", ErrCorruptFile, te.TermID)
		}
		isSigned := (te.Flags & vspvTermFlagSigned) != 0
		if isSigned {
			if meta.HasNegative == 0 {
				return nil, fmt.Errorf("%w: signed term without HasNegative", ErrCorruptFile)
			}
			if te.WeightOffset != expSignedOff {
				return nil, fmt.Errorf("%w: non-contiguous signed weight offset for term %d", ErrCorruptFile, te.TermID)
			}
			expSignedOff += uint64(te.PostingCount)
		} else {
			if te.WeightOffset != expQuantOff {
				return nil, fmt.Errorf("%w: non-contiguous quant weight offset for term %d", ErrCorruptFile, te.TermID)
			}
			expQuantOff += uint64(te.PostingCount)
		}
		expPostOff += uint64(te.PostingCount)
		expBlkOff += uint64(te.BlockCount)
		if expPostOff > meta.TotalPostings || expBlkOff > meta.TotalBlocks || expQuantOff > meta.QuantPostings || expSignedOff > meta.SignedPostings {
			return nil, fmt.Errorf("%w: term %d ranges exceed totals", ErrCorruptFile, te.TermID)
		}

		pStart := int(te.PostingOffset)
		pEnd := pStart + int(te.PostingCount)
		listDocs := postDocIDs[pStart:pEnd]
		var prevDoc uint32
		for p, d := range listDocs {
			if d >= meta.NumDocs {
				return nil, fmt.Errorf("%w: posting docID %d >= numDocs %d", ErrCorruptFile, d, meta.NumDocs)
			}
			if p > 0 && d <= prevDoc {
				return nil, fmt.Errorf("%w: non-monotonic posting docID for term %d", ErrCorruptFile, te.TermID)
			}
			prevDoc = d
		}

		bStart := int(te.BlockOffset)
		wStart := int(te.WeightOffset)
		for b := 0; b < int(te.BlockCount); b++ {
			blkStart := b * BlockSize
			blkEnd := blkStart + BlockSize
			if blkEnd > len(listDocs) {
				blkEnd = len(listDocs)
			}
			if blkMaxDoc[bStart+b] != listDocs[blkEnd-1] {
				return nil, fmt.Errorf("%w: blockMaxDoc mismatch for term %d block %d", ErrCorruptFile, te.TermID, b)
			}
			mw := blkMaxW[bStart+b]
			sc := blkScale[bStart+b]
			if !isFiniteF32(mw) || mw < 0 || mw > te.MaxWeight || !isFiniteF32(sc) || sc < 0 {
				return nil, fmt.Errorf("%w: invalid block-max metadata for term %d block %d", ErrCorruptFile, te.TermID, b)
			}
			if isSigned {
				if sc != 1 {
					return nil, fmt.Errorf("%w: signed term %d block %d scale %v != 1", ErrCorruptFile, te.TermID, b, sc)
				}
				for p := blkStart; p < blkEnd; p++ {
					if absW := float32(math.Abs(float64(postWF32[wStart+p]))); absW > mw {
						return nil, fmt.Errorf("%w: signed weight |%v| exceeds blockMaxW %v for term %d block %d", ErrCorruptFile, postWF32[wStart+p], mw, te.TermID, b)
					}
				}
			}
		}
	}
	if expPostOff != meta.TotalPostings || expBlkOff != meta.TotalBlocks || expQuantOff != meta.QuantPostings || expSignedOff != meta.SignedPostings {
		return nil, fmt.Errorf("%w: term dictionary totals do not match metadata", ErrCorruptFile)
	}

	// Issue MADV_SEQUENTIAL hints on block-max and postings slabs.
	region := container.Region()
	for _, desc := range []storeio.SealedSectionDesc{blkDocDesc, blkWDesc, blkScaleDesc, postDocsDesc, w16Desc, w8Desc, wf32Desc} {
		if desc.Length > 0 {
			off, al := storeio.SectionAlignedExtent(desc)
			_ = region.MadviseSequentialRange(off, al)
		}
	}

	return &SealedIndexV2{
		container:    container,
		cfg:          Config{Dim: meta.Dim, Quantization: quant},
		quant:        quant,
		hasNegative:  meta.HasNegative == 1,
		ordinals:     ordinals,
		ordinalFP:    ordinalFP,
		deleted:      deleted,
		deletedCount: int(meta.DeletedCount),
		terms:        terms,
		blkMaxDoc:    blkMaxDoc,
		blkMaxW:      blkMaxW,
		blkScale:     blkScale,
		postDocIDs:   postDocIDs,
		postW16:      postW16,
		postW8:       postW8,
		postWF32:     postWF32,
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
	idx.idToOrd = u64U32Map{}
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
	ord, ok := idx.idToOrd.get(docID)
	return ord, ok
}

func (idx *SealedIndexV2) initIDModePinned() uint32 {
	idx.idMapMu.Lock()
	defer idx.idMapMu.Unlock()
	if m := idx.idMode.Load(); m != 0 {
		return m
	}
	extIDs := idx.ordinals.ExternalIDs()
	identity := true
	for i, id := range extIDs {
		if id != uint64(i) {
			identity = false
			break
		}
	}
	if identity {
		idx.idMode.Store(1)
		return 1
	}
	count := len(extIDs)
	live := count - idx.deletedCount
	m := newU64U32Map(live)
	hasDel := idx.deletedCount > 0
	for u := 0; u < count; u++ {
		if hasDel && (idx.deleted[u>>6]&(uint64(1)<<(u&63))) != 0 {
			continue
		}
		m.set(extIDs[u], uint32(u))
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
	if !idx.pin() {
		return storeio.ErrSealedClosed
	}
	defer idx.unpin()
	var del []uint64
	if idx.deletedCount > 0 {
		del = idx.deleted
	}
	return fn(idx.ordinals.ExternalIDs(), del)
}

// OrdinalSnapshot returns defensive copies of the sealed index's dense external
// DocID table and tombstone bitmap (nil when no tombstones exist) while pinned,
// so callers never retain mmap-aliasing slices.
func (idx *SealedIndexV2) OrdinalSnapshot() (extIDs []uint64, deleted []uint64) {
	if !idx.pin() {
		return nil, nil
	}
	defer idx.unpin()
	if raw := idx.ordinals.ExternalIDs(); len(raw) > 0 {
		extIDs = make([]uint64, len(raw))
		copy(extIDs, raw)
	}
	if idx.deletedCount > 0 && len(idx.deleted) > 0 {
		deleted = make([]uint64, len(idx.deleted))
		copy(deleted, idx.deleted)
	}
	return extIDs, deleted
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
