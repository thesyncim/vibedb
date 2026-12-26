package colbert

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"math/bits"
	"sync"
	"unsafe"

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

	cfg        Config
	dim        int
	quant      Quantization
	f32Stride  int
	sq8Stride  int
	planeBytes int

	ordinals     storeio.OrdinalTable
	ordinalFP    storeio.OrdinalFingerprint
	docOffsets   []uint64
	deleted      []uint64
	deletedCount int
	totalTokens  int64

	f32Tokens []float32
	sq8Codes  []byte
	sq8Meta   []SQ8Meta
	q2Planes  []byte
	q2Meta    []Q2Meta
	binPlanes []byte
	binScale  []float32
}

// SealV2 atomically serializes idx into a 64 KiB-aligned VCOLB002 mmap sidecar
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

	var asym uint8
	if idx.cfg.AsymmetricQuery {
		asym = 1
	}
	tokenStride := expectedTokenStride(idx.dim, idx.quant)
	meta := vcolbV2Meta{
		Dim:             uint32(idx.dim),
		NumDocs:         uint32(numDocs),
		DeletedCount:    uint32(idx.deletedCount),
		TokenStride:     uint32(tokenStride),
		TotalTokens:     uint64(idx.totalTokens),
		Quantization:    uint8(idx.quant),
		AsymmetricQuery: asym,
	}
	var metaBuf [vcolbV2MetaSize]byte
	encodeVCOLBMetaV2(metaBuf[:], meta)

	sections := make([]storeio.SealedSectionInput, 0, 5)

	// 1. Dense Ordinal External IDs (omitted when NumDocs == 0).
	if numDocs > 0 {
		sections = append(sections, storeio.SealedSectionInput{
			ID:       vcolbSecExtIDs,
			ElemSize: 8,
			Length:   uint64(numDocs) * 8,
			Write: func(w io.Writer) error {
				return writeUint64SliceLE(w, idx.docIDs[:numDocs])
			},
		})
	}

	// 2. Doc token offsets (length NumDocs+1, uint64, always >= 8 bytes).
	sections = append(sections, storeio.SealedSectionInput{
		ID:       vcolbSecDocOffsets,
		ElemSize: 8,
		Length:   uint64(numDocs+1) * 8,
		Write: func(w io.Writer) error {
			buf := make([]byte, 0, 64<<10)
			for i := 0; i <= numDocs; i++ {
				if cap(buf)-len(buf) < 8 {
					if _, err := w.Write(buf); err != nil {
						return err
					}
					buf = buf[:0]
				}
				buf = binary.LittleEndian.AppendUint64(buf, uint64(idx.docOffsets[i]))
			}
			if len(buf) > 0 {
				_, err := w.Write(buf)
				return err
			}
			return nil
		},
	})

	// 3. Tombstones (omitted when DeletedCount == 0).
	if idx.deletedCount > 0 {
		words := (numDocs + 63) / 64
		sections = append(sections, storeio.SealedSectionInput{
			ID:       vcolbSecDeleted,
			ElemSize: 8,
			Length:   uint64(words) * 8,
			Write: func(w io.Writer) error {
				return writeUint64SliceLE(w, idx.deleted[:words])
			},
		})
	}

	// 4 & 5. Packed aligned token payload and exact per-token metadata (omitted when TotalTokens == 0).
	nTok := uint64(idx.totalTokens)
	if nTok > 0 {
		switch idx.quant {
		case QuantF32:
			totalF32 := int(nTok) * idx.f32Stride
			sections = append(sections, storeio.SealedSectionInput{
				ID:       vcolbSecTokenData,
				ElemSize: 4,
				Length:   nTok * uint64(idx.f32Stride) * 4,
				Write: func(w io.Writer) error {
					return writeFloat32SliceLE(w, idx.f32Tokens[:totalF32])
				},
			})
		case QuantSQ8:
			totalBytes := int(nTok) * idx.sq8Stride
			sections = append(sections,
				storeio.SealedSectionInput{
					ID:       vcolbSecTokenData,
					ElemSize: 1,
					Length:   nTok * uint64(idx.sq8Stride),
					Write: func(w io.Writer) error {
						_, err := w.Write(idx.sq8Codes[:totalBytes])
						return err
					},
				},
				storeio.SealedSectionInput{
					ID:       vcolbSecTokenMeta,
					ElemSize: 12,
					Length:   nTok * 12,
					Write: func(w io.Writer) error {
						buf := make([]byte, 0, 64<<10)
						for t := 0; t < int(nTok); t++ {
							if cap(buf)-len(buf) < 12 {
								if _, err := w.Write(buf); err != nil {
									return err
								}
								buf = buf[:0]
							}
							m := idx.sq8Meta[t]
							buf = binary.LittleEndian.AppendUint32(buf, math.Float32bits(m.Offset))
							buf = binary.LittleEndian.AppendUint32(buf, math.Float32bits(m.Scale))
							buf = binary.LittleEndian.AppendUint32(buf, math.Float32bits(m.SumR))
						}
						if len(buf) > 0 {
							_, err := w.Write(buf)
							return err
						}
						return nil
					},
				},
			)
		case Quant2Bit:
			tokBytes := 2 * idx.planeBytes
			totalBytes := int(nTok) * tokBytes
			sections = append(sections,
				storeio.SealedSectionInput{
					ID:       vcolbSecTokenData,
					ElemSize: 1,
					Length:   nTok * uint64(tokBytes),
					Write: func(w io.Writer) error {
						_, err := w.Write(idx.q2Planes[:totalBytes])
						return err
					},
				},
				storeio.SealedSectionInput{
					ID:       vcolbSecTokenMeta,
					ElemSize: 12,
					Length:   nTok * 12,
					Write: func(w io.Writer) error {
						buf := make([]byte, 0, 64<<10)
						for t := 0; t < int(nTok); t++ {
							if cap(buf)-len(buf) < 12 {
								if _, err := w.Write(buf); err != nil {
									return err
								}
								buf = buf[:0]
							}
							m := idx.q2Meta[t]
							buf = binary.LittleEndian.AppendUint32(buf, math.Float32bits(m.Offset))
							buf = binary.LittleEndian.AppendUint32(buf, math.Float32bits(m.Scale))
							buf = binary.LittleEndian.AppendUint32(buf, math.Float32bits(m.SumCode))
						}
						if len(buf) > 0 {
							_, err := w.Write(buf)
							return err
						}
						return nil
					},
				},
			)
		case QuantBinary:
			totalBytes := int(nTok) * idx.planeBytes
			sections = append(sections,
				storeio.SealedSectionInput{
					ID:       vcolbSecTokenData,
					ElemSize: 1,
					Length:   nTok * uint64(idx.planeBytes),
					Write: func(w io.Writer) error {
						_, err := w.Write(idx.binPlanes[:totalBytes])
						return err
					},
				},
				storeio.SealedSectionInput{
					ID:       vcolbSecTokenMeta,
					ElemSize: 4,
					Length:   nTok * 4,
					Write: func(w io.Writer) error {
						return writeFloat32SliceLE(w, idx.binScale[:int(nTok)])
					},
				},
			)
		}
	}

	return storeio.WriteSealedV2Atomic(path, VCOLB002Magic, 0, ordMeta, metaBuf[:], sections)
}

// OpenSealedV2 opens, memory-maps, and strictly validates a VCOLB002 sidecar.
func OpenSealedV2(path string, opts ...OpenV2Option) (*SealedIndexV2, error) {
	var oc openV2Config
	for _, opt := range opts {
		if opt != nil {
			opt(&oc)
		}
	}
	container, err := storeio.OpenSealedV2(path, VCOLB002Magic, storeio.SealedOpenOptions{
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

// openSealedV2FromRegion validates a VCOLB002 container backed by region.
func openSealedV2FromRegion(region *storeio.MmapRegion, opts ...OpenV2Option) (*SealedIndexV2, error) {
	var oc openV2Config
	for _, opt := range opts {
		if opt != nil {
			opt(&oc)
		}
	}
	container, err := storeio.OpenSealedV2Region(region, VCOLB002Magic, storeio.SealedOpenOptions{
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
		parsed, parseErr := parseSealedColBERTContainer(container, oc)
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

func parseSealedColBERTContainer(container *storeio.SealedContainerV2, oc openV2Config) (*SealedIndexV2, error) {
	hdr := container.Header()
	if hdr.Flags != 0 {
		return nil, fmt.Errorf("%w: unknown container flags 0x%x", ErrUnsupportedFlags, hdr.Flags)
	}

	rawMeta := container.SidecarMeta()
	if len(rawMeta) != vcolbV2MetaSize {
		return nil, fmt.Errorf("%w: invalid sidecar metadata size %d", ErrCorruptFile, len(rawMeta))
	}
	meta := decodeVCOLBMetaV2(rawMeta)
	if meta.Pad0 != 0 || meta.Reserved0 != 0 || meta.Reserved1 != 0 || meta.Reserved2 != 0 {
		return nil, fmt.Errorf("%w: non-zero reserved metadata fields", ErrCorruptFile)
	}
	if meta.AsymmetricQuery > 1 {
		return nil, fmt.Errorf("%w: invalid AsymmetricQuery %d", ErrCorruptFile, meta.AsymmetricQuery)
	}
	if meta.Dim == 0 || meta.Dim > maxAllowedDim {
		return nil, fmt.Errorf("%w: dim %d out of range", ErrCorruptFile, meta.Dim)
	}
	quant := Quantization(meta.Quantization)
	if !quant.Valid() {
		return nil, fmt.Errorf("%w: invalid quantization %d", ErrCorruptFile, quant)
	}
	dim := int(meta.Dim)
	wantStride := expectedTokenStride(dim, quant)
	if int(meta.TokenStride) != wantStride {
		return nil, fmt.Errorf("%w: tokenStride %d != expected %d", ErrCorruptFile, meta.TokenStride, wantStride)
	}
	if meta.NumDocs != hdr.OrdinalCount {
		return nil, fmt.Errorf("%w: numDocs %d != ordinalCount %d", ErrCorruptFile, meta.NumDocs, hdr.OrdinalCount)
	}
	if meta.DeletedCount > meta.NumDocs {
		return nil, fmt.Errorf("%w: deletedCount %d > numDocs %d", ErrCorruptFile, meta.DeletedCount, meta.NumDocs)
	}
	if uint64(meta.NumDocs) >= uint64(math.MaxInt) {
		return nil, storeio.ErrTooLarge
	}
	numDocs := int(meta.NumDocs)

	// Guard TotalTokens * per-token byte/element width against platform int overflow.
	perTokMaxScale := uint64(wantStride)
	if quant == QuantF32 {
		perTokMaxScale = uint64(wantStride) * 4
	} else if quant == Quant2Bit {
		perTokMaxScale = uint64(wantStride) * 2
	}
	if _, ok := storeio.CheckedMulUint64(meta.TotalTokens, perTokMaxScale, uint64(math.MaxInt)); !ok {
		return nil, fmt.Errorf("%w: totalTokens %d overflows platform int", ErrCorruptFile, meta.TotalTokens)
	}
	if _, err := storeio.CheckMmapSize(meta.TotalTokens); err != nil {
		return nil, err
	}
	nTok := int(meta.TotalTokens)

	// Reject unknown section IDs fail-closed.
	for _, d := range container.Sections() {
		if d.ID < vcolbSecExtIDs || d.ID > vcolbSecTokenMeta {
			return nil, fmt.Errorf("%w: unknown section ID %d", ErrCorruptFile, d.ID)
		}
	}

	// 1. Dense Ordinal External IDs.
	var extRaw []byte
	extDesc, rawExt, hasExt := container.Section(vcolbSecExtIDs)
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

	// 2. Doc token offsets (length NumDocs + 1).
	offDesc, offRaw, ok := container.Section(vcolbSecDocOffsets)
	if !ok || offDesc.ElemSize != 8 || !storeio.SectionLenMatches(offRaw, uint64(numDocs)+1, 8) {
		return nil, fmt.Errorf("%w: invalid docOffsets section", ErrCorruptFile)
	}
	docOffsets, err := storeio.ViewUint64(offRaw)
	if err != nil {
		return nil, err
	}
	if docOffsets[0] != 0 || docOffsets[numDocs] != meta.TotalTokens {
		return nil, fmt.Errorf("%w: invalid docOffsets endpoints [%d..%d], want [0..%d]", ErrCorruptFile, docOffsets[0], docOffsets[numDocs], meta.TotalTokens)
	}
	for i := 0; i < numDocs; i++ {
		if docOffsets[i+1] < docOffsets[i] {
			return nil, fmt.Errorf("%w: non-monotonic docOffsets at ordinal %d", ErrCorruptFile, i)
		}
	}

	// 3. Tombstones.
	var deleted []uint64
	delDesc, delRaw, hasDel := container.Section(vcolbSecDeleted)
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

	// 4 & 5. Packed token payload & metadata.
	f32Stride := align8(dim)
	sq8Stride := align16(dim)
	planeBytes := bitplaneBytesForDim(dim)
	rawPlaneBytes := (dim + 7) / 8

	var (
		f32Tokens    []float32
		sq8Codes     []byte
		sq8MetaSlice []SQ8Meta
		q2Planes     []byte
		q2MetaSlice  []Q2Meta
		binPlanes    []byte
		binScale     []float32
		tokDataDesc  storeio.SealedSectionDesc
		tokMetaDesc  storeio.SealedSectionDesc
	)

	if nTok == 0 {
		if _, _, present := container.Section(vcolbSecTokenData); present {
			return nil, fmt.Errorf("%w: unexpected token data section when totalTokens=0", ErrCorruptFile)
		}
		if _, _, present := container.Section(vcolbSecTokenMeta); present {
			return nil, fmt.Errorf("%w: unexpected token meta section when totalTokens=0", ErrCorruptFile)
		}
	} else {
		switch quant {
		case QuantF32:
			var rawData []byte
			tokDataDesc, rawData, ok = container.Section(vcolbSecTokenData)
			if !ok || tokDataDesc.ElemSize != 4 || !storeio.SectionLenMatches(rawData, meta.TotalTokens*uint64(f32Stride), 4) {
				return nil, fmt.Errorf("%w: invalid F32 token data section", ErrCorruptFile)
			}
			if _, _, present := container.Section(vcolbSecTokenMeta); present {
				return nil, fmt.Errorf("%w: unexpected token meta section for QuantF32", ErrCorruptFile)
			}
			f32Tokens, err = storeio.ViewFloat32(rawData)
			if err != nil {
				return nil, err
			}
			for t := 0; t < nTok; t++ {
				row := f32Tokens[t*f32Stride : (t+1)*f32Stride]
				for k := 0; k < dim; k++ {
					if !isFiniteF32(row[k]) {
						return nil, fmt.Errorf("%w: non-finite F32 token value", ErrCorruptFile)
					}
				}
				for k := dim; k < f32Stride; k++ {
					if math.Float32bits(row[k]) != 0 {
						return nil, fmt.Errorf("%w: non-zero padding in F32 token %d", ErrCorruptFile, t)
					}
				}
			}

		case QuantSQ8:
			var rawData, rawMetaSec []byte
			tokDataDesc, rawData, ok = container.Section(vcolbSecTokenData)
			if !ok || tokDataDesc.ElemSize != 1 || !storeio.SectionLenMatches(rawData, meta.TotalTokens*uint64(sq8Stride), 1) {
				return nil, fmt.Errorf("%w: invalid SQ8 token data section", ErrCorruptFile)
			}
			tokMetaDesc, rawMetaSec, ok = container.Section(vcolbSecTokenMeta)
			if !ok || tokMetaDesc.ElemSize != 12 || !storeio.SectionLenMatches(rawMetaSec, meta.TotalTokens, 12) {
				return nil, fmt.Errorf("%w: invalid SQ8 token meta section", ErrCorruptFile)
			}
			sq8Codes = storeio.SliceBytes3(rawData)
			sq8MetaSlice, err = storeio.ViewRecords[SQ8Meta](rawMetaSec)
			if err != nil {
				return nil, err
			}
			for t := 0; t < nTok; t++ {
				m := sq8MetaSlice[t]
				if !isFiniteF32(m.Offset) || !isFiniteF32(m.Scale) || !isFiniteF32(m.SumR) || m.Scale < 0 {
					return nil, fmt.Errorf("%w: invalid SQ8 metadata for token %d", ErrCorruptFile, t)
				}
				row := sq8Codes[t*sq8Stride : (t+1)*sq8Stride]
				for k := 0; k < dim; k++ {
					if int8(row[k]) == -128 {
						return nil, fmt.Errorf("%w: out-of-range SQ8 code -128 at token %d", ErrCorruptFile, t)
					}
				}
				for k := dim; k < sq8Stride; k++ {
					if row[k] != 0 {
						return nil, fmt.Errorf("%w: non-zero padding byte in SQ8 token %d", ErrCorruptFile, t)
					}
				}
			}

		case Quant2Bit:
			tokBytes := 2 * planeBytes
			var rawData, rawMetaSec []byte
			tokDataDesc, rawData, ok = container.Section(vcolbSecTokenData)
			if !ok || tokDataDesc.ElemSize != 1 || !storeio.SectionLenMatches(rawData, meta.TotalTokens*uint64(tokBytes), 1) {
				return nil, fmt.Errorf("%w: invalid 2-bit token data section", ErrCorruptFile)
			}
			tokMetaDesc, rawMetaSec, ok = container.Section(vcolbSecTokenMeta)
			if !ok || tokMetaDesc.ElemSize != 12 || !storeio.SectionLenMatches(rawMetaSec, meta.TotalTokens, 12) {
				return nil, fmt.Errorf("%w: invalid 2-bit token meta section", ErrCorruptFile)
			}
			q2Planes = storeio.SliceBytes3(rawData)
			q2MetaSlice, err = storeio.ViewRecords[Q2Meta](rawMetaSec)
			if err != nil {
				return nil, err
			}
			tailMask := byte(0)
			if rem := dim & 7; rem != 0 {
				tailMask = ^((byte(1) << uint(rem)) - 1)
			}
			for t := 0; t < nTok; t++ {
				m := q2MetaSlice[t]
				if !isFiniteF32(m.Offset) || !isFiniteF32(m.Scale) || !isFiniteF32(m.SumCode) || m.Scale < 0 {
					return nil, fmt.Errorf("%w: invalid 2-bit metadata for token %d", ErrCorruptFile, t)
				}
				off := t * tokBytes
				hi := q2Planes[off : off+planeBytes]
				lo := q2Planes[off+planeBytes : off+tokBytes]
				if tailMask != 0 && ((hi[rawPlaneBytes-1]&tailMask) != 0 || (lo[rawPlaneBytes-1]&tailMask) != 0) {
					return nil, fmt.Errorf("%w: non-zero trailing bits in 2-bit token %d", ErrCorruptFile, t)
				}
				for k := rawPlaneBytes; k < planeBytes; k++ {
					if hi[k] != 0 || lo[k] != 0 {
						return nil, fmt.Errorf("%w: non-zero padding bytes in 2-bit token %d", ErrCorruptFile, t)
					}
				}
			}

		case QuantBinary:
			var rawData, rawMetaSec []byte
			tokDataDesc, rawData, ok = container.Section(vcolbSecTokenData)
			if !ok || tokDataDesc.ElemSize != 1 || !storeio.SectionLenMatches(rawData, meta.TotalTokens*uint64(planeBytes), 1) {
				return nil, fmt.Errorf("%w: invalid binary token data section", ErrCorruptFile)
			}
			tokMetaDesc, rawMetaSec, ok = container.Section(vcolbSecTokenMeta)
			if !ok || tokMetaDesc.ElemSize != 4 || !storeio.SectionLenMatches(rawMetaSec, meta.TotalTokens, 4) {
				return nil, fmt.Errorf("%w: invalid binary scale section", ErrCorruptFile)
			}
			binPlanes = storeio.SliceBytes3(rawData)
			binScale, err = storeio.ViewFloat32(rawMetaSec)
			if err != nil {
				return nil, err
			}
			tailMask := byte(0)
			if rem := dim & 7; rem != 0 {
				tailMask = ^((byte(1) << uint(rem)) - 1)
			}
			for t := 0; t < nTok; t++ {
				sc := binScale[t]
				if !isFiniteF32(sc) || sc < 0 {
					return nil, fmt.Errorf("%w: invalid binary scale for token %d", ErrCorruptFile, t)
				}
				plane := binPlanes[t*planeBytes : (t+1)*planeBytes]
				if tailMask != 0 && (plane[rawPlaneBytes-1]&tailMask) != 0 {
					return nil, fmt.Errorf("%w: non-zero trailing bits in binary token %d", ErrCorruptFile, t)
				}
				for k := rawPlaneBytes; k < planeBytes; k++ {
					if plane[k] != 0 {
						return nil, fmt.Errorf("%w: non-zero padding bytes in binary token %d", ErrCorruptFile, t)
					}
				}
			}
		}
	}

	// Issue MADV_RANDOM hints on token payload and metadata slabs because rerank
	// jumps randomly across candidate ordinals.
	region := container.Region()
	for _, desc := range []storeio.SealedSectionDesc{tokDataDesc, tokMetaDesc} {
		if desc.Length > 0 {
			off, al := storeio.SectionAlignedExtent(desc)
			_ = region.MadviseRandomRange(off, al)
		}
	}

	cfg := Config{
		Dim:             dim,
		Quantization:    quant,
		AsymmetricQuery: meta.AsymmetricQuery == 1,
	}

	return &SealedIndexV2{
		container:    container,
		cfg:          cfg,
		dim:          dim,
		quant:        quant,
		f32Stride:    f32Stride,
		sq8Stride:    sq8Stride,
		planeBytes:   planeBytes,
		ordinals:     ordinals,
		ordinalFP:    ordinalFP,
		docOffsets:   docOffsets,
		deleted:      deleted,
		deletedCount: int(meta.DeletedCount),
		totalTokens:  int64(meta.TotalTokens),
		f32Tokens:    f32Tokens,
		sq8Codes:     sq8Codes,
		sq8Meta:      sq8MetaSlice,
		q2Planes:     q2Planes,
		q2Meta:       q2MetaSlice,
		binPlanes:    binPlanes,
		binScale:     binScale,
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

func (idx *SealedIndexV2) prepareQuery(queryTokens []float32, nQ int, s *SearchScratch) {
	dim := idx.dim
	switch idx.quant {
	case QuantF32:
		if idx.f32Stride == dim {
			return
		}
		need := nQ * idx.f32Stride
		if cap(s.qF32) < need {
			s.qF32 = make([]float32, need)
		} else {
			s.qF32 = s.qF32[:need]
		}
		for t := 0; t < nQ; t++ {
			dst := s.qF32[t*idx.f32Stride : (t+1)*idx.f32Stride]
			copy(dst[:dim], queryTokens[t*dim:(t+1)*dim])
			clear(dst[dim:])
		}
	case QuantSQ8:
		if idx.cfg.AsymmetricQuery {
			if cap(s.qSums) < nQ {
				s.qSums = make([]float32, nQ)
			} else {
				s.qSums = s.qSums[:nQ]
			}
			for t := 0; t < nQ; t++ {
				q := queryTokens[t*dim : (t+1)*dim]
				var sum float64
				for _, v := range q {
					sum += float64(v)
				}
				s.qSums[t] = float32(sum)
			}
			return
		}
		needCodes := nQ * idx.sq8Stride
		if cap(s.qSQ8Codes) < needCodes {
			s.qSQ8Codes = make([]byte, needCodes)
		} else {
			s.qSQ8Codes = s.qSQ8Codes[:needCodes]
		}
		if cap(s.qSQ8Meta) < nQ {
			s.qSQ8Meta = make([]SQ8Meta, nQ)
		} else {
			s.qSQ8Meta = s.qSQ8Meta[:nQ]
		}
		QuantizeTokensSQ8Into(queryTokens, dim, idx.sq8Stride, s.qSQ8Codes, s.qSQ8Meta)
	case Quant2Bit:
		pb := idx.planeBytes
		tokBytes := 2 * pb
		need := nQ * tokBytes
		if cap(s.q2Planes) < need {
			s.q2Planes = make([]byte, need)
		} else {
			s.q2Planes = s.q2Planes[:need]
		}
		if cap(s.q2Meta) < nQ {
			s.q2Meta = make([]Q2Meta, nQ)
		} else {
			s.q2Meta = s.q2Meta[:nQ]
		}
		for t := 0; t < nQ; t++ {
			off := t * tokBytes
			s.q2Meta[t] = QuantizeToken2Bit(queryTokens[t*dim:(t+1)*dim], s.q2Planes[off:off+pb], s.q2Planes[off+pb:off+tokBytes])
		}
	case QuantBinary:
		pb := idx.planeBytes
		need := nQ * pb
		if cap(s.qBinPlane) < need {
			s.qBinPlane = make([]byte, need)
		} else {
			s.qBinPlane = s.qBinPlane[:need]
		}
		if cap(s.qBinScale) < nQ {
			s.qBinScale = make([]float32, nQ)
		} else {
			s.qBinScale = s.qBinScale[:nQ]
		}
		for t := 0; t < nQ; t++ {
			off := t * pb
			s.qBinScale[t] = QuantizeTokenBinary(queryTokens[t*dim:(t+1)*dim], s.qBinPlane[off:off+pb])
		}
	}
}

func (idx *SealedIndexV2) scoreOrdinalPrepared(queryTokens []float32, nQ int, ord uint32, s *SearchScratch) float32 {
	tokStart := int(idx.docOffsets[ord])
	tokEnd := int(idx.docOffsets[ord+1])
	nD := tokEnd - tokStart
	if nD <= 0 {
		return 0
	}
	dim := idx.dim
	switch idx.quant {
	case QuantF32:
		stride := idx.f32Stride
		qBuf := queryTokens
		if stride != dim {
			qBuf = s.qF32
		}
		return maxSimF32Impl(qBuf, idx.f32Tokens[tokStart*stride:tokEnd*stride:tokEnd*stride], nQ, nD, dim, stride)
	case QuantSQ8:
		stride := idx.sq8Stride
		dCodes := idx.sq8Codes[tokStart*stride : tokEnd*stride : tokEnd*stride]
		dMeta := idx.sq8Meta[tokStart:tokEnd:tokEnd]
		if idx.cfg.AsymmetricQuery {
			return maxSimSQ8AsymImpl(queryTokens, s.qSums, dCodes, dMeta, nQ, nD, dim, dim, stride)
		}
		return maxSimSQ8Impl(s.qSQ8Codes, s.qSQ8Meta, dCodes, dMeta, nQ, nD, dim, stride)
	case Quant2Bit:
		pb := idx.planeBytes
		tokBytes := 2 * pb
		return maxSim2BitImpl(s.q2Planes, s.q2Meta, idx.q2Planes[tokStart*tokBytes:tokEnd*tokBytes:tokEnd*tokBytes], idx.q2Meta[tokStart:tokEnd:tokEnd], nQ, nD, dim, pb)
	case QuantBinary:
		pb := idx.planeBytes
		return maxSimBinaryImpl(s.qBinPlane, s.qBinScale, idx.binPlanes[tokStart*pb:tokEnd*pb:tokEnd*pb], idx.binScale[tokStart:tokEnd:tokEnd], nQ, nD, dim, pb)
	default:
		return 0
	}
}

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
	return idx.scoreOrdinalPrepared(queryTokens, nQ, ord, scratch), true, nil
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
		score := idx.scoreOrdinalPrepared(queryTokens, nQ, ord, scratch)
		cand := Hit{DocID: idx.ordinals.MustExternalID(ord), Score: score}
		if len(heap) < k {
			heap = pushHitHeap(heap, cand)
		} else if betterHit(cand, heap[0]) {
			replaceHitHeapRoot(heap, cand)
		}
	}

	n := len(heap)
	if cap(scratch.hits) < n {
		scratch.hits = make([]Hit, n)
	} else {
		scratch.hits = scratch.hits[:n]
	}
	for i := n - 1; i >= 0; i-- {
		heap, scratch.hits[i] = popHitHeap(heap)
	}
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
