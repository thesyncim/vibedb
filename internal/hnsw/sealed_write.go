package hnsw

import (
	"encoding/binary"
	"fmt"
	"io"
	"math"

	"github.com/thesyncim/vibedb/internal/idxutil/sealed"
	"github.com/thesyncim/vibedb/internal/storeio"
)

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
				return sealed.WriteUint64SliceLE(w, idx.docIDs[:nodeCount])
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
					return sealed.WriteUint64SliceLE(w, idx.deleted[:words])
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
					return sealed.WriteFloat32SliceLE(w, idx.store.f32[:nodeCount*idx.dim])
				},
			})
		}
	}

	return storeio.WriteSealedV2Atomic(path, VHNSW002Magic, 0, ordMeta, metaBuf[:], sections)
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
