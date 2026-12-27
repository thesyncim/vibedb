package colbert

import (
	"encoding/binary"
	"fmt"
	"io"
	"math"

	"github.com/thesyncim/vibedb/internal/idxutil/sealed"
	"github.com/thesyncim/vibedb/internal/storeio"
)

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
				return sealed.WriteUint64SliceLE(w, idx.docIDs[:numDocs])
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
				return sealed.WriteUint64SliceLE(w, idx.deleted[:words])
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
					return sealed.WriteFloat32SliceLE(w, idx.f32Tokens[:totalF32])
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
						return sealed.WriteFloat32SliceLE(w, idx.binScale[:int(nTok)])
					},
				},
			)
		}
	}

	return storeio.WriteSealedV2Atomic(path, VCOLB002Magic, 0, ordMeta, metaBuf[:], sections)
}
