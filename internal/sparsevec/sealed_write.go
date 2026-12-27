package sparsevec

import (
	"encoding/binary"
	"fmt"
	"io"
	"math"
	"sort"

	"github.com/thesyncim/vibedb/internal/idxutil/sealed"
	"github.com/thesyncim/vibedb/internal/storeio"
)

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
				return sealed.WriteUint64SliceLE(w, idx.docIDs[:numDocs])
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
				return sealed.WriteUint64SliceLE(w, idx.deleted[:words])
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
