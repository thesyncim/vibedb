package storeio

import (
	"fmt"

	"github.com/thesyncim/vibemem/genmigrate"
)

type GenerationMigrationExactLeafEmitter func(indexID uint32, leaf []IndexTermLeafTerm, piece bool) error

// StreamGenerationMigrationExactLeaves consumes one fully merged run and
// reproduces CutIndexTermLeaves incrementally. Non-giant state is bounded by
// one output leaf; giant state is bounded by one absolute 2,048-tile stripe.
func StreamGenerationMigrationExactLeaves(
	read GenerationMigrationExactRunReader,
	region GenerationMigrationExactRunRegion,
	storeID [16]byte,
	generation uint64,
	budget int,
	live IndexTermLeafLiveLookup,
	emit GenerationMigrationExactLeafEmitter,
) error {
	if live == nil || emit == nil {
		return fmt.Errorf("%w: exact run leaf stream", ErrInvalidWrite)
	}
	var convertedTerms []IndexTermLeafTerm
	var convertedPostings []IndexTermLeafPosting
	convertTerm := func(term genmigrate.ExactLeafTerm) (IndexTermLeafTerm, error) {
		record, ok := OpenIndexTermKeyRecord(storeID, term.Key)
		if !ok {
			return IndexTermLeafTerm{}, ErrPrimaryExactIndexCorrupt
		}
		start := len(convertedPostings)
		for _, p := range term.Postings {
			liveMask := live(p.TileID)
			if liveMask == nil {
				return IndexTermLeafTerm{}, ErrPrimaryExactIndexCorrupt
			}
			convertedPostings = append(convertedPostings, IndexTermLeafPosting{
				Posting:    IndexTermPosting{TileID: p.TileID, Rows: p.Rows},
				Live:       liveMask,
				Chunk0Bits: p.Chunk0Mask,
				Chunk0Only: true,
			})
		}
		end := len(convertedPostings)
		return IndexTermLeafTerm{
			Key:      record,
			Postings: convertedPostings[start:end:end],
		}, nil
	}
	err := genmigrate.StreamExactLeaves(
		generationMigrationExactRunConfig,
		toGMExactRunReader(read),
		region.toGM(),
		storeID,
		generation,
		genmigrate.ExactLeafSpec{
			HeaderBytes:     indexTermLeafHeaderBytes,
			DescriptorBytes: indexTermLeafDescriptorBytes,
			StripeTiles:     IndexTermLeafStripeTiles,
			Budget:          budget,
			ValidateKey: func(key []byte) bool {
				_, ok := OpenIndexTermKeyRecord(storeID, key)
				return ok
			},
			IsRunCut: func(key []byte) bool {
				record, ok := OpenIndexTermKeyRecord(storeID, key)
				return ok && IndexTermLeafRunCut(record.RouteHash)
			},
			EstimateTermBytes: IndexTermLeafEstimateChunk0TermBytes,
			EstimateLeafBytes: indexTermLeafEstimateLeafBytes,
			IsGiant:           IndexTermLeafGiant,
			StripeOf:          IndexTermLeafStripe,
			CutGiant: func(indexID uint32, term genmigrate.ExactLeafTerm, budget int, _ genmigrate.ExactLeafEmitter) error {
				convertedPostings = convertedPostings[:0]
				converted, err := convertTerm(term)
				if err != nil {
					return err
				}
				return CutGiantIndexTerm(&converted, budget, func(leaf []IndexTermLeafTerm, piece bool) error {
					return emit(indexID, leaf, piece)
				})
			},
			Live: func(tileID uint32) (uint64, bool) {
				liveMask := live(tileID)
				if liveMask == nil {
					return 0, false
				}
				return liveMask[0], true
			},
			Emit: func(indexID uint32, leaf []genmigrate.ExactLeafTerm, piece bool) error {
				convertedTerms = convertedTerms[:0]
				convertedPostings = convertedPostings[:0]
				for _, term := range leaf {
					converted, err := convertTerm(term)
					if err != nil {
						return err
					}
					convertedTerms = append(convertedTerms, converted)
				}
				return emit(indexID, convertedTerms, piece)
			},
		},
	)
	return mapGenMigrateErr(err)
}
