package storeio

import (
	"fmt"

	"github.com/thesyncim/vibemem/genmigrate"
)

type StagedPageCatalog struct {
	Head   PageRef
	Digest [PageCatalogDigestSize]byte
	Bytes  uint32
	Pages  uint16
}

// StageCanonicalPageCatalog emits a schema/index catalog directly into a
// migration sink one allocation-quantum page at a time. It retains no encoded
// catalog copy beyond the canonical catalog's existing owned image. The sink
// must provide physically/logically sequential allocation for this immutable
// chain; any deviation fails before publication.
func StageCanonicalPageCatalog(
	sink PrimaryGraphBuildSink,
	catalog *CanonicalPageCatalog,
	pageSize uint32,
) (StagedPageCatalog, error) {
	if catalog == nil {
		return StagedPageCatalog{}, fmt.Errorf("%w: staged page catalog", ErrInvalidWrite)
	}
	var digest [32]byte
	srcDigest := catalog.Digest()
	copy(digest[:], srcDigest[:])
	staged, err := genmigrate.StageCatalog(
		wrapGMBuildSink(sink),
		genmigrate.CatalogSpec{
			CanonicalSize: catalog.CanonicalSize(),
			Digest:        digest,
			SegmentCount:  catalog.SegmentCountFor,
			EncodeSegment: func(dst []byte, header genmigrate.CatalogSegmentHeader, bounds genmigrate.CatalogBounds) (int, error) {
				var expected [PageCatalogDigestSize]byte
				copy(expected[:], bounds.ExpectedDigest[:])
				encoded, err := EncodePageCatalogSegment(
					dst,
					PageCatalogSegmentHeader{
						StoreID:    header.StoreID,
						Generation: header.Generation,
						LogicalID:  header.LogicalID,
						Ordinal:    header.Ordinal,
						Next:       fromGMPageRef(header.Next),
					},
					catalog,
					PageCatalogBounds{
						StoreID:        bounds.StoreID,
						Generation:     bounds.Generation,
						PageSize:       bounds.PageSize,
						DataStart:      bounds.DataStart,
						FileEnd:        bounds.FileEnd,
						NextLogicalID:  bounds.NextLogicalID,
						TotalBytes:     bounds.TotalBytes,
						ExpectedDigest: expected,
					},
				)
				return len(encoded), err
			},
		},
		generationMigrationConfig,
		pageSize,
	)
	if err != nil {
		return StagedPageCatalog{}, mapGenMigrateErr(err)
	}
	var outDigest [PageCatalogDigestSize]byte
	copy(outDigest[:], staged.Digest[:])
	return StagedPageCatalog{
		Head:   fromGMPageRef(staged.Head),
		Digest: outDigest,
		Bytes:  staged.Bytes,
		Pages:  staged.Pages,
	}, nil
}
