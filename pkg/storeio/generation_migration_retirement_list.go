package storeio

import (
	"fmt"
	"os"

	"github.com/thesyncim/vibemem/genmigrate"
)

const (
	generationMigrationRetirementListHeaderBytes = 80
	generationMigrationRetirementEntryBytes      = 16
)

// GenerationMigrationRetirementListCapacity is the number of entries one list
// page of pageSize bytes holds.
func GenerationMigrationRetirementListCapacity(pageSize uint32) int {
	return genmigrate.RetirementListCapacity(pageSize, generationMigrationConfig)
}

// GenerationMigrationRetirementCursor names the next list entry to retire:
// entry Entry of list page Page. A zero Page means the list is exhausted.
type GenerationMigrationRetirementCursor struct {
	Page  PageRef
	Entry uint64
}

// GenerationMigrationRetirementListHead is the durable description of one
// written list, recorded in the migration manifest.
type GenerationMigrationRetirementListHead struct {
	Tail    PageRef
	Pages   uint64
	Entries uint64
	Start   uint64
}

// NormalizeGenerationMigrationRetirements sorts extents by offset and merges
// adjacent ones. An overlap means the same space was collected twice and is
// reported as corruption rather than merged.
func NormalizeGenerationMigrationRetirements(extents []FreeExtent, quantum uint32) ([]FreeExtent, error) {
	out, err := genmigrate.NormalizeRetirements(extents, quantum)
	return out, mapGenMigrateErr(err)
}

// WriteGenerationMigrationRetirementList writes normalized extents as list
// pages through sink, which must allocate in staging space that holds nothing
// else, and returns the list head. The caller syncs the sink.
func WriteGenerationMigrationRetirementList(
	sink PrimaryGraphBuildSink, migrationID [16]byte, pageSize uint32,
	start uint64, extents []FreeExtent,
) (GenerationMigrationRetirementListHead, error) {
	head, err := genmigrate.WriteRetirementList(
		wrapGMBuildSink(sink), migrationID, pageSize, start, extents, generationMigrationConfig,
	)
	return fromGMRetirementListHead(head), mapGenMigrateErr(err)
}

// GenerationMigrationRetirementListPage is one authenticated list page.
type GenerationMigrationRetirementListPage struct {
	Previous          PageRef
	Sequence          uint64
	CumulativeEntries uint64
	CumulativeBytes   uint64
	Bytes, First, End uint64
	page              genmigrate.RetirementListPage
}

func (p GenerationMigrationRetirementListPage) Len() int {
	return p.page.Len()
}

func (p GenerationMigrationRetirementListPage) Entry(index int) FreeExtent {
	return p.page.Entry(index)
}

// OpenGenerationMigrationRetirementListPage authenticates one list page of
// manifest's migration.
func OpenGenerationMigrationRetirementListPage(
	src []byte, ref PageRef, manifest GenerationMigrationManifest, pageSize uint32,
) (GenerationMigrationRetirementListPage, error) {
	page, err := genmigrate.OpenRetirementListPage(
		src, toGMPageRef(ref), toGMManifest(manifest), pageSize, generationMigrationConfig,
	)
	if err != nil {
		return GenerationMigrationRetirementListPage{}, mapGenMigrateErr(err)
	}
	return GenerationMigrationRetirementListPage{
		Previous:          fromGMPageRef(page.Previous),
		Sequence:          page.Sequence,
		CumulativeEntries: page.CumulativeEntries,
		CumulativeBytes:   page.CumulativeBytes,
		Bytes:             page.Bytes,
		First:             page.First,
		End:               page.End,
		page:              page,
	}, nil
}

// readGenerationMigrationRetirementListPage reads and authenticates ref and,
// when it is the tail, checks it against the manifest's head.
func readGenerationMigrationRetirementListPage(
	file *os.File, manifest GenerationMigrationManifest, ref PageRef, scratch []byte,
) (GenerationMigrationRetirementListPage, error) {
	pageSize := manifest.RetirementList.Tail.Length
	if file == nil || !validPhysicalPageSize(pageSize) || len(scratch) < int(pageSize) {
		return GenerationMigrationRetirementListPage{}, fmt.Errorf("%w: retirement list read", ErrInvalidWrite)
	}
	image := scratch[:pageSize]
	if _, err := file.ReadAt(image, int64(ref.Offset)); err != nil {
		return GenerationMigrationRetirementListPage{}, err
	}
	view, err := OpenGenerationMigrationRetirementListPage(image, ref, manifest, pageSize)
	if err != nil {
		return view, err
	}
	if ref == manifest.RetirementList.Tail &&
		(view.Sequence != manifest.RetirementList.Pages ||
			view.CumulativeEntries != manifest.RetirementList.Entries) {
		return GenerationMigrationRetirementListPage{}, ErrGenerationMigrationManifestCorrupt
	}
	return view, nil
}

// AppendGenerationMigrationRetirementBatch appends at most limit list entries
// starting at cursor to dst and returns the cursor after them.
func AppendGenerationMigrationRetirementBatch(
	dst []FreeExtent, file *os.File, manifest GenerationMigrationManifest,
	cursor GenerationMigrationRetirementCursor, limit int, scratch []byte,
) ([]FreeExtent, GenerationMigrationRetirementCursor, error) {
	out, next, err := genmigrate.AppendRetirementBatch(
		dst, file, toGMManifest(manifest), toGMRetirementCursor(cursor), limit, scratch,
		generationMigrationConfig,
	)
	return out, fromGMRetirementCursor(next), mapGenMigrateErr(err)
}

// VisitGenerationMigrationRetirementList visits every list entry not yet
// retired at cursor, newest page first.
func VisitGenerationMigrationRetirementList(
	file *os.File, manifest GenerationMigrationManifest,
	cursor GenerationMigrationRetirementCursor, scratch []byte,
	visit func(FreeExtent) error,
) error {
	return mapGenMigrateErr(genmigrate.VisitRetirementList(
		file, toGMManifest(manifest), toGMRetirementCursor(cursor), scratch,
		generationMigrationConfig, visit,
	))
}

func AppendGenerationMigrationListExtents(
	dst []FreeExtent, file *os.File, manifest GenerationMigrationManifest, scratch []byte,
) ([]FreeExtent, error) {
	out, err := genmigrate.AppendListExtents(
		dst, file, toGMManifest(manifest), scratch, generationMigrationConfig,
	)
	return out, mapGenMigrateErr(err)
}

// AppendGenerationMigrationChainLinks appends the chain link page of every
// staging extent, for a list built before any of them is freed.
func AppendGenerationMigrationChainLinks(
	dst []FreeExtent, file *os.File, manifest GenerationMigrationManifest, scratch []byte,
) ([]FreeExtent, error) {
	out, err := genmigrate.AppendChainLinks(
		dst, file, toGMManifest(manifest), scratch, generationMigrationConfig,
	)
	return out, mapGenMigrateErr(err)
}
