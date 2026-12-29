package storeio

import (
	"encoding/binary"
	"fmt"
	"os"
	"slices"
)

// An online migration's retirement list names every extent that becomes free
// once its target generation is installed: the source primary graph with its
// overflow chains, the source exact index, the source catalog when the target
// replaces it, the build's external-sort runs and staging padding, and the
// chain links of the staging extents that hold the target. It is built while
// the migration still owns all of them (the source cut is pinned and nothing
// can publish over it before the install), sorted and coalesced, and written
// into list pages in staging extents of their own. Retirement reads only the
// list; it never walks the source graph or scans staging bytes.
//
// A list page is one PageSize page of kind PageMigrationRetirementList whose
// header carries the target generation. Its payload:
//
//	[0:4)   format version
//	[4:8)   entry count in this page
//	[8:16)  page sequence, 1 for the first page
//	[16:32) migration id
//	[32:64) previous list page (zero on the first page)
//	[64:72) entries in this page and every earlier page
//	[72:80) bytes those entries name
//	[80:)   entries: offset u64, length u64
//
// Entries are offset-ordered and disjoint across the whole list, the first
// page holding the lowest offsets. The pages form a backward chain from the
// manifest's tail, whose sequence and entry count the manifest pins. Every
// step of a backward walk checks the link: the older page's sequence is one
// less, its cumulative entry and byte counts are the newer page's minus the
// newer page's own, and its entries end below the newer page's first. A page
// that is dropped, repeated, reordered or substituted therefore fails closed.

const (
	generationMigrationRetirementListHeaderBytes = 80
	generationMigrationRetirementEntryBytes      = 16
)

// GenerationMigrationRetirementListCapacity is the number of entries one list
// page of pageSize bytes holds.
func GenerationMigrationRetirementListCapacity(pageSize uint32) int {
	const overhead = PageHeaderSize + PageTrailerSize +
		generationMigrationRetirementListHeaderBytes
	if uint64(pageSize) <= uint64(overhead) || uint64(pageSize) > uint64(^uint(0)>>1) {
		return 0
	}
	return (int(pageSize) - overhead) / generationMigrationRetirementEntryBytes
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
	// Start is the file offset at which the list's own staging extents
	// begin; every staging extent at or past it holds only list pages and
	// their padding.
	Start uint64
}

// NormalizeGenerationMigrationRetirements sorts extents by offset and merges
// adjacent ones. An overlap means the same space was collected twice and is
// reported as corruption rather than merged.
func NormalizeGenerationMigrationRetirements(extents []FreeExtent, quantum uint32) ([]FreeExtent, error) {
	if quantum == 0 {
		return nil, fmt.Errorf("%w: retirement quantum", ErrInvalidWrite)
	}
	slices.SortFunc(extents, func(a, b FreeExtent) int {
		switch {
		case a.Offset < b.Offset:
			return -1
		case a.Offset > b.Offset:
			return 1
		default:
			return 0
		}
	})
	out := extents[:0]
	for _, extent := range extents {
		if extent.Offset == 0 || extent.Length == 0 ||
			extent.Offset%uint64(quantum) != 0 || extent.Length%uint64(quantum) != 0 ||
			extent.Offset > ^uint64(0)-extent.Length {
			return nil, fmt.Errorf("%w: retirement extent [%d,+%d)", ErrInvalidWrite, extent.Offset, extent.Length)
		}
		if n := len(out); n != 0 {
			last := &out[n-1]
			end := last.Offset + last.Length
			if extent.Offset < end {
				return nil, fmt.Errorf("%w: retirement extents [%d,%d) and [%d,%d) overlap",
					ErrGenerationMigrationManifestCorrupt, last.Offset, end,
					extent.Offset, extent.Offset+extent.Length)
			}
			if extent.Offset == end {
				last.Length += extent.Length
				continue
			}
		}
		out = append(out, FreeExtent{Offset: extent.Offset, Length: extent.Length})
	}
	return out, nil
}

// WriteGenerationMigrationRetirementList writes normalized extents as list
// pages through sink, which must allocate in staging space that holds nothing
// else, and returns the list head. The caller syncs the sink.
func WriteGenerationMigrationRetirementList(
	sink PrimaryGraphBuildSink, migrationID [16]byte, pageSize uint32,
	start uint64, extents []FreeExtent,
) (GenerationMigrationRetirementListHead, error) {
	head := GenerationMigrationRetirementListHead{Start: start}
	capacity := GenerationMigrationRetirementListCapacity(pageSize)
	if sink == nil || migrationID == ([16]byte{}) || capacity <= 0 || len(extents) == 0 || start == 0 {
		return head, fmt.Errorf("%w: migration retirement list", ErrInvalidWrite)
	}
	var cumulativeBytes uint64
	for at := 0; at < len(extents); at += capacity {
		chunk := extents[at:min(at+capacity, len(extents))]
		page, err := sink.AllocatePage(PageMigrationRetirementList, pageSize, 0)
		if err != nil {
			return head, err
		}
		ref := page.Ref()
		if ref.Offset < start {
			return head, fmt.Errorf("%w: retirement list page below its staging start", ErrInvalidWrite)
		}
		payload, err := InitPage(page.Bytes(), PageHeader{
			StoreID: sink.StoreIdentity(), Generation: ref.Generation,
			LogicalID: ref.LogicalID, PageSize: pageSize,
			PayloadLength: uint32(generationMigrationRetirementListHeaderBytes +
				len(chunk)*generationMigrationRetirementEntryBytes),
			Kind: PageMigrationRetirementList,
		})
		if err != nil {
			return head, err
		}
		binary.LittleEndian.PutUint32(payload[0:4], DevelopmentFormatVersion)
		binary.LittleEndian.PutUint32(payload[4:8], uint32(len(chunk)))
		binary.LittleEndian.PutUint64(payload[8:16], head.Pages+1)
		copy(payload[16:32], migrationID[:])
		encodePageRef(payload[32:64], head.Tail)
		for index, extent := range chunk {
			if cumulativeBytes > ^uint64(0)-extent.Length {
				return head, fmt.Errorf("%w: retirement byte count overflow", ErrInvalidWrite)
			}
			entry := payload[generationMigrationRetirementListHeaderBytes+index*generationMigrationRetirementEntryBytes:]
			binary.LittleEndian.PutUint64(entry[0:8], extent.Offset)
			binary.LittleEndian.PutUint64(entry[8:16], extent.Length)
			cumulativeBytes += extent.Length
		}
		binary.LittleEndian.PutUint64(payload[64:72], head.Entries+uint64(len(chunk)))
		binary.LittleEndian.PutUint64(payload[72:80], cumulativeBytes)
		if _, err := sealInitializedPage(page.Bytes()); err != nil {
			return head, err
		}
		if err := page.Stage(); err != nil {
			return head, err
		}
		head.Tail = ref
		head.Pages++
		head.Entries += uint64(len(chunk))
	}
	return head, nil
}

// GenerationMigrationRetirementListPage is one authenticated list page.
type GenerationMigrationRetirementListPage struct {
	Previous          PageRef
	Sequence          uint64
	CumulativeEntries uint64
	CumulativeBytes   uint64
	// Bytes is what this page's own entries name; First and End bound them.
	Bytes, First, End uint64
	entries           []byte
}

// follows reports whether older is the page newer links back to: one
// sequence earlier, cumulative counts short by exactly newer's own entries,
// and every entry below newer's first.
func (older GenerationMigrationRetirementListPage) follows(newer GenerationMigrationRetirementListPage) bool {
	return older.Sequence < newer.Sequence &&
		newer.Sequence-older.Sequence == 1 &&
		older.CumulativeEntries <= newer.CumulativeEntries &&
		newer.CumulativeEntries-older.CumulativeEntries == uint64(newer.Len()) &&
		older.CumulativeBytes <= newer.CumulativeBytes &&
		newer.CumulativeBytes-older.CumulativeBytes == newer.Bytes &&
		older.End < newer.First
}

// generationMigrationRetirementListWalk reads list pages backwards from one
// page and checks each link against the page before it in the walk.
type generationMigrationRetirementListWalk struct {
	file     *os.File
	manifest GenerationMigrationManifest
	scratch  []byte
	newer    GenerationMigrationRetirementListPage
	started  bool
}

func (w *generationMigrationRetirementListWalk) read(ref PageRef) (GenerationMigrationRetirementListPage, error) {
	page, err := readGenerationMigrationRetirementListPage(w.file, w.manifest, ref, w.scratch)
	if err != nil {
		return page, err
	}
	if w.started && !page.follows(w.newer) {
		return GenerationMigrationRetirementListPage{}, fmt.Errorf(
			"%w: retirement list page %d does not precede page %d",
			ErrGenerationMigrationManifestCorrupt, page.Sequence, w.newer.Sequence,
		)
	}
	w.newer, w.started = page, true
	return page, nil
}

func (p GenerationMigrationRetirementListPage) Len() int {
	return len(p.entries) / generationMigrationRetirementEntryBytes
}

func (p GenerationMigrationRetirementListPage) Entry(index int) FreeExtent {
	at := p.entries[index*generationMigrationRetirementEntryBytes:]
	return FreeExtent{
		Offset: binary.LittleEndian.Uint64(at[0:8]),
		Length: binary.LittleEndian.Uint64(at[8:16]),
	}
}

// OpenGenerationMigrationRetirementListPage authenticates one list page of
// manifest's migration.
func OpenGenerationMigrationRetirementListPage(
	src []byte, ref PageRef, manifest GenerationMigrationManifest, pageSize uint32,
) (GenerationMigrationRetirementListPage, error) {
	var view GenerationMigrationRetirementListPage
	if ref.Kind != PageMigrationRetirementList || ref.Length != pageSize ||
		!validPhysicalPageSize(pageSize) || len(src) != int(pageSize) ||
		ref.Generation != manifest.TargetGeneration ||
		ref.Offset < manifest.RetirementList.Start {
		return view, ErrGenerationMigrationManifestCorrupt
	}
	header, payload, err := OpenPage(src)
	if err != nil || header.StoreID != manifest.StoreID || header.Generation != ref.Generation ||
		header.LogicalID != ref.LogicalID || header.Kind != ref.Kind ||
		len(payload) < generationMigrationRetirementListHeaderBytes ||
		binary.LittleEndian.Uint32(payload[0:4]) != DevelopmentFormatVersion ||
		[16]byte(payload[16:32]) != manifest.MigrationID {
		return view, ErrGenerationMigrationManifestCorrupt
	}
	count := int(binary.LittleEndian.Uint32(payload[4:8]))
	view.Sequence = binary.LittleEndian.Uint64(payload[8:16])
	view.Previous = decodePageRef(payload[32:64])
	view.CumulativeEntries = binary.LittleEndian.Uint64(payload[64:72])
	view.CumulativeBytes = binary.LittleEndian.Uint64(payload[72:80])
	if count == 0 || count > GenerationMigrationRetirementListCapacity(pageSize) ||
		len(payload) != generationMigrationRetirementListHeaderBytes+count*generationMigrationRetirementEntryBytes ||
		view.Sequence == 0 || (view.Sequence == 1) != (view.Previous == (PageRef{})) ||
		view.CumulativeEntries < uint64(count) ||
		(view.Sequence == 1 && view.CumulativeEntries != uint64(count)) {
		return GenerationMigrationRetirementListPage{}, ErrGenerationMigrationManifestCorrupt
	}
	view.entries = payload[generationMigrationRetirementListHeaderBytes:]
	quantum := uint64(pageSize)
	var end, bytes uint64
	for index := range count {
		extent := view.Entry(index)
		if extent.Offset == 0 || extent.Length == 0 || extent.Offset%quantum != 0 ||
			extent.Length%quantum != 0 || extent.Offset > ^uint64(0)-extent.Length ||
			extent.Offset <= end && index != 0 || bytes > ^uint64(0)-extent.Length {
			return GenerationMigrationRetirementListPage{}, ErrGenerationMigrationManifestCorrupt
		}
		if index == 0 {
			view.First = extent.Offset
		}
		end = extent.Offset + extent.Length
		bytes += extent.Length
	}
	if view.CumulativeBytes < bytes || (view.Sequence == 1 && view.CumulativeBytes != bytes) {
		return GenerationMigrationRetirementListPage{}, ErrGenerationMigrationManifestCorrupt
	}
	view.Bytes, view.End = bytes, end
	return view, nil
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
// starting at cursor to dst and returns the cursor after them. Entries are
// read from the newest list page backwards; a page is consumed from its first
// entry. scratch must hold one list page.
func AppendGenerationMigrationRetirementBatch(
	dst []FreeExtent, file *os.File, manifest GenerationMigrationManifest,
	cursor GenerationMigrationRetirementCursor, limit int, scratch []byte,
) ([]FreeExtent, GenerationMigrationRetirementCursor, error) {
	if manifest.RetirementList.Tail == (PageRef{}) || limit <= 0 {
		return dst, cursor, fmt.Errorf("%w: retirement batch", ErrInvalidWrite)
	}
	walk := generationMigrationRetirementListWalk{file: file, manifest: manifest, scratch: scratch}
	for added := 0; cursor.Page != (PageRef{}) && added < limit; {
		page, err := walk.read(cursor.Page)
		if err != nil {
			return dst, cursor, err
		}
		if cursor.Entry >= uint64(page.Len()) {
			return dst, cursor, ErrGenerationMigrationManifestCorrupt
		}
		for ; cursor.Entry < uint64(page.Len()) && added < limit; cursor.Entry++ {
			dst = append(dst, page.Entry(int(cursor.Entry)))
			added++
		}
		if cursor.Entry == uint64(page.Len()) {
			cursor = GenerationMigrationRetirementCursor{Page: page.Previous}
		}
	}
	return dst, cursor, nil
}

// VisitGenerationMigrationRetirementList visits every list entry not yet
// retired at cursor, newest page first.
func VisitGenerationMigrationRetirementList(
	file *os.File, manifest GenerationMigrationManifest,
	cursor GenerationMigrationRetirementCursor, scratch []byte,
	visit func(FreeExtent) error,
) error {
	walk := generationMigrationRetirementListWalk{file: file, manifest: manifest, scratch: scratch}
	for cursor.Page != (PageRef{}) {
		page, err := walk.read(cursor.Page)
		if err != nil {
			return err
		}
		if cursor.Entry >= uint64(page.Len()) {
			return ErrGenerationMigrationManifestCorrupt
		}
		for index := int(cursor.Entry); index < page.Len(); index++ {
			if err := visit(page.Entry(index)); err != nil {
				return err
			}
		}
		cursor = GenerationMigrationRetirementCursor{Page: page.Previous}
	}
	return nil
}

func appendStagingChainExtents(
	dst []FreeExtent, file *os.File, manifest GenerationMigrationManifest,
	scratch []byte, op string, minOffset, retiredGeneration uint64,
) ([]FreeExtent, error) {
	err := walkGenerationMigrationStagingChain(
		file, manifest, scratch, op, minOffset,
		func(_ PageRef, view GenerationMigrationStagingChainPageView) error {
			it := view.Iterator()
			for {
				extent, ok := it.Next()
				if !ok {
					return nil
				}
				if minOffset != 0 && extent.Offset < minOffset {
					return ErrGenerationMigrationManifestCorrupt
				}
				dst = append(dst, FreeExtent{
					Offset: extent.Offset, Length: extent.Length,
					RetiredGeneration: retiredGeneration,
				})
			}
		},
	)
	return dst, err
}

func AppendGenerationMigrationListExtents(
	dst []FreeExtent, file *os.File, manifest GenerationMigrationManifest, scratch []byte,
) ([]FreeExtent, error) {
	if manifest.RetirementList.Start == 0 {
		return dst, fmt.Errorf("%w: migration list extents", ErrInvalidWrite)
	}
	return appendStagingChainExtents(dst, file, manifest, scratch, "migration list extents", manifest.RetirementList.Start, 0)
}

// AppendGenerationMigrationChainLinks appends the chain link page of every
// staging extent, for a list built before any of them is freed.
func AppendGenerationMigrationChainLinks(
	dst []FreeExtent, file *os.File, manifest GenerationMigrationManifest, scratch []byte,
) ([]FreeExtent, error) {
	err := walkGenerationMigrationStagingChain(
		file, manifest, scratch, "migration chain links", 0,
		func(chain PageRef, _ GenerationMigrationStagingChainPageView) error {
			dst = append(dst, FreeExtent{Offset: chain.Offset, Length: uint64(chain.Length)})
			return nil
		},
	)
	return dst, err
}
