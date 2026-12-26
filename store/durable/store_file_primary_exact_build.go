package durable

import (
	"fmt"
	"math/bits"
	"slices"

	vibejson "github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/document"
	"github.com/thesyncim/vibejson/x/byteview"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/store"
)

// primaryExactStagedLeaf is one leaf staged durable by the bulk build or a
// checkpoint: its page ref plus the catalog entry fields derived from its
// content.
type primaryExactStagedLeaf struct {
	ref       storeio.PageRef
	member    uint16
	firstKey  []byte
	firstTile uint32
	piece     bool
	runCut    bool
}

// stagePrimaryExactCatalog writes the ordered catalog for one physical
// index's staged leaves: one level-0 page when the entries fit a single
// MaxPageSize extent, else level-0 children under one level-1 page (catalog
// tree depth ≤ 2). It returns the root-entry reference and appends every
// written catalog page to pages.
func stagePrimaryExactCatalog(
	sink storeio.PrimaryGraphBuildSink,
	pageSize, maxPageSize uint32,
	staged []primaryExactStagedLeaf,
	pages []storeio.PageRef,
) (storeio.PageRef, []storeio.PageRef, error) {
	var local [96]storeio.PrimaryExactCatalogEntry
	entries := local[:0]
	if len(staged) > cap(entries) {
		entries = make([]storeio.PrimaryExactCatalogEntry, len(staged))
	}
	entries = entries[:len(staged)]
	budget := int(maxPageSize) - storeio.PageHeaderSize - storeio.PageTrailerSize
	entryBytes := 0
	for i := range staged {
		prefix := staged[i].firstKey
		if len(prefix) > storeio.PrimaryExactCatalogPrefixBytes {
			prefix = prefix[:storeio.PrimaryExactCatalogPrefixBytes]
		}
		flags := uint8(0)
		if staged[i].piece {
			flags |= storeio.PrimaryExactCatalogPiece
		}
		if staged[i].runCut {
			flags |= storeio.PrimaryExactCatalogRunCut
		}
		entries[i] = storeio.PrimaryExactCatalogEntry{
			Leaf: staged[i].ref, Member: staged[i].member, FirstTile: staged[i].firstTile,
			Flags: flags, Prefix: prefix,
		}
		entryBytes += storeio.PrimaryExactCatalogEntryBytes(len(prefix))
		if i > 0 && entries[i].Leaf.Kind == storeio.PagePrimaryExactPack && entries[i].Leaf == entries[i-1].Leaf {
			entryBytes -= storeio.PageRefSize
		}
	}
	stagePage := func(
		fill func(dst []byte, logicalID uint64) ([]byte, error),
		payloadBytes int,
	) (storeio.PageRef, error) {
		extent, ok := primaryExactExtent(
			payloadBytes+storeio.PageHeaderSize+storeio.PageTrailerSize,
			pageSize, maxPageSize,
		)
		if !ok {
			return storeio.PageRef{}, storeio.ErrPrimaryExactIndexCorrupt
		}
		return stageExactPage(sink, storeio.PagePrimaryExactCatalog, extent, fill)
	}
	single := primaryExactCatalogHeaderReserve + entryBytes
	if single+storeio.PageHeaderSize+storeio.PageTrailerSize <= int(maxPageSize) {
		ref, err := stagePage(func(dst []byte, logicalID uint64) ([]byte, error) {
			return storeio.EncodePrimaryExactCatalogLeafPage(
				dst, sink.StoreIdentity(), sink.BuildGeneration(), logicalID, entries,
			)
		}, single)
		if err != nil {
			return storeio.PageRef{}, pages, err
		}
		return ref, append(pages, ref), nil
	}
	// Two-level spill: fill level-0 children to the extent budget, then one
	// level-1 page naming them in order.
	var children []storeio.PageRef
	for start := 0; start < len(entries); {
		bytesUsed := primaryExactCatalogHeaderReserve
		end := start
		for end < len(entries) {
			next := storeio.PrimaryExactCatalogEntryBytes(
				len(entries[end].Prefix),
			)
			if bytesUsed+next > budget {
				break
			}
			bytesUsed += next
			end++
		}
		if end == start {
			return storeio.PageRef{}, pages, storeio.ErrPrimaryExactIndexCorrupt
		}
		child := entries[start:end]
		ref, err := stagePage(func(dst []byte, logicalID uint64) ([]byte, error) {
			return storeio.EncodePrimaryExactCatalogLeafPage(
				dst, sink.StoreIdentity(), sink.BuildGeneration(), logicalID, child,
			)
		}, bytesUsed)
		if err != nil {
			return storeio.PageRef{}, pages, err
		}
		children = append(children, ref)
		pages = append(pages, ref)
		start = end
	}
	indexBytes := primaryExactCatalogHeaderReserve +
		len(children)*storeio.PageRefSize
	if indexBytes+storeio.PageHeaderSize+storeio.PageTrailerSize >
		int(maxPageSize) {
		return storeio.PageRef{}, pages, fmt.Errorf(
			"%w: exact catalog exceeds depth-2 bound",
			storeio.ErrPrimaryExactIndexCorrupt,
		)
	}
	ref, err := stagePage(func(dst []byte, logicalID uint64) ([]byte, error) {
		return storeio.EncodePrimaryExactCatalogIndexPage(
			dst, sink.StoreIdentity(), sink.BuildGeneration(), logicalID, children,
		)
	}, indexBytes)
	if err != nil {
		return storeio.PageRef{}, pages, err
	}
	return ref, append(pages, ref), nil
}

// primaryExactCatalogHeaderReserve mirrors the storeio catalog header size
// for staging arithmetic.
const primaryExactCatalogHeaderReserve = 16

// primaryExactIndexPageBound returns a safe upper bound on the pages
// buildPrimaryExactIndexes will stage for records, computed before the build
// transaction opens so the single bulk commit can reserve exactly one
// bounded batch. It consumes the primary build's already planned leaf spans
// and simulates each term's posting tiles — exact for ordinal-slot leaf
// classes, bounded by min(rows, 4) bucket quadrants for hash-directory
// classes — and runs the
// REAL cutter over the simulated content. Simulated per-term sizes dominate
// the actual ones tile-for-stripe, greedy cut counts are monotone in item
// sizes, and a term the simulation splits into stripe pieces costs at least
// the one leaf it would otherwise occupy, so the simulated leaf count never
// undercounts the staged one; catalog pages are bounded with the maximum
// entry width.
func primaryExactIndexPageBound(
	storeID [16]byte,
	records []storeio.PrimaryGraphRecord,
	spans []storeio.PrimaryGraphLeafSpan,
	indexes []*store.ExactIndex,
	maxPageSize uint32,
) (int, error) {
	if len(indexes) == 0 {
		return 0, nil
	}
	if len(spans) == 0 {
		return 0, storeio.ErrInvalidWrite
	}
	budget := storeio.IndexTermLeafPackCutBudget(maxPageSize)
	var components [store.MaxIndexColumns]storeio.IndexTermComponent
	var canonical [storeio.IndexTermMaxKeyBytes]byte
	total := 1 + 4 // the root page plus arithmetic headroom
	var (
		keyArena   []byte
		termKeys   []string
		pairs      []uint64
		order      []uint32
		termStarts []int
		termEnds   []int
	)
	termIndex := bytemap.NewTable[uint32](0)
	defer termIndex.Close()
	bucketRows := make(map[uint32]int)
	for _, exact := range indexes {
		termIndex.Reset()
		keyArena = keyArena[:0]
		termKeys = termKeys[:0]
		pairs = pairs[:0]
		intern := func(key []byte) uint32 {
			if id, exists := termIndex.Get(key); exists {
				return id
			}
			id := uint32(len(termKeys))
			start := len(keyArena)
			keyArena = append(keyArena, key...)
			stored := byteview.String(keyArena[start:len(keyArena):len(keyArena)])
			termIndex.Put(key, id)
			termKeys = append(termKeys, stored)
			return id
		}
		for _, span := range spans {
			if span.Ordinal {
				for row := span.First; row < span.Last; row++ {
					key, present, termErr := appendPrimaryExactDocumentTerm(
						canonical[:0], components[:], exact,
						byteview.Bytes(records[row].Value),
					)
					if termErr != nil {
						return 0, termErr
					}
					if !present {
						continue
					}
					termID := intern(key)
					tileID := uint32(span.Bucket)<<2 |
						uint32(row-span.First)>>6
					pairs = append(pairs, uint64(termID)<<32|uint64(tileID))
				}
				continue
			}
			clear(bucketRows)
			for row := span.First; row < span.Last; row++ {
				key, present, termErr := appendPrimaryExactDocumentTerm(
					canonical[:0], components[:], exact,
					byteview.Bytes(records[row].Value),
				)
				if termErr != nil {
					return 0, termErr
				}
				if !present {
					continue
				}
				bucketRows[intern(key)]++
			}
			for termID, rows := range bucketRows {
				for q := uint32(0); q < uint32(min(rows, 4)); q++ {
					tileID := uint32(span.Bucket)<<2 | q
					pairs = append(pairs, uint64(termID)<<32|uint64(tileID))
				}
			}
		}
		if len(termKeys) == 0 {
			continue
		}
		slices.Sort(pairs)
		// Deduplicate (termID, tileID) pairs in place.
		uniquePairs := pairs[:0]
		for i, pair := range pairs {
			if i == 0 || pair != pairs[i-1] {
				uniquePairs = append(uniquePairs, pair)
			}
		}
		pairs = uniquePairs

		if cap(termStarts) < len(termKeys) {
			termStarts = make([]int, len(termKeys))
			termEnds = make([]int, len(termKeys))
		} else {
			termStarts = termStarts[:len(termKeys)]
			termEnds = termEnds[:len(termKeys)]
		}
		for i := 0; i < len(pairs); {
			termID := uint32(pairs[i] >> 32)
			start := i
			for i < len(pairs) && uint32(pairs[i]>>32) == termID {
				i++
			}
			termStarts[termID] = start
			termEnds[termID] = i
		}

		order = order[:0]
		for id := range termKeys {
			order = append(order, uint32(id))
		}
		slices.SortFunc(order, func(a, b uint32) int {
			if termKeys[a] < termKeys[b] {
				return -1
			}
			if termKeys[a] > termKeys[b] {
				return 1
			}
			return 0
		})
		terms := make([]storeio.IndexTermLeafTerm, len(order))
		postingArena := make([]storeio.IndexTermLeafPosting, 0, len(pairs))
		var live [storeio.TermPostingTileChunks]uint64
		live[0] = 1
		for at, termID := range order {
			record, ok := storeio.OpenIndexTermKeyRecord(
				storeID, byteview.Bytes(termKeys[termID]),
			)
			if !ok {
				return 0, fmt.Errorf(
					"%w: canonical exact term", storeio.ErrInvalidWrite,
				)
			}
			start := len(postingArena)
			for _, pair := range pairs[termStarts[termID]:termEnds[termID]] {
				postingArena = append(postingArena, storeio.IndexTermLeafPosting{
					Posting:    storeio.TermPosting{TileID: uint32(pair), Rows: 1},
					Live:       &live,
					Chunk0Bits: 1, Chunk0Only: true,
				})
			}
			terms[at] = storeio.IndexTermLeafTerm{
				Key: record, Postings: postingArena[start:len(postingArena):len(postingArena)],
			}
		}
		leaves := 0
		if err := storeio.CutIndexTermLeaves(
			terms, budget,
			func([]storeio.IndexTermLeafTerm, bool) error {
				leaves++
				return nil
			},
		); err != nil {
			return 0, err
		}
		entryMax := storeio.PrimaryExactCatalogEntryBytes(
			storeio.PrimaryExactCatalogPrefixBytes,
		)
		capacity := int(maxPageSize) - storeio.PageHeaderSize -
			storeio.PageTrailerSize - primaryExactCatalogHeaderReserve
		catalogPages := (leaves*entryMax + capacity - 1) / capacity
		if catalogPages == 0 {
			catalogPages = 1
		}
		if catalogPages > 1 {
			catalogPages++ // the level-1 page naming the children
		}
		total += leaves + catalogPages
	}
	return total, nil
}

// buildPrimaryExactIndexes derives every physical index's posting tiles from
// the placements the primary build assigned each row, cuts each index's term
// sequence into spanned leaves through the shared content-defined cutter,
// stages the leaves and their ordered catalogs, and returns the exact-index
// root. Bulk build, checkpoint fold, and journal replay share the cutter, so
// identical final graphs produce byte-identical leaf sets regardless of path.
func buildPrimaryExactIndexes(
	sink storeio.PrimaryGraphBuildSink,
	records []storeio.PrimaryGraphRecord,
	placements []storeio.PrimaryGraphPlacement,
	indexes []*store.ExactIndex,
	pageSize, maxPageSize uint32,
) (storeio.PageRef, error) {
	if len(indexes) == 0 {
		return storeio.PageRef{}, nil
	}
	byIndex := make([]exactBulkTermCollector, len(indexes))
	var components [store.MaxIndexColumns]storeio.IndexTermComponent
	var canonical [storeio.IndexTermMaxKeyBytes]byte
	for row, record := range records {
		placement := placements[row]
		tileID := uint32(placement.Bucket)<<2 | uint32(placement.Slot>>6)
		bit := uint64(1) << uint(placement.Slot&63)
		for indexID, exact := range indexes {
			key, present, err := appendPrimaryExactDocumentTerm(
				canonical[:0], components[:], exact,
				byteview.Bytes(record.Value),
			)
			if err != nil {
				return storeio.PageRef{}, err
			}
			if !present {
				continue
			}
			if err := byIndex[indexID].add(key, tileID, bit); err != nil {
				return storeio.PageRef{}, err
			}
		}
	}

	budget := storeio.IndexTermLeafPackCutBudget(maxPageSize)
	rootEntries := make([]storeio.PrimaryExactRootEntry, len(indexes))
	var catalogPages []storeio.PageRef
	var builder storeio.IndexTermLeafBuilder
	for indexID := range indexes {
		ordered, err := byIndex[indexID].buildTerms(sink.StoreIdentity())
		if err != nil {
			return storeio.PageRef{}, err
		}
		if len(ordered) == 0 {
			byIndex[indexID] = exactBulkTermCollector{}
			continue
		}
		pack, packErr := newPrimaryExactPackBuilder(
			sink, pageSize, maxPageSize, uint32(indexID),
		)
		if packErr != nil {
			return storeio.PageRef{}, packErr
		}
		err = storeio.CutIndexTermLeaves(
			ordered, budget,
			func(leafTerms []storeio.IndexTermLeafTerm, piece bool) error {
				encoded, encErr := builder.Append(
					nil, sink.StoreIdentity(), leafTerms,
				)
				if encErr != nil {
					return fmt.Errorf(
						"%w: ordered-primary exact index %d: %v",
						ErrPrimaryCutoverUnsupported, indexID, encErr,
					)
				}
				firstTile := leafTerms[0].Postings[0].Posting.TileID
				return pack.AddEncoded(
					encoded, leafTerms[0].Key.Canonical, firstTile, piece,
					storeio.IndexTermLeafRunCut(leafTerms[0].Key.RouteHash),
				)
			},
		)
		if err != nil {
			return storeio.PageRef{}, err
		}
		if err := pack.Finish(); err != nil {
			return storeio.PageRef{}, err
		}
		staged := pack.staged
		catalogRef, pages, err := stagePrimaryExactCatalog(
			sink, pageSize, maxPageSize, staged, catalogPages,
		)
		if err != nil {
			return storeio.PageRef{}, err
		}
		catalogPages = pages
		rootEntries[indexID] = storeio.PrimaryExactRootEntry{
			Catalog: catalogRef, LeafCount: uint32(len(staged)),
		}
		byIndex[indexID] = exactBulkTermCollector{}
	}
	rootPage, err := sink.AllocatePage(storeio.PagePrimaryExactRoot, pageSize, 0)
	if err != nil {
		return storeio.PageRef{}, fmt.Errorf(
			"vibedb: allocate ordered-primary exact root: %w", err,
		)
	}
	if _, err := storeio.EncodePrimaryExactRootPage(
		rootPage.Bytes(), sink.StoreIdentity(), sink.BuildGeneration(),
		rootPage.Ref().LogicalID, rootEntries,
	); err != nil {
		return storeio.PageRef{}, err
	}
	if err := rootPage.Stage(); err != nil {
		return storeio.PageRef{}, err
	}
	return rootPage.Ref(), nil
}

// stagePrimaryExactLeafPage wraps one cutter-emitted canonical leaf in a
// singleton leaf envelope. Production exact indexes stage packs instead;
// this remains for tests and Open of unreleased singleton-leaf images.

// appendPrimaryExactDocumentTerm canonicalizes one document's exact index term.
// For a compound index (c_0, ..., c_{N-1}), it indexes the longest contiguous
// leading scalar prefix (1..N components): full-arity rows emit the exact N-ary
// canonical key (zero space overhead), while documents whose trailing column k
// (k >= 1) is missing or non-scalar emit the truncated k-component canonical
// tuple [ver][c_0]...[c_{k-1}][0x00]. Because orderedkey ascending component tags
// are all >= 0x10 and the tuple terminator is 0x00, truncated prefix keys sort
// strictly inside [PrefixLower(c_0..c_{p-1}), PrefixUpper(c_0..c_{p-1})) for
// every prefix length p <= k and never collide with full-arity keys, making
// arbitrary leftmost-prefix equality and prefix+range scans sound without extra
// index copies. present is false only when column 0 is missing or non-scalar.
func appendPrimaryExactDocumentTerm(
	dst []byte,
	components []storeio.IndexTermComponent,
	exact *store.ExactIndex,
	raw []byte,
) ([]byte, bool, error) {
	n := 0
	for i := 0; i < int(exact.N); i++ {
		value, found, err := exact.Paths[i].GetRawTrusted(raw)
		if err != nil {
			return dst, false, err
		}
		if !found {
			break
		}
		component, ok := primaryExactComponent(value)
		if !ok {
			break
		}
		components[i] = component
		n = i + 1
	}
	if n == 0 {
		return dst, false, nil
	}
	key, ok := storeio.AppendIndexTermKey(dst, components[:n])
	if !ok {
		return dst, false, fmt.Errorf(
			"%w: exact term exceeds ordered-primary bound",
			ErrPrimaryCutoverUnsupported,
		)
	}
	return key, true, nil
}

// primaryExactTermArityAndNull validates a canonical exact term and returns
// its component count and whether any component is NULL. Unique constraints
// only enforce full-arity (count == exact.N) non-NULL tuples; truncated
// leading-prefix terms emitted for missing trailing columns never conflict.
func primaryExactTermArityAndNull(term []byte) (count int, containsNull bool, valid bool) {
	return storeio.IndexTermKeyArity(term)
}

// appendPrimaryExactNeedleTerm canonicalizes a lookup needle from the caller's
// index values, matching the document-side canonicalization exactly.
func appendPrimaryExactNeedleTerm(
	dst []byte,
	components []storeio.IndexTermComponent,
	exact *store.ExactIndex,
	values []vibejson.Index,
) ([]byte, error) {
	if len(values) != int(exact.N) {
		return dst, store.ErrIndexArity
	}
	for i := range values {
		component, ok := primaryExactComponent(values[i].Root().Raw())
		if !ok {
			return dst, store.ErrIndexScalar
		}
		components[i] = component
	}
	key, ok := storeio.AppendIndexTermKey(dst, components[:exact.N])
	if !ok {
		return dst, store.ErrIndexScalar
	}
	return key, nil
}

func primaryExactComponent(raw vibejson.RawValue) (storeio.IndexTermComponent, bool) {
	kind := storeio.IndexTermInvalid
	switch raw.Kind() {
	case document.Null:
		kind = storeio.IndexTermNull
	case document.Bool:
		kind = storeio.IndexTermBool
	case document.Number:
		kind = storeio.IndexTermNumber
	case document.String:
		kind = storeio.IndexTermString
	default:
		return storeio.IndexTermComponent{}, false
	}
	return storeio.IndexTermComponent{
		Kind: kind, Direction: storeio.IndexTermAscending, JSON: raw.Bytes(),
	}, true
}

// primaryExactExtent rounds a byte need up to the smallest power-of-two page
// extent within [pageSize, maxPageSize].
func primaryExactExtent(
	need int, pageSize, maxPageSize uint32,
) (uint32, bool) {
	extent := pageSize
	for uint64(extent) < uint64(need) && extent < maxPageSize {
		extent <<= 1
	}
	return extent, uint64(extent) >= uint64(need) &&
		extent <= maxPageSize && bits.OnesCount32(extent) == 1
}
