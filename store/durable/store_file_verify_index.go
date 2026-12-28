package durable

import (
	"encoding/binary"
	"fmt"
	"hash/maphash"
	"math/bits"
	"slices"
	"strings"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/store"
)

// The offline exact-index cross-check proves that, at the selected root, every
// physical exact index holds exactly the postings its primary rows imply: one
// posting (term, tile=bucket<<2|slot>>6, bit=1<<(slot&63)) per live row whose
// document carries a term, and nothing else. It works on logical postings, never
// on encoded leaf bytes, so a legitimate difference in leaf cuts is not a
// finding.
//
// Memory stays bounded by the number of primary leaves, not postings. The row
// walk and the index walk each accumulate, per (index, bucket), an
// order-independent multiset digest: the element count and the 128-bit sum of a
// process-keyed 128-bit hash of (term, tile, chunk, bit). Equal digests prove
// equal multisets except with negligible probability. Only buckets whose
// digests differ are revisited, verifyIndexDivergentBuckets per pass over the
// index, to name each offending posting.

const (
	// verifyIndexPostingFindings caps the per-posting findings (dead slot,
	// missing, stale, unique duplicate) reported for one physical index. Further
	// ones are counted in a single truncation finding.
	verifyIndexPostingFindings = 32
)

// verifyIndexDivergentBuckets caps how many digest-divergent buckets of one
// index one naming pass loads (at most 256 rows each); more take more passes
// over the index. A variable so a test can force several passes.
var verifyIndexDivergentBuckets = 64

type verifyIndexDigest struct {
	n      uint64
	lo, hi uint64
}

func (d *verifyIndexDigest) add(lo, hi uint64) {
	d.n++
	var carry uint64
	d.lo, carry = bits.Add64(d.lo, lo, 0)
	d.hi, _ = bits.Add64(d.hi, hi, carry)
}

type verifyIndexBucketDigest struct {
	rows  verifyIndexDigest
	index verifyIndexDigest
}

type verifyBucketRouteSlot struct {
	key  storeio.BucketID
	used bool
	val  storeio.SegmentedTabletRouterRoute
}

type verifyBucketRouteTable struct {
	slots []verifyBucketRouteSlot
	count int
}

func (t *verifyBucketRouteTable) grow(nextCap int) {
	old := t.slots
	slots := make([]verifyBucketRouteSlot, nextCap)
	mask := uint32(nextCap - 1)
	for i := range old {
		if !old[i].used {
			continue
		}
		for pos := mixU32(uint32(old[i].key)) & mask; ; pos = (pos + 1) & mask {
			if !slots[pos].used {
				slots[pos] = old[i]
				break
			}
		}
	}
	t.slots = slots
}

func (t *verifyBucketRouteTable) set(key storeio.BucketID, val storeio.SegmentedTabletRouterRoute) {
	if len(t.slots) == 0 {
		t.grow(64)
	}
	mask := uint32(len(t.slots) - 1)
	for pos := mixU32(uint32(key)) & mask; ; pos = (pos + 1) & mask {
		s := &t.slots[pos]
		if !s.used {
			if (t.count+1)*2 > len(t.slots) {
				t.grow(len(t.slots) * 2)
				t.set(key, val)
				return
			}
			*s = verifyBucketRouteSlot{key: key, used: true, val: val}
			t.count++
			return
		}
		if s.key == key {
			s.val = val
			return
		}
	}
}

func (t *verifyBucketRouteTable) get(key storeio.BucketID) (storeio.SegmentedTabletRouterRoute, bool) {
	if t.count == 0 {
		return storeio.SegmentedTabletRouterRoute{}, false
	}
	mask := uint32(len(t.slots) - 1)
	for pos := mixU32(uint32(key)) & mask; ; pos = (pos + 1) & mask {
		s := &t.slots[pos]
		if !s.used {
			return storeio.SegmentedTabletRouterRoute{}, false
		}
		if s.key == key {
			return s.val, true
		}
	}
}

type verifyBucketIDSlot struct {
	key  storeio.BucketID
	used bool
}

type verifyBucketIDSet struct {
	slots []verifyBucketIDSlot
	count int
}

func (s *verifyBucketIDSet) grow(nextCap int) {
	old := s.slots
	slots := make([]verifyBucketIDSlot, nextCap)
	mask := uint32(nextCap - 1)
	for i := range old {
		if !old[i].used {
			continue
		}
		for pos := mixU32(uint32(old[i].key)) & mask; ; pos = (pos + 1) & mask {
			if !slots[pos].used {
				slots[pos] = old[i]
				break
			}
		}
	}
	s.slots = slots
}

func (s *verifyBucketIDSet) add(key storeio.BucketID) {
	if len(s.slots) == 0 {
		s.grow(16)
	}
	mask := uint32(len(s.slots) - 1)
	for pos := mixU32(uint32(key)) & mask; ; pos = (pos + 1) & mask {
		slot := &s.slots[pos]
		if !slot.used {
			if (s.count+1)*2 > len(s.slots) {
				s.grow(len(s.slots) * 2)
				s.add(key)
				return
			}
			*slot = verifyBucketIDSlot{key: key, used: true}
			s.count++
			return
		}
		if slot.key == key {
			return
		}
	}
}

func (s *verifyBucketIDSet) has(key storeio.BucketID) bool {
	if s.count == 0 {
		return false
	}
	mask := uint32(len(s.slots) - 1)
	for pos := mixU32(uint32(key)) & mask; ; pos = (pos + 1) & mask {
		slot := s.slots[pos]
		if !slot.used {
			return false
		}
		if slot.key == key {
			return true
		}
	}
}

type verifyBucketDigestSlot struct {
	key  storeio.BucketID
	used bool
	val  verifyIndexBucketDigest
}

type verifyBucketDigestTable struct {
	slots []verifyBucketDigestSlot
	count int
}

func (t *verifyBucketDigestTable) grow(nextCap int) {
	old := t.slots
	slots := make([]verifyBucketDigestSlot, nextCap)
	mask := uint32(nextCap - 1)
	for i := range old {
		if !old[i].used {
			continue
		}
		for pos := mixU32(uint32(old[i].key)) & mask; ; pos = (pos + 1) & mask {
			if !slots[pos].used {
				slots[pos] = old[i]
				break
			}
		}
	}
	t.slots = slots
}

func (t *verifyBucketDigestTable) getOrInsert(key storeio.BucketID) *verifyIndexBucketDigest {
	if len(t.slots) == 0 {
		t.grow(64)
	}
	mask := uint32(len(t.slots) - 1)
	for pos := mixU32(uint32(key)) & mask; ; pos = (pos + 1) & mask {
		s := &t.slots[pos]
		if !s.used {
			if (t.count+1)*2 > len(t.slots) {
				t.grow(len(t.slots) * 2)
				return t.getOrInsert(key)
			}
			s.key = key
			s.used = true
			t.count++
			return &s.val
		}
		if s.key == key {
			return &s.val
		}
	}
}

type verifyU64IndexSlot struct {
	key  uint64
	idx  uint32
	used bool
}

type verifyU64IndexTable struct {
	slots []verifyU64IndexSlot
	count int
}

func mixU64(k uint64) uint64 {
	k ^= k >> 30
	k *= 0xbf58476d1ce4e5b9
	k ^= k >> 27
	k *= 0x94d049bb133111eb
	k ^= k >> 31
	return k
}

func (t *verifyU64IndexTable) grow(nextCap int) {
	old := t.slots
	slots := make([]verifyU64IndexSlot, nextCap)
	mask := uint64(nextCap - 1)
	for i := range old {
		if !old[i].used {
			continue
		}
		for pos := mixU64(old[i].key) & mask; ; pos = (pos + 1) & mask {
			if !slots[pos].used {
				slots[pos] = old[i]
				break
			}
		}
	}
	t.slots = slots
}

func (t *verifyU64IndexTable) set(key uint64, idx uint32) {
	if len(t.slots) == 0 {
		t.grow(64)
	}
	mask := uint64(len(t.slots) - 1)
	for pos := mixU64(key) & mask; ; pos = (pos + 1) & mask {
		s := &t.slots[pos]
		if !s.used {
			if (t.count+1)*2 > len(t.slots) {
				t.grow(len(t.slots) * 2)
				t.set(key, idx)
				return
			}
			*s = verifyU64IndexSlot{key: key, idx: idx, used: true}
			t.count++
			return
		}
		if s.key == key {
			s.idx = idx
			return
		}
	}
}

func (t *verifyU64IndexTable) get(key uint64) (uint32, bool) {
	if t.count == 0 {
		return 0, false
	}
	mask := uint64(len(t.slots) - 1)
	for pos := mixU64(key) & mask; ; pos = (pos + 1) & mask {
		s := t.slots[pos]
		if !s.used {
			return 0, false
		}
		if s.key == key {
			return s.idx, true
		}
	}
}

// verifyIndexState is the per-physical-index accumulator of one Verify run.
type verifyIndexState struct {
	name    string
	unique  bool
	buckets verifyBucketDigestTable
	// broken is set when the structural walk of this index reported a finding;
	// its postings are then incomplete and the cross-check is skipped.
	broken bool
	// catalog and leafCount locate the index for the naming pass.
	catalog   storeio.PageRef
	leafCount uint32
	findings  int
	truncated int
	// Unique adjacency: the current term and the first live postings seen for
	// it, carried across leaves and stripe pieces.
	uniqueTerm  []byte
	uniqueSeen  int
	uniqueFirst uint64
}

// verifyIndexCheck holds everything the exact-index cross-check needs.
type verifyIndexCheck struct {
	indexes []*store.ExactIndex
	state   []verifyIndexState
	// live is the posting live map derived from the walked rows exactly as
	// derivePrimaryLiveFromRouter derives it at Open: tile -> chunk-0 bits.
	live   u32MaskTable
	routes verifyBucketRouteTable
	// unverifiable buckets had a row whose term could not be derived; their
	// digests are not compared.
	unverifiable verifyBucketIDSet
	// disabled stops the cross-check (the row side is incomplete); skipped
	// says why.
	disabled bool
	skipped  string

	// typed decodes binary rows; nil when the table's schema has no binary
	// layout.
	typed       *TypedTupleSchema
	jsonScratch []byte

	maxDocumentBytes uint64
	seed0, seed1     maphash.Seed
	hashScratch      []byte
	valueScratch     []byte
	overflowScratch  []byte
	keyScratch       []byte
	components       [store.MaxIndexColumns]storeio.IndexTermComponent
	canonical        [storeio.IndexTermMaxKeyBytes]byte
	liveTile         [storeio.TermPostingTileChunks]uint64
	allLive          [storeio.TermPostingTileChunks]uint64

	// emitted counts the findings this check produced, so the index walk can
	// tell its own findings from structural ones.
	emitted int
	// pass is non-nil during the naming pass.
	pass *verifyIndexNamingPass
}

// newIndexCheck recovers the persisted index definitions from the page
// catalog the root names. It needs no Options and never opens the table.
func (w *verifyWalker) newIndexCheck() *verifyIndexCheck {
	scratch := make([]byte, w.pageSize)
	catalog, err := storeio.OpenStatePageCatalog(
		w.file, w.root, w.fileEnd, scratch,
	)
	if err != nil {
		w.fail("index-catalog", w.root.PageCatalogHead.Offset,
			w.root.PageCatalogHead.LogicalID, "open page catalog: %v", err)
		return nil
	}
	compiled, aliasIDs, err := compilePageCatalogExactIndexes(catalog)
	if err != nil {
		w.fail("index-catalog", w.root.PageCatalogHead.Offset,
			w.root.PageCatalogHead.LogicalID, "compile index catalog: %v", err)
		return nil
	}
	if uint32(len(compiled)) != w.root.IndexCount {
		w.fail("index-catalog", w.root.PageCatalogHead.Offset,
			w.root.PageCatalogHead.LogicalID,
			"catalog has %d physical exact indexes, root records %d",
			len(compiled), w.root.IndexCount)
		return nil
	}
	if len(compiled) == 0 {
		return nil
	}
	check := &verifyIndexCheck{
		indexes:          compiled,
		state:            make([]verifyIndexState, len(compiled)),
		maxDocumentBytes: uint64(w.root.MaxDocumentBytes),
		seed0:            maphash.MakeSeed(),
		seed1:            maphash.MakeSeed(),
	}
	check.typed, _ = typedTupleSchemaFromCatalog(catalog.Definition().Schema)
	for i := range check.allLive {
		check.allLive[i] = ^uint64(0)
	}
	names := make([][]string, len(compiled))
	for i, alias := range catalog.Definition().Indexes {
		id := aliasIDs[i]
		names[id] = append(names[id], alias.Name)
		if alias.Unique {
			check.state[id].unique = true
		}
	}
	for id := range check.state {
		check.state[id].name = fmt.Sprintf("%d (%s)", id, strings.Join(names[id], ","))
	}
	return check
}

func (x *verifyIndexCheck) hash(term []byte, tile uint32, chunk uint8, bit uint8) (uint64, uint64) {
	x.hashScratch = append(x.hashScratch[:0], term...)
	x.hashScratch = binary.LittleEndian.AppendUint32(x.hashScratch, tile)
	x.hashScratch = append(x.hashScratch, chunk, bit)
	return maphash.Bytes(x.seed0, x.hashScratch), maphash.Bytes(x.seed1, x.hashScratch)
}

func (x *verifyIndexCheck) bucketDigest(id int, bucket storeio.BucketID) *verifyIndexBucketDigest {
	return x.state[id].buckets.getOrInsert(bucket)
}

// postingFinding emits one per-posting finding for index id under its cap.
func (x *verifyIndexCheck) postingFinding(
	w *verifyWalker, id int, kind string, format string, args ...any,
) {
	state := &x.state[id]
	if state.findings >= verifyIndexPostingFindings {
		state.truncated++
		return
	}
	state.findings++
	x.emitted++
	// Appended directly: the naming pass runs inside a quiet re-walk.
	w.report.Findings = append(w.report.Findings, VerifyFinding{
		Kind: kind,
		Detail: fmt.Sprintf("index %s: "+format,
			append([]any{state.name}, args...)...),
	})
}

// resolveOverflow reassembles an out-of-line value from its chain head. It
// mirrors appendPrimaryOverflowValueWithReserve's chain admission (declared
// total bounded by MaxDocumentBytes, contiguous offsets, page count bounded by
// the total) over direct reads, with every page identity-checked.
func (x *verifyIndexCheck) resolveOverflow(
	w *verifyWalker, first storeio.PageRef,
) ([]byte, error) {
	dst := x.overflowScratch[:0]
	ref := first
	var total, have uint64
	for pages := 0; ref != (storeio.PageRef{}); pages++ {
		if pages > 0 && uint64(pages) > total {
			return nil, ErrOverflowChainCorrupt
		}
		page, err := w.readExtent(ref.Offset, uint64(ref.Length))
		if err != nil {
			return nil, err
		}
		before := len(dst)
		header, nextDst, err := storeio.ReadOverflowPage(
			dst, page, w.fileEnd, w.root.NextLogicalID, w.pageSize,
		)
		if err != nil {
			return nil, err
		}
		if header.StoreID != w.storeID || header.LogicalID != ref.LogicalID ||
			header.Generation != ref.Generation {
			return nil, fmt.Errorf("%w: overflow page identity", ErrOverflowChainCorrupt)
		}
		if pages == 0 {
			if header.Offset != 0 || header.Total > x.maxDocumentBytes {
				return nil, ErrOverflowChainCorrupt
			}
			total = header.Total
		} else if header.Total != total || header.Offset != have {
			return nil, ErrOverflowChainCorrupt
		}
		pieceLen := uint64(len(nextDst) - before)
		if pieceLen > total-have {
			return nil, ErrOverflowChainCorrupt
		}
		dst = nextDst
		have += pieceLen
		ref = header.Next
	}
	if have != total {
		return nil, ErrOverflowChainCorrupt
	}
	x.overflowScratch = dst
	return dst, nil
}

// rowDocument returns one stripe row as a JSON document, resolving an overflow
// value and decoding a binary row.
func (x *verifyIndexCheck) rowDocument(
	w *verifyWalker, stripe *storeio.CompactPrimaryStripeView, rank int,
) ([]byte, error) {
	raw, err := x.rowValue(w, stripe, rank)
	if err != nil || !IsTypedTuple(raw) {
		return raw, err
	}
	if x.typed == nil {
		return nil, fmt.Errorf("%w: binary row %d in a table without a binary layout",
			storeio.ErrCommonPrimaryLeafCorrupt, rank)
	}
	if err := x.typed.ValidateTuple(raw); err != nil {
		return nil, err
	}
	x.jsonScratch, err = AppendVRT1AsCanonicalJSON(x.jsonScratch[:0], x.typed, raw)
	return x.jsonScratch, err
}

func (x *verifyIndexCheck) rowValue(
	w *verifyWalker, stripe *storeio.CompactPrimaryStripeView, rank int,
) ([]byte, error) {
	raw, overflow, ok := stripe.AppendRawValue(x.valueScratch[:0], rank)
	if !ok {
		return nil, fmt.Errorf("%w: row %d value", storeio.ErrCommonPrimaryLeafCorrupt, rank)
	}
	x.valueScratch = raw
	if !overflow {
		return raw, nil
	}
	return x.resolveOverflow(w, storeio.DecodePrimaryOverflowRef(raw))
}

// observeLeaf is the row side: it derives the live map and every index's row
// postings from one admitted compact leaf.
func (x *verifyIndexCheck) observeLeaf(
	w *verifyWalker, route storeio.SegmentedTabletRouterRoute,
	stripe *storeio.CompactPrimaryStripeView,
) {
	if x.disabled {
		return
	}
	if stripe.Len() > storeio.CommonPrimaryLeafWideSlots {
		w.fail("index-rows", route.Ref.Offset, route.Ref.LogicalID,
			"indexed leaf of bucket %d holds %d rows, above the %d posting slots",
			route.Bucket, stripe.Len(), storeio.CommonPrimaryLeafWideSlots)
		x.emitted++
		x.disabled, x.skipped = true, "leaf above the posting slot limit"
		return
	}
	x.routes.set(route.Bucket, route)
	var bucketLive [4]uint64
	for rank := 0; rank < stripe.Len(); rank++ {
		slot, ok := stripe.PostingSlot(rank)
		if !ok {
			w.fail("index-rows", route.Ref.Offset, route.Ref.LogicalID,
				"bucket %d row %d posting slot", route.Bucket, rank)
			x.emitted++
			x.disabled, x.skipped = true, "unreadable posting slot"
			return
		}
		if bucketLive[slot>>6]&(uint64(1)<<(slot&63)) != 0 {
			w.fail("index-rows", route.Ref.Offset, route.Ref.LogicalID,
				"bucket %d posting slot %d claimed twice", route.Bucket, slot)
			x.emitted++
			x.disabled, x.skipped = true, "duplicate posting slot"
			return
		}
		bucketLive[slot>>6] |= uint64(1) << (slot & 63)
		raw, err := x.rowDocument(w, stripe, rank)
		if err != nil {
			x.unverifiableRow(w, route, stripe, rank, err)
			continue
		}
		tile := uint32(route.Bucket)<<2 | uint32(slot>>6)
		for id, exact := range x.indexes {
			term, present, termErr := appendPrimaryExactDocumentTerm(
				x.canonical[:0], x.components[:], exact, raw,
			)
			if termErr != nil {
				x.unverifiableRow(w, route, stripe, rank, termErr)
				break
			}
			if !present {
				continue
			}
			lo, hi := x.hash(term, tile, 0, slot&63)
			x.bucketDigest(id, route.Bucket).rows.add(lo, hi)
			w.report.IndexRowTerms++
		}
	}
	for quadrant, mask := range bucketLive {
		if mask != 0 {
			x.live.set(uint32(route.Bucket)<<2|uint32(quadrant), mask)
		}
	}
}

func (x *verifyIndexCheck) unverifiableRow(
	w *verifyWalker, route storeio.SegmentedTabletRouterRoute,
	stripe *storeio.CompactPrimaryStripeView, rank int, err error,
) {
	key, _ := stripe.AppendKey(x.keyScratch[:0], rank)
	x.keyScratch = key
	x.emitted++
	w.fail("index-row-term", route.Ref.Offset, route.Ref.LogicalID,
		"row %q of bucket %d: cannot derive its index terms: %v",
		key, route.Bucket, err)
	x.unverifiable.add(route.Bucket)
}

// liveLookup is the admission lookup OpenIndexTermLeaf checks postings against
// in place of an all-ones mask. Only chunk 0 is ever populated.
func (x *verifyIndexCheck) liveLookup(tile uint32) *[storeio.TermPostingTileChunks]uint64 {
	mask, ok := x.live.get(tile)
	if !ok {
		return nil
	}
	x.liveTile[0] = mask
	return &x.liveTile
}

func (x *verifyIndexCheck) allLiveLookup(uint32) *[storeio.TermPostingTileChunks]uint64 {
	return &x.allLive
}

func (x *verifyIndexCheck) isLive(tile uint32, chunk uint8, bit uint8) bool {
	if chunk != 0 {
		return false
	}
	mask, ok := x.live.get(tile)
	return ok && mask&(uint64(1)<<bit) != 0
}

// openLeaf admits one term leaf against the derived live map. When that fails
// only because postings name dead slots, it reopens with an all-ones mask so
// those postings can be enumerated and named. liveErr reports the live-map
// admission failure; err is a structural failure.
func (x *verifyIndexCheck) openLeaf(
	payload []byte, storeID [16]byte,
) (view storeio.IndexTermLeafView, liveErr, err error) {
	view, liveErr = storeio.OpenIndexTermLeaf(payload, storeID, x.liveLookup)
	if liveErr == nil {
		return view.WithLive(x.allLiveLookup), nil, nil
	}
	view, err = storeio.OpenIndexTermLeaf(payload, storeID, x.allLiveLookup)
	return view, liveErr, err
}

// visitLeafPostings is the index side for one admitted term leaf.
func (x *verifyIndexCheck) visitLeafPostings(
	w *verifyWalker, id int, ref storeio.PageRef,
	view storeio.IndexTermLeafView, liveErr error,
) {
	state := &x.state[id]
	dead := 0
	it := view.Ordered()
	for {
		term, match, ok := it.Next()
		if !ok {
			break
		}
		if x.pass == nil && state.unique && !slices.Equal(term, state.uniqueTerm) {
			x.finishUniqueTerm(w, id)
			state.uniqueTerm = append(state.uniqueTerm[:0], term...)
		}
		masks := match.MaskIterator()
		for {
			tile, mask, ok := masks.Next()
			if !ok {
				break
			}
			for word := mask.Bits; word != 0; word &= word - 1 {
				bit := uint8(bits.TrailingZeros64(word))
				if x.pass != nil {
					x.pass.observePosting(w, x, id, term, tile, mask.Chunk, bit)
					continue
				}
				if !x.isLive(tile, mask.Chunk, bit) {
					dead++
					if mask.Chunk == 0 {
						x.postingFinding(w, id, "index-posting-dead-slot",
							"term %q posts bucket %d slot %d, which holds no row",
							term, tile>>2, uint32(tile&3)<<6|uint32(bit))
					} else {
						x.postingFinding(w, id, "index-posting-dead-slot",
							"term %q posts tile %d chunk %d bit %d, outside every posting slot",
							term, tile, mask.Chunk, bit)
					}
					continue
				}
				w.report.IndexPostings++
				lo, hi := x.hash(term, tile, mask.Chunk, bit)
				x.bucketDigest(id, storeio.BucketID(tile>>2)).index.add(lo, hi)
				if state.unique {
					if state.uniqueSeen == 0 {
						state.uniqueFirst = uint64(tile)<<6 | uint64(bit)
					} else if state.uniqueSeen == 1 {
						x.uniqueDuplicate(w, id, term,
							state.uniqueFirst, uint64(tile)<<6|uint64(bit))
					}
					state.uniqueSeen++
				}
			}
		}
	}
	if x.pass == nil && liveErr != nil && dead == 0 {
		x.emitted++
		w.fail("index-posting-dead-slot", ref.Offset, ref.LogicalID,
			"index %s: term leaf rejected by the live slot map: %v",
			state.name, liveErr)
	}
}

// finishUniqueTerm closes the adjacency run of the current unique term.
func (x *verifyIndexCheck) finishUniqueTerm(w *verifyWalker, id int) {
	state := &x.state[id]
	state.uniqueSeen = 0
	state.uniqueTerm = state.uniqueTerm[:0]
}

func isFullNonNullUniqueTerm(exact *store.ExactIndex, term []byte) bool {
	arity, null, valid := primaryExactTermArityAndNull(term)
	return valid && !null && arity == int(exact.N)
}

// uniqueDuplicate reports two live rows carrying one full-arity non-NULL term
// of a unique index. Terms containing SQL NULL or truncated leading prefixes
// (missing trailing columns) never conflict, as in validatePrimaryUniquePut.
func (x *verifyIndexCheck) uniqueDuplicate(
	w *verifyWalker, id int, term []byte, first, second uint64,
) {
	if !isFullNonNullUniqueTerm(x.indexes[id], term) {
		return
	}
	x.postingFinding(w, id, "index-unique-duplicate",
		"term %q is carried by rows %q and %q",
		term, x.rowKeyAt(w, first), x.rowKeyAt(w, second))
}

// rowKeyAt names the row at a posting position (tile<<6 | bit) by re-reading
// its leaf. It is called only while emitting a capped finding.
func (x *verifyIndexCheck) rowKeyAt(w *verifyWalker, position uint64) string {
	tile := uint32(position >> 6)
	slot := uint8(tile&3)<<6 | uint8(position&63)
	route, ok := x.routes.get(storeio.BucketID(tile >> 2))
	if !ok {
		return fmt.Sprintf("<bucket %d slot %d>", tile>>2, slot)
	}
	stripe, ok := x.openRoute(w, route)
	if !ok {
		return fmt.Sprintf("<bucket %d slot %d>", tile>>2, slot)
	}
	for rank := 0; rank < stripe.Len(); rank++ {
		if s, ok := stripe.PostingSlot(rank); ok && s == slot {
			key, _ := stripe.AppendKey(nil, rank)
			return string(key)
		}
	}
	return fmt.Sprintf("<bucket %d slot %d>", tile>>2, slot)
}

func (x *verifyIndexCheck) openRoute(
	w *verifyWalker, route storeio.SegmentedTabletRouterRoute,
) (storeio.CompactPrimaryStripeView, bool) {
	page, err := w.readExtent(route.Ref.Offset, uint64(route.Ref.Length))
	if err != nil {
		return storeio.CompactPrimaryStripeView{}, false
	}
	stripe, err := storeio.OpenCompactPrimaryStripe(
		page, w.storeID, route.Bucket, route.Ref,
		w.root.Generation, w.leafBounds,
	)
	return stripe, err == nil
}

// verifyIndexExpectedRow is one row of a divergent bucket in the naming pass.
type verifyIndexExpectedRow struct {
	position uint64
	key      string
	term     string
	present  bool
	matched  bool
}

type verifyIndexNamingPass struct {
	selected     []storeio.BucketID // sorted
	expectedRows []verifyIndexExpectedRow
	expectedIdx  verifyU64IndexTable
	// probe records, for a unique index, every live posting position of a
	// term some selected row carries, to find the duplicate a missing posting
	// let through.
	probe      *bytemap.Table[uint32]
	probeLists [][]uint64
	named      int
}

func (p *verifyIndexNamingPass) expectedRow(position uint64) *verifyIndexExpectedRow {
	idx, ok := p.expectedIdx.get(position)
	if !ok {
		return nil
	}
	return &p.expectedRows[idx]
}

func (p *verifyIndexNamingPass) observePosting(
	w *verifyWalker, x *verifyIndexCheck, id int,
	term []byte, tile uint32, chunk, bit uint8,
) {
	if !x.isLive(tile, chunk, bit) {
		return // reported as a dead slot by the first pass
	}
	position := uint64(tile)<<6 | uint64(bit)
	if p.probe != nil {
		if slot, ok := p.probe.Get(term); ok {
			p.probeLists[slot] = append(p.probeLists[slot], position)
		}
	}
	if _, ok := slices.BinarySearch(p.selected, storeio.BucketID(tile>>2)); !ok {
		return
	}
	row := p.expectedRow(position)
	if row == nil {
		return
	}
	if row.present && row.term == string(term) {
		row.matched = true
		return
	}
	p.named++
	if row.present {
		x.postingFinding(w, id, "index-posting-stale",
			"posting for term %q names row %q, whose term is %q",
			term, row.key, row.term)
	} else {
		x.postingFinding(w, id, "index-posting-stale",
			"posting for term %q names row %q, which carries no term for this index",
			term, row.key)
	}
}

// finish runs after the row and index walks: it compares every index's
// per-bucket digests and names the offending postings of divergent buckets.
func (x *verifyIndexCheck) finish(w *verifyWalker) {
	if x.disabled {
		return
	}
	for id := range x.state {
		state := &x.state[id]
		if state.broken {
			continue
		}
		var divergent []storeio.BucketID
		for i := range state.buckets.slots {
			slot := &state.buckets.slots[i]
			if !slot.used || x.unverifiable.has(slot.key) {
				continue
			}
			if slot.val.rows != slot.val.index {
				divergent = append(divergent, slot.key)
			}
		}
		slices.Sort(divergent)
		// Name every divergent bucket, a bounded batch per pass over the
		// index, so the per-posting count is exact however many diverge.
		for len(divergent) != 0 {
			batch := divergent[:min(len(divergent), verifyIndexDivergentBuckets)]
			divergent = divergent[len(batch):]
			x.nameDivergent(w, id, batch)
		}
		if state.truncated != 0 {
			w.report.UnlistedFindings += state.truncated
			w.fail("index-findings-truncated", 0, 0,
				"index %s: %d further per-posting findings not listed (cap %d per index)",
				state.name, state.truncated, verifyIndexPostingFindings)
		}
	}
}

func (x *verifyIndexCheck) nameDivergent(
	w *verifyWalker, id int, divergent []storeio.BucketID,
) {
	state := &x.state[id]
	pass := &verifyIndexNamingPass{
		selected: divergent,
	}
	if state.unique {
		pass.probe = bytemap.NewTable[uint32](0)
	}
	exact := x.indexes[id]
	for _, bucket := range divergent {
		route, _ := x.routes.get(bucket)
		stripe, ok := x.openRoute(w, route)
		if !ok {
			continue
		}
		for rank := 0; rank < stripe.Len(); rank++ {
			slot, ok := stripe.PostingSlot(rank)
			if !ok {
				continue
			}
			key, _ := stripe.AppendKey(nil, rank)
			tile := uint32(bucket)<<2 | uint32(slot>>6)
			position := uint64(tile)<<6 | uint64(slot&63)
			row := verifyIndexExpectedRow{position: position, key: string(key)}
			raw, err := x.rowDocument(w, &stripe, rank)
			if err == nil {
				term, present, termErr := appendPrimaryExactDocumentTerm(
					x.canonical[:0], x.components[:], exact, raw,
				)
				if termErr == nil && present {
					row.term, row.present = string(term), true
					if pass.probe != nil {
						if !pass.probe.Has(term) {
							pass.probe.Put(term, uint32(len(pass.probeLists)))
							pass.probeLists = append(pass.probeLists, nil)
						}
					}
				}
			}
			if idx, exists := pass.expectedIdx.get(position); exists {
				pass.expectedRows[idx] = row
			} else {
				pass.expectedIdx.set(position, uint32(len(pass.expectedRows)))
				pass.expectedRows = append(pass.expectedRows, row)
			}
		}
	}
	if state.leafCount != 0 {
		x.pass = pass
		w.quiet = true
		walk := verifyExactCatalogState{indexID: uint32(id)}
		w.walkExactCatalogPage(state.catalog, w.exactBounds, true, &walk)
		w.quiet = false
		x.pass = nil
	}
	positions := make([]uint64, len(pass.expectedRows))
	for i := range pass.expectedRows {
		positions[i] = pass.expectedRows[i].position
	}
	slices.Sort(positions)
	for _, position := range positions {
		row := pass.expectedRow(position)
		if !row.present || row.matched {
			continue
		}
		pass.named++
		x.postingFinding(w, id, "index-posting-missing",
			"row %q has term %q but the index holds no posting for it",
			row.key, row.term)
		if pass.probe == nil {
			continue
		}
		if !isFullNonNullUniqueTerm(exact, []byte(row.term)) {
			continue
		}
		probeIdx, ok := pass.probe.GetString(row.term)
		if !ok {
			continue
		}
		for _, other := range pass.probeLists[probeIdx] {
			if other == position {
				continue
			}
			if peer := pass.expectedRow(other); peer != nil &&
				(!peer.present || peer.term != row.term) {
				continue // a stale posting, already named
			}
			x.postingFinding(w, id, "index-unique-duplicate",
				"term %q is carried by rows %q and %q",
				row.term, row.key, x.rowKeyAt(w, other))
			break
		}
	}
	if pass.probe != nil {
		// Two selected rows sharing a unique term while both lack postings.
		seen := bytemap.NewTable[uint64](0)
		for _, position := range positions {
			row := pass.expectedRow(position)
			if !row.present || row.matched {
				continue
			}
			if probeIdx, ok := pass.probe.GetString(row.term); ok && len(pass.probeLists[probeIdx]) != 0 {
				continue
			}
			if !isFullNonNullUniqueTerm(exact, []byte(row.term)) {
				continue
			}
			if firstPos, ok := seen.GetString(row.term); ok {
				x.postingFinding(w, id, "index-unique-duplicate",
					"term %q is carried by rows %q and %q", row.term, pass.expectedRow(firstPos).key, row.key)
				continue
			}
			seen.PutString(row.term, position)
		}
	}
	if pass.named == 0 {
		w.fail("index-digest-mismatch", 0, 0,
			"index %s: buckets %v disagree with their postings but no single posting could be named",
			state.name, divergent)
	}
}
