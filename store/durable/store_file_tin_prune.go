package durable

import (
	"errors"
	"slices"

	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/internal/tin"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibejson/x/byteview"
)

// errTinSlotSkew fails the key join closed: a visited key the build never
// indexed, or one visited twice, means the leaf walk and the RangeRaw
// sequence disagree, so no table is published.
var errTinSlotSkew = errors.New("vibedb: tin slot join skew")

// Generation-pinned ordinal-to-stable-slot maps for tin pruning.
//
// A tin build indexes one snapshot generation's live rows in RangeRaw
// (bytewise lexical key) order with dense ordinals, while the file scan
// reads stable slots addressed by physical chunk. The slot map bridges
// them: one stable slot per indexed ordinal, joined BY KEY — never by
// position — so no order assumption can misalign it.
//
// Why a join: stable slots are hash-assigned, not lexical, so the Nth set
// bit of a live-word walk is not the Nth RangeRaw row once a bucket holds
// more than a trivial shape. The build instead walks the generation's
// leaves for (key, slot) pairs and joins them against the indexed key
// sequence. Document keys are unique, so the join validates itself: every
// indexed key resolves to exactly one visited slot and the visited set
// equals the indexed set, or the build declines every probe. A stale leaf
// (rewritten after the snapshot), a missed bucket, or any skew fails the
// equality and declines — recall can never silently narrow.
//
// The leaf walk needs readable (256-slot geometry) leaves: tables
// that keep slot geometry (exact or tin declared) maintain it on the
// write path, and tin declare repartitions pre-existing wide stripes.
// Anything else declines to the full scan.
//
// A TinBuild is valid only while the snapshot that returned it is open: it
// reads postings the snapshot's pin holds open, and after Snapshot.Close
// every call refuses with ErrClosed. Query execution shares one TinBuild
// read-only across workers for the snapshot's lifetime.

// tinPruneDeclineFraction bounds the hit set a probe will mask: beyond
// one quarter of the indexed rows the masked reads cost more than the
// sequential scan they replace, so the probe declines and the scan runs
// whole. Full-match queries (`*`) always decline this way.
const tinPruneDeclineFraction = 4

// TinSlotHit is one match ordinal resolved to its stable slot.
type TinSlotHit struct {
	Chunk uint32
	Bit   uint8
}

// TinBuild is the query-facing full-text handle for one tin declaration:
// the generation-pinned postings to parse, match, and pin SCORE()
// statistics against, plus the ordinal-to-stable-slot map. A build opened
// from a .tin sidecar serves every query from its streaming SealedReader,
// so a read-only process never hydrates postings into the Go heap; any
// other build serves from its in-memory index. Both sources return
// identical ASTs, match sets, and statistics for identical postings. A nil
// slot map declines every probe to the full scan.
//
// A build derived from a sidecar after writes serves from its layered view
// instead: the sidecar's postings minus tombstoned documents plus a small
// in-memory delta, with the statistics and bits a fresh build returns.
//
// A TinBuild borrows its snapshot: it stops working when the snapshot
// closes (Ready reports false, AppendCandidateMasks declines, and every
// other call returns ErrClosed). Each
// call holds the snapshot's pin for its duration with one atomic
// increment and decrement, so a concurrent Close never closes a base file
// under a running call.
type TinBuild struct {
	index   *tin.Index
	reader  *tin.SealedReader
	layered *tin.Layered
	slots   *tinSlotMap
	pin     *tinSnapshotPin
}

// tinSlotMap is one generation's ordinal-to-stable-slot table in indexed
// (RangeRaw) order: slotAt(o) addresses the oth indexed row. On derived
// generations, slots is shared read-only with the base build while sparse
// updates live in overrides and new ordinals live in appended (COW).
type tinSlotMap struct {
	slots     []TinSlotHit
	overrides map[uint64]TinSlotHit
	appended  []TinSlotHit
	rows      int
}

func (m *tinSlotMap) count() int {
	if m == nil {
		return 0
	}
	return len(m.slots) + len(m.appended)
}

func (m *tinSlotMap) slotAt(ord uint64) (TinSlotHit, bool) {
	if m == nil {
		return TinSlotHit{}, false
	}
	baseLen := uint64(len(m.slots))
	if ord < baseLen {
		if m.overrides != nil {
			if hit, ok := m.overrides[ord]; ok {
				return hit, true
			}
		}
		return m.slots[ord], true
	}
	idx := ord - baseLen
	if idx >= uint64(len(m.appended)) {
		return TinSlotHit{}, false
	}
	return m.appended[idx], true
}

func (m *tinSlotMap) flatten() []TinSlotHit {
	if m == nil {
		return nil
	}
	if len(m.overrides) == 0 && len(m.appended) == 0 {
		return m.slots
	}
	out := make([]TinSlotHit, len(m.slots)+len(m.appended))
	copy(out, m.slots)
	for ord, hit := range m.overrides {
		if ord < uint64(len(m.slots)) {
			out[ord] = hit
		}
	}
	copy(out[len(m.slots):], m.appended)
	return out
}

// Ready reports whether the build holds postings to query and its snapshot
// is still open.
func (b *TinBuild) Ready() bool {
	return b.hasPostings() && b.pin.live()
}

func (b *TinBuild) hasPostings() bool {
	return b != nil && (b.reader != nil || b.layered != nil || b.index != nil)
}

// enter holds the snapshot's pin for one call: ErrIndexNotFound for a build
// with no postings, ErrClosed once its snapshot closed.
func (b *TinBuild) enter() (uint32, error) {
	if !b.hasPostings() {
		return 0, store.ErrIndexNotFound
	}
	stripe, ok := b.pin.enterStripe()
	if !ok {
		return 0, ErrClosed
	}
	return stripe, nil
}

// Streams reports whether the build serves from disk-backed postings (a
// sidecar reader or a layered view), whose calls stage reads in a
// SealedReadScratch.
func (b *TinBuild) Streams() bool {
	return b != nil && (b.reader != nil || b.layered != nil)
}

// ParseTINQL compiles input against the build's dictionary: wildcard,
// fuzzy, range, and MATCHES expansions pin to the generation's vocabulary.
func (b *TinBuild) ParseTINQL(input string) (tin.Query, error) {
	return b.ParseTINQLWithOverlay(input, nil)
}

// ParseTINQLWithOverlay compiles input against the union of b's dictionary and
// an optional in-memory staged overlay index (used for uncommitted transaction
// writes).
func (b *TinBuild) ParseTINQLWithOverlay(input string, extra *tin.Index) (tin.Query, error) {
	stripe, err := b.enter()
	if err != nil {
		return tin.Query{}, err
	}
	defer b.pin.releaseStripe(stripe)
	switch {
	case b.layered != nil:
		return b.layered.ParseTINQLWithOverlay(input, extra)
	case b.reader != nil:
		return b.reader.ParseTINQLWithOverlay(input, extra)
	}
	return b.index.ParseTINQLWithOverlay(input, extra)
}

// Match appends q's matching ordinals, ascending. scratch (nil borrows a
// pooled one) stages streaming reads; a corrupt sidecar block fails the
// call closed.
func (b *TinBuild) Match(q tin.Query, scratch *tin.SealedReadScratch, out []tin.DocID) ([]tin.DocID, error) {
	stripe, err := b.enter()
	if err != nil {
		return out, err
	}
	defer b.pin.releaseStripe(stripe)
	switch {
	case b.layered != nil:
		return b.layered.Match(q, scratch, out)
	case b.reader != nil:
		return b.reader.Match(q, scratch, out)
	}
	return b.index.Match(q, out), nil
}

// RefreshScoreStats pins q's SCORE() statistics into st (allocated when
// nil) for per-row tin.ScoreSingle.
func (b *TinBuild) RefreshScoreStats(q tin.Query, st *tin.ScoreStats, scratch *tin.SealedReadScratch) (*tin.ScoreStats, error) {
	stripe, err := b.enter()
	if err != nil {
		return st, err
	}
	defer b.pin.releaseStripe(stripe)
	switch {
	case b.layered != nil:
		return b.layered.RefreshScoreStats(q, st, scratch)
	case b.reader != nil:
		return b.reader.RefreshScoreStats(q, st, scratch)
	}
	return b.index.RefreshScoreStats(q, st), nil
}

// Score appends q's BM25 ranking, truncated to topK when topK > 0.
func (b *TinBuild) Score(q tin.Query, topK int, scratch *tin.SealedReadScratch, out []tin.Scored) ([]tin.Scored, error) {
	stripe, err := b.enter()
	if err != nil {
		return out, err
	}
	defer b.pin.releaseStripe(stripe)
	switch {
	case b.layered != nil:
		res, _, err := b.layered.Score(q, topK, scratch, out)
		return res, err
	case b.reader != nil:
		res, _, err := b.reader.Score(q, topK, scratch, out)
		return res, err
	}
	return b.index.Score(q, topK, out), nil
}

// TinBuildForPath returns the query-facing full-text handle for the first
// definition covering path: the generation-pinned postings plus the
// ordinal-to-stable-slot map, valid until the snapshot closes. Every call
// on one snapshot resolves the same build, which the snapshot pins at its
// first full-text resolution; concurrent snapshots of one generation share
// the table's cached build. A sidecar-opened build hands out its
// streaming reader and is never hydrated here. A snapshot whose pinned
// catalog defines no tin index over path reports store.ErrIndexNotFound,
// and a closed snapshot ErrClosed.
func (s *Snapshot) TinBuildForPath(path string) (*TinBuild, error) {
	if s == nil {
		return nil, store.ErrIndexNotFound
	}
	if s.tinClosed.Load() {
		return nil, ErrClosed
	}
	if s.collection == nil {
		return nil, store.ErrIndexNotFound
	}
	pin, name, err := s.collection.tinPinForPath(s, path)
	if err != nil {
		return nil, err
	}
	stripe, ok := pin.enterStripe()
	if !ok {
		return nil, ErrClosed
	}
	defer pin.releaseStripe(stripe)
	if x := s.exclusiveTin; x != nil && x.handle.pin == nil {
		return pin.build.handleInto(name, pin, &x.handle)
	}
	return pin.build.handle(name, pin)
}

// handle returns the query-facing handle for index name, bound to pin: the
// layered view, the sidecar reader, or the heap index, in that order. The
// caller holds pin.
func (b *tinSnapshotBuild) handle(name string, pin *tinSnapshotPin) (*TinBuild, error) {
	return b.handleInto(name, pin, new(TinBuild))
}

func (b *tinSnapshotBuild) handleInto(name string, pin *tinSnapshotPin, dst *TinBuild) (*TinBuild, error) {
	// layers and readers are immutable after publication: no lock.
	if l := b.layers[name]; l != nil {
		*dst = TinBuild{layered: l, slots: b.slots, pin: pin}
		return dst, nil
	}
	if sr := b.readers[name]; sr != nil {
		*dst = TinBuild{reader: sr, slots: b.slots, pin: pin}
		return dst, nil
	}
	ix, err := b.ensureIndex(name)
	if err != nil {
		return nil, err
	}
	*dst = TinBuild{index: ix, slots: b.slots, pin: pin}
	return dst, nil
}

// PrimaryRouter exposes the snapshot's live primary router for probe-time
// bucket resolvability checks. The router object is table-owned and
// versioned: retaining it across the execution is race-safe, and a stale
// resolution only ever declines a probe, never misroutes one.
func (s *Snapshot) PrimaryRouter() *storeio.ResidentPrimaryRouter {
	if s == nil {
		return nil
	}
	return s.primaryRouter
}

// tinSlotWalk visits every occupied stable slot of the snapshot's leaves
// in rank order, reporting (key, chunk, bit). It reads the leaves the
// snapshot's own router names; a rewritten leaf, a missing rank, or a
// non-compact stripe declines rather than misreads. Values are never
// decoded: the walk only needs keys to join on.
func tinSlotWalk(
	snap *Snapshot,
	fn func(key []byte, chunk uint32, bit uint8) error,
) error {
	router := snap.primaryRouter
	if router == nil || snap.state == nil {
		return storeio.ErrSegmentedTabletRouterCorrupt
	}
	c := snap.collection
	state := snap.state
	bounds := c.primaryLeafBounds(state)
	var scratch []byte
	for rank := 0; rank < router.Len(); rank++ {
		route, ok := router.RouteAtRank(rank)
		if !ok {
			return storeio.ErrSegmentedTabletRouterCorrupt
		}
		lease, err := router.AcquireLeaf(c.cache, route)
		if err != nil {
			return err
		}
		bucket := uint32(route.Bucket)
		scratch, err = storeio.VisitPrimaryLeafPostingRows(
			lease.Page(), state.root.StoreID, route.Bucket, bounds, scratch,
			func(slot uint8, key, _ []byte, _ bool) error {
				return fn(key, bucket<<2|uint32(slot>>6), slot&63)
			},
		)
		lease.Release()
		if err != nil {
			return err
		}
	}
	return nil
}

// joinTinSlotsWithLeaves builds the ordinal-to-slot table by joining the leaf
// walk against the indexed key sequence, and also captures the per-bucket leaf
// PageRefs and key sets when the snapshot's primary router stayed pinned to
// snap.Generation() across the entire walk. It returns nil slots unless the
// join proves itself exact: every indexed key resolves to exactly one visited
// slot. Document keys are unique, so no-duplicates plus a full count is the
// whole proof — a rewritten leaf, a missed bucket, or any skew fails it and
// declines every probe.
func joinTinSlotsWithLeaves(
	keys [][]byte,
	snap *Snapshot,
) (
	*tinSlotMap,
	map[string]uint64,
	map[storeio.BucketID]storeio.PageRef,
	map[storeio.BucketID][][]byte,
) {
	router := snap.primaryRouter
	if router == nil || snap.state == nil {
		return nil, nil, nil, nil
	}
	generation := snap.Generation()
	routerStable := router.Generation() == generation
	slots := make([]TinSlotHit, len(keys))
	keyToOrdinal := make(map[string]uint64, len(keys))
	for o, key := range keys {
		s := byteview.String(key)
		if _, dup := keyToOrdinal[s]; dup {
			return nil, nil, nil, nil
		}
		keyToOrdinal[s] = uint64(o)
	}
	found := make([]bool, len(keys))
	seen := 0
	var (
		leafRefs         map[storeio.BucketID]storeio.PageRef
		bucketKeys       map[storeio.BucketID][][]byte
		bucketKeyBacking [][]byte
	)
	if routerStable {
		leafRefs = make(map[storeio.BucketID]storeio.PageRef, router.Len())
		bucketKeys = make(map[storeio.BucketID][][]byte, router.Len())
		bucketKeyBacking = make([][]byte, 0, len(keys))
	}
	c := snap.collection
	state := snap.state
	bounds := c.primaryLeafBounds(state)
	var scratch []byte
	for rank := 0; rank < router.Len(); rank++ {
		route, ok := router.RouteAtRank(rank)
		if !ok {
			return nil, nil, nil, nil
		}
		if routerStable {
			leafRefs[route.Bucket] = route.Ref
		}
		lease, err := router.AcquireLeaf(c.cache, route)
		if err != nil {
			return nil, nil, nil, nil
		}
		bucket := uint32(route.Bucket)
		bStart := len(bucketKeyBacking)
		scratch, err = storeio.VisitPrimaryLeafPostingRows(
			lease.Page(), state.root.StoreID, route.Bucket, bounds, scratch,
			func(slot uint8, key, _ []byte, _ bool) error {
				o, ok := keyToOrdinal[byteview.String(key)]
				if !ok || found[o] {
					return errTinSlotSkew
				}
				found[o] = true
				slots[o] = TinSlotHit{Chunk: bucket<<2 | uint32(slot>>6), Bit: slot & 63}
				seen++
				if routerStable {
					bucketKeyBacking = append(bucketKeyBacking, keys[o])
				}
				return nil
			},
		)
		lease.Release()
		if err != nil {
			return nil, nil, nil, nil
		}
		if routerStable && len(bucketKeyBacking) > bStart {
			end := len(bucketKeyBacking)
			bucketKeys[route.Bucket] = bucketKeyBacking[bStart:end:end]
		}
	}
	if seen != len(keys) {
		return nil, nil, nil, nil
	}
	slotMap := &tinSlotMap{slots: slots, rows: len(keys)}
	if !routerStable || router.Generation() != generation {
		return slotMap, nil, nil, nil
	}
	return slotMap, keyToOrdinal, leafRefs, bucketKeys
}

// joinTinSlots builds the ordinal-to-slot table by joining the leaf walk
// against the indexed key sequence.
func joinTinSlots(keys [][]byte, snap *Snapshot) *tinSlotMap {
	slotMap, _, _, _ := joinTinSlotsWithLeaves(keys, snap)
	return slotMap
}

// AppendCandidateMasks maps ascending match ordinals to strictly ascending
// stable-slot masks, appending into dst and resolving through scratch.
// It reports ok=false — decline to the full scan — when the build cannot
// prune, an ordinal escapes the indexed rows, the ordinals arrive out of
// order, a candidate bucket no longer resolves, or the hit set is too
// large to beat a sequential scan, and once the build's snapshot closed.
// Empty ids match nothing and return dst unchanged with ok=true. scratch carries the resolved slots in chunk
// order for zero-alloc reuse.
//
// Masks name only live-as-of-the-build-generation slots; the scan still
// rechecks every candidate row, so the probe narrows but never decides.
func (b *TinBuild) AppendCandidateMasks(
	router *storeio.ResidentPrimaryRouter,
	ids []tin.DocID,
	dst []store.Mask,
	scratch []TinSlotHit,
) ([]store.Mask, []TinSlotHit, bool) {
	if len(ids) == 0 {
		return dst, scratch, true
	}
	if b == nil || b.slots == nil || router == nil || !b.pin.live() {
		return dst, scratch, false
	}
	m := b.slots
	if m.rows <= 0 || len(ids)*tinPruneDeclineFraction > m.rows {
		return dst, scratch, false
	}
	// Direct table lookup per ordinal; duplicates re-emit the same slot
	// and the fold ORs them idempotently. A backward step breaks the
	// ascending contract: decline rather than misorder masks.
	scratch = scratch[:0]
	var prev uint64
	for i, id := range ids {
		ord := uint64(id)
		if i > 0 && ord < prev {
			return dst, scratch, false
		}
		hit, ok := m.slotAt(ord)
		if !ok {
			return dst, scratch, false
		}
		scratch = append(scratch, hit)
		prev = ord
	}
	dst, ok := foldSlotMasks(router, scratch, dst)
	if !ok {
		return dst, scratch, false
	}
	return dst, scratch, true
}

// foldSlotMasks sorts resolved slots into strictly ascending chunk order
// — chunk order need not match the indexed order — and folds bit runs
// into masks. A candidate bucket that no longer resolves declines the
// probe: delete-all plus compaction over an old snapshot stays exact by
// falling back to the full scan rather than erroring or skipping rows.
func foldSlotMasks(
	router *storeio.ResidentPrimaryRouter,
	scratch []TinSlotHit,
	dst []store.Mask,
) ([]store.Mask, bool) {
	slices.SortFunc(scratch, func(a, c TinSlotHit) int {
		if a.Chunk != c.Chunk {
			if a.Chunk < c.Chunk {
				return -1
			}
			return 1
		}
		if a.Bit != c.Bit {
			if a.Bit < c.Bit {
				return -1
			}
			return 1
		}
		return 0
	})
	var cur uint32
	var bitsAcc uint64
	started := false
	for _, hit := range scratch {
		if !started || hit.Chunk != cur {
			if started {
				dst = append(dst, store.Mask{Chunk: cur, Bits: bitsAcc})
			}
			if _, _, ok := router.ResolveBucketFloor(
				storeio.BucketID(hit.Chunk >> 2),
			); !ok {
				return dst, false
			}
			cur, bitsAcc, started = hit.Chunk, 0, true
		}
		bitsAcc |= uint64(1) << hit.Bit
	}
	if started {
		dst = append(dst, store.Mask{Chunk: cur, Bits: bitsAcc})
	}
	return dst, true
}
