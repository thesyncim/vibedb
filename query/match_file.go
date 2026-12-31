package query

import (
	"errors"
	"fmt"
	"sync"

	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	exprjit "github.com/thesyncim/vibeexpr"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/document"
	"github.com/thesyncim/vibejson/x/byteview"
	"github.com/thesyncim/vibekit/bytemap"
	"github.com/thesyncim/vibetin/tin"
)

// Full-text (==>) binding for durable snapshots.
//
// The heap binder resolves every ==> node against a store.Snapshot's tin
// catalog; the durable twin resolves against durable snapshots instead.
// Parsing still happens per execution against the executing generation's own
// index — wildcard and fuzzy expansions pin to the dictionary being scanned —
// and per-row evaluation stays tin.MatchSingle over the row's text, so the
// bound queries flow into the same worker evaluators through bindMatches.
// A missing tin index and an invalid query are both statement errors naming
// the path, exactly like the heap path.

// bindFileMatches resolves every ==> node under pd through resolve,
// which returns the owning durable snapshot's generation-pinned tin build.
// Parsing runs against the build's index — wildcard and fuzzy expansions
// pin to the dictionary being scanned — and the build itself stays on the
// slot for index-pruned candidate masks. Snapshots for plans without ==>
// nodes are never touched, so a nil inner snapshot (a cataloged table
// with no backing file) only errors when its plan actually declares full
// text.
func resolveTinBuild(path string, resolve func(string) (*durable.TinBuild, error)) (*durable.TinBuild, error) {
	build, err := resolve(path)
	if err != nil {
		if errors.Is(err, store.ErrIndexNotFound) {
			return nil, fmt.Errorf(
				"query: ==> over %s requires a tin index over that path (CREATE INDEX ... USING tin)",
				path,
			)
		}
		return nil, err
	}
	if !build.Ready() {
		return nil, fmt.Errorf(
			"query: ==> over %s requires a tin index over that path (CREATE INDEX ... USING tin)",
			path,
		)
	}
	return build, nil
}

func (w *Workspace) resetFileMatchBindings() {
	w.matchQueries = w.matchQueries[:0]
	w.matchTinBuilds = w.matchTinBuilds[:0]
	w.matchTinRouter = nil
	w.matchIndexes = w.matchIndexes[:0]
	w.matchShards = w.matchShards[:0]
	w.matchPatterns = w.matchPatterns[:0]
	w.eval.bindMatches(nil)
}

func (pd *compiledPredicate) bindFileMatches(
	owner *plan,
	snapshot *durable.Snapshot,
	queries []tin.Query,
	builds []*durable.TinBuild,
	cache []fileTinParseCacheEntry,
) error {
	if pd == nil {
		return nil
	}
	if pd.kind == predMatch {
		if pd.col < 0 || pd.col >= len(owner.valuePaths) || pd.slot < 0 || pd.slot >= len(queries) ||
			pd.slot >= len(builds) {
			return fmt.Errorf("query: ==> node names an uncompiled path or slot")
		}
		path := owner.valuePaths[pd.col].indexPath()
		if snapshot == nil {
			return fmt.Errorf(
				"query: ==> over %s names a table with no durable snapshot to parse against",
				path,
			)
		}
		build, err := resolveTinBuild(path, snapshot.TinBuildForPath)
		if err != nil {
			return err
		}
		router := snapshot.PrimaryRouter()
		gen := snapshot.Generation()
		if router != nil && pd.slot < len(cache) {
			ce := &cache[pd.slot]
			if ce.router == router && ce.gen == gen && ce.path == path && ce.pattern == pd.pattern {
				queries[pd.slot] = ce.query
				builds[pd.slot] = build
				goto recurse
			}
		}
		q, err := build.ParseTINQL(pd.pattern)
		if err != nil {
			return fmt.Errorf("query: ==> over %s: invalid TINQL query: %v", path, err)
		}
		queries[pd.slot] = q
		builds[pd.slot] = build
		if router != nil && pd.slot < len(cache) {
			cache[pd.slot] = fileTinParseCacheEntry{
				router:  router,
				gen:     gen,
				path:    path,
				pattern: pd.pattern,
				query:   q,
			}
		}
	}
recurse:
	for _, kid := range pd.kids {
		if err := kid.bindFileMatches(owner, snapshot, queries, builds, cache); err != nil {
			return err
		}
	}
	return nil
}

// bindFileMatchTree binds one plan level against its own durable snapshot,
// recursing into join and mark inner plans with theirs. Inner snapshots come
// from the database cut, the same source the join and mark binders pin.
// builds parallels queries: the generation-pinned build each slot parsed
// against, retained for index-pruned candidate masks.
func (p *plan) bindFileMatchTree(
	snapshot *durable.Snapshot,
	catalog durable.DatabaseSnapshot,
	queries []tin.Query,
	builds []*durable.TinBuild,
	cache []fileTinParseCacheEntry,
) error {
	if err := p.where.bindFileMatches(p, snapshot, queries, builds, cache); err != nil {
		return err
	}
	return p.bindMatchSubplans(func(collection string, inner *plan) error {
		snap, ok := catalog.Table(collection)
		if !ok {
			return fmt.Errorf("query: table %q is not in the database snapshot", collection)
		}
		return inner.bindFileMatchTree(snap, catalog, queries, builds, cache)
	})
}

// fileTinResolver resolves the generation-pinned tin build for one durable
// snapshot. A nil snapshot — a cataloged table with no backing file —
// has no generation to parse against, so any ==> over it is a statement
// error, never a silent non-match.
func fileTinResolver(
	snapshot *durable.Snapshot,
) func(path string) (*durable.TinBuild, error) {
	return func(path string) (*durable.TinBuild, error) {
		if snapshot == nil {
			return nil, fmt.Errorf(
				"query: ==> over %s names a table with no durable snapshot to parse against",
				path,
			)
		}
		return snapshot.TinBuildForPath(path)
	}
}

// bindFileMatches resolves and parses every ==> slot in p against the
// driving durable snapshot and the database cut before any scan starts. It
// mirrors plan.bindMatches: shared parsed queries, no-op reset when the
// plan carries no ==> node, and the same Workspace binding every worker
// evaluator aliases.
func (p *plan) bindFileMatches(
	w *Workspace,
	snapshot *durable.Snapshot,
	catalog durable.DatabaseSnapshot,
) error {
	return p.bindFileMatchesCached(w, nil, snapshot, catalog)
}

func (p *plan) bindFileMatchesCached(
	w *Workspace,
	tinScratch *fileTinScratch,
	snapshot *durable.Snapshot,
	catalog durable.DatabaseSnapshot,
) error {
	if p.matchCount == 0 {
		w.resetFileMatchBindings()
		return nil
	}
	if snapshot == nil {
		return fmt.Errorf("query: ==> full-text match needs a durable snapshot")
	}
	// The file backend never serves segments: heap shard bindings must
	// not survive the backend switch.
	w.matchShards = w.matchShards[:0]
	w.matchPatterns = w.matchPatterns[:0]
	for len(w.matchQueries) < p.matchCount {
		w.matchQueries = append(w.matchQueries, tin.Query{})
	}
	for len(w.matchTinBuilds) < p.matchCount {
		w.matchTinBuilds = append(w.matchTinBuilds, nil)
	}
	// Reslice to the exact count so workers aliasing the bindings see the
	// same slots the calling evaluator gets; retained capacity past the
	// count stays warm for the next execution.
	w.matchQueries = w.matchQueries[:p.matchCount]
	w.matchTinBuilds = w.matchTinBuilds[:p.matchCount]
	// A Workspace reused across backends must not retain the other one's
	// builds: a stale heap index would mask a file scan with foreign
	// addresses. The router is live per execution for the same reason.
	w.matchIndexes = w.matchIndexes[:0]
	w.matchTinRouter = snapshot.PrimaryRouter()
	var cache []fileTinParseCacheEntry
	if tinScratch != nil {
		if len(tinScratch.parseCache) < p.matchCount {
			tinScratch.parseCache = resize(tinScratch.parseCache, p.matchCount)
		}
		cache = tinScratch.parseCache[:p.matchCount]
	}
	queries := w.matchQueries
	if err := p.bindFileMatchTree(snapshot, catalog, queries, w.matchTinBuilds, cache); err != nil {
		return err
	}
	w.eval.bindMatches(queries)
	return nil
}

// bindFileOverlayMatches binds ==> over the driving snapshot plus any staged
// transaction writes in overlay. When overlay has pending rows, each matched
// path's staged text is indexed into a small temporary tin.Index so parse-time
// wildcard/fuzzy/range/regex expansions see uncommitted terms, while base-only
// candidate mask pruning is bypassed (matchTinRouter = nil) so per-row matching
// evaluates every committed and staged row accurately.
func (p *plan) bindFileOverlayMatches(
	w *Workspace,
	snapshot *durable.Snapshot,
	overlay FileOverlay,
) error {
	if p.matchCount == 0 {
		w.resetFileMatchBindings()
		return nil
	}
	if snapshot == nil {
		return fmt.Errorf("query: ==> full-text match needs a durable snapshot")
	}
	hasPending := overlay != nil && fileOverlayHasContent(overlay)
	// Overlays never serve segments either; see bindFileMatches.
	w.matchShards = w.matchShards[:0]
	w.matchPatterns = w.matchPatterns[:0]
	for i := range p.joins {
		if p.joins[i].inner.hasMatch() {
			return fmt.Errorf(
				"query: ==> full-text match is not supported over join inner plans on the overlay path",
			)
		}
	}
	for i := range p.marks {
		if p.marks[i].inner.hasMatch() {
			return fmt.Errorf(
				"query: ==> full-text match is not supported over correlated subqueries on the overlay path",
			)
		}
	}
	for len(w.matchQueries) < p.matchCount {
		w.matchQueries = append(w.matchQueries, tin.Query{})
	}
	for len(w.matchTinBuilds) < p.matchCount {
		w.matchTinBuilds = append(w.matchTinBuilds, nil)
	}
	w.matchQueries = w.matchQueries[:p.matchCount]
	w.matchTinBuilds = w.matchTinBuilds[:p.matchCount]
	// Same cross-backend hygiene as bindFileMatches: no stale heap index
	// may survive on a Workspace the file path reuses.
	w.matchIndexes = w.matchIndexes[:0]
	if hasPending {
		// Disable base-only candidate mask pruning when staged rows exist so
		// staged inserts/updates are never skipped; SCORE() still reads matchTinBuilds.
		w.matchTinRouter = nil
	} else {
		w.matchTinRouter = snapshot.PrimaryRouter()
	}
	queries := w.matchQueries
	var stagedByPath stagedOverlayTinSet
	if hasPending {
		stagedByPath = p.where.buildStagedOverlayTinIndexes(p, overlay)
	}
	if err := p.where.bindFileMatchesWithOverlay(p, fileTinResolver(snapshot), &stagedByPath, queries, w.matchTinBuilds); err != nil {
		return err
	}
	w.eval.bindMatches(queries)
	return nil
}

func (pd *compiledPredicate) bindFileMatchesWithOverlay(
	owner *plan,
	resolve func(path string) (*durable.TinBuild, error),
	stagedByPath *stagedOverlayTinSet,
	queries []tin.Query,
	builds []*durable.TinBuild,
) error {
	if pd == nil {
		return nil
	}
	if pd.kind == predMatch {
		if pd.col < 0 || pd.col >= len(owner.valuePaths) || pd.slot < 0 || pd.slot >= len(queries) ||
			pd.slot >= len(builds) {
			return fmt.Errorf("query: ==> node names an uncompiled path or slot")
		}
		path := owner.valuePaths[pd.col].indexPath()
		build, err := resolveTinBuild(path, resolve)
		if err != nil {
			return err
		}
		var extra *tin.Index
		if stagedByPath != nil {
			extra = stagedByPath.lookup(path)
		}
		q, err := build.ParseTINQLWithOverlay(pd.pattern, extra)
		if err != nil {
			return fmt.Errorf("query: ==> over %s: invalid TINQL query: %v", path, err)
		}
		queries[pd.slot] = q
		builds[pd.slot] = build
	}
	for _, kid := range pd.kids {
		if err := kid.bindFileMatchesWithOverlay(owner, resolve, stagedByPath, queries, builds); err != nil {
			return err
		}
	}
	return nil
}

type stagedOverlayTin struct {
	path string
	ix   *tin.Index
}

type stagedOverlayTinSet struct {
	items []stagedOverlayTin
	index bytemap.Table[uint32]
}

func (s *stagedOverlayTinSet) lookup(path string) *tin.Index {
	if len(s.items) == 0 {
		return nil
	}
	if s.index.Len() > 0 {
		if idx, ok := s.index.GetString(path); ok {
			return s.items[idx].ix
		}
		return nil
	}
	for i := range s.items {
		if s.items[i].path == path {
			return s.items[i].ix
		}
	}
	return nil
}

// buildStagedOverlayTinIndexes builds small in-memory tin indexes over staged
// overlay documents for every ==> path referenced by pd so dictionary-expanded
// queries (wildcard, fuzzy, range, regex) include terms introduced by pending
// transaction writes.
func (pd *compiledPredicate) buildStagedOverlayTinIndexes(owner *plan, overlay FileOverlay) stagedOverlayTinSet {
	type target struct {
		path string
		ptr  vibejson.CompiledPointer
		ix   *tin.Index
	}
	var targets []target
	var seen bytemap.Set
	const overlayMapThreshold = 8
	hasTarget := func(path string) bool {
		if seen.Len() > 0 {
			return seen.HasString(path)
		}
		for i := range targets {
			if targets[i].path == path {
				return true
			}
		}
		return false
	}
	var collect func(node *compiledPredicate)
	collect = func(node *compiledPredicate) {
		if node == nil {
			return
		}
		if node.kind == predMatch && node.col >= 0 && node.col < len(owner.valuePaths) {
			path := owner.valuePaths[node.col].indexPath()
			if !hasTarget(path) {
				if ptr, err := vibejson.CompilePointer(path); err == nil {
					targets = append(targets, target{path: path, ptr: ptr, ix: tin.NewIndex()})
					if seen.Len() > 0 {
						seen.AddString(path)
					} else if len(targets) > overlayMapThreshold {
						seen.Reserve(len(targets))
						for i := range targets {
							seen.AddString(targets[i].path)
						}
					}
				}
			}
		}
		for _, kid := range node.kids {
			collect(kid)
		}
	}
	collect(pd)
	if len(targets) == 0 {
		return stagedOverlayTinSet{}
	}
	var nextDoc tin.DocID
	entries := make([]vibejson.IndexEntry, 64)
	var textBuf []byte
	indexDoc := func(_, raw []byte) error {
		doc, err := vibejson.BuildIndex(raw, entries[:cap(entries)])
		if errors.Is(err, document.ErrIndexFull) {
			need, reqErr := vibejson.RequiredIndexEntries(raw)
			if reqErr != nil {
				return nil
			}
			entries = make([]vibejson.IndexEntry, need)
			doc, err = vibejson.BuildIndex(raw, entries)
		}
		if err != nil {
			return nil
		}
		docID := nextDoc
		nextDoc++
		for i := range targets {
			cell, found, err := doc.PointerCompiled(targets[i].ptr)
			if err != nil || !found {
				continue
			}
			if rawText, ok := cell.StringBytes(); ok {
				targets[i].ix.Add(docID, byteview.String(rawText))
			} else if buf, ok := cell.AppendText(textBuf[:0]); ok {
				textBuf = buf
				targets[i].ix.Add(docID, byteview.String(textBuf))
			}
		}
		return nil
	}
	_ = overlay.RangePresent(indexDoc)
	var out stagedOverlayTinSet
	for _, t := range targets {
		if t.ix.Docs() > 0 {
			out.items = append(out.items, stagedOverlayTin{path: t.path, ix: t.ix})
		}
	}
	if len(out.items) > overlayMapThreshold {
		out.index.Reserve(len(out.items))
		for i := range out.items {
			out.index.PutString(out.items[i].path, uint32(i))
		}
	}
	return out
}

// hasMatch reports whether any ==> node sits under pl.
func (pl *plan) hasMatch() bool {
	if pl == nil {
		return false
	}
	found := false
	var walkPred func(pd *compiledPredicate)
	walkPred = func(pd *compiledPredicate) {
		if pd == nil || found {
			return
		}
		if pd.kind == predMatch {
			found = true
			return
		}
		for _, kid := range pd.kids {
			walkPred(kid)
		}
	}
	walkPred(pl.where)
	if found {
		return true
	}
	for i := range pl.joins {
		if pl.joins[i].inner.hasMatch() {
			return true
		}
	}
	for i := range pl.marks {
		if pl.marks[i].inner.hasMatch() {
			return true
		}
	}
	return false
}

// fileOverlayHasContent probes the staged-write overlay for any pending
// row. It runs only for plans declaring ==>, never on the hot path.
func fileOverlayHasContent(overlay FileOverlay) bool {
	found := false
	probe := func(_, _ []byte) error {
		found = true
		return nil
	}
	_ = overlay.RangePresent(probe)
	return found
}

// tinScratch returns the Workspace's streaming-read scratch for build,
// allocating it on first use by a sidecar-backed build; an in-memory build
// reads no stream and gets nil.
func (w *Workspace) tinScratch(build *durable.TinBuild) *tin.SealedReadScratch {
	if !build.Streams() {
		return nil
	}
	if w.matchTinScratch == nil {
		w.matchTinScratch = new(tin.SealedReadScratch)
	}
	return w.matchTinScratch
}

// --- Hybrid FTS (vibetin) -> vibeexpr OpBitsetSlot bridge ---

var (
	tinBitsetCacheOnce sync.Once
	tinBitsetCache     *exprjit.CodeCache
)

func getTinBitsetCodeCache() *exprjit.CodeCache {
	tinBitsetCacheOnce.Do(func() {
		tinBitsetCache = exprjit.NewCodeCache(0)
	})
	return tinBitsetCache
}

// fillDocIDBitset packs matching vibetin document ordinals into an LSB-first
// []uint64 bitset suitable for EvalInput.Bitsets[slot] / OpBitsetSlot,
// reusing dst capacity. An empty match set returns (dst[:0], 0), which causes
// OpBitsetSlot (when bound with nil slice and 0 bits) to reject every row
// without scanning or zeroing. Any bits set in deleted are cleared word-wise.
func fillDocIDBitset(
	dst []uint64,
	ids []tin.DocID,
	totalDocs int,
	deleted []uint64,
) ([]uint64, uint64) {
	if len(ids) == 0 {
		return dst[:0], 0
	}
	maxID := uint64(0)
	for _, id := range ids {
		if uint64(id) > maxID {
			maxID = uint64(id)
		}
	}
	needBits := maxID + 1
	if totalDocs > 0 && uint64(totalDocs) > needBits {
		needBits = uint64(totalDocs)
	}
	words := int((needBits + 63) >> 6)
	if cap(dst) < words {
		dst = make([]uint64, words)
	} else {
		dst = dst[:words]
		clear(dst)
	}
	for _, id := range ids {
		u := uint64(id)
		dst[u>>6] |= uint64(1) << (u & 63)
	}
	if len(deleted) > 0 {
		lim := min(len(dst), len(deleted))
		for i := range lim {
			dst[i] &^= deleted[i]
		}
	}
	return dst, needBits
}

// tinBitsetBridge holds reusable posting bitsets and scratch docID buffers
// that feed vibetin match results directly into vibeexpr EvalInput.Bitsets
// slots for fused single-pass FTS + residual filter / BM25 Top-K execution.
type tinBitsetBridge struct {
	bitsets [exprjit.MaxBitsets][]uint64
	bits    [exprjit.MaxBitsets]uint64
	docIDs  []tin.DocID
}

// reset clears logical bitset lengths while preserving backing capacities.
func (b *tinBitsetBridge) reset() {
	for i := range b.bitsets {
		b.bitsets[i] = b.bitsets[i][:0]
		b.bits[i] = 0
	}
	b.docIDs = b.docIDs[:0]
}

// fillSlotFromDocIDs packs ids into slot, applying optional deletion mask.
func (b *tinBitsetBridge) fillSlotFromDocIDs(
	slot int,
	ids []tin.DocID,
	totalDocs int,
	deleted []uint64,
) (uint64, bool) {
	if slot < 0 || slot >= exprjit.MaxBitsets {
		return 0, false
	}
	bs, nBits := fillDocIDBitset(b.bitsets[slot], ids, totalDocs, deleted)
	b.bitsets[slot] = bs
	b.bits[slot] = nBits
	return nBits, true
}

// loadBuildSlot evaluates q against a generation-pinned durable.TinBuild
// (respecting phrase/boolean/empty queries, snapshots, and layered tombstones)
// and packs the resulting docIDs into bitset slot.
func (b *tinBitsetBridge) loadBuildSlot(
	w *Workspace,
	build *durable.TinBuild,
	q tin.Query,
	slot, totalDocs int,
	deleted []uint64,
) (uint64, error) {
	if slot < 0 || slot >= exprjit.MaxBitsets {
		return 0, fmt.Errorf("query: bitset slot %d out of [0,%d)", slot, exprjit.MaxBitsets)
	}
	if !build.Ready() {
		return 0, fmt.Errorf("query: tin build is not ready")
	}
	ids, err := build.Match(q, w.tinScratch(build), b.docIDs[:0])
	if err != nil {
		return 0, err
	}
	b.docIDs = ids
	nBits, _ := b.fillSlotFromDocIDs(slot, ids, totalDocs, deleted)
	return nBits, nil
}

// loadIndexSlot evaluates q against an in-memory tin.Index and packs the
// matching docIDs into bitset slot, clearing any deleted ordinals.
func (b *tinBitsetBridge) loadIndexSlot(
	ix *tin.Index,
	q tin.Query,
	slot, totalDocs int,
	deleted []uint64,
) (uint64, bool) {
	if ix == nil || slot < 0 || slot >= exprjit.MaxBitsets {
		return 0, false
	}
	ids := ix.Match(q, b.docIDs[:0])
	b.docIDs = ids
	return b.fillSlotFromDocIDs(slot, ids, totalDocs, deleted)
}

// bindSlot attaches slot's packed bitset (or nil/0 for an empty match set)
// to EvalInput for OpBitsetSlot probing.
func (b *tinBitsetBridge) bindSlot(in *exprjit.EvalInput, slot int) {
	if in == nil || slot < 0 || slot >= exprjit.MaxBitsets {
		return
	}
	if b.bits[slot] == 0 || len(b.bitsets[slot]) == 0 {
		in.Bitsets[slot] = nil
		in.BitsetSlotsBits[slot] = 0
		return
	}
	in.Bitsets[slot] = b.bitsets[slot]
	in.BitsetSlotsBits[slot] = b.bits[slot]
}

// compileTinBitsetFilterProgram compiles a verified SinkFilterIndices program
// that fuses OpBitsetSlot(slot, docIDCol) with an optional residual DAG filter
// (numeric/string predicates) in one pass.
func compileTinBitsetFilterProgram(
	slot uint8,
	docIDCol uint8,
	residualNodes []exprjit.Node,
	residualFilter int,
	numCols int,
) (*exprjit.CompiledProgram, error) {
	if int(slot) >= exprjit.MaxBitsets {
		return nil, fmt.Errorf("query: bitset slot %d out of [0,%d)", slot, exprjit.MaxBitsets)
	}
	if numCols <= 0 || numCols > exprjit.MaxCols || int(docIDCol) >= numCols {
		return nil, fmt.Errorf("query: invalid docID column %d for %d columns", docIDCol, numCols)
	}
	nodes := make([]exprjit.Node, len(residualNodes), len(residualNodes)+3)
	copy(nodes, residualNodes)
	idNode := int32(len(nodes))
	nodes = append(nodes, exprjit.ColRef(docIDCol))
	bsNode := int32(len(nodes))
	nodes = append(nodes, exprjit.BitsetSlot(slot, idNode))
	filtNode := int(bsNode)
	if residualFilter >= 0 {
		if residualFilter >= len(residualNodes) {
			return nil, fmt.Errorf("query: residual filter node %d out of range", residualFilter)
		}
		andNode := int32(len(nodes))
		nodes = append(nodes, exprjit.Binary(exprjit.OpAnd, bsNode, int32(residualFilter)))
		filtNode = int(andNode)
	}
	return getTinBitsetCodeCache().Compile(&exprjit.Program{
		Nodes:      nodes,
		NumCols:    numCols,
		FilterNode: filtNode,
		ValueNode:  -1,
		GroupCol:   -1,
		Sink:       exprjit.SinkFilterIndices,
	})
}

// evalTinBitsetFilter executes a compiled OpBitsetSlot (+ residual filter)
// program into outIdx[:RowCount] with zero warm allocations.
func evalTinBitsetFilter(
	cp *exprjit.CompiledProgram,
	in *exprjit.EvalInput,
	outIdx []uint32,
) ([]uint32, error) {
	if cp == nil || in == nil {
		return outIdx[:0], fmt.Errorf("query: nil bitset filter program or input")
	}
	if cap(outIdx) < in.RowCount {
		outIdx = make([]uint32, in.RowCount)
	} else {
		outIdx = outIdx[:in.RowCount]
	}
	in.OutIndices = outIdx
	var res exprjit.EvalResult
	if err := cp.Eval(in, &res); err != nil {
		return outIdx[:0], err
	}
	return outIdx[:res.Count], nil
}
