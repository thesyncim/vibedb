package query

import (
	"errors"
	"fmt"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/tin"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/document"
	"github.com/thesyncim/vibejson/x/byteview"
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

// bindFilePredMatches resolves every ==> node under pd through resolve,
// which returns the owning durable snapshot's generation-pinned tin build.
// Parsing runs against the build's index — wildcard and fuzzy expansions
// pin to the dictionary being scanned — and the build itself stays on the
// slot for index-pruned candidate masks. Snapshots for plans without ==>
// nodes are never touched, so a nil inner snapshot (a cataloged table
// with no backing file) only errors when its plan actually declares full
// text.
func bindFilePredMatches(
	pd *compiledPredicate,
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
		build, err := snapshot.TinBuildForPath(path)
		if err != nil {
			if errors.Is(err, store.ErrIndexNotFound) {
				return fmt.Errorf(
					"query: ==> over %s requires a tin index over that path (CREATE INDEX ... USING tin)",
					path,
				)
			}
			return err
		}
		if !build.Ready() {
			return fmt.Errorf(
				"query: ==> over %s requires a tin index over that path (CREATE INDEX ... USING tin)",
				path,
			)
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
		if err := bindFilePredMatches(kid, owner, snapshot, queries, builds, cache); err != nil {
			return err
		}
	}
	return nil
}

// bindFilePlanMatches binds one plan level against its own durable snapshot,
// recursing into join and mark inner plans with theirs. Inner snapshots come
// from the database cut, the same source the join and mark binders pin.
// builds parallels queries: the generation-pinned build each slot parsed
// against, retained for index-pruned candidate masks.
func bindFilePlanMatches(
	p *plan,
	snapshot *durable.Snapshot,
	catalog durable.DatabaseSnapshot,
	queries []tin.Query,
	builds []*durable.TinBuild,
	cache []fileTinParseCacheEntry,
) error {
	if err := bindFilePredMatches(p.where, p, snapshot, queries, builds, cache); err != nil {
		return err
	}
	for i := range p.joins {
		inner, ok := catalog.Table(p.joins[i].collection)
		if !ok {
			return fmt.Errorf(
				"query: join: table %q is not in the database snapshot",
				p.joins[i].collection,
			)
		}
		if err := bindFilePlanMatches(
			p.joins[i].inner, inner, catalog, queries, builds, cache,
		); err != nil {
			return err
		}
	}
	for i := range p.marks {
		inner, ok := catalog.Table(p.marks[i].collection)
		if !ok {
			return fmt.Errorf(
				"query: correlated subquery: table %q is not in the database snapshot",
				p.marks[i].collection,
			)
		}
		if err := bindFilePlanMatches(
			p.marks[i].inner, inner, catalog, queries, builds, cache,
		); err != nil {
			return err
		}
	}
	return nil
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
		w.matchQueries = w.matchQueries[:0]
		w.matchTinBuilds = w.matchTinBuilds[:0]
		w.matchTinRouter = nil
		w.matchIndexes = w.matchIndexes[:0]
		w.matchShards = w.matchShards[:0]
		w.matchPatterns = w.matchPatterns[:0]
		w.eval.bindMatches(nil)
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
	if err := bindFilePlanMatches(p, snapshot, catalog, queries, w.matchTinBuilds, cache); err != nil {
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
		w.matchQueries = w.matchQueries[:0]
		w.matchTinBuilds = w.matchTinBuilds[:0]
		w.matchTinRouter = nil
		w.matchIndexes = w.matchIndexes[:0]
		w.matchShards = w.matchShards[:0]
		w.matchPatterns = w.matchPatterns[:0]
		w.eval.bindMatches(nil)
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
		if planHasMatch(p.joins[i].inner) {
			return fmt.Errorf(
				"query: ==> full-text match is not supported over join inner plans on the overlay path",
			)
		}
	}
	for i := range p.marks {
		if planHasMatch(p.marks[i].inner) {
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
		stagedByPath = buildStagedOverlayTinIndexes(p.where, p, overlay)
	}
	if err := bindFilePredMatchesWithOverlay(
		p.where, p, fileTinResolver(snapshot), &stagedByPath, queries, w.matchTinBuilds,
	); err != nil {
		return err
	}
	w.eval.bindMatches(queries)
	return nil
}

func bindFilePredMatchesWithOverlay(
	pd *compiledPredicate,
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
		build, err := resolve(path)
		if err != nil {
			if errors.Is(err, store.ErrIndexNotFound) {
				return fmt.Errorf(
					"query: ==> over %s requires a tin index over that path (CREATE INDEX ... USING tin)",
					path,
				)
			}
			return err
		}
		if !build.Ready() {
			return fmt.Errorf(
				"query: ==> over %s requires a tin index over that path (CREATE INDEX ... USING tin)",
				path,
			)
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
		if err := bindFilePredMatchesWithOverlay(kid, owner, resolve, stagedByPath, queries, builds); err != nil {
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
func buildStagedOverlayTinIndexes(pd *compiledPredicate, owner *plan, overlay FileOverlay) stagedOverlayTinSet {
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

// planHasMatch reports whether any ==> node sits under pl.
func planHasMatch(pl *plan) bool {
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
		if planHasMatch(pl.joins[i].inner) {
			return true
		}
	}
	for i := range pl.marks {
		if planHasMatch(pl.marks[i].inner) {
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
