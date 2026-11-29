package durable

import (
	"errors"
	"fmt"
	"os"
	"sync"

	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/internal/tin"
	"github.com/thesyncim/vibedb/store"
	vibejson "github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/document"
	"github.com/thesyncim/vibejson/x/byteview"
)

// Generation-pinned full-text builds for durable collections.
//
// A tin build scans one snapshot generation once and indexes every declared
// tin path, so one scan serves every definition and every execution against
// that generation. Pinning the build to the generation makes reads
// unconditionally sound — the index and the documents it describes can never
// skew — at the price of a rebuild scan when the collection changes between
// queries. Writes need no hooks at all: a write publishes a new generation,
// and the next query builds for it.
//
// DocIDs are dense per-build ordinals; the build carries the ordinal-to-key
// table beside the indexes so hits resolve without touching the snapshot.
// Builds are immutable after publication: the snapshot may close while a
// caller still scores against its build.

// maxDurableTinCacheGenerations bounds generation-pinned tin builds retained
// by a collection. Executing callers hold their own build reference, so
// eviction never invalidates a live reader.
const maxDurableTinCacheGenerations = 4

// tinDefSpec is one compiled tin declaration pinned to a snapshot build.
type tinDefSpec struct {
	name    string
	path    string
	pointer vibejson.CompiledPointer
}

// tinSnapshotBuild is one generation's full-text content: per-name indexes,
// the shared ordinal-to-key table, and the ordinal-to-stable-slot map that
// prunes file scans to candidate masks. slots is nil when the build cannot
// prune; probes then decline to the full scan.
//
// When leafRefs is non-nil, the build also records the immutable per-bucket
// leaf PageRefs and key sets at its generation so later generations can
// maintain postings incrementally by diffing only changed leaves.
type tinSnapshotBuild struct {
	generation    uint64
	indexes       map[string]*tin.Index
	readers       map[string]*tin.SealedReader
	materializeMu sync.Mutex
	keys          [][]byte
	slots         *tinSlotMap
	paths         []tinDefSpec
	keyToOrdinal  map[string]uint64
	leafRefs      map[storeio.BucketID]storeio.PageRef
	bucketKeys    map[storeio.BucketID][][]byte
	liveRows      int
	// sharesBase marks a no-leaf-change build: every field is its base's
	// content under a new generation stamp.
	sharesBase bool
}

// ensureIndex returns the in-memory *tin.Index for name, lazily materializing
// it from the on-disk streaming SealedReader if the build was opened from a
// sidecar and has not yet hydrated postings into Go heap.
func (b *tinSnapshotBuild) ensureIndex(name string) (*tin.Index, error) {
	if b == nil {
		return nil, store.ErrIndexNotFound
	}
	b.materializeMu.Lock()
	defer b.materializeMu.Unlock()
	if ix, ok := b.indexes[name]; ok && ix != nil {
		return ix, nil
	}
	sr, ok := b.readers[name]
	if !ok || sr == nil {
		return nil, store.ErrIndexNotFound
	}
	ix, err := sr.MaterializeIndex()
	if err != nil {
		return nil, err
	}
	if b.indexes == nil {
		b.indexes = make(map[string]*tin.Index, len(b.readers))
	}
	b.indexes[name] = ix
	return ix, nil
}

// TinHit is one ranked full-text hit: the document key and its BM25 score.
// Hits arrive in index order: descending score, ties by document identity.
type TinHit struct {
	Key   string
	Score float64
}

// TinIndexForPath resolves through the snapshot's owning collection. It
// exists for query binding, which holds only the snapshot.
func (s *Snapshot) TinIndexForPath(path string) (*tin.Index, error) {
	if s == nil || s.collection == nil {
		return nil, store.ErrIndexNotFound
	}
	return s.collection.TinIndexForPath(s, path)
}

// TinIndex returns the tin index built over the snapshot's generation for
// the named declaration, building it on first use by scanning the
// generation's own documents. The index is shared by every concurrent
// reader of the generation and must not be mutated. A snapshot whose
// pinned catalog declares no tin index under name reports
// store.ErrIndexNotFound.
func (c *Collection) TinIndex(snap *Snapshot, name string) (*tin.Index, error) {
	if c == nil || snap == nil || snap.state == nil {
		return nil, fmt.Errorf("%w: snapshot has no state", store.ErrIndexNotFound)
	}
	declared := false
	for _, definition := range snap.indexDefinitions {
		if definition.Kind == store.IndexTin && definition.Name == name {
			declared = true
			break
		}
	}
	if !declared {
		return nil, store.ErrIndexNotFound
	}
	build, err := c.tinBuild(snap)
	if err != nil {
		return nil, err
	}
	return build.ensureIndex(name)
}

// TinIndexForPath returns the tin index built over the snapshot's generation
// for the first definition covering path. The index is shared by every
// concurrent reader of the generation and must not be mutated. A snapshot
// whose pinned catalog defines no tin index over path reports
// store.ErrIndexNotFound.
func (c *Collection) TinIndexForPath(snap *Snapshot, path string) (*tin.Index, error) {
	build, name, err := c.tinBuildForPath(snap, path)
	if err != nil {
		return nil, err
	}
	return build.ensureIndex(name)
}

// tinBuildForPath resolves the definition covering path to its catalog name
// and returns the generation's build with it.
func (c *Collection) tinBuildForPath(
	snap *Snapshot,
	path string,
) (*tinSnapshotBuild, string, error) {
	if c == nil || snap == nil || snap.state == nil {
		return nil, "", store.ErrIndexNotFound
	}
	name := ""
	for _, definition := range snap.indexDefinitions {
		if definition.Kind == store.IndexTin &&
			len(definition.Paths) == 1 && definition.Paths[0] == path {
			name = definition.Name
			break
		}
	}
	if name == "" {
		return nil, "", store.ErrIndexNotFound
	}
	build, err := c.tinBuild(snap)
	if err != nil {
		return nil, "", err
	}
	return build, name, nil
}

// tinBuild returns the snapshot generation's build, maintaining postings
// incrementally from the closest cached generation's leaf diff when eligible
// and falling back to a full generation scan otherwise. Definitions come from
// the snapshot's pinned catalog, so an online index change between the
// snapshot and the build cannot smuggle a foreign declaration in.
func (c *Collection) tinBuild(snap *Snapshot) (*tinSnapshotBuild, error) {
	generation := snap.Generation()
	c.tinMu.Lock()
	defer c.tinMu.Unlock()
	if build, ok := c.tinBuilds[generation]; ok {
		return build, nil
	}
	paths, err := compileSnapshotTinPaths(snap)
	if err != nil {
		return nil, err
	}
	var (
		base     *tinSnapshotBuild
		baseDist uint64
	)
	for gen, candidate := range c.tinBuilds {
		if candidate == nil || candidate.leafRefs == nil || candidate.slots == nil {
			continue
		}
		if !tinDefSpecsEqual(candidate.paths, paths) {
			continue
		}
		var dist uint64
		if generation >= gen {
			dist = generation - gen
		} else {
			dist = gen - generation
		}
		if base == nil || dist < baseDist {
			base = candidate
			baseDist = dist
		}
	}
	var (
		build         *tinSnapshotBuild
		incremental   bool
		persistedOK   bool
		openedSidecar *os.File
	)
	if base == nil && !c.tinSidecarLoaded && c.tinSidecarPath != "" && len(paths) > 0 {
		c.tinSidecarLoaded = true
		// Sidecars are written only for committer-durable generations, so one
		// naming a generation past this snapshot did not come from this store's
		// durable history; it is never trusted, not even as a base.
		if persisted, f, loadErr := openTinSnapshotBuild(c.tinSidecarPath, snap.state.root.StoreID, paths); loadErr == nil && persisted.generation <= generation {
			if c.tinSidecarFile != nil {
				_ = c.tinSidecarFile.Close()
			}
			c.tinSidecarFile = f
			openedSidecar = f
			if persisted.generation == generation && tinLeafRefsMatchRouter(snap, persisted.leafRefs) {
				build = persisted
				persistedOK = true
				c.tinPersistedLoads++
			} else {
				// An older durable sidecar is an incremental base: only leaves
				// whose PageRef changed since it are read and patched.
				base = persisted
				c.tinPersistedLoads++
			}
		} else if loadErr == nil {
			_ = f.Close()
		}
	}
	if !persistedOK {
		if base != nil {
			build, incremental, err = buildTinSnapshotIncremental(snap, base, paths)
			if err != nil {
				return nil, err
			}
		}
		if !incremental {
			build, err = buildTinSnapshot(snap, paths)
			if err != nil {
				return nil, err
			}
			c.tinFullBuilds++
		} else {
			c.tinIncrementalBuilds++
		}
		if openedSidecar != nil && len(build.readers) == 0 && c.tinSidecarFile == openedSidecar {
			c.tinSidecarFile = nil
			_ = openedSidecar.Close()
		}
		// A build sharing its base's content adds nothing a reopen needs. Its
		// base was offered (or loaded) itself, and a reopen at this generation
		// from that older sidecar takes the same no-change share: one router
		// walk, no leaf reads, no hydration. So it is never written, and the
		// save path never hydrates a reader-backed build.
		if c.tinSidecarPath != "" && build.leafRefs != nil && !build.sharesBase && len(paths) > 0 {
			c.offerTinSidecarSave(&tinSidecarSave{
				path: c.tinSidecarPath, storeID: snap.state.root.StoreID, build: build,
			})
		}
	}
	if c.tinBuilds == nil {
		c.tinBuilds = make(map[uint64]*tinSnapshotBuild)
	}
	c.tinBuilds[generation] = build
	for len(c.tinBuilds) > maxDurableTinCacheGenerations {
		evicted := false
		for gen := range c.tinBuilds {
			if gen != generation {
				delete(c.tinBuilds, gen)
				evicted = true
				break
			}
		}
		if !evicted {
			break
		}
	}
	return build, nil
}

func compileSnapshotTinPaths(snap *Snapshot) ([]tinDefSpec, error) {
	var paths []tinDefSpec
	for _, definition := range snap.indexDefinitions {
		if definition.Kind != store.IndexTin || len(definition.Paths) != 1 {
			continue
		}
		pointer, err := vibejson.CompilePointer(definition.Paths[0])
		if err != nil {
			return nil, fmt.Errorf(
				"%w: tin index %q path: %v",
				store.ErrIndexDefinition, definition.Name, err,
			)
		}
		paths = append(paths, tinDefSpec{
			name: definition.Name, path: definition.Paths[0], pointer: pointer,
		})
	}
	return paths, nil
}

func tinDefSpecsEqual(a, b []tinDefSpec) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i].name != b[i].name || a[i].path != b[i].path {
			return false
		}
	}
	return true
}

type tinRowParser struct {
	entries []vibejson.IndexEntry
	textBuf []byte
}

func (p *tinRowParser) parse(value []byte) (vibejson.Index, error) {
	if cap(p.entries) < 64 {
		p.entries = make([]vibejson.IndexEntry, 64)
	}
	idx, err := vibejson.BuildIndex(value, p.entries[:cap(p.entries)])
	if errors.Is(err, document.ErrIndexFull) {
		need, reqErr := vibejson.RequiredIndexEntries(value)
		if reqErr != nil {
			return vibejson.Index{}, reqErr
		}
		p.entries = make([]vibejson.IndexEntry, need)
		idx, err = vibejson.BuildIndex(value, p.entries)
	}
	return idx, err
}

func (p *tinRowParser) nodeText(node vibejson.Node) (string, bool) {
	if raw, ok := node.StringBytes(); ok {
		return byteview.String(raw), true
	}
	var ok bool
	p.textBuf, ok = node.AppendText(p.textBuf[:0])
	if !ok {
		return "", false
	}
	return byteview.String(p.textBuf), true
}

// buildTinSnapshot scans every live document of the snapshot's generation,
// indexing string values found at each declared tin path. Non-string values
// are skipped: tin indexes text. Keys are packed into contiguous slabs so
// range buffers can be reused while the build outlives the scan.
func buildTinSnapshot(snap *Snapshot, paths []tinDefSpec) (*tinSnapshotBuild, error) {
	build := &tinSnapshotBuild{
		generation: snap.Generation(),
		indexes:    make(map[string]*tin.Index, len(paths)),
		paths:      paths,
	}
	idxSlice := make([]*tin.Index, len(paths))
	for i, path := range paths {
		ix := tin.NewIndex()
		build.indexes[path.name] = ix
		idxSlice[i] = ix
	}
	if len(paths) > 0 {
		if n := snap.Len(); n > 0 {
			build.keys = make([][]byte, 0, n)
		}
	}
	var parser tinRowParser
	var keyArena []byte
	ordinal := uint64(0)
	err := snap.RangeRaw(func(key, value []byte) error {
		docID := tin.DocID(ordinal)
		ordinal++
		if len(paths) == 0 {
			return nil
		}
		if len(key) == 0 {
			build.keys = append(build.keys, nil)
		} else {
			if cap(keyArena)-len(keyArena) < len(key) {
				slabSize := max(4096, len(key))
				keyArena = make([]byte, 0, slabSize)
			}
			start := len(keyArena)
			keyArena = append(keyArena, key...)
			build.keys = append(build.keys, keyArena[start:len(keyArena):len(keyArena)])
		}
		doc, err := parser.parse(value)
		if err != nil {
			return fmt.Errorf("vibedb: tin build parses document: %v", err)
		}
		for i, path := range paths {
			cell, found, err := doc.PointerCompiled(path.pointer)
			if err != nil {
				return fmt.Errorf(
					"vibedb: tin build resolves tin index %q: %v",
					path.name, err,
				)
			}
			if !found {
				continue
			}
			text, ok := parser.nodeText(cell)
			if !ok {
				continue
			}
			idxSlice[i].Add(docID, text)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	// Builds are immutable after publication, so seal every index now: the
	// scan above is the list's only mutation, and all generation-pinned
	// queries read packed postings from here on.
	for _, ix := range build.indexes {
		ix.Seal()
	}
	// The slot map joins the leaf walk against the indexed keys and only
	// publishes when the join proves itself exact.
	build.slots, build.keyToOrdinal, build.leafRefs, build.bucketKeys =
		joinTinSlotsWithLeaves(build.keys, snap)
	build.liveRows = len(build.keys)
	return build, nil
}

// buildTinSnapshotIncremental derives snap's tin build from base by diffing
// immutable primary leaf PageRefs on snap.primaryRouter. Only leaves whose
// PageRef changed (or buckets added/removed) are read and re-indexed; all
// untouched sealed posting lists are shared directly via tin.Index.Clone.
//
// Soundness: router.Generation() must equal snap.Generation() both before
// collecting routes and after reading every changed leaf. Any concurrent
// router advance, overflow value, leaf read error, bulk change (>50% leaves),
// or ordinal bloat declines cleanly with (nil, false, nil) so the caller falls
// back to a full rooted RangeRaw scan.
func buildTinSnapshotIncremental(
	snap *Snapshot,
	base *tinSnapshotBuild,
	paths []tinDefSpec,
) (*tinSnapshotBuild, bool, error) {
	if snap == nil || snap.state == nil || base == nil ||
		base.leafRefs == nil || base.slots == nil || len(paths) == 0 {
		return nil, false, nil
	}
	// Periodically compact the ordinal table if churn left >50% dead slots.
	if len(base.keys) > 2*base.liveRows+1024 {
		return nil, false, nil
	}
	router := snap.primaryRouter
	generation := snap.Generation()
	if router == nil || router.Generation() != generation {
		return nil, false, nil
	}
	nLeaves := router.Len()
	curLeafRefs := make(map[storeio.BucketID]storeio.PageRef, nLeaves)
	var changedRoutes []storeio.ResidentPrimaryRoute
	for rank := 0; rank < nLeaves; rank++ {
		route, ok := router.RouteAtRank(rank)
		if !ok {
			return nil, false, nil
		}
		curLeafRefs[route.Bucket] = route.Ref
		if prevRef, existed := base.leafRefs[route.Bucket]; !existed || prevRef != route.Ref {
			changedRoutes = append(changedRoutes, route)
		}
	}
	var removedBuckets []storeio.BucketID
	for bucket := range base.leafRefs {
		if _, exists := curLeafRefs[bucket]; !exists {
			removedBuckets = append(removedBuckets, bucket)
		}
	}
	if router.Generation() != generation {
		return nil, false, nil
	}
	if len(changedRoutes) == 0 && len(removedBuckets) == 0 {
		// No leaf changed across this generation boundary: share the immutable
		// base data under the new generation stamp, but give the new build its
		// own indexes map so concurrent lazy ensureIndex calls on base and the
		// derived build never race on a shared map under separate mutexes.
		base.materializeMu.Lock()
		indexesCopy := make(map[string]*tin.Index, len(base.indexes))
		for k, v := range base.indexes {
			indexesCopy[k] = v
		}
		base.materializeMu.Unlock()
		return &tinSnapshotBuild{
			generation:   generation,
			indexes:      indexesCopy,
			readers:      base.readers,
			keys:         base.keys,
			slots:        base.slots,
			paths:        paths,
			keyToOrdinal: base.keyToOrdinal,
			leafRefs:     base.leafRefs,
			bucketKeys:   base.bucketKeys,
			liveRows:     base.liveRows,
			sharesBase:   true,
		}, true, nil
	}
	if nLeaves > 2 && len(changedRoutes)+len(removedBuckets) > nLeaves/2 {
		return nil, false, nil
	}

	type updatedRow struct {
		key   []byte
		value []byte
		slot  TinSlotHit
	}
	var (
		updatedRows   []updatedRow
		newKeySet     = make(map[string]struct{}, len(changedRoutes)*32)
		newBucketKeys = make(map[storeio.BucketID][][]byte, len(changedRoutes))
		c             = snap.collection
		state         = snap.state
		bounds        = c.primaryLeafBounds(state)
		scratch       []byte
		declined      bool
	)
	for _, route := range changedRoutes {
		lease, err := router.AcquireLeaf(c.cache, route)
		if err != nil {
			return nil, false, nil
		}
		bucket := uint32(route.Bucket)
		var bKeys [][]byte
		scratch, err = storeio.VisitPrimaryLeafPostingRows(
			lease.Page(), state.root.StoreID, route.Bucket, bounds, scratch,
			func(slot uint8, key, value []byte, overflow bool) error {
				if overflow {
					declined = true
					return errTinSlotSkew
				}
				keyCopy := append([]byte(nil), key...)
				valCopy := append([]byte(nil), value...)
				bKeys = append(bKeys, keyCopy)
				newKeySet[string(keyCopy)] = struct{}{}
				updatedRows = append(updatedRows, updatedRow{
					key:   keyCopy,
					value: valCopy,
					slot:  TinSlotHit{Chunk: bucket<<2 | uint32(slot>>6), Bit: slot & 63},
				})
				return nil
			},
		)
		lease.Release()
		if err != nil || declined {
			return nil, false, nil
		}
		newBucketKeys[route.Bucket] = bKeys
	}
	if router.Generation() != generation {
		return nil, false, nil
	}

	// Phase 2: clone base indexes (sharing all untouched sealed postings) and
	// remove keys that disappeared from removed or changed buckets and did not
	// relocate into another changed bucket.
	indexes := make(map[string]*tin.Index, len(paths))
	for _, p := range paths {
		prevIx, err := base.ensureIndex(p.name)
		if err != nil || prevIx == nil {
			return nil, false, nil
		}
		indexes[p.name] = prevIx.Clone()
	}
	keys := make([][]byte, len(base.keys), len(base.keys)+len(updatedRows))
	copy(keys, base.keys)
	slots := make([]TinSlotHit, len(base.slots.slots), len(base.slots.slots)+len(updatedRows))
	copy(slots, base.slots.slots)
	keyToOrdinal := make(map[string]uint64, len(base.keyToOrdinal)+len(updatedRows))
	for k, ord := range base.keyToOrdinal {
		keyToOrdinal[k] = ord
	}
	bucketKeys := make(map[storeio.BucketID][][]byte, len(curLeafRefs))
	for b, ks := range base.bucketKeys {
		bucketKeys[b] = ks
	}
	liveRows := base.liveRows

	removeKey := func(k []byte) {
		ks := string(k)
		if _, stillPresent := newKeySet[ks]; stillPresent {
			return
		}
		ord, ok := keyToOrdinal[ks]
		if !ok {
			return
		}
		delete(keyToOrdinal, ks)
		if ord < uint64(len(keys)) {
			keys[ord] = nil
		}
		liveRows--
		docID := tin.DocID(ord)
		for _, ix := range indexes {
			ix.Remove(docID)
		}
	}
	for _, bucket := range removedBuckets {
		for _, k := range base.bucketKeys[bucket] {
			removeKey(k)
		}
		delete(bucketKeys, bucket)
	}
	for _, route := range changedRoutes {
		for _, k := range base.bucketKeys[route.Bucket] {
			removeKey(k)
		}
		bucketKeys[route.Bucket] = newBucketKeys[route.Bucket]
	}

	// Phase 3: upsert every live row from the changed leaves.
	idxSlice := make([]*tin.Index, len(paths))
	for i, path := range paths {
		idxSlice[i] = indexes[path.name]
	}
	var parser tinRowParser
	for _, row := range updatedRows {
		ks := byteview.String(row.key)
		ord, existed := keyToOrdinal[ks]
		if !existed {
			ord = uint64(len(keys))
			keys = append(keys, row.key)
			slots = append(slots, row.slot)
			keyToOrdinal[string(row.key)] = ord
			liveRows++
		} else {
			slots[ord] = row.slot
		}
		doc, err := parser.parse(row.value)
		if err != nil {
			return nil, false, fmt.Errorf("vibedb: tin build parses document: %v", err)
		}
		docID := tin.DocID(ord)
		for i, path := range paths {
			cell, found, err := doc.PointerCompiled(path.pointer)
			if err != nil {
				return nil, false, fmt.Errorf(
					"vibedb: tin build resolves tin index %q: %v",
					path.name, err,
				)
			}
			if found {
				if text, ok := parser.nodeText(cell); ok {
					idxSlice[i].Add(docID, text)
					continue
				}
			}
			if existed {
				idxSlice[i].Remove(docID)
			}
		}
	}

	for _, ix := range indexes {
		ix.Seal()
	}
	return &tinSnapshotBuild{
		generation:   generation,
		indexes:      indexes,
		keys:         keys,
		slots:        &tinSlotMap{slots: slots, rows: liveRows},
		paths:        paths,
		keyToOrdinal: keyToOrdinal,
		leafRefs:     curLeafRefs,
		bucketKeys:   bucketKeys,
		liveRows:     liveRows,
	}, true, nil
}

// TinSearch is the Go API for full-text search over one path: it resolves
// the tin index covering path in the snapshot's generation, parses tinql
// against that generation's index, and returns up to topK hits by BM25
// score. When backed by a streaming on-disk SealedReader, supported queries
// (single-term, AND, OR, prefix/wildcard, phrase) stream directly from disk
// via io.ReaderAt without hydrating postings into Go heap. A missing index
// reports store.ErrIndexNotFound and an invalid query reports its TINQL parse
// error; topK <= 0 returns no hits.
func (c *Collection) TinSearch(
	snap *Snapshot,
	path, tinql string,
	topK int,
) ([]TinHit, error) {
	if topK <= 0 {
		return nil, nil
	}
	build, name, err := c.tinBuildForPath(snap, path)
	if err != nil {
		return nil, err
	}
	var scored []tin.Scored
	if sr := build.readers[name]; sr != nil {
		q, err := sr.ParseTINQL(tinql)
		if err != nil {
			return nil, err
		}
		res, _, handled, err := sr.Score(q, topK, nil, nil)
		if err == nil && handled {
			scored = res
		} else {
			ix, err := build.ensureIndex(name)
			if err != nil {
				return nil, err
			}
			q, err := ix.ParseTINQL(tinql)
			if err != nil {
				return nil, err
			}
			scored = ix.Score(q, topK, nil)
		}
	} else {
		ix, err := build.ensureIndex(name)
		if err != nil {
			return nil, err
		}
		q, err := ix.ParseTINQL(tinql)
		if err != nil {
			return nil, err
		}
		scored = ix.Score(q, topK, nil)
	}
	hits := make([]TinHit, 0, len(scored))
	for _, hit := range scored {
		if uint64(hit.Doc) >= uint64(len(build.keys)) {
			continue
		}
		hits = append(hits, TinHit{
			Key: string(build.keys[uint64(hit.Doc)]), Score: hit.Score,
		})
	}
	return hits, nil
}
