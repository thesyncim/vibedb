package durable

import (
	"bytes"
	"errors"
	"fmt"
	"sync"

	"github.com/thesyncim/vibedb/internal/nodemem"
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
// Builds are immutable after publication. A snapshot exposes exactly one
// build, pinned from its first full-text resolution until it closes
// (store_file_tin_ref.go); a TinBuild handle refuses every call after that.

// maxDurableTinCacheGenerations bounds generation-pinned tin builds retained
// by a collection. A snapshot holds its own build reference, so eviction
// never invalidates a live reader.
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
//
// A build is backed one of three ways: heap indexes (a full scan or a heap
// derivation), sidecar readers (opened from disk), or layered views (a
// derivation over a sidecar base: postings on disk, a small delta, and one
// tombstone set dead shared by every index of the build). Disk-backed
// builds never hydrate on the query or derivation path.
// tinStreamSection locates one embedded "tinF" section inside a build's base
// file so saving a clean reader-only build can copy its raw bytes directly
// without decoding and re-encoding every term's postings.
type tinStreamSection struct {
	off    int64
	length int64
}

type tinSnapshotBuild struct {
	generation     uint64
	indexes        map[string]*tin.Index
	readers        map[string]*tin.SealedReader
	readerSections map[string]tinStreamSection
	layers         map[string]*tin.Layered
	dead       *tin.Tombstones
	// baseEpoch orders the on-disk base the build reads by the generation
	// that base represents (tinBaseEpoch; 0 for heap builds), whatever
	// order sidecar loads, save installs, and compaction installs finish
	// in: derivations prefer the newest base.
	baseEpoch     uint64
	materializeMu sync.Mutex
	// keys is the immutable base ordinal-to-key slice (shared COW across
	// derived generations); keyOverrides holds tombstoned/updated base ordinals
	// and keyAppended holds newly appended ordinals >= len(keys).
	keys         [][]byte
	keyOverrides map[uint64][]byte
	keyAppended  [][]byte
	slots        *tinSlotMap
	paths        []tinDefSpec
	keyToOrdinal  map[string]uint64
	leafRefs      map[storeio.BucketID]storeio.PageRef
	bucketKeys    map[storeio.BucketID][][]byte
	liveRows      int
	// sharesBase marks a no-leaf-change build: every field is its base's
	// content under a new generation stamp.
	sharesBase bool
	// lastUse is the collection's use clock at the build's latest cache
	// hit, derivation, or insertion; eviction drops the smallest. Guarded
	// by the collection's tinMu.
	lastUse uint64
	// refs counts the build's holders and base is the file its readers
	// read (nil for a heap build); the last holder releases the file
	// (store_file_tin_ref.go).
	refs tinRefs
	base *tinBaseFile
}

func (b *tinSnapshotBuild) numOrdinals() int {
	if b == nil {
		return 0
	}
	return len(b.keys) + len(b.keyAppended)
}

func (b *tinSnapshotBuild) keyAt(ord uint64) []byte {
	if b == nil {
		return nil
	}
	baseLen := uint64(len(b.keys))
	if ord < baseLen {
		if b.keyOverrides != nil {
			if k, ok := b.keyOverrides[ord]; ok {
				return k
			}
		}
		return b.keys[ord]
	}
	idx := ord - baseLen
	if idx >= uint64(len(b.keyAppended)) {
		return nil
	}
	return b.keyAppended[idx]
}

func (b *tinSnapshotBuild) flattenKeys() [][]byte {
	if b == nil {
		return nil
	}
	if len(b.keyOverrides) == 0 && len(b.keyAppended) == 0 {
		return b.keys
	}
	n := b.numOrdinals()
	out := make([][]byte, n)
	for i := 0; i < n; i++ {
		out[i] = b.keyAt(uint64(i))
	}
	return out
}

// diskBacked reports a build whose postings live on disk: derivations from
// it stay layered and never hydrate.
func (b *tinSnapshotBuild) diskBacked() bool {
	return len(b.readers) > 0 || len(b.layers) > 0
}

// ensureIndex returns the in-memory *tin.Index for name, lazily materializing
// it from the on-disk postings if the build is disk-backed and has not yet
// hydrated them into Go heap. Only the explicit *tin.Index API
// (TinIndex, TinIndexForPath) asks for it; queries and derivations read the
// disk-backed views directly.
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
	if l := b.layers[name]; l != nil {
		// A layered view hydrates through its merged stream: the same
		// documents under the same ordinals, materialized once.
		var buf bytes.Buffer
		if _, err := tin.WriteLayeredStream(l, nil, &buf); err != nil {
			return nil, err
		}
		merged, err := tin.OpenSealedAt(bytes.NewReader(buf.Bytes()), int64(buf.Len()))
		if err != nil {
			return nil, err
		}
		sr, ok = merged, true
	}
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
// reader of the generation and must not be mutated. It lives in the Go heap
// (a disk-backed build materializes it while the snapshot is open) and
// reads no base file, so it stays valid after the snapshot closes. A
// snapshot whose pinned catalog declares no tin index under name reports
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
	pin, err := c.tinPin(snap)
	if err != nil {
		return nil, err
	}
	return pin.materialize(name)
}

// TinIndexForPath returns the tin index built over the snapshot's generation
// for the first definition covering path, under TinIndex's contract. A
// snapshot whose pinned catalog defines no tin index over path reports
// store.ErrIndexNotFound.
func (c *Collection) TinIndexForPath(snap *Snapshot, path string) (*tin.Index, error) {
	pin, name, err := c.tinPinForPath(snap, path)
	if err != nil {
		return nil, err
	}
	return pin.materialize(name)
}

// materialize returns the pinned build's heap index for name, holding the
// pin while a disk-backed build reads its base.
func (p *tinSnapshotPin) materialize(name string) (*tin.Index, error) {
	if !p.enter() {
		return nil, ErrClosed
	}
	defer p.release()
	return p.build.ensureIndex(name)
}

// tinPinForPath resolves the definition covering path to its catalog name
// and returns the snapshot's pinned build with it.
func (c *Collection) tinPinForPath(
	snap *Snapshot,
	path string,
) (*tinSnapshotPin, string, error) {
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
	pin, err := c.tinPin(snap)
	if err != nil {
		return nil, "", err
	}
	return pin, name, nil
}

// tinBuild returns the build snap exposes, valid until the snapshot closes.
func (c *Collection) tinBuild(snap *Snapshot) (*tinSnapshotBuild, error) {
	pin, err := c.tinPin(snap)
	if err != nil {
		return nil, err
	}
	return pin.build, nil
}

// tinBuildLocked returns the snapshot generation's build with one reference
// for the caller, maintaining postings incrementally from the closest cached
// generation's leaf diff when eligible and falling back to a full generation
// scan otherwise. Definitions come from the snapshot's pinned catalog, so an
// online index change between the snapshot and the build cannot smuggle a
// foreign declaration in. The caller holds tinMu.
func (c *Collection) tinBuildLocked(snap *Snapshot) (*tinSnapshotBuild, error) {
	generation := snap.Generation()
	if build, ok := c.tinBuilds[generation]; ok && build.acquire() {
		c.touchTinBuildLocked(build)
		return build, nil
	}
	paths, err := compileSnapshotTinPaths(snap)
	if err != nil {
		return nil, err
	}
	// Two derivation bases: the build on the newest on-disk base (a
	// compaction or save installed it), so a delta folded away is never
	// re-grown from an older build, and the nearest generation, the
	// cheapest leaf diff, as the fallback when the first declines. A build
	// over a base file a layered derivation already declined over for size,
	// at or before this generation, is skipped: every build over that file
	// layers onto the same postings, and the rows changed since them only
	// grow.
	var (
		base, nearest *tinSnapshotBuild
		nearestDist   uint64
	)
	for gen, candidate := range c.tinBuilds {
		if candidate == nil || candidate.leafRefs == nil || candidate.slots == nil {
			continue
		}
		if !tinDefSpecsEqual(candidate.paths, paths) {
			continue
		}
		if f := candidate.base; f != nil && f.declinedAt != 0 && generation >= f.declinedAt {
			continue
		}
		var dist uint64
		if generation >= gen {
			dist = generation - gen
		} else {
			dist = gen - generation
		}
		if nearest == nil || dist < nearestDist ||
			(dist == nearestDist && candidate.baseEpoch > nearest.baseEpoch) {
			nearest, nearestDist = candidate, dist
		}
		if candidate.baseEpoch > 0 && (base == nil || candidate.baseEpoch > base.baseEpoch ||
			(candidate.baseEpoch == base.baseEpoch && tinGenDist(generation, candidate.generation) < tinGenDist(generation, base.generation))) {
			base = candidate
		}
	}
	if base == nil {
		base = nearest
	}
	var (
		build       *tinSnapshotBuild
		incremental bool
		persistedOK bool
		loaded      bool
		// persisted is a sidecar opened as a base and not served itself:
		// its reference drops once the derivation finished, so its file
		// stays open only if the derived build reads it.
		persisted *tinSnapshotBuild
	)
	defer func() {
		if persisted != nil {
			persisted.release()
		}
	}()
	// Only a snapshot whose router still describes its own generation can
	// match the sidecar's leaf PageRefs or diff against them; a stale one
	// leaves the sidecar for a current generation to load.
	routerCurrent := func() bool {
		router := snap.primaryRouter
		return router != nil && router.Generation() == generation
	}
	if base == nil && !c.tinSidecarLoaded && c.tinSidecarPath != "" && len(paths) > 0 && routerCurrent() {
		c.tinSidecarLoaded = true
		// Sidecars are written only for committer-durable generations, so one
		// naming a generation past this snapshot did not come from this store's
		// durable history; it is never trusted, not even as a base.
		if opened, loadErr := c.openTinBase(c.tinSidecarPath, snap.state.root.StoreID, paths); loadErr == nil {
			if opened.generation > generation {
				opened.release()
			} else {
				loaded = true
				opened.baseEpoch = tinBaseEpoch(opened.generation)
				if opened.generation == generation && tinLeafRefsMatchRouter(snap, opened.leafRefs) {
					build = opened
					persistedOK = true
				} else {
					// An older durable sidecar is an incremental base: only leaves
					// whose PageRef changed since it are read and patched.
					persisted, base = opened, opened
				}
			}
		}
	}
	if !persistedOK {
		if base != nil {
			build, incremental, err = c.deriveTinBuildLocked(snap, base, paths)
			if err != nil {
				return nil, err
			}
			if incremental {
				c.touchTinBuildLocked(base)
			} else if nearest != nil && nearest != base {
				build, incremental, err = c.deriveTinBuildLocked(snap, nearest, paths)
				if err != nil {
					return nil, err
				}
				if incremental {
					c.touchTinBuildLocked(nearest)
				}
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
		// A write that advanced the router during the derivation made this
		// snapshot stale, not the sidecar unusable: the next current
		// snapshot loads it again.
		if persisted != nil && !build.diskBacked() && !routerCurrent() {
			c.tinSidecarLoaded = false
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
		if build.needsCompaction() {
			c.offerTinCompaction(build)
		}
	}
	if loaded && build.diskBacked() {
		c.tinPersistedLoads++
	}
	c.cacheTinBuildLocked(build)
	return build, nil
}

// deriveTinBuildLocked derives snap's build from base, recording a layered
// derivation that declined for size on base's file, so later generations
// skip every build over it. The caller holds tinMu.
func (c *Collection) deriveTinBuildLocked(
	snap *Snapshot,
	base *tinSnapshotBuild,
	paths []tinDefSpec,
) (*tinSnapshotBuild, bool, error) {
	build, incremental, err := buildTinSnapshotIncremental(snap, base, paths)
	if errors.Is(err, errTinLayeredTooLarge) {
		// Only a forward derivation's decline carries to later generations;
		// a stale snapshot's reverse diff says nothing about them.
		if g := snap.Generation(); g > base.generation && base.base != nil {
			base.base.declinedAt = g
		}
		c.tinLayeredDeclines++
		return nil, false, nil
	}
	return build, incremental, err
}

// tinBaseEpoch is the baseEpoch of an on-disk base holding generation's
// documents: above every heap build's 0, ordered by generation.
func tinBaseEpoch(generation uint64) uint64 {
	return generation + 1
}

// tinGenDist is the distance between two generations.
func tinGenDist(a, b uint64) uint64 {
	if a >= b {
		return a - b
	}
	return b - a
}

// touchTinBuildLocked marks build as just used: a query hit, a derivation
// base, or a fresh cache entry. The caller holds tinMu.
func (c *Collection) touchTinBuildLocked(build *tinSnapshotBuild) {
	c.tinUseClock++
	build.lastUse = c.tinUseClock
}

// cacheTinBuildLocked caches build under its generation and evicts down to
// maxDurableTinCacheGenerations, least recently used first. The build just
// cached and the build on the newest on-disk base (the one later
// derivations prefer) are never evicted here, so a reader still querying an
// older snapshot, whose build only a full scan produces, keeps it while it
// is in use. Each entry holds one build reference: caching acquires it, and
// replacement and eviction release it, so an evicted build's base file
// closes as soon as no snapshot, save, or compaction still holds it. The
// caller holds tinMu and a reference to build.
func (c *Collection) cacheTinBuildLocked(build *tinSnapshotBuild) {
	if c.tinBuilds == nil {
		c.tinBuilds = make(map[uint64]*tinSnapshotBuild)
	}
	keep := build.generation
	if old := c.tinBuilds[keep]; old != build {
		if !build.acquire() {
			panic("vibedb: caching a released tin build")
		}
		if old != nil {
			old.release()
		}
	}
	c.tinBuilds[keep] = build
	c.touchTinBuildLocked(build)
	var preferred *tinSnapshotBuild
	for _, b := range c.tinBuilds {
		if b.baseEpoch > 0 && (preferred == nil || b.baseEpoch > preferred.baseEpoch ||
			(b.baseEpoch == preferred.baseEpoch && b.lastUse > preferred.lastUse)) {
			preferred = b
		}
	}
	for len(c.tinBuilds) > maxDurableTinCacheGenerations {
		var victim *tinSnapshotBuild
		for gen, b := range c.tinBuilds {
			if gen == keep || b == preferred {
				continue
			}
			if victim == nil || b.lastUse < victim.lastUse {
				victim = b
			}
		}
		if victim == nil {
			break
		}
		delete(c.tinBuilds, victim.generation)
		victim.release()
	}
}

// releaseTinCacheLocked empties the cache, releasing every entry's
// reference. The caller holds tinMu.
func (c *Collection) releaseTinCacheLocked() {
	for _, b := range c.tinBuilds {
		b.release()
	}
	c.tinBuilds = nil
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
	build := sealTinBuild(&tinSnapshotBuild{
		generation: snap.Generation(),
		indexes:    make(map[string]*tin.Index, len(paths)),
		paths:      paths,
	}, nil)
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
	var mem nodemem.Reservation
	var memMark int64
	mem.Begin(nodemem.Installed())
	defer mem.Release()
	var workedBytes int64
	if mem.Active() && len(paths) > 0 && snap.Len() > 0 {
		workedBytes = int64(snap.Len()) * 32
		if err := mem.RaiseOwned(&memMark, workedBytes); err != nil {
			return nil, err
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
		if mem.Active() {
			workedBytes += int64(len(key) + len(value) + 64)
			if err := mem.RaiseOwned(&memMark, workedBytes); err != nil {
				return err
			}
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
// PageRef changed (or buckets added/removed) are read and re-indexed. A
// disk-backed base (a sidecar reader or a layered build) derives a layered
// build: postings stay on disk, every row of a changed leaf is tombstoned
// in the base and re-added to the delta under its ordinal, and nothing
// hydrates. A heap base shares its untouched sealed posting lists through
// tin.Index.Clone.
//
// Soundness: router.Generation() must equal snap.Generation() both before
// collecting routes and after reading every changed leaf. Any concurrent
// router advance, overflow value, leaf read error, bulk change (>50% leaves),
// or ordinal bloat declines cleanly with (nil, false, nil) so the caller
// falls back to a full rooted RangeRaw scan; a layered delta past
// tinLayeredDeclineRows declines with errTinLayeredTooLarge, which the
// caller records against base (deriveTinBuildLocked).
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
	if base.numOrdinals() > 2*base.liveRows+1024 {
		return nil, false, nil
	}
	diff, ok := diffTinLeaves(snap, base)
	if !ok {
		return nil, false, nil
	}
	generation := snap.Generation()
	if len(diff.changedRoutes) == 0 && len(diff.removedBuckets) == 0 {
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
		file, ok := shareTinBase(base)
		if !ok {
			return nil, false, nil
		}
		return sealTinBuild(&tinSnapshotBuild{
			generation:   generation,
			indexes:      indexesCopy,
			readers:      base.readers,
			layers:       base.layers,
			dead:         base.dead,
			baseEpoch:    base.baseEpoch,
			keys:         base.keys,
			keyOverrides: base.keyOverrides,
			keyAppended:  base.keyAppended,
			slots:        base.slots,
			paths:        paths,
			keyToOrdinal: base.keyToOrdinal,
			leafRefs:     base.leafRefs,
			bucketKeys:   base.bucketKeys,
			liveRows:     base.liveRows,
			sharesBase:   true,
		}, file), true, nil
	}
	if base.diskBacked() {
		return applyTinDiffLayered(base, paths, generation, diff)
	}
	return applyTinDiffHeap(base, paths, generation, diff)
}

// tinUpdatedRow is one live row of a changed leaf.
type tinUpdatedRow struct {
	key   []byte
	value []byte
	slot  TinSlotHit
}

// tinLeafDiff is one generation boundary's primary leaf diff: the routes
// whose PageRef changed, the buckets that vanished, every live row of the
// changed leaves, and the new per-bucket key sets.
type tinLeafDiff struct {
	curLeafRefs    map[storeio.BucketID]storeio.PageRef
	changedRoutes  []storeio.ResidentPrimaryRoute
	removedBuckets []storeio.BucketID
	updatedRows    []tinUpdatedRow
	newKeySet      map[string]struct{}
	newBucketKeys  map[storeio.BucketID][][]byte
}

// diffTinLeaves collects snap's leaf diff against base, reading only the
// changed leaves; ok is false for every decline the caller must answer
// with a full scan.
func diffTinLeaves(snap *Snapshot, base *tinSnapshotBuild) (*tinLeafDiff, bool) {
	router := snap.primaryRouter
	generation := snap.Generation()
	if router == nil || router.Generation() != generation {
		return nil, false
	}
	nLeaves := router.Len()
	diff := &tinLeafDiff{curLeafRefs: make(map[storeio.BucketID]storeio.PageRef, nLeaves)}
	for rank := 0; rank < nLeaves; rank++ {
		route, ok := router.RouteAtRank(rank)
		if !ok {
			return nil, false
		}
		diff.curLeafRefs[route.Bucket] = route.Ref
		if prevRef, existed := base.leafRefs[route.Bucket]; !existed || prevRef != route.Ref {
			diff.changedRoutes = append(diff.changedRoutes, route)
		}
	}
	for bucket := range base.leafRefs {
		if _, exists := diff.curLeafRefs[bucket]; !exists {
			diff.removedBuckets = append(diff.removedBuckets, bucket)
		}
	}
	if router.Generation() != generation {
		return nil, false
	}
	if len(diff.changedRoutes) == 0 && len(diff.removedBuckets) == 0 {
		return diff, true
	}
	if nLeaves > 2 && len(diff.changedRoutes)+len(diff.removedBuckets) > nLeaves/2 {
		return nil, false
	}
	diff.newKeySet = make(map[string]struct{}, len(diff.changedRoutes)*32)
	diff.newBucketKeys = make(map[storeio.BucketID][][]byte, len(diff.changedRoutes))
	var (
		c        = snap.collection
		state    = snap.state
		bounds   = c.primaryLeafBounds(state)
		scratch  []byte
		declined bool
	)
	for _, route := range diff.changedRoutes {
		lease, err := router.AcquireLeaf(c.cache, route)
		if err != nil {
			return nil, false
		}
		bucket := uint32(route.Bucket)
		var bKeys [][]byte
		scratch, err = storeio.VisitPrimaryLeafPostingRows(
			lease.Page(), state.root.StoreID, route.Bucket, bounds, scratch,
			func(slot uint8, key, value []byte, overflow bool) error {
				var valCopy []byte
				if overflow {
					var ovErr error
					valCopy, ovErr = c.appendPrimaryOverflowValue(
						nil, storeio.DecodePrimaryOverflowRef(value), bounds,
					)
					if ovErr != nil {
						declined = true
						return errTinSlotSkew
					}
				} else {
					valCopy = append([]byte(nil), value...)
				}
				keyCopy := append([]byte(nil), key...)
				bKeys = append(bKeys, keyCopy)
				diff.newKeySet[string(keyCopy)] = struct{}{}
				diff.updatedRows = append(diff.updatedRows, tinUpdatedRow{
					key:   keyCopy,
					value: valCopy,
					slot:  TinSlotHit{Chunk: bucket<<2 | uint32(slot>>6), Bit: slot & 63},
				})
				return nil
			},
		)
		lease.Release()
		if err != nil || declined {
			return nil, false
		}
		diff.newBucketKeys[route.Bucket] = bKeys
	}
	if router.Generation() != generation {
		return nil, false
	}
	return diff, true
}

// tinOrdinalTable is a derivation's copy-on-write view of the ordinal metadata:
// baseKeys and baseSlots are shared read-only with the ancestor build, while
// sparse modifications and appends live in per-derivation overlay tables (O(delta)).
type tinOrdinalTable struct {
	baseKeys      [][]byte
	keyOverrides  map[uint64][]byte
	keyAppended   [][]byte
	baseSlots     []TinSlotHit
	slotOverrides map[uint64]TinSlotHit
	slotAppended  []TinSlotHit
	keyToOrdinal  map[string]uint64
	bucketKeys    map[storeio.BucketID][][]byte
	liveRows      int
}

// copyTinOrdinals creates a COW derivation table sharing base's immutable key
// and slot arrays without copying O(N) slices.
func copyTinOrdinals(base *tinSnapshotBuild, extra int) *tinOrdinalTable {
	t := &tinOrdinalTable{
		baseKeys:      base.keys,
		baseSlots:     base.slots.slots,
		keyToOrdinal:  make(map[string]uint64, len(base.keyToOrdinal)+extra),
		bucketKeys:    make(map[storeio.BucketID][][]byte, len(base.bucketKeys)),
		liveRows:      base.liveRows,
	}
	if len(base.keyOverrides) > 0 {
		t.keyOverrides = make(map[uint64][]byte, len(base.keyOverrides))
		for ord, k := range base.keyOverrides {
			t.keyOverrides[ord] = k
		}
	}
	if len(base.keyAppended) > 0 || extra > 0 {
		t.keyAppended = make([][]byte, len(base.keyAppended), len(base.keyAppended)+extra)
		copy(t.keyAppended, base.keyAppended)
	}
	if len(base.slots.overrides) > 0 {
		t.slotOverrides = make(map[uint64]TinSlotHit, len(base.slots.overrides))
		for ord, hit := range base.slots.overrides {
			t.slotOverrides[ord] = hit
		}
	}
	if len(base.slots.appended) > 0 || extra > 0 {
		t.slotAppended = make([]TinSlotHit, len(base.slots.appended), len(base.slots.appended)+extra)
		copy(t.slotAppended, base.slots.appended)
	}
	for k, ord := range base.keyToOrdinal {
		t.keyToOrdinal[k] = ord
	}
	for b, ks := range base.bucketKeys {
		t.bucketKeys[b] = ks
	}
	return t
}

func (t *tinOrdinalTable) numOrdinals() int {
	return len(t.baseKeys) + len(t.keyAppended)
}

func (t *tinOrdinalTable) slotMap() *tinSlotMap {
	return &tinSlotMap{
		slots:     t.baseSlots,
		overrides: t.slotOverrides,
		appended:  t.slotAppended,
		rows:      t.liveRows,
	}
}

// applyKeys walks the diff's key changes over t: every key of a removed or
// changed bucket that did not relocate into another changed bucket is
// removed (kill releases its postings), each changed bucket takes its new
// key set, and every live row of a changed leaf is upserted — an existing
// key keeps its ordinal and moves to its new slot, a new key appends one.
// upsert receives the row with its ordinal and whether the ordinal held a
// document before.
func (t *tinOrdinalTable) applyKeys(
	base *tinSnapshotBuild,
	diff *tinLeafDiff,
	kill func(ord uint64),
	upsert func(row *tinUpdatedRow, ord uint64, existed bool) error,
) error {
	baseLen := uint64(len(t.baseKeys))
	removeKey := func(k []byte) {
		ks := string(k)
		if _, stillPresent := diff.newKeySet[ks]; stillPresent {
			return
		}
		ord, ok := t.keyToOrdinal[ks]
		if !ok {
			return
		}
		delete(t.keyToOrdinal, ks)
		if ord < baseLen {
			if t.keyOverrides == nil {
				t.keyOverrides = make(map[uint64][]byte)
			}
			t.keyOverrides[ord] = nil
		} else if idx := ord - baseLen; idx < uint64(len(t.keyAppended)) {
			t.keyAppended[idx] = nil
		}
		t.liveRows--
		kill(ord)
	}
	for _, bucket := range diff.removedBuckets {
		for _, k := range base.bucketKeys[bucket] {
			removeKey(k)
		}
		delete(t.bucketKeys, bucket)
	}
	for _, route := range diff.changedRoutes {
		for _, k := range base.bucketKeys[route.Bucket] {
			removeKey(k)
		}
		t.bucketKeys[route.Bucket] = diff.newBucketKeys[route.Bucket]
	}
	for i := range diff.updatedRows {
		row := &diff.updatedRows[i]
		ord, existed := t.keyToOrdinal[byteview.String(row.key)]
		if !existed {
			ord = uint64(t.numOrdinals())
			t.keyAppended = append(t.keyAppended, row.key)
			t.slotAppended = append(t.slotAppended, row.slot)
			t.keyToOrdinal[string(row.key)] = ord
			t.liveRows++
		} else {
			if ord < baseLen {
				if t.slotOverrides == nil {
					t.slotOverrides = make(map[uint64]TinSlotHit)
				}
				t.slotOverrides[ord] = row.slot
			} else if idx := ord - baseLen; idx < uint64(len(t.slotAppended)) {
				t.slotAppended[idx] = row.slot
			}
		}
		if err := upsert(row, ord, existed); err != nil {
			return err
		}
	}
	return nil
}

// rowTexts resolves one row's text per declared path (ok false where the
// path is absent or not text), the shared tin row contract.
func (p *tinRowParser) rowTexts(paths []tinDefSpec, value []byte, fn func(i int, text string, ok bool)) error {
	doc, err := p.parse(value)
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
		if found {
			if text, ok := p.nodeText(cell); ok {
				fn(i, text, true)
				continue
			}
		}
		fn(i, "", false)
	}
	return nil
}

// applyTinDiffHeap derives a heap build: base's indexes cloned (sharing
// every untouched sealed list), vanished keys removed, changed rows
// re-added.
func applyTinDiffHeap(
	base *tinSnapshotBuild,
	paths []tinDefSpec,
	generation uint64,
	diff *tinLeafDiff,
) (*tinSnapshotBuild, bool, error) {
	idxSlice := make([]*tin.Index, len(paths))
	indexes := make(map[string]*tin.Index, len(paths))
	for i, p := range paths {
		prevIx, err := base.ensureIndex(p.name)
		if err != nil || prevIx == nil {
			return nil, false, nil
		}
		idxSlice[i] = prevIx.Clone()
		indexes[p.name] = idxSlice[i]
	}
	t := copyTinOrdinals(base, len(diff.updatedRows))
	var parser tinRowParser
	err := t.applyKeys(base, diff,
		func(ord uint64) {
			for _, ix := range idxSlice {
				ix.Remove(tin.DocID(ord))
			}
		},
		func(row *tinUpdatedRow, ord uint64, existed bool) error {
			docID := tin.DocID(ord)
			return parser.rowTexts(paths, row.value, func(i int, text string, ok bool) {
				if ok {
					idxSlice[i].Add(docID, text)
				} else if existed {
					idxSlice[i].Remove(docID)
				}
			})
		},
	)
	if err != nil {
		return nil, false, err
	}
	for _, ix := range idxSlice {
		ix.Seal()
	}
	return sealTinBuild(&tinSnapshotBuild{
		generation:   generation,
		indexes:      indexes,
		keys:         t.baseKeys,
		keyOverrides: t.keyOverrides,
		keyAppended:  t.keyAppended,
		slots:        t.slotMap(),
		paths:        paths,
		keyToOrdinal: t.keyToOrdinal,
		leafRefs:     diff.curLeafRefs,
		bucketKeys:   t.bucketKeys,
		liveRows:     t.liveRows,
	}, nil), true, nil
}

// Layered derivation bounds. A delta folds back onto disk two ways: every
// durable save rewrites the sidecar by streaming base minus dead plus delta
// (store_file_tin_persist.go), and past tinLayeredCompactRows a background
// compaction does the same into a private scratch base without waiting for
// durability (store_file_tin_compact.go). One single-row write re-indexes
// its whole leaf (up to 256 rows), so the floor admits about sixteen
// rewritten leaves before any proportional bound applies, and the
// proportional bound keeps the dead fraction of a large base near one
// eighth, where tombstone filtering and the df intersection stay cheap.
const (
	// tinLayeredCompactFloor and tinLayeredCompactDivisor set the
	// compaction trigger: delta plus dead rows past
	// max(floor, base documents / divisor).
	tinLayeredCompactFloor   = 4096
	tinLayeredCompactDivisor = 8
	// tinLayeredDeclineFactor bounds derivation itself: past this multiple
	// of the trigger (compaction fell behind the writes) the delta costs
	// about what the full index does, so derivation declines to the full
	// scan, whose heap build the next save or compaction folds back.
	tinLayeredDeclineFactor = 4
)

// errTinLayeredTooLarge declines a layered derivation whose delta plus dead
// rows passed tinLayeredDeclineRows.
var errTinLayeredTooLarge = errors.New("vibedb: tin layered derivation past its decline bound")

// tinLayeredCompactRows is the delta-plus-dead row count past which a
// layered build over a base of baseDocs documents is compacted.
func tinLayeredCompactRows(baseDocs int) int {
	if tinCompactRowsOverride > 0 {
		return tinCompactRowsOverride
	}
	return max(tinLayeredCompactFloor, baseDocs/tinLayeredCompactDivisor)
}

// tinCompactRowsOverride replaces the compaction trigger for tests that
// compact small corpora. Production leaves it zero.
var tinCompactRowsOverride int

// tinLayeredDeclineRows is the delta-plus-dead row count past which a
// layered derivation over a base of baseDocs documents declines.
func tinLayeredDeclineRows(baseDocs int) int {
	return tinLayeredDeclineFactor * tinLayeredCompactRows(baseDocs)
}

// needsCompaction reports a build compaction should fold onto disk: a
// layered build some index of which carries more delta and dead rows than
// its base's trigger, or a heap build (a full scan, a decline, or a heap
// derivation) holding more rows than the trigger's floor — its whole index
// is resident until a durable save, which the synchronous lane may not
// root before Close.
func (b *tinSnapshotBuild) needsCompaction() bool {
	// Only a build later derivations can use as a base is worth folding.
	if b.slots == nil || b.leafRefs == nil {
		return false
	}
	if !b.diskBacked() {
		return len(b.indexes) > 0 && b.liveRows > tinLayeredCompactRows(0)
	}
	for _, l := range b.layers {
		if l.DeltaDocs()+l.DeadDocs() > tinLayeredCompactRows(int(l.Base().Docs())) {
			return true
		}
	}
	return false
}

// compactionRows is the resident row count a compaction of b would fold:
// a heap build's live rows, or the largest delta plus dead rows of its
// layered indexes.
func (b *tinSnapshotBuild) compactionRows() int {
	if !b.diskBacked() {
		return b.liveRows
	}
	rows := 0
	for _, l := range b.layers {
		rows = max(rows, l.DeltaDocs()+l.DeadDocs())
	}
	return rows
}

// applyTinDiffLayered derives a layered build over base's on-disk postings:
// each index's view derives from base's (or wraps base's sidecar reader),
// all sharing one copy-on-write tombstone set. A vanished key, and every
// row of a changed leaf, kills its ordinal — the delta document is
// removed and a base document tombstoned — and a changed row with text is
// re-added to the delta under the same ordinal, so ordinals stay unique in
// the live view and a key in a changed leaf was necessarily in a changed
// or removed bucket of base (its old ordinal is found and killed there).
func applyTinDiffLayered(
	base *tinSnapshotBuild,
	paths []tinDefSpec,
	generation uint64,
	diff *tinLeafDiff,
) (*tinSnapshotBuild, bool, error) {
	dead := base.dead.Derive()
	lays := make([]*tin.Layered, len(paths))
	layers := make(map[string]*tin.Layered, len(paths))
	for i, p := range paths {
		parent := base.layers[p.name]
		if parent == nil {
			sr := base.readers[p.name]
			if sr == nil {
				return nil, false, nil
			}
			parent = tin.NewLayered(sr)
		}
		lays[i] = parent.Derive(dead)
		layers[p.name] = lays[i]
	}
	kill := func(ord uint64) {
		for _, l := range lays {
			l.Remove(tin.DocID(ord))
		}
		tin.TombstoneLayers(dead, lays, tin.DocID(ord))
	}
	t := copyTinOrdinals(base, len(diff.updatedRows))
	var parser tinRowParser
	err := t.applyKeys(base, diff, kill,
		func(row *tinUpdatedRow, ord uint64, existed bool) error {
			if existed {
				kill(ord)
			}
			docID := tin.DocID(ord)
			return parser.rowTexts(paths, row.value, func(i int, text string, ok bool) {
				if ok {
					lays[i].Add(docID, text)
				}
			})
		},
	)
	if err != nil {
		return nil, false, err
	}
	for _, l := range lays {
		if l.DeltaDocs()+l.DeadDocs() > tinLayeredDeclineRows(int(l.Base().Docs())) {
			return nil, false, errTinLayeredTooLarge
		}
	}
	for _, l := range lays {
		l.Freeze()
	}
	file, ok := shareTinBase(base)
	if !ok {
		return nil, false, nil
	}
	return sealTinBuild(&tinSnapshotBuild{
		generation:   generation,
		layers:       layers,
		dead:         dead,
		baseEpoch:    base.baseEpoch,
		keys:         t.baseKeys,
		keyOverrides: t.keyOverrides,
		keyAppended:  t.keyAppended,
		slots:        t.slotMap(),
		paths:        paths,
		keyToOrdinal: t.keyToOrdinal,
		leafRefs:     diff.curLeafRefs,
		bucketKeys:   t.bucketKeys,
		liveRows:     t.liveRows,
	}, file), true, nil
}

// TinSearch is the Go API for full-text search over one path: it resolves
// the tin index covering path in the snapshot's generation, parses tinql
// against that generation's index, and returns up to topK hits by BM25
// score. When backed by a streaming on-disk SealedReader, every query
// streams directly from disk via io.ReaderAt without hydrating postings
// into the Go heap. A missing index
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
	pin, name, err := c.tinPinForPath(snap, path)
	if err != nil {
		return nil, err
	}
	if !pin.enter() {
		return nil, ErrClosed
	}
	defer pin.release()
	build := pin.build
	// Every shape streams from a disk-backed build; a corrupt block fails
	// the search closed rather than hydrating around it.
	handle, err := build.handle(name, pin)
	if err != nil {
		return nil, err
	}
	q, err := handle.ParseTINQL(tinql)
	if err != nil {
		return nil, err
	}
	scored, err := handle.Score(q, topK, nil, nil)
	if err != nil {
		return nil, err
	}
	hits := make([]TinHit, 0, len(scored))
	for _, hit := range scored {
		if uint64(hit.Doc) >= uint64(build.numOrdinals()) {
			continue
		}
		key := build.keyAt(uint64(hit.Doc))
		if key == nil {
			continue
		}
		hits = append(hits, TinHit{
			Key: string(key), Score: hit.Score,
		})
	}
	return hits, nil
}
