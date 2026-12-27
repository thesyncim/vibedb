package durable

import (
	"bytes"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/nodemem"
	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/internal/tin"
	"github.com/thesyncim/vibedb/store"
	vibejson "github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/document"
	"github.com/thesyncim/vibejson/x/byteview"
)

// Generation-pinned full-text builds for durable tables.
//
// A tin build scans one snapshot generation once and indexes every declared
// tin path, so one scan serves every definition and every execution against
// that generation. Pinning the build to the generation makes reads
// unconditionally sound — the index and the documents it describes can never
// skew — at the price of a rebuild scan when the table changes between
// queries. Writes need no hooks at all: a write publishes a new generation,
// and the next query builds for it.
//
// DocIDs are dense per-build ordinals; the build carries the ordinal-to-key
// table beside the indexes so hits resolve without touching the snapshot.
// Builds are immutable after publication. A snapshot exposes exactly one
// build, pinned from its first full-text resolution until it closes
// (store_file_tin_ref.go); a TinBuild handle refuses every call after that.

// maxDurableTinCacheGenerations bounds generation-pinned tin builds retained
// by a table. A snapshot holds its own build reference, so eviction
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

// tinOrdinalDeleted marks a key in deltaKeyToOrdinal that existed in
// baseKeyToOrdinal and was deleted in a derived generation.
const tinOrdinalDeleted = ^uint64(0)

// tinLeafRefDelta records one bucket's leaf PageRef override (or deletion)
// in a derived generation's deltaLeafRefs overlay.
type tinLeafRefDelta struct {
	ref     storeio.PageRef
	deleted bool
}

type tinIndexEntry struct {
	name  string
	index *tin.Index
}

type tinPathSlot struct {
	index   *tin.Index
	reader  *tin.SealedReader
	section tinStreamSection
	hasSec  bool
	layer   *tin.Layered
}

func buildTinPathIndex(paths []tinDefSpec) *bytemap.Table[uint32] {
	if len(paths) == 0 {
		return nil
	}
	idx := bytemap.NewTable[uint32](len(paths))
	for i, p := range paths {
		idx.PutString(p.name, uint32(i))
	}
	return idx
}

type tinSnapshotBuild struct {
	generation   uint64
	pathIndex    *bytemap.Table[uint32]
	pathSlots    []tinPathSlot
	indexCount   int
	readerCount  int
	sectionCount int
	layerCount   int
	indexesRCU   atomic.Pointer[[]tinIndexEntry]
	dead         *tin.Tombstones
	// baseEpoch orders the on-disk base the build reads by the generation
	// that base represents (tinBaseEpoch; 0 for heap builds), whatever
	// order sidecar loads, save installs, and compaction installs finish
	// in: derivations prefer the newest base.
	baseEpoch     uint64
	materializeMu sync.Mutex
	// keys is the immutable base ordinal-to-key slab (shared COW across
	// derived generations); keyOverrides holds tombstoned base ordinals
	// and keyAppended holds newly appended ordinals >= keys.len().
	keys         tinKeySlab
	keyOverrides map[uint64]struct{}
	keyAppended  tinKeySlab
	slots        *tinSlotMap
	paths        []tinDefSpec
	// baseKeyToOrdinal, leafRefs, and baseBucketKeys are immutable base maps
	// shared read-only (COW) across derived generations; their delta* overlays
	// hold sparse O(delta) per-derivation modifications and tombstones.
	baseKeyToOrdinal  *bytemap.Table[uint64]
	deltaKeyToOrdinal *bytemap.Table[uint64]
	leafRefs          map[storeio.BucketID]storeio.PageRef
	deltaLeafRefs     map[storeio.BucketID]tinLeafRefDelta
	leafRefCount      int
	baseBucketKeys    map[storeio.BucketID][][]byte
	deltaBucketKeys   map[storeio.BucketID][][]byte
	liveRows          int
	// sharesBase marks a no-leaf-change build: every field is its base's
	// content under a new generation stamp.
	sharesBase bool
	// lastUse is the table's use clock at the build's latest cache
	// hit, derivation, or insertion; eviction drops the smallest. Guarded
	// by the table's tinMu.
	lastUse uint64
	// refs counts the build's holders and base is the file its readers
	// read (nil for a heap build); the last holder releases the file
	// (store_file_tin_ref.go).
	refs tinRefs
	base *tinBaseFile
}

func tinTableLen(tbl *bytemap.Table[uint64]) int {
	if tbl == nil {
		return 0
	}
	return tbl.Len()
}

func (b *tinSnapshotBuild) ordinalOf(key []byte) (uint64, bool) {
	if b == nil {
		return 0, false
	}
	if b.deltaKeyToOrdinal != nil {
		if ord, ok := b.deltaKeyToOrdinal.Get(key); ok {
			if ord == tinOrdinalDeleted {
				return 0, false
			}
			return ord, true
		}
	}
	if b.baseKeyToOrdinal == nil {
		return 0, false
	}
	return b.baseKeyToOrdinal.Get(key)
}

func (b *tinSnapshotBuild) bucketKeysAt(bucket storeio.BucketID) [][]byte {
	if b == nil {
		return nil
	}
	if b.deltaBucketKeys != nil {
		if ks, ok := b.deltaBucketKeys[bucket]; ok {
			return ks
		}
	}
	return b.baseBucketKeys[bucket]
}

func (b *tinSnapshotBuild) numLeafRefs() int {
	if b == nil {
		return 0
	}
	if b.deltaLeafRefs != nil {
		return b.leafRefCount
	}
	return len(b.leafRefs)
}

func (b *tinSnapshotBuild) leafRefAt(bucket storeio.BucketID) (storeio.PageRef, bool) {
	if b == nil {
		return storeio.PageRef{}, false
	}
	if b.deltaLeafRefs != nil {
		if d, ok := b.deltaLeafRefs[bucket]; ok {
			if d.deleted {
				return storeio.PageRef{}, false
			}
			return d.ref, true
		}
	}
	ref, ok := b.leafRefs[bucket]
	return ref, ok
}

func (b *tinSnapshotBuild) forEachLeafRef(fn func(storeio.BucketID, storeio.PageRef)) {
	if b == nil || b.leafRefs == nil {
		return
	}
	for bucket, ref := range b.leafRefs {
		if b.deltaLeafRefs != nil {
			if d, ok := b.deltaLeafRefs[bucket]; ok {
				if !d.deleted {
					fn(bucket, d.ref)
				}
				continue
			}
		}
		fn(bucket, ref)
	}
	for bucket, d := range b.deltaLeafRefs {
		if d.deleted {
			continue
		}
		if _, inBase := b.leafRefs[bucket]; !inBase {
			fn(bucket, d.ref)
		}
	}
}

func (b *tinSnapshotBuild) numOrdinals() int {
	if b == nil {
		return 0
	}
	return b.keys.len() + b.keyAppended.len()
}

func (b *tinSnapshotBuild) keyAt(ord uint64) []byte {
	if b == nil {
		return nil
	}
	baseLen := uint64(b.keys.len())
	if ord < baseLen {
		if b.keyOverrides != nil {
			if _, tomb := b.keyOverrides[ord]; tomb {
				return nil
			}
		}
		return b.keys.at(int(ord))
	}
	idx := ord - baseLen
	if idx >= uint64(b.keyAppended.len()) {
		return nil
	}
	return b.keyAppended.at(int(idx))
}

func (b *tinSnapshotBuild) flattenKeys() tinKeySlab {
	if b == nil {
		return tinKeySlab{}
	}
	if len(b.keyOverrides) == 0 && b.keyAppended.len() == 0 {
		return b.keys
	}
	n := b.numOrdinals()
	out := makeTinKeySlab(n, len(b.keys.arena)+len(b.keyAppended.arena))
	for i := 0; i < n; i++ {
		out.appendKey(b.keyAt(uint64(i)))
	}
	out.seal()
	return out
}

func (b *tinSnapshotBuild) pathSlotIndex(name string) (int, bool) {
	if b == nil || b.pathIndex == nil {
		return 0, false
	}
	idx, ok := b.pathIndex.GetString(name)
	if !ok || int(idx) >= len(b.pathSlots) {
		return 0, false
	}
	return int(idx), true
}

func (b *tinSnapshotBuild) indexAt(name string) *tin.Index {
	if idx, ok := b.pathSlotIndex(name); ok {
		return b.pathSlots[idx].index
	}
	return nil
}

func (b *tinSnapshotBuild) readerSectionAt(name string) (tinStreamSection, bool) {
	if idx, ok := b.pathSlotIndex(name); ok && b.pathSlots[idx].hasSec {
		return b.pathSlots[idx].section, true
	}
	return tinStreamSection{}, false
}

func (b *tinSnapshotBuild) layerAt(name string) *tin.Layered {
	if idx, ok := b.pathSlotIndex(name); ok {
		return b.pathSlots[idx].layer
	}
	return nil
}

// diskBacked reports a build whose postings live on disk: derivations from
// it stay layered and never hydrate.
func (b *tinSnapshotBuild) diskBacked() bool {
	return b.readerCount > 0 || b.layerCount > 0
}

// ensureIndex returns the in-memory *tin.Index for name, lazily materializing
// it from the on-disk postings if the build is disk-backed and has not yet
// hydrated them into Go heap. Only the explicit *tin.Index API
// (TinIndex, TinIndexForPath) asks for it; queries and derivations read the
// disk-backed views directly.
func (b *tinSnapshotBuild) publishIndexesRCULocked() {
	if b.indexCount == 0 {
		return
	}
	entries := make([]tinIndexEntry, 0, b.indexCount)
	for i := range b.pathSlots {
		if ix := b.pathSlots[i].index; ix != nil && i < len(b.paths) {
			entries = append(entries, tinIndexEntry{name: b.paths[i].name, index: ix})
		}
	}
	b.indexesRCU.Store(&entries)
}

func (b *tinSnapshotBuild) ensureIndex(name string) (*tin.Index, error) {
	if b == nil {
		return nil, store.ErrIndexNotFound
	}
	if entries := b.indexesRCU.Load(); entries != nil {
		for _, e := range *entries {
			if e.name == name {
				return e.index, nil
			}
		}
	}
	idx, ok := b.pathSlotIndex(name)
	if !ok {
		return nil, store.ErrIndexNotFound
	}
	b.materializeMu.Lock()
	defer b.materializeMu.Unlock()
	slot := &b.pathSlots[idx]
	if slot.index != nil {
		b.publishIndexesRCULocked()
		return slot.index, nil
	}
	sr := slot.reader
	if l := slot.layer; l != nil {
		// A layered view hydrates through its merged stream: the same
		// documents under the same ordinals, materialized once. Skip the
		// full-buffer CRC scan since WriteLayeredStream just produced buf
		// in-process and MaterializeIndex verifies every block's payloadCRC.
		var buf bytes.Buffer
		if _, err := tin.WriteLayeredStream(l, nil, &buf); err != nil {
			return nil, err
		}
		merged, err := tin.OpenSealedAtWithOptions(
			bytes.NewReader(buf.Bytes()),
			int64(buf.Len()),
			tin.OpenSealedOptions{SkipFileCRC: true},
		)
		if err != nil {
			return nil, err
		}
		sr = merged
	}
	if sr == nil {
		return nil, store.ErrIndexNotFound
	}
	ix, err := sr.MaterializeIndex()
	if err != nil {
		return nil, err
	}
	slot.index = ix
	b.indexCount++
	b.publishIndexesRCULocked()
	return ix, nil
}

// TinHit is one ranked full-text hit: the document key and its BM25 score.
// Hits arrive in index order: descending score, ties by document identity.
type TinHit struct {
	Key   string
	Score float64
}

// TinIndexForPath resolves through the snapshot's owning table. It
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
func (c *Table) TinIndex(snap *Snapshot, name string) (*tin.Index, error) {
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
func (c *Table) TinIndexForPath(snap *Snapshot, path string) (*tin.Index, error) {
	pin, name, err := c.tinPinForPath(snap, path)
	if err != nil {
		return nil, err
	}
	return pin.materialize(name)
}

// materialize returns the pinned build's heap index for name, holding the
// pin while a disk-backed build reads its base.
func (p *tinSnapshotPin) materialize(name string) (*tin.Index, error) {
	stripe, ok := p.enterStripe()
	if !ok {
		return nil, ErrClosed
	}
	defer p.releaseStripe(stripe)
	return p.build.ensureIndex(name)
}

// tinPinForPath resolves the definition covering path to its catalog name
// and returns the snapshot's pinned build with it.
func (c *Table) tinPinForPath(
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

// tinBuildLocked returns the snapshot generation's build with one reference
// for the caller, maintaining postings incrementally from the closest cached
// generation's leaf diff when eligible and falling back to a full generation
// scan otherwise. Definitions come from the snapshot's pinned catalog, so an
// online index change between the snapshot and the build cannot smuggle a
// foreign declaration in. The caller holds tinMu.
func (c *Table) tinBuildLocked(snap *Snapshot) (*tinSnapshotBuild, error) {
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
func (c *Table) deriveTinBuildLocked(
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
func (c *Table) touchTinBuildLocked(build *tinSnapshotBuild) {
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
func (c *Table) cacheTinBuildLocked(build *tinSnapshotBuild) {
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
func (c *Table) releaseTinCacheLocked() {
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

// tinRowParser reads the indexed text of one row at a time. typed is the binary
// row layout of the table, nil when it stores only JSON. The zero value reads
// JSON rows.
type tinRowParser struct {
	entries []vibejson.IndexEntry
	textBuf []byte
	typed   *TypedTupleSchema
	// cols holds the binary column of each path in colPaths, -1 when absent.
	cols     []int
	colPaths []tinDefSpec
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

// typedText returns the text of column col of a binary row without copying it.
// ok is false for an absent, NULL or non-text column. The layouts SQL tables
// use hold every string, UUIDs included, as text.
func (p *tinRowParser) typedText(value []byte, col int) (string, bool, error) {
	if p.typed == nil {
		return "", false, fmt.Errorf("%w: binary row in a table without a binary layout", ErrTypedTupleSchema)
	}
	if col < 0 || p.typed.cols[col].kind != TypedColText {
		return "", false, nil
	}
	text, null, err := ReadTypedText(p.typed, value, col)
	return byteview.String(text), err == nil && !null, err
}

func (p *tinRowParser) bindColumns(paths []tinDefSpec) {
	if len(p.colPaths) == len(paths) && (len(paths) == 0 || &p.colPaths[0] == &paths[0]) {
		return
	}
	p.colPaths, p.cols = paths, p.cols[:0]
	for _, path := range paths {
		p.cols = append(p.cols, p.typed.pathColumn(path.path))
	}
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
	pathSlots := make([]tinPathSlot, len(paths))
	build := sealTinBuild(&tinSnapshotBuild{
		generation: snap.Generation(),
		pathIndex:  buildTinPathIndex(paths),
		pathSlots:  pathSlots,
		indexCount: len(paths),
		paths:      paths,
	}, nil)
	idxSlice := make([]*tin.Index, len(paths))
	for i := range paths {
		ix := tin.NewIndex()
		pathSlots[i].index = ix
		idxSlice[i] = ix
	}
	if len(paths) > 0 {
		if n := snap.Len(); n > 0 {
			build.keys = makeTinKeySlab(int(n), int(n)*16)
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
	parser := tinRowParser{typed: snap.TypedTupleSchema()}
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
		build.keys.appendKey(key)
		return parser.rowTexts(paths, value, func(i int, text string, ok bool) {
			if ok {
				idxSlice[i].Add(docID, text)
			}
		})
	})
	if err != nil {
		return nil, err
	}
	build.keys.seal()
	// Builds are immutable after publication, so seal every index now: the
	// scan above is the list's only mutation, and all generation-pinned
	// queries read packed postings from here on.
	for _, ix := range idxSlice {
		ix.Seal()
	}
	// The slot map joins the leaf walk against the indexed keys and only
	// publishes when the join proves itself exact.
	build.slots, build.baseKeyToOrdinal, build.leafRefs, build.baseBucketKeys =
		joinTinSlotsWithLeaves(build.keys, snap)
	build.leafRefCount = len(build.leafRefs)
	build.liveRows = build.keys.len()
	return build, nil
}

// rowTexts resolves one row's text per declared path (ok false where the
// path is absent or not text), the shared tin row contract.
func (p *tinRowParser) rowTexts(paths []tinDefSpec, value []byte, fn func(i int, text string, ok bool)) error {
	if IsTypedTuple(value) {
		p.bindColumns(paths)
		for i := range paths {
			text, ok, err := p.typedText(value, p.cols[i])
			if err != nil {
				return fmt.Errorf("vibedb: tin build reads row: %w", err)
			}
			fn(i, text, ok)
		}
		return nil
	}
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

// TinSearch is the Go API for full-text search over one path: it resolves
// the tin index covering path in the snapshot's generation, parses tinql
// against that generation's index, and returns up to topK hits by BM25
// score. When backed by a streaming on-disk SealedReader, every query
// streams directly from disk via io.ReaderAt without hydrating postings
// into the Go heap. A missing index
// reports store.ErrIndexNotFound and an invalid query reports its TINQL parse
// error; topK <= 0 returns no hits.
func (c *Table) TinSearch(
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
	stripe, ok := pin.enterStripe()
	if !ok {
		return nil, ErrClosed
	}
	defer pin.releaseStripe(stripe)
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
