package store

import (
	"errors"
	"fmt"
	"math/bits"
	"slices"
	"strings"
)

// IndexKind names an online secondary-index family.
type IndexKind uint8

const (
	// IndexExact is a declared single-column or compound scalar index.
	// Create it with [Table.CreateIndex]. Its physical directory maps one
	// order-sensitive typed fingerprint to persistent stable-slot bitmaps;
	// hashes only prune and every returned row is verified exactly.
	IndexExact IndexKind = iota + 1
	// IndexTin is a full-text index over one text path, maintained as a
	// positional inverted index with TINQL evaluation and BM25 scoring (see
	// internal/tin). Exactly one path is indexed; UNIQUE is refused.
	IndexTin
)

// IndexState is an online index's publication state.
type IndexState uint8

const (
	// IndexBuilding means exact scan fallback is still required for some
	// live chunks.
	IndexBuilding IndexState = iota + 1
	// IndexReady means every live chunk has physical coverage.
	IndexReady
)

// IndexInfo is immutable index metadata published with a Snapshot.
// During Building, covered chunks already carry the index and uncovered
// chunks remain exact through scan fallback. Ready means every current chunk
// was covered; later writes dual-maintain it before publication.
type IndexInfo struct {
	// Name is the caller-assigned logical index name.
	Name string
	// Kind identifies the shared physical index family.
	Kind IndexKind
	// Columns contains the indexed RFC 6901 paths in compound-key order.
	Columns     [MaxIndexColumns]string
	ColumnCount uint8
	// Unique reports that this logical alias carries a uniqueness constraint.
	Unique bool
	// State is Building until CoveredChunks equals TotalChunks.
	State IndexState
	// CoveredChunks is the count eligible for the physical accelerated path.
	CoveredChunks uint32
	// TotalChunks is the number of live chunks in this publication.
	TotalChunks uint32
}

var (
	// ErrIndexExists reports a CreateIndex name collision.
	ErrIndexExists = errors.New("vibedb: table index already exists")
	// ErrIndexNotFound reports an unknown index name.
	ErrIndexNotFound = errors.New("vibedb: table index not found")
)

type storeIndexBuild struct {
	info     IndexInfo
	coverage storeCoverage
	scan     storeChunkVector
	cursor   uint64
	all      bool
	exact    *ExactIndex
	root     *storeIndexPostingNode
	base     *storePackedIndex
	dirty    storeIndexMaskVector
	visit    uint32
	refs     uint32
}

func storeExactIndexEqual(a, b *ExactIndex) bool {
	if a == nil || b == nil || a.N != b.N {
		return false
	}
	for i := 0; i < int(a.N); i++ {
		if a.Specs[i] != b.Specs[i] {
			return false
		}
	}
	return true
}

func (c *Table) indexLookupLocked(name string) (*storeIndexBuild, bool) {
	idx, ok := c.indexByName.GetString(name)
	if !ok {
		return nil, false
	}
	return c.indexes[idx], true
}

func (c *Table) indexByNameLocked(name string) *storeIndexBuild {
	b, _ := c.indexLookupLocked(name)
	return b
}

func (c *Table) putIndexLocked(name string, b *storeIndexBuild) {
	if idx, ok := c.indexByName.GetString(name); ok {
		c.indexes[idx] = b
		c.indexNames[idx] = name
		return
	}
	c.indexByName.PutString(name, uint32(len(c.indexes)))
	c.indexes = append(c.indexes, b)
	c.indexNames = append(c.indexNames, name)
}

func (c *Table) deleteIndexLocked(name string) (*storeIndexBuild, bool) {
	idx, ok := c.indexByName.DeleteString(name)
	if !ok {
		return nil, false
	}
	b := c.indexes[idx]
	last := len(c.indexes) - 1
	if int(idx) != last {
		moved := c.indexes[last]
		movedName := c.indexNames[last]
		c.indexes[idx] = moved
		c.indexNames[idx] = movedName
		c.indexByName.PutString(movedName, idx)
	}
	c.indexes[last] = nil
	c.indexes = c.indexes[:last]
	c.indexNames[last] = ""
	c.indexNames = c.indexNames[:last]
	return b, true
}

func (c *Table) equivalentExactIndexLocked(exact *ExactIndex) *storeIndexBuild {
	for _, existing := range c.indexes {
		if storeExactIndexEqual(existing.exact, exact) {
			return existing
		}
	}
	return nil
}

func storeLogicalIndexInfo(name string, b *storeIndexBuild) IndexInfo {
	info := b.info
	info.Name = name
	return info
}

func (c *Table) nextExactIndexVisitLocked() uint32 {
	c.indexVisit++
	if c.indexVisit != 0 {
		return c.indexVisit
	}
	for _, b := range c.indexes {
		b.visit = 0
	}
	c.indexVisit = 1
	return c.indexVisit
}

// CreateIndex atomically publishes a path-specific exact scalar index. A
// single path indexes one column; multiple paths form an order-sensitive
// compound key. Existing chunks are processed by BackfillIndex while every
// later write dual-maintains the definition before publication. Until Ready,
// probes use an exact scan fallback.
func (c *Table) CreateIndex(def IndexDefinition) (IndexInfo, error) {
	if def.Kind == IndexTin {
		if def.Unique {
			return IndexInfo{}, fmt.Errorf(
				"%w: in-memory tables do not enforce unique indexes",
				ErrIndexDefinition,
			)
		}
		c.mu.Lock()
		defer c.mu.Unlock()
		return c.createTinIndexLocked(def)
	}
	if def.Unique {
		return IndexInfo{}, fmt.Errorf(
			"%w: in-memory tables do not enforce unique indexes",
			ErrIndexDefinition,
		)
	}
	exact, err := CompileExactIndex(def)
	if err != nil {
		return IndexInfo{}, err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	state, err := c.initLocked()
	if err != nil {
		return IndexInfo{}, err
	}
	if c.indexByName.HasString(def.Name) {
		return IndexInfo{}, ErrIndexExists
	}
	if c.tinDefByName.HasString(def.Name) {
		return IndexInfo{}, ErrIndexExists
	}
	name := strings.Clone(def.Name)
	if shared := c.equivalentExactIndexLocked(exact); shared != nil {
		shared.refs++
		c.exactAliases++
		c.putIndexLocked(name, shared)
		next := *state
		next.Generation++
		next.Indexes = c.indexInfosLocked()
		next.secondary = c.indexSnapshotsLocked()
		c.state.Store(&next)
		return storeLogicalIndexInfo(name, shared), nil
	}
	exact.seed = state.seed
	b := &storeIndexBuild{exact: exact, refs: 1, info: IndexInfo{
		Name:        name,
		Kind:        IndexExact,
		State:       IndexBuilding,
		TotalChunks: state.ChunkCount,
	}, scan: state.Chunks}
	b.info.ColumnCount = exact.N
	copy(b.info.Columns[:], exact.Specs[:exact.N])
	b.updateState()
	c.putIndexLocked(name, b)
	next := *state
	next.Generation++
	next.Indexes = c.indexInfosLocked()
	next.secondary = c.indexSnapshotsLocked()
	c.state.Store(&next)
	return storeLogicalIndexInfo(name, b), nil
}

// BackfillIndex examines and rebuilds at most maxChunks chunks from the
// definition's immutable start snapshot, then publishes changed coverage
// atomically. maxChunks <= 0 means all remaining chunks. The resumable radix
// cursor skips deleted subtrees without scanning integer ids. Writes that
// touched a chunk after AddIndex already marked it covered and need no rebuild.
func (c *Table) BackfillIndex(name string, maxChunks int) (IndexInfo, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if tdef, ok := c.tinDefLookupLocked(name); ok {
		// Warm the sidecar for the current state; queries build lazily
		// anyway, so backfill is an eager cache fill, never a requirement.
		if state := c.state.Load(); state != nil {
			ix, err := buildTinIndex(state, tdef)
			if err != nil {
				return IndexInfo{}, err
			}
			if c.tinCache == nil {
				c.tinCache = make(map[*State]*tinStateCache)
			}
			entry := c.tinCache[state]
			if entry == nil {
				entry = newTinStateCache()
				c.tinCache[state] = entry
			}
			entry.put(name, tinCacheEntry{path: tdef.path, index: ix})
			c.tinFullBuilds++
		}
		return tinIndexInfo(tdef), nil
	}
	b := c.indexByNameLocked(name)
	if b == nil {
		return IndexInfo{}, ErrIndexNotFound
	}
	state := c.state.Load()
	if b.info.State == IndexReady || state == nil {
		return storeLogicalIndexInfo(name, b), nil
	}
	examined := 0
	changed := false
	bulkRoot := b.root
	var bulk storeIndexBulkMap
	for maxChunks <= 0 || examined < maxChunks {
		id, _, ok := b.scan.next(b.cursor)
		if !ok {
			break
		}
		b.cursor = uint64(id) + 1
		examined++
		if b.has(id) {
			continue
		}
		chunk := state.Chunks.Get(id)
		if chunk == nil {
			continue
		}
		var storage [MaxChunkDocuments]storeIndexHashMask
		entries := storeIndexCollectChunk(storage[:0], b.exact, chunk)
		if len(entries) != 0 {
			if len(bulk.nodes) == 0 {
				est := len(entries)
				if maxChunks <= 0 && b.info.TotalChunks > b.info.CoveredChunks {
					rem := int(b.info.TotalChunks - b.info.CoveredChunks)
					if rem > 1 {
						est = min(len(entries)*rem, 1<<20)
					}
				} else if maxChunks > 1 {
					est = min(len(entries)*maxChunks, 1<<20)
				}
				bulk.reserve(est)
			}
			for _, entry := range entries {
				bulk.add(entry.hash, id, entry.mask)
			}
		}
		b.mark(id)
		changed = true
	}
	if b.base == nil && b.info.CoveredChunks == b.info.TotalChunks {
		var (
			base *storePackedIndex
			err  error
		)
		if bulkRoot == nil && len(bulk.groups) != 0 {
			base, err = newStorePackedIndexFromBulk(&bulk)
			if err != nil {
				// Keep the complete heap root and Building state retryable. A later
				// BackfillIndex call can retry only the fold without rescanning rows.
				b.root = storeIndexBuildBulkMap(&bulk)
				return storeLogicalIndexInfo(name, b), err
			}
		} else {
			if len(bulk.groups) != 0 {
				if bulkRoot == nil {
					b.root = storeIndexBuildBulkMap(&bulk)
				} else {
					b.root = storeIndexApplyBulkMap(bulkRoot, &bulk)
				}
			}
			base, err = newStorePackedIndexFromRoot(b.root)
			if err != nil {
				// Keep the complete heap root and Building state retryable. A later
				// BackfillIndex call can retry only the fold without rescanning rows.
				return storeLogicalIndexInfo(name, b), err
			}
		}
		b.base = base
		b.root = nil
		b.dirty = storeIndexMaskVector{}
		changed = true
	} else if len(bulk.groups) != 0 {
		if bulkRoot == nil {
			b.root = storeIndexBuildBulkMap(&bulk)
		} else {
			b.root = storeIndexApplyBulkMap(bulkRoot, &bulk)
		}
	}
	b.updateState()
	if changed {
		next := *state
		next.Generation++
		next.Indexes = c.indexInfosLocked()
		next.secondary = c.indexSnapshotsLocked()
		c.state.Store(&next)
	}
	return storeLogicalIndexInfo(name, b), nil
}

// DropIndex removes the logical definition from the next snapshot immediately.
// Old Snapshots keep their indexed chunks until ordinary garbage collection
// releases them. No postings reclamation follows: chunk-level postings exist
// only when Options.Postings requested them at build time (CreateIndex mints
// IndexExact definitions exclusively, so no logical index can be a postings
// consumer), and born-with postings are a standing option, not garbage a drop
// detaches.
func (c *Table) DropIndex(name string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.tinDefByName.HasString(name) {
		c.dropTinIndexLocked(name)
		state := c.state.Load()
		if state == nil {
			return nil
		}
		next := *state
		next.Generation++
		next.Indexes = c.indexInfosLocked()
		next.secondary = c.indexSnapshotsLocked()
		c.state.Store(&next)
		return nil
	}
	b, ok := c.deleteIndexLocked(name)
	if !ok {
		return ErrIndexNotFound
	}
	if b.refs > 1 {
		b.refs--
		c.exactAliases--
	}
	state := c.state.Load()
	if state == nil {
		return nil
	}
	next := *state
	next.Generation++
	next.Indexes = c.indexInfosLocked()
	next.secondary = c.indexSnapshotsLocked()
	c.state.Store(&next)
	return nil
}

func (b *storeIndexBuild) has(id uint32) bool {
	if b.all {
		return true
	}
	return b.coverage.has(id)
}

func (b *storeIndexBuild) mark(id uint32) {
	if b.all {
		b.info.CoveredChunks = b.info.TotalChunks
		return
	}
	if b.coverage.mark(id) {
		b.info.CoveredChunks++
	}
}

func (b *storeIndexBuild) unmark(id uint32) {
	if b.all {
		b.info.CoveredChunks = b.info.TotalChunks
		return
	}
	if b.coverage.unmark(id) {
		b.info.CoveredChunks--
	}
}

// updateState collapses complete coverage to an implicit all-live-chunks
// representation. Readiness is monotonic because every later write builds the
// active physical family before publication. Discarding both the bitmap and
// CreateIndex snapshot prevents a completed logical index from pinning historical
// chunks or retaining one bit per chunk indefinitely.
func (b *storeIndexBuild) updateState() {
	if b.info.CoveredChunks == b.info.TotalChunks {
		b.info.State = IndexReady
		b.coverage = storeCoverage{}
		b.all = true
		b.scan = storeChunkVector{}
		b.cursor = 0
		return
	}
	b.info.State = IndexBuilding
}

// noteIndexesForChunkLocked updates logical coverage for a table write. A
// newly materialized chunk joins every logical index already fully built;
// removing the last document removes that chunk from both total and covered
// counts. Rewrites dual-maintain before publication and therefore mark the
// chunk covered even while background backfill is still running elsewhere.
func (c *Table) noteIndexesForChunkLocked(id uint32, old, next *Chunk, changed uint64) (catalogChanged, secondaryChanged bool) {
	oldLive, nextLive := old != nil, next != nil
	visit := uint32(0)
	if c.exactAliases != 0 {
		visit = c.nextExactIndexVisitLocked()
	}
	for _, b := range c.indexes {
		if visit != 0 {
			if b.visit == visit {
				continue
			}
			b.visit = visit
		}
		oldInfo, oldRoot, oldDirty := b.info, b.root, b.dirty.root
		covered := b.has(id)
		if b.base != nil && b.dirty.get(id) == 0 {
			// Shadow the whole chunk before changing one slot. Base postings for
			// every tuple in a dirty chunk are skipped by readers, so seed the
			// delta with the complete old image exactly once.
			b.dirty = b.dirty.set(id, 1)
			if oldLive {
				b.root = storeIndexSetChunk(b.root, b.exact, id, old, true)
			}
		}
		switch {
		case !oldLive && nextLive:
			b.info.TotalChunks++
			b.root = storeIndexSetChunk(b.root, b.exact, id, next, true)
			b.mark(id)
		case oldLive && !nextLive:
			if covered {
				b.root = storeIndexSetChunk(b.root, b.exact, id, old, false)
			}
			b.info.TotalChunks--
			b.unmark(id)
		case nextLive:
			if covered {
				for slots := changed; slots != 0; slots &= slots - 1 {
					slot := bits.TrailingZeros64(slots)
					b.root = storeIndexUpdateSlot(b.root, b.exact, id, old, next, slot)
				}
			} else {
				// A mutation of an uncovered chunk indexes its complete next
				// image, so the chunk can join coverage immediately.
				b.root = storeIndexSetChunk(b.root, b.exact, id, next, true)
			}
			b.mark(id)
		}
		b.updateState()
		if b.info != oldInfo {
			catalogChanged = true
		}
		if b.root != oldRoot || b.dirty.root != oldDirty || b.info != oldInfo {
			secondaryChanged = true
		}
	}
	return catalogChanged, secondaryChanged
}

func (c *Table) indexSnapshotsLocked() []storeIndexSnapshot {
	if len(c.indexes) == 0 {
		return nil
	}
	out := make([]storeIndexSnapshot, 0, len(c.indexes))
	for i, b := range c.indexes {
		out = append(out, storeIndexSnapshot{
			name:  c.indexNames[i],
			state: b.info.State,
			exact: b.exact, root: b.root, base: b.base, dirty: b.dirty,
		})
	}
	slices.SortFunc(out, func(a, b storeIndexSnapshot) int {
		if a.name < b.name {
			return -1
		}
		if a.name > b.name {
			return 1
		}
		return 0
	})
	return out
}

func (c *Table) indexInfosLocked() []IndexInfo {
	if len(c.indexes) == 0 && len(c.tinDefs) == 0 {
		return nil
	}
	out := make([]IndexInfo, 0, len(c.indexes)+len(c.tinDefs))
	for i, b := range c.indexes {
		out = append(out, storeLogicalIndexInfo(c.indexNames[i], b))
	}
	for _, tdef := range c.tinDefs {
		out = append(out, tinIndexInfo(tdef))
	}
	slices.SortFunc(out, func(a, b IndexInfo) int {
		if a.Name < b.Name {
			return -1
		}
		if a.Name > b.Name {
			return 1
		}
		return 0
	})
	return out
}

// AppendIndexes appends immutable index metadata to dst.
func (s Snapshot) AppendIndexes(dst []IndexInfo) []IndexInfo {
	if s.state == nil {
		return dst
	}
	return append(dst, s.state.Indexes...)
}
