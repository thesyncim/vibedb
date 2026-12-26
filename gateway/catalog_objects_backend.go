package gateway

import (
	"context"
	"crypto/sha256"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"github.com/thesyncim/vibedb/internal/bytemap"
	driver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibejson"
)

// catalogObjectRetryInterval spaces retries of an object list whose
// documents could not be read.
const catalogObjectRetryInterval = time.Second

// catalogObjectLoadTimeout bounds reading the documents of changed objects
// when a gateway observes a new catalog head.
const catalogObjectLoadTimeout = 30 * time.Second

// catalogObjectFollower keeps a cluster gateway's views and ANALYZE
// statistics equal to the objects the current catalog head lists.
type catalogObjectFollower struct {
	// mu serializes following; it is taken before a view registry lock.
	mu     sync.Mutex
	synced atomic.Pointer[catalogObjects]
	// failed is the object list whose documents could not be read, and
	// failedAt when; statements retry it at most once per
	// catalogObjectRetryInterval instead of each paying a quorum read.
	failed   atomic.Pointer[catalogObjects]
	failedAt atomic.Int64
	// loadedMu guards loaded and is never held while taking another lock.
	loadedMu sync.Mutex
	// loaded is the document digest this gateway holds, per kind and name.
	loaded [catalogObjectStatistics + 1]catalogLoadedObjects
}

type catalogLoadedEntry struct {
	name   string
	digest [sha256.Size]byte
}

type catalogLoadedObjects struct {
	index   bytemap.Table[uint32]
	entries []catalogLoadedEntry
}

func (l *catalogLoadedObjects) put(name string, digest [sha256.Size]byte) {
	if idx, replaced := l.index.PutString(name, uint32(len(l.entries))); replaced {
		l.entries[idx].digest = digest
		l.index.PutString(name, idx)
		return
	}
	l.entries = append(l.entries, catalogLoadedEntry{name: name, digest: digest})
}

func (l *catalogLoadedObjects) delete(name string) {
	idx, ok := l.index.DeleteString(name)
	if !ok {
		return
	}
	last := len(l.entries) - 1
	if int(idx) != last {
		moved := l.entries[last]
		l.entries[idx] = moved
		l.index.PutString(moved.name, idx)
	}
	l.entries[last] = catalogLoadedEntry{}
	l.entries = l.entries[:last]
}

func indexLoadedObjects(dst *bytemap.Table[uint32], entries []catalogLoadedEntry) {
	dst.Reset()
	if len(entries) == 0 {
		return
	}
	dst.Reserve(len(entries))
	for i := range entries {
		dst.PutString(entries[i].name, uint32(i))
	}
}

func (f *catalogObjectFollower) loadedInto(kind catalogObjectKind, dst []catalogLoadedEntry) []catalogLoadedEntry {
	f.loadedMu.Lock()
	defer f.loadedMu.Unlock()
	return append(dst[:0], f.loaded[kind].entries...)
}

func (f *catalogObjectFollower) record(kind catalogObjectKind, name string, digest [sha256.Size]byte, present bool) {
	f.loadedMu.Lock()
	defer f.loadedMu.Unlock()
	if present {
		f.loaded[kind].put(name, digest)
	} else {
		f.loaded[kind].delete(name)
	}
}

// catalogObjectsFollowed reports whether views and statistics are
// replicated catalog objects on this gateway.
func (b *PostgreSQLBackend) catalogObjectsFollowed() bool {
	return b != nil && b.extensionCatalog != nil && b.Executor != nil && b.Executor.catalog != nil
}

// syncCatalogObjects makes this gateway's views and statistics match the
// objects the current catalog head lists. While the head's object list is
// the one already followed it is one atomic load and a compare. Changed
// objects are read once; a failed read leaves the previous state and is
// retried at the next statement. It reports whether they match.
func (b *PostgreSQLBackend) syncCatalogObjects() bool {
	if !b.catalogObjectsFollowed() {
		return true
	}
	f := &b.objects
	objects := b.Executor.catalog.Current().objects
	if objects == nil || f.synced.Load() == objects {
		return true
	}
	if f.failed.Load() == objects && time.Now().UnixNano()-f.failedAt.Load() < int64(catalogObjectRetryInterval) {
		return false
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.synced.Load() == objects {
		return true
	}
	ctx, cancel := context.WithTimeout(context.Background(), catalogObjectLoadTimeout)
	defer cancel()
	err := b.followCatalogViews(ctx, objects)
	if err == nil {
		err = b.followCatalogStatistics(ctx, objects)
	}
	if err != nil {
		f.failedAt.Store(time.Now().UnixNano())
		f.failed.Store(objects)
		return false
	}
	f.synced.Store(objects)
	return true
}

func (b *PostgreSQLBackend) followCatalogViews(ctx context.Context, objects *catalogObjects) error {
	f := &b.objects
	held := f.loadedInto(catalogObjectView, nil)
	var heldIdx bytemap.Table[uint32]
	indexLoadedObjects(&heldIdx, held)
	var seenInline uint64
	var seenSlice []bool
	if len(held) > 64 {
		seenSlice = make([]bool, len(held))
	}
	markSeen := func(idx uint32) {
		if seenSlice != nil {
			seenSlice[idx] = true
		} else {
			seenInline |= uint64(1) << idx
		}
	}
	isSeen := func(i int) bool {
		if seenSlice != nil {
			return seenSlice[i]
		}
		return seenInline&(uint64(1)<<i) != 0
	}
	var set []driver.ViewInfo
	var digests [][sha256.Size]byte
	for _, ref := range objects.of(catalogObjectView) {
		if idx, ok := heldIdx.GetString(ref.name); ok {
			markSeen(idx)
			if held[idx].digest == ref.digest {
				continue
			}
		}
		payload, err := b.extensionCatalog.loadCatalogObject(ctx, ref)
		if err != nil {
			return err
		}
		var info driver.ViewInfo
		if err := vibejson.Unmarshal(payload, &info); err != nil || info.Name != ref.name {
			return errors.Join(ErrReplicatedCatalog, err)
		}
		set, digests = append(set, info), append(digests, ref.digest)
	}
	var dropped []string
	for i := range held {
		if !isSeen(i) {
			dropped = append(dropped, held[i].name)
		}
	}
	// What remains in dropped is no longer listed.
	if len(set) == 0 && len(dropped) == 0 {
		return nil
	}
	b.viewRegistry().applyCatalog(set, dropped)
	for i := range set {
		f.record(catalogObjectView, set[i].Name, digests[i], true)
	}
	for _, name := range dropped {
		f.record(catalogObjectView, name, [sha256.Size]byte{}, false)
	}
	return nil
}

func (b *PostgreSQLBackend) followCatalogStatistics(ctx context.Context, objects *catalogObjects) error {
	f := &b.objects
	var updates []TableStatistics
	var digests [][sha256.Size]byte
	held := f.loadedInto(catalogObjectStatistics, nil)
	var heldIdx bytemap.Table[uint32]
	indexLoadedObjects(&heldIdx, held)
	var seenInline uint64
	var seenSlice []bool
	if len(held) > 64 {
		seenSlice = make([]bool, len(held))
	}
	markSeen := func(idx uint32) {
		if seenSlice != nil {
			seenSlice[idx] = true
		} else {
			seenInline |= uint64(1) << idx
		}
	}
	isSeen := func(i int) bool {
		if seenSlice != nil {
			return seenSlice[i]
		}
		return seenInline&(uint64(1)<<i) != 0
	}
	current := b.Executor.catalog.Current()
	for _, ref := range objects.of(catalogObjectStatistics) {
		if idx, ok := heldIdx.GetString(ref.name); ok {
			markSeen(idx)
			if held[idx].digest == ref.digest {
				continue
			}
		}
		if _, _, _, placed := current.plannerTableFor(ref.name); !placed {
			// Statistics of a table this generation does not place apply
			// to nothing; a later generation that places it reads them.
			f.record(catalogObjectStatistics, ref.name, [sha256.Size]byte{}, false)
			continue
		}
		payload, err := b.extensionCatalog.loadCatalogObject(ctx, ref)
		if err != nil {
			return err
		}
		var stats TableStatistics
		if err := vibejson.Unmarshal(payload, &stats); err != nil || stats.Table != ref.name {
			return errors.Join(ErrReplicatedCatalog, err)
		}
		updates, digests = append(updates, stats), append(digests, ref.digest)
	}
	// What was not seen is no longer listed: forget it, so statistics
	// published again for a re-created table are applied.
	for i := range held {
		if !isSeen(i) {
			f.record(catalogObjectStatistics, held[i].name, [sha256.Size]byte{}, false)
		}
	}
	if len(updates) == 0 {
		return nil
	}
	if err := b.Executor.catalog.UpdateTableStatistics(updates, nil); err != nil {
		return err
	}
	b.Executor.InvalidatePlanCache()
	for i, stats := range updates {
		f.record(catalogObjectStatistics, stats.Table, digests[i], true)
	}
	return nil
}

// refreshCatalogObjects observes the newest catalog head and follows its
// objects; a DDL conflict or a miss uses it before retrying once.
func (b *PostgreSQLBackend) refreshCatalogObjects(ctx context.Context) {
	if !b.catalogObjectsFollowed() {
		return
	}
	if current := b.Executor.catalog.Current(); current != nil {
		_ = b.Executor.refreshAfterCatalogMiss(ctx, current.Generation())
	}
	b.syncCatalogObjects()
}

// publishCatalogObjects applies changes through the DDL owner and observes
// the published head before returning.
func (b *PostgreSQLBackend) publishCatalogObjects(ctx context.Context, kind catalogObjectKind, changes []CatalogObjectChange) error {
	if len(changes) == 0 {
		return nil
	}
	before := b.Executor.catalog.Current()
	var err error
	if b.CatalogObjectPublish != nil {
		err = b.CatalogObjectPublish(ctx, b.extensionCatalog.authority, kind.String(), changes)
	} else {
		err = ApplyCatalogObjectChanges(ctx, b.extensionCatalog, kind.String(), changes)
	}
	if err != nil {
		return err
	}
	for _, change := range changes {
		if change.Payload == nil {
			b.objects.record(kind, change.Name, [sha256.Size]byte{}, false)
			continue
		}
		digest, _ := catalogObjectDigest(kind, change.Name, change.Payload)
		b.objects.record(kind, change.Name, digest, true)
	}
	if before != nil {
		_ = b.Executor.refreshAfterCatalogMiss(ctx, before.Generation())
	}
	return nil
}

// catalogObjectConflict reports a lost catalog object compare-and-swap,
// local or forwarded.
func catalogObjectConflict(err error) bool {
	if err == nil {
		return false
	}
	var coded interface{ SQLState() string }
	return errors.As(err, &coded) && coded.SQLState() == "40001"
}

func canonicalJSON[T any](v T) ([]byte, error) {
	raw, err := vibejson.Marshal(&v)
	if err != nil {
		return nil, err
	}
	return vibejson.AppendCanonicalize(nil, raw)
}

// catalogViewStore is a cluster gateway's view store: views are catalog
// objects. The follower fills the registry; Save publishes the difference
// between the registry's views and the documents this gateway holds.
type catalogViewStore struct{ b *PostgreSQLBackend }

func (s catalogViewStore) Save(ctx context.Context, views []driver.ViewInfo) error {
	f := &s.b.objects
	held := f.loadedInto(catalogObjectView, nil)
	var heldIdx bytemap.Table[uint32]
	indexLoadedObjects(&heldIdx, held)
	var seenInline uint64
	var seenSlice []bool
	if len(held) > 64 {
		seenSlice = make([]bool, len(held))
	}
	markSeen := func(idx uint32) {
		if seenSlice != nil {
			seenSlice[idx] = true
		} else {
			seenInline |= uint64(1) << idx
		}
	}
	isSeen := func(i int) bool {
		if seenSlice != nil {
			return seenSlice[i]
		}
		return seenInline&(uint64(1)<<i) != 0
	}
	var changes []CatalogObjectChange
	for _, info := range views {
		payload, err := canonicalJSON(info)
		if err != nil {
			return err
		}
		digest, err := catalogObjectDigest(catalogObjectView, info.Name, payload)
		if err != nil {
			return sqlStateError{"54000", "view " + info.Name + " exceeds one replicated catalog value"}
		}
		var expected [sha256.Size]byte
		if idx, had := heldIdx.GetString(info.Name); had {
			markSeen(idx)
			expected = held[idx].digest
			if expected == digest {
				continue
			}
		}
		changes = append(changes, CatalogObjectChange{Name: info.Name, Expected: expected, Payload: payload})
	}
	for i := range held {
		if !isSeen(i) {
			changes = append(changes, CatalogObjectChange{Name: held[i].name, Expected: held[i].digest})
		}
	}
	return s.b.publishCatalogObjects(ctx, catalogObjectView, changes)
}

// catalogStatisticsStore is a cluster gateway's ANALYZE statistics store:
// each table's statistics are a catalog object. A newer ANALYZE of the same
// table on another gateway is replaced, as two ANALYZE runs on one node are.
type catalogStatisticsStore struct{ b *PostgreSQLBackend }

func (catalogStatisticsStore) Load(context.Context) ([]TableStatistics, error) { return nil, nil }

func (s catalogStatisticsStore) Save(ctx context.Context, stats []TableStatistics) error {
	head := s.b.Executor.catalog.Current()
	var changes []CatalogObjectChange
	for _, table := range stats {
		payload, err := canonicalJSON(table)
		if err != nil {
			return err
		}
		digest, err := catalogObjectDigest(catalogObjectStatistics, table.Table, payload)
		if err != nil {
			return sqlStateError{"54000", "statistics of " + table.Table + " exceed one replicated catalog value"}
		}
		if ref, ok := head.objects.lookup(catalogObjectStatistics, table.Table); ok && ref.digest == digest {
			continue
		}
		changes = append(changes, CatalogObjectChange{Name: table.Table, Payload: payload})
	}
	// Each table's statistics are independent: one publication per table
	// keeps every command within one replicated value.
	for i := range changes {
		if err := s.publishTable(ctx, &changes[i]); err != nil {
			return err
		}
	}
	return nil
}

func (s catalogStatisticsStore) publishTable(ctx context.Context, change *CatalogObjectChange) error {
	for {
		ref, _ := s.b.Executor.catalog.Current().objects.lookup(catalogObjectStatistics, change.Name)
		change.Expected = ref.digest
		err := s.b.publishCatalogObjects(ctx, catalogObjectStatistics, []CatalogObjectChange{*change})
		if !catalogObjectConflict(err) {
			return err
		}
		// Another ANALYZE of the table published first: the newest
		// statistics replace it, as two ANALYZE runs on one node do.
		if err := ctx.Err(); err != nil {
			return err
		}
		s.b.refreshCatalogObjects(ctx)
	}
}
