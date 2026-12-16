package store

import (
	"slices"
	"strings"
)

// Multi-table reads.
//
// A single table publishes each new state through one atomic pointer, so
// Table.Snapshot is a lock-free load. Loading several of those pointers one
// after another does not compose into a view of the database: a write to the
// second table can land between the two loads, and the result is a pair
// of states that never coexisted. Reading one table at generation 7 and
// another at generation 12 when generation 12 was published after 7 was
// replaced is snapshot skew, and a join across the two would resolve
// references against a state its own driving side never saw.
//
// Database.Snapshot closes that window by taking every table's writer
// lock before loading any state. Writers already serialize on that lock, so
// while it is held no table can be mid-commit, and the loads observe one
// instant. Snapshot and multi-table writers take locks in the same
// table-name order — a total order over a set the catalog lock holds
// still — so their acquisition cannot deadlock.
//
// The cost lands entirely on the reader. Nothing is added to the write path:
// no shared gate to acquire per mutation, no atomic beyond the ones a write
// already performs. A snapshot holds every writer lock for as long as it takes
// to load N pointers, and single-table Table.Snapshot is untouched.

// A DatabaseSnapshot is a logically immutable view of every collection in a
// [Database] at one instant. Its zero value is an empty snapshot.
//
// It is safe for concurrent use and remains valid independently of later
// mutations, of tables being dropped from the catalog, and of new
// tables being created. Each per-table view carries the ordinary
// [Snapshot] contract.
//
// What it guarantees is the absence of skew: every table is observed at
// the same instant, so a generation seen for one table coexisted with the
// generation seen for every other. [Database.Update] and [UpdateTables]
// publish their target set atomically. Separate point writes remain
// independent commits, and a snapshot may fall between them.
type DatabaseSnapshot struct {
	// entries is ordered by name so lookup can binary-search it, and so a
	// snapshot's iteration order is the catalog's own stable order.
	entries []databaseSnapshotEntry
}

// A databaseSnapshotEntry binds one table name to its captured view.
type databaseSnapshotEntry struct {
	name     string
	snapshot Snapshot
}

// Snapshot captures every cataloged table at one instant.
//
// It briefly acquires every table's writer lock, so it blocks concurrent
// mutation across the database for the duration of the capture — the time to
// load one pointer per table — and a mutation already in progress
// delays it. Reads are unaffected: [Snapshot.GetRaw] and [Snapshot.Range] take
// no lock, and existing snapshots are untouched.
//
// A table created after Snapshot returns is absent from the result, and
// one dropped afterwards remains present and valid.
func (d *Database) Snapshot() DatabaseSnapshot {
	if d == nil {
		return DatabaseSnapshot{}
	}
	// The catalog lock is held throughout: it keeps the table set stable
	// between choosing the lock order and releasing the last lock, which is
	// what makes the order a total order over a fixed set rather than over a
	// set that can grow mid-acquisition.
	d.mu.RLock()
	defer d.mu.RUnlock()
	if len(d.collections) == 0 {
		return DatabaseSnapshot{}
	}

	var collBuf [defaultHeapMaxTxnTables]*Table
	var collections []*Table
	if len(d.collections) <= len(collBuf) {
		collections = collBuf[:0]
	} else {
		collections = make([]*Table, 0, len(d.collections))
	}
	for _, collection := range d.collections {
		collections = append(collections, collection)
	}
	slices.SortFunc(collections, func(a, b *Table) int {
		return strings.Compare(a.name, b.name)
	})

	// Every writer lock is held simultaneously, so no table is between
	// deciding its next state and publishing it while any state is read.
	// Unlocking is deferred in reverse so an unexpected panic in the capture
	// cannot leave the database wedged.
	for _, collection := range collections {
		collection.mu.Lock()
	}
	defer func() {
		for i := len(collections) - 1; i >= 0; i-- {
			collections[i].mu.Unlock()
		}
	}()

	entries := make([]databaseSnapshotEntry, 0, len(collections))
	for _, collection := range collections {
		entries = append(entries, databaseSnapshotEntry{
			name:     collection.name,
			snapshot: Snapshot{state: collection.state.Load(), coll: collection},
		})
	}
	return DatabaseSnapshot{entries: entries}
}

// Table returns the captured view of name, reporting whether the
// table was cataloged when the snapshot was taken.
func (s DatabaseSnapshot) Table(name string) (Snapshot, bool) {
	i, found := slices.BinarySearchFunc(
		s.entries, name,
		func(entry databaseSnapshotEntry, target string) int {
			return strings.Compare(entry.name, target)
		},
	)
	if !found {
		return Snapshot{}, false
	}
	return s.entries[i].snapshot, true
}

// Len returns the number of tables the snapshot captured.
func (s DatabaseSnapshot) Len() int { return len(s.entries) }

// AppendNames appends the captured table names to dst in name order.
func (s DatabaseSnapshot) AppendNames(dst []string) []string {
	for _, entry := range s.entries {
		dst = append(dst, entry.name)
	}
	return dst
}

// All iterates the captured tables in name order. It is the form a
// multi-table reader uses when it needs every view rather than a named
// one.
func (s DatabaseSnapshot) All(fn func(name string, snapshot Snapshot) bool) {
	for _, entry := range s.entries {
		if !fn(entry.name, entry.snapshot) {
			return
		}
	}
}
