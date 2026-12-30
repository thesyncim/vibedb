package durable

import (
	"context"
	"errors"
	"slices"
	"strings"
)

const (
	// MaxSnapshotTables bounds the caller-owned catalog accepted by
	// SnapshotTablesInto. A million members is already far beyond a
	// practical process-local durable catalog, while fixing the maximum retained
	// metadata and the amount of work one capture can request.
	MaxSnapshotTables = 1 << 20
)

var (
	// ErrSnapshotTablesLimit reports an external catalog larger than the
	// reusable capture API's documented finite bound.
	ErrSnapshotTablesLimit = errors.New(
		"vibedb: durable snapshot table limit exceeded",
	)
)

// A DatabaseSnapshot is a logically immutable view of every collection in a
// [Database] at one instant. Its zero value is an empty snapshot.
//
// It must be closed. Unlike a heap [store.DatabaseSnapshot], which retains
// nothing but Go pointers, this one holds one generation lease per table,
// and a lease blocks reuse of every extent its table's writer retires
// after the snapshot was taken. Holding one open across a sustained write loop
// fills Options.MaxRetiredExtents on every table it covers, not just one.
// Prefer one database snapshot per query.
//
// # What the cut guarantees
//
// This is the paragraph to read before relying on the word "consistent", and it
// is worth being exact, because the guarantee is strong in one direction and
// deliberately silent in another.
//
// Every table's lease is acquired while every table's snapshotGate is
// held on its read side. A commit takes that gate's write side across the
// instant it swaps its table's state pointer, so for the whole interval
// during which this snapshot loads state pointers and acquires leases, no
// table in the database can publish. The set of generations captured is
// therefore a set that genuinely coexisted: there is no pair of tables A
// and B for which the snapshot holds a generation of A that had already been
// replaced when the captured generation of B was published. That is the absence
// of snapshot skew, and it is exactly what a join needs — a join resolving
// references against a state its driving side never saw would return rows that
// were never simultaneously true, and this makes that unrepresentable rather
// than merely unlikely.
//
// The leases are what carry the cut forward in time. Once acquired, each pins
// its table's captured generation against the extent reclaimer, so every
// page the snapshot may read stays readable no matter how many commits land
// afterwards. The cut is thus consistent at capture and stable thereafter, and
// those are two separate mechanisms — the gates give the first, the leases the
// second — which is why both are needed and why neither alone would do.
//
// # What the cut does not guarantee
//
// It does not invent atomicity for independent point writes. An application
// that puts one document into orders through Table.Update and then
// another into customers through a second Update has performed two commits, and
// a snapshot may legitimately fall between them. Database.Update (and
// UpdateTables) is the cross-table transaction: its decision-log
// sync is the sole commit point, every target publishes under gates held
// at once, and this cut therefore never observes a torn multi-table
// commit. The snapshot is consistent with respect to the database's own
// commits — including those transactions — not with respect to an
// application's intent that spans several independent ones.
//
// It does not survive a crash as a lease. A lease is process memory, not a
// durable reservation. After a restart OpenDatabase reconciles txn.vtm against
// each table's journal so every decided multi-table transaction is
// all-committed or all-aborted across targets; independent
// single-table commits recover per file as before. Consistency of this
// snapshot value is still a read-time property of a running process.
//
// It is not a timestamp, and this is the limitation that matters for where the
// engine might go next. The cut is established by mutual exclusion: it works
// because every writer to every table in the database must pass through a
// gate that this process holds. A distributed version has no such gate — locks
// do not cross machines, and a remote writer cannot be made to block on a
// mutex here — so the same guarantee would have to be rebuilt on a
// timestamp-based cut: a version counter each table's commit stamps its
// state with, and a read that selects, per table, the newest state at or
// below a chosen cut timestamp. That is a different mechanism with a different
// cost profile (it needs multi-version retention rather than momentary
// exclusion), and it is deliberately not what this is. Nothing here should be
// read as a step toward it.
type DatabaseSnapshot struct {
	// entries is ordered by name so lookup can binary-search it, and so a
	// snapshot's iteration order is the catalog's own stable order.
	entries []databaseSnapshotEntry

	// storage is the destination-owned high-water entry bank. entries is either
	// empty or a published prefix of storage. Keeping the bank separate lets a
	// capture stage entries without exposing a partial result and preserves each
	// entry's reusable Snapshot object after Close.
	storage []databaseSnapshotEntry

	// ordered and gateOrder are external-catalog capture scratch. They are
	// cleared before every return so a reusable destination never retains caller
	// strings or table handles after the capture.
	ordered   []NamedTable
	gateOrder []*Table
}

// A databaseSnapshotEntry binds one table name to its captured view.
type databaseSnapshotEntry struct {
	name string
	// A pooled snapshot can alternate between two relations. Keep one
	// previous short, owned name without retaining caller-backed strings.
	previous string
	// snapshot is non-nil only while this entry is published. storage remains
	// owned by the destination across Close and is rebound to the next captured
	// generation without allocating.
	snapshot *Snapshot
	storage  *Snapshot
}

// A NamedTable binds an application-owned table handle to the name
// a [DatabaseSnapshot] uses to resolve it.
//
// It is the adapter for catalogs that own durable tables themselves
// instead of using [Database]. Table may be nil to represent a cataloged
// table that is still logically empty and has no backing file yet.
type NamedTable struct {
	Name  string
	Table *Table
	// BatchDocumentsHint guides initial key indexing for UpdateTables. Up to eight
	// keys need no index. Zero uses the table maximum, capped at 64 for the
	// initial reservation. The batch can still grow to MaxBatchDocuments.
	BatchDocumentsHint int
}

// SnapshotTables captures application-owned tables at one instant.
//
// It provides the same no-skew cut as [Database.Snapshot], but leaves catalog
// ownership with the caller. The input slice is copied and sorted; callers may
// reuse it as soon as this function returns. Names must be non-empty and
// unique, and one table handle may not be published under two names.
// Gates are acquired by a process-global table identity, not by these
// caller-selected names, so overlapping captures cannot choose opposite lock
// orders when two catalogs name the same handles differently.
//
// A nil Table is retained as a cataloged empty table. This supports
// catalogs that defer allocating a durable file until the first write without
// making an empty relation indistinguishable from an absent one.
//
// The returned snapshot owns one generation lease per non-empty table
// and must be closed.
func SnapshotTables(collections []NamedTable) (DatabaseSnapshot, error) {
	if len(collections) == 0 {
		return DatabaseSnapshot{}, nil
	}
	ordered := slices.Clone(collections)
	gateOrder, err := validateSnapshotTables(nil, ordered, nil)
	if err != nil {
		return DatabaseSnapshot{}, err
	}

	// Seize the whole cut over the process-global handle order, then pin the
	// members with every writer and publication gate held at once. Rejecting one
	// handle under two names above is what keeps this read-locking each gate at
	// most once, never recursively across a waiting writer.
	hold, err := seizeSnapshotCutWithRetry(nil, gateOrder)
	if err != nil {
		return DatabaseSnapshot{}, err
	}
	defer hold.release()

	result := DatabaseSnapshot{
		entries: make([]databaseSnapshotEntry, 0, len(ordered)),
	}
	for i := range ordered {
		entry := &ordered[i]
		var snapshot *Snapshot
		if entry.Table != nil {
			var err error
			snapshot, err = entry.Table.snapshotGateHeld()
			if err != nil {
				_ = result.Close()
				return DatabaseSnapshot{}, err
			}
		}
		result.entries = append(result.entries, databaseSnapshotEntry{
			name: strings.Clone(entry.Name), snapshot: snapshot,
		})
	}
	return result, nil
}

// SnapshotTablesInto captures application-owned tables into reusable
// caller-owned storage. It has the same name, ordering, nil-table, cut,
// and lease semantics as [SnapshotTables], with a finite catalog bound of
// [MaxSnapshotTables].
//
// dst is closed before validation or capture starts. On every return with an
// error its previous capture and every partially acquired new lease have been
// released, Len reports zero, and no table is published through dst.
// Successful calls copy names into destination-owned immutable strings, so the
// input slice and its strings may be reused immediately. After one successful
// call for a stable catalog, the take/use/close loop allocates nothing: dst
// retains its ordering buffers, names, entry bank, and one Snapshot object per
// materialized table.
//
// dst is single-consumer and must not be copied or accessed concurrently with
// this call. A nil Table remains a cataloged empty table, exactly as
// in SnapshotTables.
func SnapshotTablesInto(
	dst *DatabaseSnapshot, collections []NamedTable,
) error {
	return snapshotTablesInto(nil, dst, collections)
}

// SnapshotTablesIntoContext is [SnapshotTablesInto] with cooperative
// cancellation before and after ordering, while acquiring each writer/gate,
// and while pinning each table. Cancellation never publishes a partial
// destination. A cancellation that arrives while waiting for a mutex is
// observed immediately after that mutex is acquired; Go mutexes do not expose
// a cancellable blocking acquisition.
func SnapshotTablesIntoContext(
	ctx context.Context,
	dst *DatabaseSnapshot,
	collections []NamedTable,
) error {
	return snapshotTablesInto(ctx, dst, collections)
}

// Snapshot captures every cataloged table at one instant, acquiring one
// generation lease per table. The caller must Close the result.
//
// It briefly holds every table's publication gate, so it blocks concurrent
// commits across the database for the duration of the capture — the time to
// load one pointer and acquire one lease per table — and a commit already
// in progress delays it. Reads are unaffected: existing snapshots are
// untouched and single-table [Table.Snapshot] is unchanged.
//
// A table created after Snapshot returns is absent from the result. One
// dropped afterwards is a caller error, because [Database.DropTable]
// closes the table and its open snapshots must be closed first.
//
// If any table's lease cannot be acquired — the usual reason is
// Options.MaxSnapshotLeases exhausted by snapshots that were never closed — the
// leases already taken are released and the error is returned, so a failed
// capture pins nothing.
func (d *Database) Snapshot() (DatabaseSnapshot, error) {
	var dst DatabaseSnapshot
	err := d.SnapshotInto(&dst)
	return dst, err
}

// SnapshotInto is [Database.Snapshot] writing into caller-owned storage,
// reusing dst's entry bank and one Snapshot object per table. It is the
// form a query loop uses: after the destination reaches the catalog's high-water
// size, taking and closing a stable catalog allocates nothing.
//
// dst is closed first if it holds a previous capture, because silently
// overwriting it would leak that capture's leases — and a leaked lease does not
// merely waste memory, it wedges its table's writer once
// Options.MaxRetiredExtents fills.
func (d *Database) SnapshotInto(dst *DatabaseSnapshot) error {
	if dst == nil {
		return ErrDatabaseClosed
	}
	if err := dst.Close(); err != nil {
		return err
	}
	dst.entries = dst.entries[:0]
	if d == nil {
		return ErrDatabaseClosed
	}
	// The catalog lock is held throughout: it keeps the table set stable
	// between choosing the lock order and releasing the last gate, which is what
	// makes the order a total order over a fixed set rather than over a set that
	// can grow mid-acquisition.
	d.mu.RLock()
	defer d.mu.RUnlock()
	if d.state != databaseOpen {
		return ErrDatabaseClosed
	}
	if len(d.order) == 0 {
		return nil
	}

	// Seize the cut over the process-global handle order (snapshotOrder, kept in
	// lock step with the name-ordered d.order by reorder so this stays
	// allocation-free). Every writer and publication gate is held on return, the
	// same interleaved materialize-then-gate discipline SnapshotTables uses;
	// see seizeSnapshotCut for why the two must interleave to keep the cut from
	// skewing. Handle order rather than name order is what lets a capture that
	// overlaps a caller-owned SnapshotTables avoid the opposite lock order.
	staged := dst.prepareSnapshotEntries(len(d.order))
	for i, idx := range d.order {
		source := &d.entries[idx]
		entry := &staged[i]
		entry.name = source.name
		entry.snapshot = nil
		if entry.storage == nil {
			entry.storage = new(Snapshot)
		}
	}

	hold, err := seizeSnapshotCut(d.snapshotOrder)
	if err != nil {
		return err
	}
	defer hold.release()

	// Final acquisition — pin every member's state and acquire its lease with every gate
	// held at once, so the captured generations are a set that genuinely
	// coexisted: no member could publish between the first pin and the last.
	for i, idx := range d.order {
		source := &d.entries[idx]
		entry := &staged[i]
		err := source.collection.snapshotGateHeldInto(entry.storage)
		if err != nil {
			// A partial capture must pin nothing. The gates are still held, so
			// releasing here cannot race a reclaimer that is waiting on them.
			_ = closeDatabaseSnapshotEntries(staged)
			return err
		}
		entry.snapshot = entry.storage
	}
	dst.entries = staged
	return nil
}

// Table returns the captured view of name, reporting whether the
// table was cataloged when the snapshot was taken. The returned snapshot
// stays owned by the DatabaseSnapshot; closing it individually is not required
// and closing it early would invalidate the cut for every other reader of the
// same capture.
func (s DatabaseSnapshot) Table(name string) (*Snapshot, bool) {
	lo, hi := 0, len(s.entries)
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if s.entries[mid].name < name {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	if lo >= len(s.entries) || s.entries[lo].name != name {
		return nil, false
	}
	return s.entries[lo].snapshot, true
}

// TableHandle returns the captured view for an exact pre-opened durable
// handle. It performs no string construction or comparison. Database-wide
// captures are catalog-bounded, so a compact linear probe keeps relation-aware
// replicated planning allocation-free without adding another lookup map.
func (s DatabaseSnapshot) TableHandle(collection *Table) (*Snapshot, bool) {
	if collection == nil {
		return nil, false
	}
	for i := range s.entries {
		snapshot := s.entries[i].snapshot
		if snapshot != nil && snapshot.collection == collection {
			return snapshot, true
		}
	}
	return nil, false
}

// Borrow makes s the catalog of snapshots their owner keeps, such as those of a
// transaction, whose tables were captured together. s is used by one reader and
// is dropped, not closed: closing it would close the owner's snapshots.
func (s *DatabaseSnapshot) Borrow(name string, snapshot *Snapshot) {
	at, found := slices.BinarySearchFunc(s.entries, name, func(e databaseSnapshotEntry, name string) int {
		return strings.Compare(e.name, name)
	})
	if !found {
		s.entries = slices.Insert(s.entries, at, databaseSnapshotEntry{name: name, snapshot: snapshot})
	}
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

// All iterates the captured tables in name order.
func (s DatabaseSnapshot) All(fn func(name string, snapshot *Snapshot) bool) {
	for _, entry := range s.entries {
		if !fn(entry.name, entry.snapshot) {
			return
		}
	}
}

// Close releases every captured table's generation lease. It is
// idempotent, and it reports the first error while still closing the rest —
// a lease left held would wedge its table's writer, which is worse than
// losing the second error message.
//
// The entry storage is kept so a [Database.SnapshotInto] loop stays warm; only
// the leases and the captured states are given back. Names, ordering scratch,
// reusable Snapshot objects, and their scan/index scratch remain at their
// observed high-water capacities. Call [DatabaseSnapshot.Release] when the
// destination is leaving a pool or a rare broad capture should not pin that
// memory.
func (s *DatabaseSnapshot) Close() error {
	if s == nil {
		return nil
	}
	first := closeDatabaseSnapshotEntries(s.entries)
	s.entries = s.entries[:0]
	return first
}

// Release closes the capture and drops every destination-owned reusable
// buffer, name, and Snapshot object. It is idempotent. The zeroed destination
// remains reusable, but its next capture pays cold allocation costs again.
//
// Close is normally preferable in an execution loop because it retains the
// catalog and each child Snapshot's scan reconstruction buffers. Release is the
// deterministic memory-lifetime boundary for pool eviction and one-off high
// cardinality captures.
func (s *DatabaseSnapshot) Release() error {
	if s == nil {
		return nil
	}
	first := s.Close()
	for i := range s.storage {
		entry := &s.storage[i]
		if entry.storage != nil {
			if err := entry.storage.Close(); err != nil && first == nil {
				first = err
			}
			*entry.storage = Snapshot{}
		}
		*entry = databaseSnapshotEntry{}
	}
	clear(s.ordered)
	clear(s.gateOrder)
	s.entries = nil
	s.storage = nil
	s.ordered = nil
	s.gateOrder = nil
	return first
}
