// Package store manages in-memory tables and their read snapshots.
//
// Use [Builder] to bulk-load rows with unique keys, then add exact indexes
// through [Table]. A [Snapshot] holds a stable view while writers publish
// changes. Use [Database] for named tables, a consistent view across tables
// and atomic publication through [Database.Update].
//
// For SQL sessions use the root vibedb package. For file-backed tables
// see store/durable. The ownership rules are documented in docs/store.md.
//
// # Measuring memory
//
// On supported Unix systems the engine can place source bytes, structural
// tapes, key directories and index pages outside the Go heap. Check the
// External byte counters in [Stats] alongside process RSS. HeapAlloc
// alone misses those blocks.
//
// During a bulk load, a chunk can occupy Go memory before compaction moves
// its contents to external storage. Sample memory during the load and again
// after publication to distinguish peak demand from retained space.
package store

// New validates options and returns an initialized in-memory table. It
// freezes options immediately rather than deferring configuration errors or
// option capture to the first mutation, so no mutation can observe a
// misconfigured table.
//
// The returned table is standalone and unnamed; only
// [Database.CreateTable] gives a table a catalog name.
func New(options Options) (*Table, error) {
	normalized, err := options.Normalized()
	if err != nil {
		return nil, err
	}
	collection := &Table{Options: normalized}
	if _, err := collection.initLocked(); err != nil {
		return nil, err
	}
	return collection, nil
}
