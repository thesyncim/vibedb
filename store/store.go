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

import (
	"context"
	"errors"

	"github.com/thesyncim/vibedb-ext/planner"
	vibejson "github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibekit/storekey"
	"github.com/thesyncim/vibemem/intern"
)

// ErrCheckpointTooLarge reports table metadata that exceeds the format's
// 32-bit counts or lengths. It bounds the in-memory builders (packed index,
// mapped keys/docs, document templates) independently of the deleted on-disk
// image serializer that once shared this file.
var ErrCheckpointTooLarge = errors.New("vibedb: table image metadata exceeds format bounds")

// Location is the exact pointer-free row address — chunk plus stable slot —
// used everywhere a document is named without its key: by the key directory,
// by the index and scan results a Snapshot returns.
// Addresses returned by an index are ordered by chunk then stable slot and
// remain valid only with the Snapshot that produced them. The fields are
// exported so query workspaces can combine candidate masks without converting
// them to keys.
//
// The alias keeps the public row address identical to the internal directory's
// pointer-free value without conversions.
type Location = storekey.Location

// KeyInterner maps object-key content to dense uint32 identifiers backed by
// an append-only pointer-free arena in github.com/thesyncim/vibemem/intern.
type KeyInterner = intern.KeyInterner

// ValueInterner maps distinct raw value spans to dense uint32 identifiers
// backed by an append-only pointer-free arena in
// github.com/thesyncim/vibemem/intern.
type ValueInterner = intern.ValueInterner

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

// Analyze collects bounded optimizer statistics from this immutable snapshot.
// catalogGeneration identifies the distributed topology publication, while
// partition identifies this disjoint source shard. MergePartitionStatistics
// combines shard results without summing overlapping distinct values.
func (s Snapshot) Analyze(ctx context.Context, catalogGeneration uint64, table, partition string, paths []string, groups [][]string, options planner.AnalyzeOptions) (*planner.PartitionAnalysis, error) {
	documents := func(yield func([]byte, error) bool) {
		s.Range(func(_ []byte, value vibejson.RawValue) bool { return yield(value.Bytes(), nil) })
	}
	return planner.AnalyzeDocuments(ctx, catalogGeneration, table, partition, paths, groups, documents, options)
}
