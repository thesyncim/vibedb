package query

import (
	"fmt"
	"sync"

	"github.com/thesyncim/vibecodec/columnbatch"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
)

// NamedSnapshot pairs a table name with its immutable heap snapshot for
// multi-table execution constructed directly via [store.Builder].
type NamedSnapshot struct {
	Name     string
	Snapshot store.Snapshot
}

type heapCatalog struct {
	db    store.DatabaseSnapshot
	named []NamedSnapshot
}

func (c heapCatalog) Table(name string) (store.Snapshot, bool) {
	if len(c.named) != 0 {
		for i := range c.named {
			if c.named[i].Name == name {
				return c.named[i].Snapshot, true
			}
		}
		return store.Snapshot{}, false
	}
	return c.db.Table(name)
}

// ValidatedRawSource holds one validated JSON document for synchronous point
// execution. The bytes are borrowed until RunInto returns.
type ValidatedRawSource struct {
	value []byte
}

// Bind replaces the borrowed validated document.
func (s *ValidatedRawSource) Bind(value []byte) {
	if s != nil {
		s.value = value
	}
}

// FromValidatedRaw names one JSON document already validated by its storage
// reader. source must remain alive and unchanged until execution returns.
func FromValidatedRaw(source *ValidatedRawSource) Source {
	return newPayloadSource(sourceValidatedRaw, source)
}

func (s Source) subquerySource(outer, collection string) (Source, error) {
	if collection == "" {
		// A FROM-less child still needs the incoming database source while it
		// resolves its own CTEs, derived relations, set leaves, or predicate
		// subqueries. Statement substitutes the synthetic unit row only for that
		// child's final scalar scan; replacing the source here destroys the
		// catalog before deeper physical reads can bind.
		return s, nil
	}
	switch s.kind {
	case sourceTableBatches:
		return s, nil
	case sourceDatabase:
		return Source{kind: sourceDatabase, catalog: s.catalog, name: collection}, nil
	case sourceFileDatabase:
		return FromFileDatabase(s.files, collection), nil
	case sourceHeapSnapshot, sourceFileSnapshot, sourceFileColumnar, sourceMultiFileColumnar, sourceSegment, sourceFileFiltered:
		if collection == outer {
			return s, nil
		}
	}
	return Source{}, fmt.Errorf(
		"query: subquery reads table %q beside %q, so both must come from one database snapshot; use FromDatabase or FromFileDatabase",
		collection, outer)
}

// FromSegment names an in-memory [store.Segment]. The Segment is not modified by
// execution, and projected result cells borrow its bytes.
func FromSegment(s *store.Segment) Source {
	return newPayloadSource(sourceSegment, s)
}

// WithFullTextSnapshot names the durable snapshot whose tin indexes a point
// source's ==> predicates parse against. Point sources ([FromSegment],
// [FromValidatedRaw]) hold the rows a primary-key read fetched but no index
// catalog; with this snapshot each ==> binds as it does over [FromFile] and
// rechecks every fetched row. Other sources are returned unchanged.
func (s Source) WithFullTextSnapshot(snapshot *durable.Snapshot) Source {
	if s.kind == sourceSegment || s.kind == sourceValidatedRaw {
		s.file = snapshot
	}
	return s
}

// BindPointFullTextOverlay names the transaction overlay for the next
// execution of a point source carrying [Source.WithFullTextSnapshot]. The
// staged rows' text is indexed beside the snapshot's tin index, so a search
// over rows a transaction wrote parses against their terms too. The binding
// applies to exactly one execution and is cleared when it returns.
func (e *Exec) BindPointFullTextOverlay(overlay FileOverlay) {
	e.pointOverlay = overlay
}

var sqlUnit struct {
	once    sync.Once
	segment store.Segment
}

// sourceIndependentSQLSource lazily builds the immutable one-row relation used
// only by a FROM-less SQL SELECT. Keeping it private preserves Source{} as an
// invalid caller value while letting the statement layer run its ordinary
// scalar plan over exactly one input row. Laziness keeps ordinary builder-only
// users from paying for an SQL-only Segment.
func sourceIndependentSQLSource() Source {
	sqlUnit.once.Do(func() {
		if _, err := sqlUnit.segment.Append([]byte("{}")); err != nil {
			panic("query: invalid internal SQL unit document: " + err.Error())
		}
	})
	return FromSegment(&sqlUnit.segment)
}

// source binds the private statement-owned columnar relation
// source. It is intentionally unexported: callers cannot provide the lifetime
// and ownership guarantees Statement establishes before returning this handle.
func (s *relationSpool) source() Source {
	return newPayloadSource(sourceRelationSpool, s)
}

// FromSnapshot names an immutable heap [store.Snapshot]. Declared exact
// indexes are bound from that snapshot's catalog at execution time, so a Query
// compiled before an online index creation can use the index as soon as it is
// Ready without being recompiled. Candidate predicates combine native
// stable-slot masks and only surviving rows are decoded, before exact
// predicate recheck and late projection, grouping, aggregation, ordering, and
// limiting.
func FromSnapshot(s store.Snapshot) Source {
	return Source{kind: sourceHeapSnapshot, heap: s}
}

// FromFile names a page-backed [durable.Snapshot]. The snapshot stays owned by
// the caller; execution reads it in bounded parallel batches under
// [Exec.Options] and copies every selected value into Result-owned storage, so
// result cells survive snapshot close and page eviction.
func FromFile(s *durable.Snapshot) Source {
	return Source{kind: sourceFileSnapshot, file: s}
}

// ColumnarSidecarKind identifies the declared SQL semantics of a TypeBytes
// columnar column so speculative temporal/UUID sidecars never alter raw
// TEXT/VARCHAR byte equality, ordering, or casing.
type ColumnarSidecarKind uint8

const (
	ColumnarSidecarNone      ColumnarSidecarKind = iota // TEXT/VARCHAR/unknown: raw byte semantics only
	ColumnarSidecarDate                                 // DATE
	ColumnarSidecarTimestamp                            // TIMESTAMP / TIMESTAMPTZ
	ColumnarSidecarUUID                                 // UUID
)

// ColumnarSchema describes the ordered column names of a "VCSD" columnar
// durable table so query execution can push down column projections
// directly to ScanColumnarInto without probing the first leaf on every call.
type ColumnarSchema struct {
	Columns  []string
	Types    []columnbatch.ColType
	Sidecars []ColumnarSidecarKind
}

// TypeAt returns the declared ColType for column ordinal idx, or TypeDynamic
// if Types is not populated or idx is out of bounds.
func (s *ColumnarSchema) TypeAt(idx int) columnbatch.ColType {
	if s == nil || idx < 0 || idx >= len(s.Types) {
		return columnbatch.TypeDynamic
	}
	return s.Types[idx]
}

// SidecarAt returns the declared ColumnarSidecarKind for column ordinal idx,
// or ColumnarSidecarNone when Sidecars is not populated or idx is out of bounds.
func (s *ColumnarSchema) SidecarAt(idx int) ColumnarSidecarKind {
	if s == nil || idx < 0 || idx >= len(s.Sidecars) {
		return ColumnarSidecarNone
	}
	return s.Sidecars[idx]
}

// IndexOf returns the 0-based column ordinal for name, or -1 if absent.
func (s *ColumnarSchema) IndexOf(name string) int {
	if s == nil {
		return -1
	}
	for i, c := range s.Columns {
		if c == name {
			return i
		}
	}
	return -1
}

// FromFileColumnar names a page-backed [durable.Snapshot] backed by "VCSD"
// on-disk columnar leaves along with its known column layout. schema may be nil,
// in which case execution discovers the schema from the first leaf.
func FromFileColumnar(s *durable.Snapshot, schema *ColumnarSchema) Source {
	return newFilePayloadSource(sourceFileColumnar, s, schema)
}

type multiFileColumnarPayload struct {
	snaps  []*durable.Snapshot
	schema *ColumnarSchema
}

// FromMultiFileColumnar names zero, one, or more page-backed [durable.Snapshot]
// partitions backed by "VCLF" columnar leaves along with their shared column
// layout. Execution prunes wide blocks via WSK1/VTT1 metadata, evaluates
// conjunctive predicates directly on compressed stripes, and late-materializes
// surviving rows in parallel across cores without JSON conversion.
func FromMultiFileColumnar(snaps []*durable.Snapshot, schema *ColumnarSchema) Source {
	p := &multiFileColumnarPayload{snaps: snaps, schema: schema}
	return newPayloadSource(sourceMultiFileColumnar, p)
}

// FileRangeSource is one reusable native ordered-primary scan bound. Its lower
// endpoint is inclusive unless configured as exclusive; its upper endpoint is
// always exclusive. A nil endpoint is unbounded. The bytes are borrowed rather
// than copied, so keep them alive and do not mutate them until execution returns.
//
// The holder keeps ordinary [Source] values compact: only the uncommon range
// source pays for two slice headers, while FromFile and every heap source retain
// their existing size and allocation behavior.
type FileRangeSource struct {
	orderedPath    string
	predicatePath  string
	lower          []byte
	upper          []byte
	lowerExclusive bool
	// keep, when set, drops keys outside the reader's ownership. A replica
	// that owns part of a table's placement reads its span through it.
	keep FileFilterSource
}

// NewFileRangeSource returns a holder bound to one native ordered-primary span.
func NewFileRangeSource(lower, upper []byte, lowerExclusive bool) FileRangeSource {
	return FileRangeSource{
		lower: lower, upper: upper, lowerExclusive: lowerExclusive,
	}
}

// Bind replaces the holder's borrowed bounds for reuse by another execution.
func (s *FileRangeSource) Bind(lower, upper []byte, lowerExclusive bool) {
	if s != nil {
		s.lower, s.upper, s.lowerExclusive = lower, upper, lowerExclusive
		s.orderedPath = ""
		s.predicatePath = ""
		s.keep = FileFilterSource{}
	}
}

// BindKeyFilter restricts the span to the keys filter keeps. Bind clears it.
func (s *FileRangeSource) BindKeyFilter(filter FileKeyFilter) {
	if s != nil {
		s.keep = FileFilterSource{filter: filter}
	}
}

// kept reports whether key survives the span's key filter.
func (s *FileRangeSource) kept(key []byte) bool {
	return s == nil || s.keep.filter == nil || s.keep.filter.Keep(key)
}

// BindPrimaryOrder certifies that the snapshot's native keys encode this unique
// document path (an RFC 6901 pointer) in the query scalar's ascending order.
// Callers must own that schema invariant; arbitrary durable tables need not store matching keys.
// Bind clears the certificate before every reuse.
func (s *FileRangeSource) BindPrimaryOrder(path string) {
	if s != nil {
		s.orderedPath = path
	}
}

// BindPrimaryPredicate certifies that the complete compiled predicate is the
// conjunction represented by this source's native bounds on path. The query
// executor may therefore omit a redundant row-by-row predicate evaluation.
// Callers must own both that predicate proof and the primary-key schema
// invariant; Bind clears the certificate before every reuse.
func (s *FileRangeSource) BindPrimaryPredicate(path string) {
	if s != nil {
		s.predicatePath = path
	}
}

// FromFileRange names a page-backed snapshot restricted to one native ordered-
// primary span. The complete compiled predicate remains authoritative after the
// seek unless the caller also supplies [FileRangeSource.BindPrimaryPredicate]'s
// explicit coverage certificate. rangeSource must remain alive and unchanged
// until execution returns.
func FromFileRange(s *durable.Snapshot, rangeSource *FileRangeSource) Source {
	return newFilePayloadSource(sourceFileRange, s, rangeSource)
}

// FileOverlay is the bounded staged-write layer over a durable snapshot.
//
// Lookup is called once for each row in the base snapshot. shadowed reports
// whether the overlay owns the key; present then distinguishes a replacement
// from a delete. RangePresent visits every present staged document. A scan
// leaves out the shadowed base rows and delivers these after the others, so a
// replacement is considered exactly once, also when a list of candidates left
// out its base row. LenDelta is the signed difference between overlay-visible
// and base rows.
//
// Implementations may lend key and value bytes only for the duration of each
// call. Query execution copies every admitted document into its bounded batch
// storage before returning to the overlay.
type FileOverlay interface {
	Lookup(key []byte) (value []byte, present, shadowed bool)
	RangePresent(visit func(key, value []byte) error) error
	LenDelta() int64
}

// FileOverlaySource binds a reusable overlay implementation to Sources. Its
// zero value is unbound. Keep it alive and unchanged until query execution
// returns.
//
// The holder exists so Source can retain one pointer rather than one interface:
// that preserves the size and allocation cost of every non-overlay Source.
type FileOverlaySource struct {
	overlay FileOverlay
}

// NewFileOverlaySource returns a holder bound to overlay.
func NewFileOverlaySource(overlay FileOverlay) FileOverlaySource {
	return FileOverlaySource{overlay: overlay}
}

// Bind replaces the holder's overlay. Binding nil makes it invalid until a
// non-nil overlay is installed.
func (s *FileOverlaySource) Bind(overlay FileOverlay) {
	if s != nil {
		s.overlay = overlay
	}
}

// FromFileOverlay names one page-backed snapshot plus a bounded staged-write
// layer. The durable executor merges them in one pass: writes hide their base
// row, and the rows they stored follow the others.
// Persistent candidate masks remain useful: shadowed base candidates are
// suppressed and every present staged document is exact-evaluated separately,
// preserving O(base candidates + staged writes) work without trusting a
// base-only posting as the final answer. Covering shortcuts are bypassed because
// their aggregates describe the base generation alone.
//
// The snapshot and overlay stay owned by the caller and must remain valid until
// execution returns. A nil overlay is rejected; callers with no writes use
// [FromFile], which retains the ordinary durable fast path unchanged.
func FromFileOverlay(s *durable.Snapshot, overlay *FileOverlaySource) Source {
	return newFilePayloadSource(sourceFileOverlay, s, overlay)
}

// FromDatabase names table as the driving side of a query executed
// against catalog, a [store.DatabaseSnapshot] capturing every table at one
// instant. Execution over the driving table is exactly [FromSnapshot]'s;
// what the catalog adds is the ability to resolve a join clause's inner
// table at that same instant.
//
// This is the heap Source a query with a join accepts. The durable counterpart
// is [FromFileDatabase]. Requiring one of those catalog snapshots is the reason
// snapshot skew across a join is not expressible rather than merely
// discouraged. Two separately taken snapshots can disagree — one table
// observed before a commit and another after it — and a join resolving
// references against a state its driving side never saw would return rows that
// were never simultaneously true. Taking the catalog and the driving name
// together makes the consistent cut the only thing there is to pass.
//
// A query with no join is unaffected and may use whichever Source is
// convenient.
func FromDatabase(catalog store.DatabaseSnapshot, collection string) Source {
	return Source{kind: sourceDatabase, catalog: heapCatalog{db: catalog}, name: collection}
}

// FromNamedSnapshots names table as the driving side of a query executed
// against a caller-assembled set of immutable heap snapshots (for example,
// materialized in bulk via [store.NewBuilder]).
func FromNamedSnapshots(snapshots []NamedSnapshot, collection string) Source {
	return Source{kind: sourceDatabase, catalog: heapCatalog{named: snapshots}, name: collection}
}

// FromFileDatabase names table as the driving side of a query executed
// against catalog, a [durable.DatabaseSnapshot] capturing every collection in a
// durable database at one instant. It is [FromDatabase] for the persistent
// backend: execution over the driving table is exactly [FromFile]'s, and
// what the catalog adds is the ability to resolve a join clause's inner
// table at that same instant.
//
// It is the only durable Source a query with a join accepts, for the reason
// [FromDatabase] gives — two separately taken durable snapshots can disagree,
// and a join resolving references against a state its driving side never saw
// would return rows that were never simultaneously true. Taking the catalog and
// the driving name together makes the consistent cut the only thing there is to
// pass.
//
// The caller owns the catalog and must close it; every result cell is copied
// into Result-owned storage before execution returns, exactly as [FromFile]'s
// are, so a Result outlives the snapshots it was read from.
func FromFileDatabase(catalog durable.DatabaseSnapshot, collection string) Source {
	return Source{kind: sourceFileDatabase, files: catalog, name: collection}
}

// FileKeyFilter restricts physical visibility before SQL evaluation. The
// filter must remain immutable while an execution uses it, including workers.
type FileKeyFilter interface {
	Keep([]byte) bool
}

// FileFilterSource owns the reusable adapter for a filtered durable source.
// Filtering preserves persistent candidate indexes, but bypasses base-only
// covering/count shortcuts. Stats.RowsTotal reports the physical base count.
type FileFilterSource struct{ filter FileKeyFilter }

func NewFileFilterSource(filter FileKeyFilter) FileFilterSource {
	return FileFilterSource{filter: filter}
}

func FromFileFiltered(snapshot *durable.Snapshot, filter *FileFilterSource) Source {
	return newFilePayloadSource(sourceFileFiltered, snapshot, filter)
}

// Reuse the existing bounded candidate/batch executor's deletion mechanism.
// There are no staged rows, and cardinality metadata remains a physical bound;
// COUNT and other SQL aggregates are computed from the filtered batches.
func (filter *FileFilterSource) Lookup(key []byte) ([]byte, bool, bool) {
	return nil, false, !filter.filter.Keep(key)
}
func (*FileFilterSource) RangePresent(func(key, value []byte) error) error { return nil }
func (*FileFilterSource) LenDelta() int64                                  { return 0 }
