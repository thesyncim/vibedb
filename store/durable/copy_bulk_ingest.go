package durable

import (
	"bytes"
	"errors"
	"fmt"

	"github.com/thesyncim/vibedb/internal/storeio"
)

// IsEmpty reports whether c currently contains zero committed documents (O(1)
// atomic root read).
func (c *Table) IsEmpty() bool {
	if c == nil {
		return true
	}
	state := c.state.Load()
	return state == nil || state.root.PrimaryRoot == (storeio.PageRef{}) || state.root.DocumentCount == 0
}

// IsEmpty reports whether s observes zero committed documents (O(1) read).
func (s *Snapshot) IsEmpty() bool {
	if s == nil || s.state == nil {
		return true
	}
	return s.state.root.PrimaryRoot == (storeio.PageRef{}) || s.state.root.DocumentCount == 0
}

// CopyBulkRow is one strictly ascending (key, value) record passed to
// CopyBulkIngestSorted. Both slices are borrowed only for the duration of the
// call.
type CopyBulkRow struct {
	Key   []byte
	Value []byte
}

// CopyBulkSliceSource adapts a pre-sorted slice of CopyBulkRow values into an
// IngestSource with zero heap allocations and constant-time Mark/Rewind.
type CopyBulkSliceSource struct {
	rows []CopyBulkRow
	pos  int
	mark int
	save int
}

// NewCopyBulkSliceSource returns a zero-alloc IngestSource over rows.
func NewCopyBulkSliceSource(rows []CopyBulkRow) *CopyBulkSliceSource {
	return &CopyBulkSliceSource{rows: rows}
}

// Next yields the next strictly ascending row, or ok=false at end-of-run.
func (s *CopyBulkSliceSource) Next() (key, value []byte, remove, ok bool, err error) {
	if s.pos >= len(s.rows) {
		s.mark = s.pos
		return nil, nil, false, false, nil
	}
	r := s.rows[s.pos]
	s.mark = s.pos
	s.pos++
	return r.Key, r.Value, false, true, nil
}

// Mark records the position of the row most recently returned by Next.
func (s *CopyBulkSliceSource) Mark() { s.save = s.mark }

// Rewind restores the source to the position recorded by Mark.
func (s *CopyBulkSliceSource) Rewind() error {
	s.pos = s.save
	return nil
}

// CopyBulkIngestSorted applies a validated, strictly ascending run of put-only
// canonical rows directly into c via the bottom-up sorted ingest engine.
//
// Compared to random-write Update/ApplyWrites batches, each output compact
// primary leaf is cut and encoded once without repeatedly decoding and merging
// partial leaves or checking per-row existence against the tree.
//
// Invariants and safety:
//   - Callers must have already validated schema types, NOT NULL, key/document
//     size limits, and duplicate absence against any pre-existing rows.
//   - Keys must be strictly ascending (duplicate or descending keys fail with
//     ErrIngestOrder).
//   - Tables that cannot use sorted ingest (columnar, full-text indexes,
//     non-4KiB pages, checkpoint group members) return ErrIngestUnsupported.
//   - When c already has rows, callers requiring all-or-nothing rollback on
//     mid-run failure should use this only inside a redo-owned window or after
//     validating the full run; for empty/newly materialized tables, the writer
//     commits in one structural generation for typical bulk loads.
func (c *Table) CopyBulkIngestSorted(src IngestSource) (IngestStats, error) {
	if c == nil || src == nil {
		return IngestStats{}, ErrClosed
	}
	return c.IngestSorted(src)
}

// CopyBulkIngestAscending checks whether rows is strictly ascending and
// applies it through CopyBulkIngestSorted without per-row ApplyWrites planning
// overhead. Non-ascending inputs fail with ErrIngestOrder before mutating c.
func (c *Table) CopyBulkIngestAscending(rows []CopyBulkRow) (IngestStats, error) {
	if len(rows) == 0 {
		return IngestStats{}, nil
	}
	if c == nil {
		return IngestStats{}, ErrClosed
	}
	for i := 1; i < len(rows); i++ {
		if bytes.Compare(rows[i].Key, rows[i-1].Key) <= 0 {
			return IngestStats{}, fmt.Errorf("%w: row %d not strictly greater than row %d", ErrIngestOrder, i, i-1)
		}
	}
	return c.CopyBulkIngestSorted(NewCopyBulkSliceSource(rows))
}

// CopyBulkIterSource adapts a pull iterator over strictly ascending put-only
// rows into an IngestSource supporting Mark/Rewind over one re-read buffer.
// This lets transaction commit paths feed sorted in-memory write sets directly
// into IngestSorted without copying all rows into a second slice.
type CopyBulkIterSource struct {
	count     int
	pos       int
	mark      int
	save      int
	canonical bool
	holes     int
	segLens   []uint16
	lensAt    func(i int) []uint16
	at        func(i int) (key, value []byte)
}

// NewCopyBulkIterSource constructs an IngestSource backed by random-access
// callback at over [0, count).
func NewCopyBulkIterSource(count int, at func(i int) (key, value []byte)) *CopyBulkIterSource {
	return &CopyBulkIterSource{count: count, at: at}
}

// SetCanonical marks rows yielded by s as already schema-validated and
// canonicalized by the caller so IngestSorted skips redundant per-row schema
// and canonicalization passes while retaining all key/value size and order
// checks.
func (s *CopyBulkIterSource) SetCanonical(enabled bool) *CopyBulkIterSource {
	if s != nil {
		s.canonical = enabled
	}
	return s
}

// PrevalidatedCanonical reports whether rows yielded by s are pre-validated
// canonical JSON documents.
func (s *CopyBulkIterSource) PrevalidatedCanonical() bool {
	return s != nil && s.canonical
}

// SetFixedSchema attaches static-segment lengths and a per-row hole-length
// accessor so IngestSorted builds compact primary leaves directly without
// re-parsing JSON documents.
func (s *CopyBulkIterSource) SetFixedSchema(holes int, segLens []uint16, lensAt func(i int) []uint16) *CopyBulkIterSource {
	if s == nil || holes <= 0 || len(segLens) != holes+1 || lensAt == nil {
		return s
	}
	s.holes = holes
	s.segLens = segLens
	s.lensAt = lensAt
	return s
}

// BulkFixedSchema returns the fixed-schema descriptor for s, if configured.
func (s *CopyBulkIterSource) BulkFixedSchema() (holes int, segLens []uint16, ok bool) {
	if s == nil || s.holes <= 0 || len(s.segLens) != s.holes+1 || s.lensAt == nil {
		return 0, nil, false
	}
	return s.holes, s.segLens, true
}

// BulkRowHoleLens returns the hole lengths for the row most recently yielded by Next.
func (s *CopyBulkIterSource) BulkRowHoleLens() []uint16 {
	if s == nil || s.lensAt == nil || s.mark < 0 || s.mark >= s.count {
		return nil
	}
	return s.lensAt(s.mark)
}

// Next yields the next row from at.
func (s *CopyBulkIterSource) Next() (key, value []byte, remove, ok bool, err error) {
	if s.at == nil {
		return nil, nil, false, false, errors.New("vibedb: nil copy bulk iterator")
	}
	if s.pos >= s.count {
		s.mark = s.pos
		return nil, nil, false, false, nil
	}
	k, v := s.at(s.pos)
	s.mark = s.pos
	s.pos++
	return k, v, false, true, nil
}

// Mark records the position of the row most recently returned by Next.
func (s *CopyBulkIterSource) Mark() { s.save = s.mark }

// Rewind restores the position recorded by Mark.
func (s *CopyBulkIterSource) Rewind() error {
	s.pos = s.save
	return nil
}

// CopyTypedIngestSource feeds strictly ascending, fixed-schema typed column
// windows directly into CopyBulkIngestTyped without formatting or re-parsing
// canonical JSON documents.
type CopyTypedIngestSource struct {
	// QuotedKeys are pre-quoted JSON field prefixes (e.g. `"id":`), sorted
	// strictly ascending by field name.
	QuotedKeys []string
	// RowCount is the total number of rows to ingest.
	RowCount int
	// Window returns typed column slices covering sorted rows
	// [rowStart, rowStart+maxCount) indexed from 0, reusing dst when possible.
	Window func(rowStart, maxCount int, dst []storeio.TypedIngestColumn) []storeio.TypedIngestColumn
	// KeyAt appends the orderedkey encoding of sorted row index absRow to dst.
	KeyAt func(dst []byte, absRow int) []byte
}

// CopyBulkIngestTyped loads a strictly ascending typed column stream directly
// into an empty table as standard single-shape VCS1 compact primary leaves.
// It returns ErrIngestUnsupported when c is non-empty, has active secondary
// indexes, or cannot use sorted ingest.
func (c *Table) CopyBulkIngestTyped(src *CopyTypedIngestSource) (IngestStats, error) {
	if c == nil || src == nil {
		return IngestStats{}, ErrClosed
	}
	return c.ingestTyped(src)
}
