package driver

import (
	"bytes"
	"context"
	"errors"
	"slices"
	"strings"

	"github.com/thesyncim/vibedb/query"
	ast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibejson"
)

// ErrPagesUnsupported reports that a prepared statement has no resumable
// page form. The caller runs it on the ordinary materialized path instead.
var ErrPagesUnsupported = errors.New("vibedb: statement has no resumable page form")

var errPageInputFull = errors.New("vibedb: page input full")

// replicatedPageRetainBytes bounds the page buffers kept for the next open.
const replicatedPageRetainBytes = 256 << 10

// ReplicatedPages is a pull-based, resumable page producer for one prepared
// single-table SELECT over a replicated read session. Each Next reads at
// most one input page from the borrowed snapshot, strictly after the last
// key it read, and evaluates the statement on that page only. Sorts and
// groups fold their input through spilling page operators and then return
// their output a page at a time. Nothing runs between calls, so the caller
// decides the pace; the session, its cut and the prepared statement must
// outlive the producer. The zero value is ready for OpenPages.
type ReplicatedPages struct {
	prepared *Prepared
	args     []any
	driver   query.PageDriver
	source   keyPageSource
	open     bool
}

// keyPageSource reads one table of a session's snapshot in key order and
// resumes after the last key it read.
type keyPageSource struct {
	state   *txTable
	scratch []byte
	after   []byte
	last    []byte
}

// pagesEligible is the resumable subset: one stored table with no writes
// staged in the session, no subquery (a page is not the relation it would
// read), and a row-wise projection, a global sort or a paged aggregate whose
// state survives a page boundary.
func (s *stmt) pagesEligible(state *txTable) (pagesMode, bool) {
	if state == nil || state.snapshot == nil || state.truncated || state.writes.count() != 0 || state.incarnation == nil || state.incarnation.isColumnar() {
		return 0, false
	}
	mode, ok := s.singleTablePages()
	if mode == pagesWindow {
		return 0, false
	}
	return mode, ok
}

// OpenPages binds values and prepares dst to produce this statement's rows
// in pages. It returns ErrPagesUnsupported, with dst untouched, when the
// statement has no resumable form.
func (p *Prepared) OpenPages(ctx context.Context, values []any, dst *ReplicatedPages) error {
	if dst == nil || dst.open {
		return errors.New("vibedb: OpenPages requires a closed destination")
	}
	if err := p.usable(); err != nil {
		return err
	}
	if p.backend != nil || !p.ReturnsRows() || p.session == nil || p.session.conn == nil || p.session.conn.tx == nil {
		return ErrPagesUnsupported
	}
	s := p.statement
	if s.tree == nil || s.tree.Kind != ast.KindSelect || s.query == nil {
		return ErrPagesUnsupported
	}
	state, ok := p.session.conn.tx.tables[s.query.Table()]
	if !ok {
		return ErrPagesUnsupported
	}
	if _, ok := s.pagesEligible(state); !ok {
		return ErrPagesUnsupported
	}
	if err := p.session.ready(ctx); err != nil {
		return err
	}
	// Later pages read the arguments again, after the caller has reused the
	// request that holds their bytes.
	args, err := p.bindValues(ownedValues(values))
	if err != nil {
		return err
	}
	if err := s.checkReadIntents(args, nil); err != nil {
		clear(args)
		return err
	}
	exec := &p.session.conn.exec
	if err := dst.driver.Open(s.query, exec, args, query.PageLimits{
		Input: cursorPageRows, Output: cursorPageRows, Retain: replicatedPageRetainBytes,
	}); err != nil {
		_ = dst.driver.Close()
		clear(args)
		return err
	}
	dst.prepared, dst.args, dst.open = p, args, true
	dst.source.state, dst.source.after = state, dst.source.after[:0]
	return nil
}

func ownedValues(values []any) []any {
	owned := slices.Clone(values)
	for i, value := range owned {
		switch v := value.(type) {
		case []byte:
			owned[i] = bytes.Clone(v)
		case string:
			owned[i] = strings.Clone(v)
		case *string:
			if v != nil {
				s := strings.Clone(*v)
				owned[i] = &s
			}
		case query.Number:
			owned[i] = query.Number(strings.Clone(string(v)))
		case *query.Number:
			if v != nil {
				n := query.Number(strings.Clone(string(*v)))
				owned[i] = &n
			}
		case vibejson.RawValue:
			v.Src = bytes.Clone(v.Src)
			owned[i] = v
		}
	}
	return owned
}

// Columns returns the statement's output column names.
func (r *ReplicatedPages) Columns() []string {
	if r == nil || r.prepared == nil {
		return nil
	}
	return r.prepared.statement.query.Columns()
}

// LastKey is the last primary storage key read, borrowed until the next
// call. Rows of a projection page come from keys up to and including it.
func (r *ReplicatedPages) LastKey() []byte { return r.source.after }

// Next returns the next batch of output rows, reading at most inputRows
// documents. The batch can be empty while input remains; ok is false only
// at the end. The cursor borrows the producer and expires on the next call.
func (r *ReplicatedPages) Next(ctx context.Context, inputRows int) (query.Cursor, bool, error) {
	if r == nil || !r.open {
		return query.Cursor{}, false, ErrPreparedClosed
	}
	if err := ctx.Err(); err != nil {
		return query.Cursor{}, false, err
	}
	if inputRows <= 0 {
		inputRows = cursorPageRows
	}
	e := &r.prepared.session.conn.exec
	rows, size := e.Options.ResultRows, e.Options.ResultBytes
	e.Options.ResultRows, e.Options.ResultBytes = -1, -1
	defer func() { e.Options.ResultRows, e.Options.ResultBytes = rows, size }()
	r.driver.Resize(inputRows)
	return r.driver.Step(&r.source)
}

// Rewind reports that the source only moves forward.
func (r *keyPageSource) Rewind(int) bool { return false }

// ReadPage reads up to limit documents after the last key. Rows a split left
// outside this cut's ownership are dropped before evaluation, as on every
// other read of a partial cut.
func (r *keyPageSource) ReadPage(_, limit int, sink *query.PageSink) (bool, error) {
	state := r.state
	partial := state.readCut != nil && !state.readCut.FullOwnership()
	seen := 0
	r.last = r.last[:0]
	var err error
	r.scratch, err = state.snapshot.RangeAfterRawBuffer(r.after, r.scratch, func(key, value []byte) error {
		if seen == limit {
			return errPageInputFull
		}
		seen++
		r.last = append(r.last[:0], key...)
		if partial && !state.Keep(key) {
			return nil
		}
		return sink.Append(value)
	})
	if seen > 0 {
		r.after, r.last = r.last, r.after
	}
	if errors.Is(err, errPageInputFull) {
		return true, nil
	}
	return false, err
}

// Close releases operator state and spill files. The producer can be
// reopened afterwards.
func (r *ReplicatedPages) Close() error {
	if r == nil || !r.open {
		return nil
	}
	err := r.driver.Close()
	if r.prepared != nil && r.prepared.session != nil && r.prepared.session.conn != nil {
		r.prepared.session.conn.exec.ClearBorrowedViews()
	}
	clear(r.args)
	r.prepared, r.source.state, r.args = nil, nil, nil
	r.open = false
	return err
}
