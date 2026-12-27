package query

import (
	"errors"
	"fmt"

	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
)

// --- the filter scan ---------------------------------------------------------

// scanBatch is how many documents one filter pass covers.
//
// It is the same order as the durable backend's own batch and for the same
// reason: the scratch Segment holding the batch, the columns extracted from it,
// and the selection written back all want to stay in cache, and a batch large
// enough to spill them turns a filter pass into a memory-bandwidth problem. A
// batch far smaller would pay the per-pass setup — the Segment reset, the
// column classification — once per handful of documents instead of once per
// cache-sized run.
const scanBatch = 256

// scanBatchBytes bounds a batch by its document bytes as well as its count, so
// a collection of megabyte documents does not build a 256-megabyte scratch
// Segment to filter 256 rows.
const scanBatchBytes = 1 << 20

// A Filter feeds documents through a prepared statement's WHERE and reports the
// ones it selects.
//
// A caller enumerates its own table — which is the only arrangement that
// works for both an in-memory snapshot and a page-backed one, and the only one
// that lets a caller overlay a transaction's own uncommitted writes on the scan
// — and hands each document to [Filter.Add]. Matching documents are reported to
// the visit function in the order they were added.
//
// Both key and doc are copied on the way in, so a caller may hand over the
// borrowed bytes a page-backed scan yields without cloning them first. They are
// []byte rather than string for exactly that reason: a durable scan hands its
// callback borrowed bytes, and a string parameter would make every document in
// the table pay one heap allocation to be rejected by the predicate. The
// key and doc a visit receives borrow the Filter's own batch buffers and are
// valid until the next Add; a visitor that keeps either copies it.
//
// A Filter is single-consumer and is owned by the [DMLStatement] that made it:
// its batch buffers and scratch Segment are retained across executions, which
// is what keeps a prepared mutation's scan cost constant rather than
// proportional to how many times it has run, and which means one statement has
// exactly one Filter at a time. It borrows the [Exec] it was made with and
// stays valid until that Exec is reused by anything else.
type Filter struct {
	plan      *plan
	statement *Statement
	e         *Exec
	docs      store.Segment
	visit     func(key, doc []byte) error

	// The pending batch: keys packed end to end in keyBuf with one end-offset
	// per row in keyEnds, and documents likewise in buf and ends. All four are
	// retained across batches, so a warmed Filter reuses them and a scan that
	// rejects every document allocates nothing at all.
	keyBuf  []byte
	keyEnds []int
	buf     []byte
	ends    []int
	err     error
	masks   []store.Mask
}

// Candidates returns the rows of snapshot that its indexes allow the filter
// to select, and false when no index narrows them. The caller still offers
// each one to [Filter.Add]. The masks are valid until the filter's next use.
func (f *Filter) Candidates(snapshot *durable.Snapshot) ([]store.Mask, bool, error) {
	if f.plan == nil || f.err != nil {
		return nil, false, f.err
	}
	memoryBytes, err := normalizeHeapMemoryBytes(f.e.Options)
	if err != nil {
		return nil, false, err
	}
	masks, _, err := f.plan.fileCandidateMasksBounded(snapshot, &f.e.file.index, &f.e.Workspace, memoryBytes, false)
	if err != nil || masks == nil {
		return nil, false, err
	}
	// Filtering a batch reuses the workspace the masks are in.
	f.masks = append(f.masks[:0], masks...)
	return f.masks, true, nil
}

// Filter begins a filtered pass over the statement's table, binding args.
//
// The returned Filter reports every document the statement's WHERE selects. A
// statement that acts on every document — a DELETE with no WHERE — returns a
// Filter that selects everything, so a caller writes one loop rather than two.
// A statement that needs no scan at all is a caller error, because it means the
// caller was about to read a table for nothing; [DMLStatement.RowSelection]
// is the question to ask first.
func (d *DMLStatement) Filter(e *Exec, args []any, visit func(key, doc []byte) error) (*Filter, error) {
	if e == nil {
		return nil, fmt.Errorf("query: Filter requires a non-nil Exec")
	}
	if visit == nil {
		return nil, fmt.Errorf("query: Filter requires a visit function")
	}
	if sel := d.RowSelection(); sel != SelectsEveryRow && sel != SelectsByRowFilter {
		// A predicate the row filter cannot evaluate must never be dropped:
		// that would select every row.
		return nil, fmt.Errorf(
			"query: %s has no document scan to filter: it selects by %s", d.kind, sel)
	}
	f := &d.scan
	f.reset()
	// Drop the previous pass before any validation that can return without a
	// Filter. In particular, a pre-canceled call must not leave the prepared
	// statement retaining an Exec and callback the caller never received.
	f.e, f.visit, f.plan, f.statement, f.err = nil, nil, nil, nil, nil
	w := &e.Workspace
	w.clearBorrowedViews()
	w.cancel = e.Options.Cancel
	if err := w.checkCanceled(); err != nil {
		return nil, err
	}
	w.resetJoinBindings()
	if d.filter == nil {
		// A DELETE with no WHERE. There is no predicate to compile and no
		// column to extract, so the batch machinery is bypassed entirely and
		// every document is reported as it arrives.
		f.e, f.visit = e, visit
		return f, nil
	}
	if d.filter.nested != nil && d.filter.nested.scalar != nil {
		// The document filter runs path predicates only. A predicate it
		// cannot evaluate must never be dropped: that would select every row.
		return nil, fmt.Errorf("query: mutation filter has a scalar predicate the document filter cannot evaluate")
	}
	if err := d.filter.bind(args); err != nil {
		return nil, err
	}
	p, err := d.filter.q.compiled()
	if err != nil {
		return nil, err
	}
	if len(p.joins) != 0 {
		// Unreachable through the parser, which gives a DML statement exactly
		// one range variable. It is checked anyway because the cost is one
		// comparison and the alternative is a nil inner binding faulting inside
		// the filter phase.
		return nil, fmt.Errorf("query: a mutation cannot join; its condition reads one table")
	}
	memoryBytes, err := normalizeHeapMemoryBytes(e.Options)
	if err != nil {
		return nil, err
	}
	w.heapWorkBudget.begin(memoryBytes)
	// A mutation scans several bounded batches through one Workspace. Pointing
	// the decoded-text high-water path at the same account makes repeated
	// refills charge retained capacity, not total bytes scanned, while
	// containment tapes share that one execution limit. The fixed batch itself
	// follows the durable target semantics and remains bounded by scanBatch and
	// scanBatchBytes rather than being treated as resident-capacity admission.
	w.heapWorkParent = &w.heapWorkBudget
	w.heapWorkTextReserved = 0
	w.eval.setWork(&w.heapWorkBudget)
	f.e, f.visit, f.plan, f.statement = e, visit, p, d.filter
	return f, nil
}

// Add offers one document to the filter. It reports the first error the pass
// has seen, whether from the filter itself or from a visit.
func (f *Filter) Add(key, doc []byte) error {
	if f.err != nil {
		return f.err
	}
	if err := f.e.Workspace.checkCanceled(); err != nil {
		return f.fail(err)
	}
	if f.plan == nil {
		if err := f.visit(key, doc); err != nil {
			return f.fail(err)
		}
		if err := f.e.Workspace.checkCanceled(); err != nil {
			return f.fail(err)
		}
		return nil
	}
	f.keyBuf = append(f.keyBuf, key...)
	f.keyEnds = append(f.keyEnds, len(f.keyBuf))
	f.buf = append(f.buf, doc...)
	f.ends = append(f.ends, len(f.buf))
	if len(f.ends) >= scanBatch || len(f.buf) >= scanBatchBytes {
		return f.flush()
	}
	return nil
}

// Done filters whatever is still buffered and reports the pass's outcome.
func (f *Filter) Done() error {
	if f.err != nil {
		return f.err
	}
	if err := f.e.Workspace.checkCanceled(); err != nil {
		return f.fail(err)
	}
	if f.plan == nil {
		return nil
	}
	return f.flush()
}

// row answers the key and document at batch position i.
func (f *Filter) row(i int) (key, doc []byte) {
	keyStart, docStart := 0, 0
	if i > 0 {
		keyStart, docStart = f.keyEnds[i-1], f.ends[i-1]
	}
	return f.keyBuf[keyStart:f.keyEnds[i]], f.buf[docStart:f.ends[i]]
}

// Release drops the storage the filter retains, including its scratch Segment.
func (f *Filter) Release() {
	if f == nil {
		return
	}
	f.docs.Reset()
	f.keyBuf, f.keyEnds, f.buf, f.ends, f.masks = nil, nil, nil, nil, nil
}

// flush filters one batch.
//
// The arrangement — reset a scratch Segment, append the batch's documents,
// extract the filter columns, select — is the durable backend's own
// makeFilePartial with the reduction removed. Reaching the filter phase through
// the plan's methods rather than through a predicate walk of our own is the
// whole point: the rows this reports are the rows a SELECT over the same
// documents would have kept, because the selection is literally the same call.
func (f *Filter) flush() error {
	if len(f.ends) == 0 {
		return nil
	}
	defer f.reset()
	docs := &f.docs
	// A one-row mutation shouldn't allocate two bulk arenas per statement.
	// Keep large rows and scans on the plan so closing it frees their storage.
	if len(f.ends) == 1 && len(f.buf) <= 1024 {
		w := &f.e.Workspace
		if w.pointFilterDocs == nil {
			w.pointFilterDocs = new(store.Segment)
			w.pointFilterDocs.Reserve(1, 1024, 32)
		}
		docs = w.pointFilterDocs
	}
	docs.Reset()
	start := 0
	for row, end := range f.ends {
		if err := cancellationCheckpoint(f.e.Workspace.cancel, row); err != nil {
			return f.fail(err)
		}
		if _, err := docs.Append(f.buf[start:end]); err != nil {
			// A stored document that no longer parses is a corrupt table,
			// not a user error, and naming the key is the only thing that makes
			// it actionable — which is why the batch keeps its keys alongside
			// its bytes rather than deriving them afterwards.
			key, _ := f.row(row)
			f.err = fmt.Errorf("query: document %q did not parse during a filtered scan: %w", key, err)
			return f.err
		}
		start = end
	}
	w := &f.e.Workspace
	w.text = w.text[:0]
	w.lateText = w.lateText[:0]
	w.interner.Reset()
	ctx := &w.ctx
	ctx.s, ctx.rows = docs, docs.Len()
	if err := ctx.extract(f.plan, nil, w); err != nil {
		return f.fail(err)
	}
	selected, err := f.plan.selectRows(ctx, nil, false, w)
	if err != nil {
		return f.fail(err)
	}
	if err := w.eval.firstError(); err != nil {
		return f.fail(err)
	}
	for at, row := range selected {
		if err := cancellationCheckpoint(w.cancel, at); err != nil {
			return f.fail(err)
		}
		if err := f.visit(f.row(row)); err != nil {
			return f.fail(err)
		}
		if err := w.checkCanceled(); err != nil {
			return f.fail(err)
		}
	}
	return nil
}

func (f *Filter) fail(err error) error {
	if f.statement != nil {
		err = f.statement.translateSQLPathComparisonError(err)
	}
	f.err = err
	if errors.Is(err, ErrCanceled) {
		f.e.Workspace.clearBorrowedViews()
		f.e.Workspace.resetJoinBindings()
		f.e, f.visit = nil, nil
	}
	return err
}

func (f *Filter) reset() {
	f.keyBuf = f.keyBuf[:0]
	f.keyEnds = f.keyEnds[:0]
	f.buf = f.buf[:0]
	f.ends = f.ends[:0]
}
