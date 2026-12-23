package query

import (
	"github.com/thesyncim/vibedb/internal/tableaccess"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibejson/x/keyhash"
)

// A fileBatch is one batch of documents on its way to a worker. Its slot owns
// docs; keys are empty when the scan had no use for them.
type fileBatch struct {
	seq   uint64
	base  uint64 // rows in the batches before this one
	docs  *tableaccess.RowBatch
	bytes int64
	// span is set instead of docs when the worker reads the rows itself.
	span *tableaccess.Span
}

// takeFileBatch empties the ring slot of sequence seq and returns it ready to
// fill. The slot keeps its buffers, so a warm execution allocates none.
func takeFileBatch(slots []fileSlot, seq, base uint64) fileBatch {
	docs := &slots[seq%uint64(len(slots))].docs
	docs.Reset()
	return fileBatch{seq: seq, base: base, docs: docs}
}

// advance empties a batch the caller is done with and starts the next one.
func (b *fileBatch) advance() {
	b.base += uint64(b.docs.Len())
	b.bytes = 0
	b.docs.Reset()
}

type fileScanResult struct {
	err       error
	rows      uint64
	batches   uint64
	peakRows  int
	peakBytes int64
}

type filePartial struct {
	seq    uint64
	rows   []fileRow
	groups []fileGroup
	accs   []aggAcc
	bytes  int64
	err    error
	// What a worker read itself; see fileBatch.span.
	scanned   uint64
	readBytes int64
	// more says that the rest of the span follows once this part is consumed,
	// and before how many rows of the span were in the parts before it.
	more   bool
	before int
	at     uint64          // parts of the span before this one
	reader *fileSpanReader // hands the part over when it is full
}

// spanPartBits leaves room in a key for the parts of one span.
const spanPartBits = 24

// key orders parts as they are consumed. It names the arena generation that
// holds a part's rows.
func (part *filePartial) key() uint64 { return part.seq<<spanPartBits + part.at }

type fileRow struct {
	values  []scalar
	order   []scalar
	ordinal uint64
}

type fileGroup struct {
	key     string
	scalars []scalar
	accs    []aggAcc
	first   uint64
	bytes   int64
}

type filePartialMode uint8

const (
	filePartialDetached       filePartialMode = iota // worker rows outlive the batch
	filePartialBorrowed                              // synchronous consumer owns cells before reuse
	filePartialOrdered                               // synchronous consumer, certified primary order
	filePartialOrderedCovered                        // ordered and native bounds cover the predicate
)

// makeFilePartial reduces one batch of raw documents. Workers detach rows
// into an arena because the batch can be reused before the consumer finishes.
// Synchronous small scans borrow scalar bytes until immediate materialization;
// certified primary order also avoids sorting and copying ordering columns.
func (p *plan) makeFilePartial(
	batch fileBatch,
	w *Workspace,
	docs *store.Segment,
	slots []fileSlot,
	arena *fileArena,
	budget *aggregateBudget,
	mode filePartialMode,
) filePartial {
	part := filePartial{seq: batch.seq}
	if err := w.checkCanceled(); err != nil {
		part.err = err
		return part
	}
	if path, lit, ok := p.scalarCountPath(); ok {
		if fast, handled := p.makeFileRawScalarPartial(
			batch, w, slots, path.name, lit,
		); handled {
			return fast
		}
	}
	slot := &slots[batch.seq%uint64(len(slots))]
	if mode != filePartialDetached {
		if fast, handled := p.makeFileRawRowsPartial(
			batch, w, slot, arena, mode,
		); handled {
			return fast
		}
	}
	// The batch Segment carries no postings, and that is a decision, not an
	// omission. Postings are an inverted index over a Segment's top-level keys
	// and scalars; building one costs a hash and a bucket append per member of
	// every document, and this Segment is probed exactly once and then dropped,
	// so the build can never amortize. The filtered-count benchmark covers the
	// most favorable pruning case and still makes the temporary index slower
	// and allocation-heavy; exact results live in docs/performance.md. Real
	// pushdown happens before the scan, against the snapshot's persistent
	// indexes (fileCandidateMasks); once a batch is in hand the compiled
	// predicate's single pass over at most BatchRows rows is already cheaper
	// than indexing them. Candidate selection and the full scan return the same
	// rows by construction, so this changes cost only.
	docs.Reset()
	if mode != filePartialDetached {
		docs.Reserve(batch.docs.Len(), int(batch.bytes), batch.docs.Len()*16)
	}
	ctx := &w.ctx
	if err := ctx.index(batch.docs, docs, w); err != nil {
		part.err = err
		return part
	}
	if path, lit, ok := p.scalarCountPath(); ok {
		w.raws = resize(w.raws, 1)
		raws := w.ctx.cache.AppendField(w.raws[0][:0], docs, path.name)
		w.raws[0] = raws
		w.text = w.text[:0]
		count := 0
		for row, raw := range raws {
			if err := cancellationCheckpoint(w.cancel, row); err != nil {
				part.err = err
				return part
			}
			if rawEqualsScalar(raw, lit, &w.text) {
				count++
			}
		}
		accs := resize(slot.accs, len(p.columns))
		resetAggs(accs)
		for i := range accs {
			accs[i].count = count
		}
		slot.accs, part.accs = accs, accs
		part.bytes = int64(len(accs)) * aggAccStructBytes
		return part
	}
	if err := ctx.extract(p, nil, w); err != nil {
		part.err = err
		return part
	}
	return p.reduceFilePartial(part, batch, w, slot, arena, budget, mode)
}

// index points ctx at rows, parsed into docs.
func (ctx *execCtx) index(rows *tableaccess.RowBatch, docs *store.Segment, w *Workspace) error {
	for row := range rows.Len() {
		if err := cancellationCheckpoint(w.cancel, row); err != nil {
			return err
		}
		if _, err := docs.Append(rows.Doc(row)); err != nil {
			return err
		}
	}
	w.text = w.text[:0]
	w.groupKey = w.groupKey[:0]
	ctx.s, ctx.rows = docs, docs.Len()
	return nil
}

// reduceFilePartial filters the rows extracted into w.ctx and folds them into
// part, which is new or what this function returned for rows before them.
func (p *plan) reduceFilePartial(
	part filePartial,
	batch fileBatch,
	w *Workspace,
	slot *fileSlot,
	arena *fileArena,
	budget *aggregateBudget,
	mode filePartialMode,
) filePartial {
	ctx := &w.ctx
	if err := w.checkCanceled(); err != nil {
		part.err = err
		return part
	}
	var (
		selected []int
		err      error
	)
	if mode == filePartialOrderedCovered {
		selected = w.selected[:0]
		for row := range ctx.rows {
			selected = append(selected, row)
		}
		w.selected = selected
	} else {
		selected, err = p.selectRows(ctx, nil, false, w)
		if err != nil {
			part.err = err
			return part
		}
	}
	if err := w.eval.firstError(); err != nil {
		part.err = err
		return part
	}
	switch {
	case p.grouped:
		byKey := &slot.byKey
		if len(part.groups) == 0 {
			byKey.reset()
		}
		prev := slot.groups
		groups := prev[:len(part.groups)]
		for at, row := range selected {
			if err := cancellationCheckpoint(w.cancel, at); err != nil {
				part.err = err
				return part
			}
			// The grown key buffer goes back into the Workspace. Building the
			// key into w.groupKey[:0] and dropping the result meant every row
			// re-grew the encoding from zero capacity — one to two allocations
			// per grouped row, which no amount of Exec reuse could warm away
			// because nothing retained what the growth bought.
			w.groupKey = p.groupKey(w.groupKey[:0], ctx, row)
			h := keyhash.Bytes(w.groupKey)
			id, pos, ok := byKey.lookupBytesSlot(w.groupKey, h, groups)
			if !ok {
				id = len(groups)
				// One copy serves both the lookup key and the group's own
				// key. Copying twice stored the same bytes twice for every
				// distinct group in every batch.
				key, arenaErr := arena.takeString(w.groupKey)
				if arenaErr != nil {
					part.err = arenaErr
					return part
				}
				g := fileGroup{key: key, first: batch.base + uint64(row)}
				g.scalars, g.bytes, arenaErr = ownScalars(
					arena, ctx, row, nil, nil, p.groupCols,
				)
				if arenaErr != nil {
					part.err = arenaErr
					return part
				}
				g.accs, arenaErr = arena.takeAccs(len(p.columns))
				if arenaErr != nil {
					part.err = arenaErr
					return part
				}
				g.bytes += int64(len(g.key)) + int64(len(g.accs))*aggAccStructBytes + 64
				groups = append(groups, g)
				byKey.insertAt(pos, h, id)
				part.bytes += g.bytes
			}
			if err := p.accumulate(groups[id].accs, ctx, row, budget); err != nil {
				part.err = err
				return part
			}
		}
		// Entries past this batch's group count still hold the previous
		// batch's key, detached scalars, and accumulators. Truncating alone
		// leaves them reachable through the retained capacity, so every ring
		// slot would pin one stale group set for the Exec's whole lifetime;
		// clearing releases them and keeps the storage.
		clearTail(prev, len(groups))
		slot.groups, part.groups = groups, groups
	case p.singleRow:
		accs := part.accs
		if accs == nil {
			accs = resize(slot.accs, len(p.columns))
			resetAggs(accs)
		}
		if err := p.accumulateColumnBatch(accs, ctx, selected, false, budget, w); err != nil {
			part.err = err
			return part
		}
		slot.accs, part.accs = accs, accs
		part.bytes = int64(len(accs)) * aggAccStructBytes
	default:
		return p.makeFileRowsPartial(part, selected, ctx, batch, slot, arena, mode, w)
	}
	return part
}

// makeFileRawScalarPartial is the no-tape lane for a durable COUNT(*) over a
// single top-level scalar equality. The durable source has already validated
// each JSON value, so the common flat-object shape needs only one pass over the
// member/value stream; it does not need a temporary Segment or a column of
// RawValues. A document with an escaped key is handed back to the ordinary
// path, because its decoded spelling may equal the query key.
func (p *plan) makeFileRawScalarPartial(
	batch fileBatch,
	w *Workspace,
	slots []fileSlot,
	key string,
	lit scalar,
) (filePartial, bool) {
	part := filePartial{seq: batch.seq}
	slot := &slots[batch.seq%uint64(len(slots))]
	w.text = w.text[:0]
	count := 0
	for row := range batch.docs.Len() {
		if err := cancellationCheckpoint(w.cancel, row); err != nil {
			part.err = err
			return part, true
		}
		matched, complete := rawTopLevelScalarMatch(
			batch.docs.Doc(row), key, lit, &w.text,
		)
		if !complete {
			return filePartial{}, false
		}
		if matched {
			count++
		}
	}
	accs := resize(slot.accs, len(p.columns))
	resetAggs(accs)
	for i := range accs {
		accs[i].count = count
	}
	slot.accs, part.accs = accs, accs
	part.bytes = int64(len(accs)) * aggAccStructBytes
	return part, true
}
