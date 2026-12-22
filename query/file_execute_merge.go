package query

import (
	"math"
	"slices"

	"github.com/thesyncim/vibedb/internal/tableaccess"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibejson/x/keyhash"
)

// A fileMerge folds one execution's partials into its merge frontier, in batch
// order, on the goroutine that called the execution. It is reused by the next
// execution and holds nothing in between.
type fileMerge struct {
	p    *plan
	e    *Exec
	pool *filePool
	opts normalizedFileOptions
	// orderedLimit is primaryOrderedLimit of the plan and its range.
	orderedLimit bool
	spills       spillManager

	// seq is the batch being consumed. When consume also drops the rows of
	// every batch so far, it is the frontier the arenas are rewound against.
	seq  uint64
	err  error
	done bool // the ordered prefix is complete

	orderedRows  int // survives spills that empty the in-memory frontier
	rows         []fileRow
	rowBytes     int64
	resultRows   int
	payloadBytes int64
	rowRuns      []spillRun
	accs         []aggAcc
	// compactAt alternates the consumer's own row arena; see the unordered
	// LIMIT trim below.
	compactAt  int
	groups     []fileGroup
	groupBytes int64
	groupRuns  []spillRun
	buffered   int64

	// What workers read themselves.
	scanned   uint64
	extra     uint64 // parts beside the first of their span
	peakRows  int
	peakBytes int64

	sink tableaccess.Sink // reduce, one func value for every execution
}

func (w *fileWorkspace) mergeFor() *fileMerge {
	if w.merge == nil {
		w.merge = new(fileMerge)
		w.merge.sink = w.merge.reduce
	}
	return w.merge
}

// reset drops every reference to an execution.
func (m *fileMerge) reset() { *m = fileMerge{sink: m.sink} }

// reduce is the sink of an execution that runs on its caller: it reduces and
// consumes each batch while the reader still lends it.
func (m *fileMerge) reduce(b *tableaccess.RowBatch) error {
	pool := m.pool
	if err := (*scanContext)(pool).Err(); err != nil {
		return err
	}
	job := &pool.job
	batch := pool.scan.next(b)
	batch.docs = b
	if job.segments[0] == nil {
		job.segments[0] = new(store.Segment)
	}
	m.consume(m.p.makeFilePartial(
		batch, &job.spaces[0], job.segments[0], job.slots,
		job.arenas[0].begin(batch.seq<<spanPartBits, pool.dropped.Load()),
		job.budget, filePartialDetached,
	))
	pool.scan.seq++
	m.seq++
	if pool.stopped.Load() {
		return errFileExecutionStopped
	}
	return nil
}

// reduceSpan reads, reduces and consumes one span on the calling goroutine.
func (m *fileMerge) reduceSpan(batch fileBatch) {
	m.consume(m.pool.readSpan(0, batch, m))
	m.seq++
}

// consume folds in the partial of batch m.seq. After an error, or once the
// ordered prefix is complete, it drops what speculative batches deliver.
func (m *fileMerge) consume(part filePartial) {
	if part.more {
		m.extra++
	}
	m.scanned += part.scanned
	m.peakRows = max(m.peakRows, int(part.scanned))
	m.peakBytes = max(m.peakBytes, part.readBytes)
	if m.done || m.err != nil {
		return
	}
	err := part.err
	if err == nil {
		err = cancellationError(m.e.Options.Cancel)
	}
	if err == nil {
		err = m.fold(part)
	}
	if err != nil {
		m.err = err
		m.pool.stopped.Store(true)
		return
	}
	m.buffered = max(m.buffered, part.bytes, m.rowBytes+m.groupBytes)
}

func (m *fileMerge) fold(part filePartial) error {
	p, e := m.p, m.e
	switch {
	case p.grouped:
		for i := range part.groups {
			if err := cancellationCheckpoint(e.Options.Cancel, i); err != nil {
				return err
			}
			g := &part.groups[i]
			h := keyhash.String(g.key)
			id, pos, ok := e.file.groupIndex.lookupStringSlot(g.key, h, m.groups)
			if ok {
				dst := &m.groups[id]
				if err := mergeAggs(
					dst.accs, g.accs, p.columns, &e.Workspace.aggregateBudget,
				); err != nil {
					return err
				}
				if g.first < dst.first {
					dst.first = g.first
				}
				continue
			}
			e.file.groupIndex.insertAt(pos, h, len(m.groups))
			m.groups = append(m.groups, *g)
			m.groupBytes += g.bytes
		}
		if m.groupBytes >= m.opts.mergeBytes && len(m.groups) != 0 {
			run, err := m.spills.writeGroups(m.groups)
			if err != nil {
				return err
			}
			m.groupRuns = append(m.groupRuns, run)
			// Clearing rather than replacing the index and the
			// frontier keeps their capacity for the next fill while
			// still dropping every reference to the spilled groups —
			// handing that memory back is the whole point of the
			// spill, and the arena retirement below is the other half
			// of it. The index has to go with them: writeGroups sorted
			// the frontier in place, so the positions it holds are no
			// longer the groups they named.
			e.file.groupIndex.reset()
			clear(m.groups)
			m.groups = m.groups[:0]
			m.groupBytes = 0
			m.pool.dropped.Store(part.key() + 1)
		}
	case p.singleRow:
		if m.accs == nil {
			m.accs = resize(e.file.accs, len(p.columns))
			resetAggs(m.accs)
			e.file.accs = m.accs
		}
		if part.accs == nil {
			break // a span without rows
		}
		if err := mergeAggs(
			m.accs, part.accs, p.columns, &e.Workspace.aggregateBudget,
		); err != nil {
			return err
		}
	default:
		if len(p.order) == 0 {
			admit := len(part.rows)
			if p.hasLimit {
				admit = min(admit, max(p.limit-m.resultRows, 0))
			}
			for i := 0; i < admit; i++ {
				if err := cancellationCheckpoint(e.Options.Cancel, i); err != nil {
					return err
				}
				payload, ok := fileResultPayloadBytes(part.rows[i])
				if !ok || m.payloadBytes > int64(^uint64(0)>>1)-payload {
					return e.Result.resultByteBudgetError(
						m.resultRows+1, int64(^uint64(0)>>1),
					)
				}
				m.payloadBytes += payload
			}
			m.resultRows += admit
			if _, err := e.Result.checkResultBudget(
				len(p.columns), m.resultRows, m.payloadBytes,
			); err != nil {
				return err
			}
		}
		if m.orderedLimit {
			part.rows = part.rows[:min(len(part.rows), p.limit-m.orderedRows)]
			m.orderedRows += len(part.rows)
		}
		if len(p.order) != 0 {
			if len(part.rows) > math.MaxInt-m.resultRows {
				return e.Result.resultByteBudgetError(math.MaxInt, math.MaxInt64)
			}
			m.resultRows += len(part.rows)
		}
		m.rows = append(m.rows, part.rows...)
		if m.orderedLimit && m.orderedRows == p.limit {
			m.done = true
			m.pool.stopped.Store(true)
		}
		m.rowBytes += part.bytes
		// An unordered LIMIT needs only the earliest source ordinals.
		if len(p.order) == 0 && p.hasLimit &&
			len(m.rows) > unorderedTrimThreshold(p.limit) {
			slices.SortFunc(m.rows, compareFileOrdinal)
			m.rows = m.rows[:p.limit]
			// The rows just dropped are the majority, and their bytes live
			// in the workers' arenas, which only their owning goroutine may
			// touch. Re-detaching the few survivors into the consumer's own
			// arena is what makes those generations abandonable — without
			// it, a LIMIT over a corpus with many matches would accumulate
			// every selected row it ever discarded, which is exactly the
			// unbounded frontier the trim exists to prevent.
			//
			// The consumer's arena is double-buffered because the survivors
			// are read out of the buffer the previous trim packed them into
			// while the current trim is writing the next one. Both are
			// bounded by the limit, so neither grows with the corpus.
			survivors := &e.file.compact[m.compactAt]
			m.compactAt ^= 1
			survivors.rewind()
			for i := range m.rows {
				if err := cancellationCheckpoint(e.Options.Cancel, i); err != nil {
					return err
				}
				repacked, err := repackRow(survivors, m.rows[i])
				if err != nil {
					return err
				}
				m.rows[i] = repacked
			}
			m.pool.dropped.Store(part.key() + 1)
			m.rowBytes = estimateRows(m.rows)
		}
		if len(p.order) != 0 && m.rowBytes >= m.opts.mergeBytes && len(m.rows) != 0 {
			run, err := m.spills.writeRows(p, m.rows)
			if err != nil {
				return err
			}
			m.rowRuns = append(m.rowRuns, run)
			// The spilled rows own the bytes they detached, so
			// truncating alone would leave the retained header
			// array pinning every one of them and the frontier
			// would never actually shrink. Clearing first drops
			// the references and keeps only the capacity, and
			// retiring the arenas is the other half: the bytes
			// themselves live in the workers' storage, and only
			// their owning goroutine may abandon it.
			clear(m.rows)
			m.rows = m.rows[:0]
			m.rowBytes = 0
			m.pool.dropped.Store(part.key() + 1)
		}
	}
	return nil
}
