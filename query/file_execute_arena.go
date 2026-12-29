package query

import (
	"fmt"
	"math"
	"math/bits"
	"slices"

	"github.com/thesyncim/vibejson/x/byteview"
)

// A fileArena is one batch's bump storage for everything its partial detaches
// and hands to the consumer: the scalar bytes of projected rows and group keys,
// the scalar headers addressing them, and the group accumulators.
//
// The consumer holds what it is given until the execution materializes its
// Result, and that retention is the reason to own the storage rather than an
// argument against it: "the consumer keeps it" says the bytes must outlive the
// batch ring, not that they must be bought fresh. Before these arenas existed a
// projected row cost two allocations and a distinct group four, per row and per
// batch — 1,564 and 6,784 allocations on the two shapes the alloc test measures,
// which no amount of Exec reuse could warm away because nothing retained what
// they bought.
//
// Growth replaces the backing array rather than copying it: views already handed
// out keep pointing at the superseded array, which stays alive exactly as long
// as the rows referencing it do, and the successor starts empty. The successor
// is sized to hold everything handed out since the arena was last rewound, not
// merely the request that overflowed, so a batch that needs the same total again
// finds it in one array instead of growing through the same sequence forever.
type fileArena struct {
	bytes []byte
	heads []scalar
	accs  []aggAcc
	// used is how many bytes this array and every array it superseded have
	// handed out since the last rewind. It is the growth target; see above.
	used int
	// seq is the key of the part whose storage this is, and live says whether it
	// holds any. See fileArenaSet.
	seq  uint64
	live bool
}

// A fileArenaSet is one worker's arena generations, one per batch in flight.
//
// A single bump arena per worker cannot work, and the reason is worth stating
// because the obvious repair does not work either. The arena has to be rewound
// somewhere, or a LIMIT over a large corpus accumulates every row it ever
// discarded; but a worker's storage may only be rewound once the consumer has
// dropped every row in it, and the newest thing in a single arena is always the
// batch the worker just finished — which is by construction one the consumer has
// not reached. A rewind conditioned on that never fires when the pipeline is
// busy: the race-detector regression test showed retention depending on whether
// the scheduler happened to leave workers idle. A bound that holds only when
// the machine is not busy is not a bound; measured provenance lives in
// docs/performance.md.
//
// Giving each batch its own generation makes the question answerable. A
// generation is reusable once the consumer's drop frontier has passed the batch
// it belongs to, which is a fact about that batch alone and becomes true in
// finite time for every one of them. Sets grow to the number of generations
// actually in flight: for a shape that drops — a spill, or an unordered LIMIT's
// trim — that is a handful, and for one that never drops it is one per batch,
// which is correct, because such an execution really does retain every row it
// selected. Either way the set is retained by the Exec, so the next execution of
// the same shape reuses all of them and allocates nothing.
type fileArenaSet struct {
	gens []fileArena
	at   int
	// full is the drop frontier at which every generation was in use, or -1.
	full int64
}

// reset marks every generation free for a new execution. The buffers keep their
// capacity; each is rewound when begin hands it out.
func (s *fileArenaSet) reset() {
	for i := range s.gens {
		s.gens[i].live = false
	}
	s.at, s.full = 0, -1
}

// begin returns the generation batch seq will pack into, given the consumer's
// drop frontier. It prefers a generation the consumer has finished with, and
// adds one only when every existing generation still holds rows someone can
// read.
//
// The scan starts after the generation used last so that the set is walked in
// age order, which is the order generations become reusable in: the oldest is
// the likeliest to have been dropped.
func (s *fileArenaSet) begin(seq, dropped uint64) *fileArena {
	for i := range s.gens {
		if s.full == int64(dropped) {
			break // nothing was dropped since the last look
		}
		at := (s.at + 1 + i) % len(s.gens)
		g := &s.gens[at]
		if g.live && g.seq >= dropped {
			continue
		}
		s.at = at
		g.rewind()
		g.seq, g.live = seq, true
		return g
	}
	s.full = int64(dropped)
	s.gens = append(s.gens, fileArena{seq: seq, live: true})
	s.at = len(s.gens) - 1
	return &s.gens[s.at]
}

// retained is how many bytes the set's generations hold, for the tests that
// assert the bound.
func (s *fileArenaSet) retained() int {
	n := 0
	for i := range s.gens {
		n += cap(s.gens[i].bytes)
	}
	return n
}

// rewind empties one generation.
//
// The stale headers past the new length are deliberately not cleared. Every
// pointer a detached scalar holds points into this generation's own byte
// storage, so once its capacity has converged and no array is being superseded,
// a stale header pins nothing the generation was not keeping anyway — and
// clearing would cost a pass over the whole high-water frontier on every batch.
func (a *fileArena) rewind() {
	a.bytes, a.heads, a.accs = a.bytes[:0], a.heads[:0], a.accs[:0]
	a.used = 0
}

// takeBytes reserves exactly n bytes and returns them as an empty slice capped
// at n, so appends into it land in the arena and cannot be seen past their
// reservation. The exact capping is what lets one reservation serve a whole row:
// see ownScalarInto for why the storage a row is packed into must never move
// while the row is being packed.
func (a *fileArena) takeBytes(n int) ([]byte, error) {
	if n < 0 || a.used > int(^uint(0)>>1)-n {
		return nil, fmt.Errorf("query: durable result arena byte size overflows int")
	}
	nextUsed := a.used + n
	nextCapacity := cap(a.bytes)
	if cap(a.bytes)-len(a.bytes) < n {
		nextCapacity = growCap(cap(a.bytes), nextUsed)
	}
	a.used = nextUsed
	if cap(a.bytes)-len(a.bytes) < n {
		a.bytes = make([]byte, 0, nextCapacity)
	}
	at := len(a.bytes)
	a.bytes = a.bytes[:at+n]
	return a.bytes[at : at : at+n], nil
}

// reserveHeads ensures n more scalar headers fit without extending the active
// span. It lets a batch reserve once before any returned row can pin the
// current array; takeHeads remains the per-row partitioning operation.
func (a *fileArena) reserveHeads(n int) error {
	if n < 0 || len(a.heads) > int(^uint(0)>>1)-n {
		return fmt.Errorf("query: durable result scalar arena overflows int")
	}
	required := len(a.heads) + n
	nextCapacity := cap(a.heads)
	if cap(a.heads)-len(a.heads) < n {
		nextCapacity = growCap(cap(a.heads), required)
	}
	if cap(a.heads)-len(a.heads) < n {
		a.heads = make([]scalar, 0, nextCapacity)
	}
	return nil
}

// takeHeads reserves n scalar headers. Their contents are whatever a previous
// batch left; every caller fills each header it takes before anyone reads it.
func (a *fileArena) takeHeads(n int) ([]scalar, error) {
	if err := a.reserveHeads(n); err != nil {
		return nil, err
	}
	at := len(a.heads)
	a.heads = a.heads[:at+n]
	return a.heads[at : at+n : at+n], nil
}

// takeAccs reserves n zeroed accumulators. These are zeroed where the headers
// are not, because an accumulator is folded into rather than assigned, so a
// previous batch's tallies would be counted as this one's.
func (a *fileArena) takeAccs(n int) ([]aggAcc, error) {
	if n < 0 || len(a.accs) > int(^uint(0)>>1)-n {
		return nil, fmt.Errorf("query: durable result aggregate arena overflows int")
	}
	required := len(a.accs) + n
	nextCapacity := cap(a.accs)
	if cap(a.accs)-len(a.accs) < n {
		nextCapacity = growCap(cap(a.accs), required)
	}
	if cap(a.accs)-len(a.accs) < n {
		a.accs = make([]aggAcc, 0, nextCapacity)
	}
	at := len(a.accs)
	a.accs = a.accs[:at+n]
	out := a.accs[at : at+n : at+n]
	resetAggs(out)
	return out, nil
}

// takeString copies src into the arena and returns it as a string. The result is
// used as a map key by both the per-batch group index and the consumer's group
// frontier, so it stays valid exactly as long as the generation does — which is
// until the consumer has dropped the batch, and every map holding such a key is
// cleared by the same drop.
func (a *fileArena) takeString(src []byte) (string, error) {
	dst, err := a.takeBytes(len(src))
	if err != nil {
		return "", err
	}
	return byteview.String(append(dst, src...)), nil
}

// ownScalars detaches one row's scalars — the value column of each entry in
// cols, then of each entry in order, then each of groupCols — into a single
// span of the worker's scalar headers backed by a single span of its byte
// arena, and reports the retained size the spill accounting charges for them.
// Callers pass the two roles they have: a projected row passes cols and order,
// a group passes groupCols.
//
// Packing is what makes it worth having: the headers and the bytes are one
// reservation each regardless of how many columns a row projects or orders by,
// and the byte span is sized exactly, in one sizing pass, from the same aliasing
// tests ownScalarInto applies — so the two passes cannot disagree and overrun
// the reservation. Sizing exactly also means the span is never grown, which is
// the invariant the returned views depend on: a later append that moved it would
// silently repoint every scalar handed out for an earlier column of the row.
func (a *fileArena) ownScalars(
	ctx *execCtx,
	row int,
	cols []planColumn,
	order []planOrder,
	groupCols []int,
) ([]scalar, int64, error) {
	n := len(cols) + len(order) + len(groupCols)
	if n == 0 {
		return nil, 0, nil
	}
	need := 0
	for i := range cols {
		if cols[i].value >= 0 {
			need += scalarOwnBytes(ctx.values[cols[i].value][row])
		}
	}
	for i := range order {
		need += scalarOwnBytes(ctx.values[order[i].value][row])
	}
	for _, col := range groupCols {
		need += scalarOwnBytes(ctx.values[col][row])
	}
	// A zero-length reservation still has to be non-nil, so that a scalar whose
	// raw bytes are empty but not nil keeps that shape — Cell.JSON distinguishes
	// the two. Hence the floor of one byte.
	arena, err := a.takeBytes(max(need, 1))
	if err != nil {
		return nil, 0, err
	}
	out, err := a.takeHeads(n)
	if err != nil {
		return nil, 0, err
	}
	out = out[:0]
	for i := range cols {
		var s scalar
		if cols[i].value >= 0 {
			arena, s = ownScalarInto(arena, ctx.values[cols[i].value][row])
		}
		out = append(out, s)
	}
	for i := range order {
		var s scalar
		arena, s = ownScalarInto(arena, ctx.values[order[i].value][row])
		out = append(out, s)
	}
	for _, col := range groupCols {
		var s scalar
		arena, s = ownScalarInto(arena, ctx.values[col][row])
		out = append(out, s)
	}
	return out, int64(n)*scalarStructBytes + int64(need), nil
}

// repackRow re-detaches a surviving row into a, so that the storage a worker
// packed it into can be abandoned. It is ownScalars applied to an already
// detached row rather than to a batch column, and it holds the same invariant:
// the byte span is sized exactly first, so it is never grown while the views
// into it are being handed out.
func (a *fileArena) repackRow(r fileRow) (fileRow, error) {
	n := len(r.values) + len(r.order)
	if n == 0 {
		return r, nil
	}
	need := 0
	for _, s := range r.values {
		need += scalarOwnBytes(s)
	}
	for _, s := range r.order {
		need += scalarOwnBytes(s)
	}
	arena, err := a.takeBytes(max(need, 1))
	if err != nil {
		return fileRow{}, err
	}
	out, err := a.takeHeads(n)
	if err != nil {
		return fileRow{}, err
	}
	out = out[:0]
	for _, s := range r.values {
		var d scalar
		arena, d = ownScalarInto(arena, s)
		out = append(out, d)
	}
	for _, s := range r.order {
		var d scalar
		arena, d = ownScalarInto(arena, s)
		out = append(out, d)
	}
	values := len(r.values)
	return fileRow{
		values:  out[:values:values],
		order:   out[values:len(out):len(out)],
		ordinal: r.ordinal,
	}, nil
}

// A classified scalar's fields overlap: classifyRawInto gives a number the same
// slice for num and raw, and gives an unescaped string an sval that points
// inside raw, between the quotes. Detaching each field independently would
// therefore store a number's digits twice and an unescaped string's content
// twice. Copying raw once and re-deriving the views that came from it keeps
// every field's contents identical while copying each byte once.
//
// The alias tests are exact rather than heuristic. A number's num is raw by
// construction, checked by pointer identity. An unescaped string is exactly its
// raw bytes minus the two quotes, and any escape shrinks the decoded form by at
// least one byte, so len(sval)+2 == len(raw) holds precisely when no escape was
// resolved — which is the only case where sval points into raw. An escaped
// string's sval lives in the classification arena and is detached on its own.
//
// They are functions rather than inline expressions because three places must
// agree on them exactly: the sizing pass, the packing pass, and the spill
// accounting. A disagreement between the first two would overrun a row's arena
// and silently repoint scalars already handed out; a disagreement with the
// third would mis-budget the spill threshold.
func numAliasesRaw(s scalar) bool {
	return len(s.num) != 0 && len(s.num) == len(s.raw) && &s.num[0] == &s.raw[0]
}

func svalAliasesRaw(s scalar) bool {
	return s.kind == kindString && len(s.raw) == len(s.sval)+2
}

// scalarOwnBytes is the number of arena bytes detaching s copies.
func scalarOwnBytes(s scalar) int {
	n := len(s.raw)
	if !numAliasesRaw(s) {
		n += len(s.num)
	}
	if !svalAliasesRaw(s) {
		n += len(s.sval)
	}
	return n
}

// ownScalarInto detaches s from the document it was classified against, so it
// can outlive the batch that produced it, by packing the bytes it must own into
// arena. It returns the extended arena and the detached scalar.
//
// The caller must have reserved scalarOwnBytes(s) of spare capacity: the views
// returned for earlier scalars point into arena, so an append that grew it
// would leave them addressing freed storage. Reserving exactly what the whole
// row needs up front is what makes one allocation serve every column of a row.
func ownScalarInto(arena []byte, s scalar) ([]byte, scalar) {
	numAliases, svalAliases := numAliasesRaw(s), svalAliasesRaw(s)
	raw := arena
	if s.raw != nil {
		arena, raw = appendArena(arena, s.raw)
	} else {
		raw = nil
	}
	s.raw = raw
	switch {
	case numAliases:
		s.num = raw
	case s.num != nil:
		arena, s.num = appendArena(arena, s.num)
	}
	switch {
	case svalAliases:
		s.sval = byteview.String(raw[1 : len(raw)-1])
	case s.sval != "":
		var view []byte
		arena, view = appendArena(arena, byteview.Bytes(s.sval))
		s.sval = byteview.String(view)
	}
	return arena, s
}

// appendArena copies src onto arena and returns the extended arena together
// with a capacity-clipped view of the copy, so a later append into the arena
// can never be seen through the view.
func appendArena(arena, src []byte) ([]byte, []byte) {
	start := len(arena)
	arena = append(arena, src...)
	return arena, arena[start:len(arena):len(arena)]
}

// The struct sizes the spill accounting charges. They are constants rather
// than unsafe.Sizeof so this package keeps no unsafe scope of its own;
// TestSpillAccountingStructSizes asserts they still match the real layouts, so
// a field added to either type cannot silently un-budget the spill threshold.
//
// The previous constant here was 48 for both, which under-charged a scalar by
// 40 bytes and made a spill trigger at roughly twice its configured target.
//
// Each size is the 32-bit layout plus the extra bytes 64-bit words and
// alignment add; wordIs64 is 1 on a 64-bit target and 0 otherwise.
const (
	wordIs64           = bits.UintSize / 64
	wordBytes          = bits.UintSize / 8
	sliceBytes         = 3 * wordBytes
	stringBytes        = 2 * wordBytes
	interfaceBytes     = 2 * wordBytes
	scalarStructBytes  = 48 + 40*wordIs64
	fileRowStructBytes = 32 + 24*wordIs64
	aggAccStructBytes  = 52 + (64-52)*wordIs64
)

// scalarBytes is the retained size of one detached scalar: the struct itself
// plus the storage ownScalar cloned for it. num and sval are counted only when
// they are separate allocations, mirroring ownScalar's aliasing exactly, so the
// spill threshold reflects bytes actually held.
func scalarBytes(s scalar) int64 {
	return int64(scalarStructBytes) + int64(scalarOwnBytes(s))
}

func rowBytes(r fileRow) int64 {
	n := int64(fileRowStructBytes)
	for _, s := range r.values {
		n += scalarBytes(s)
	}
	for _, s := range r.order {
		n += scalarBytes(s)
	}
	return n
}

func fileResultPayloadBytes(r fileRow) (int64, bool) {
	var bytes int64
	for i := range r.values {
		add := resultCellPayloadBytes(cellFromScalar(r.values[i]))
		if add < 0 || bytes > int64(^uint64(0)>>1)-add {
			return 0, false
		}
		bytes += add
	}
	return bytes, true
}

func estimateRows(rows []fileRow) int64 {
	var n int64
	for i := range rows {
		n += rowBytes(rows[i])
	}
	return n
}

func mergeAggs(
	dst, src []aggAcc,
	columns []planColumn,
	budget *aggregateBudget,
) error {
	for i := range dst {
		d := &dst[i]
		s := src[i]
		d.count += s.count
		if !s.hasNumber() {
			continue
		}
		switch columns[i].agg {
		case aggSum, aggAvg:
			if s.flags&aggFlagFloat8 != 0 {
				// Partial float8 sums combine by float8pl, as PostgreSQL's
				// parallel float8_combine does.
				if err := d.addFloat(math.Float64frombits(uint64(s.smallCoeff)), s.numN); err != nil {
					return err
				}
				continue
			}
			d.noteScale(s.dscale)
			if d.flags&aggFlagOverflow == 0 && s.flags&aggFlagOverflow == 0 && s.flags&aggFlagInlineSum != 0 {
				if err := d.lease.reserve(budget, aggregateAccBaseBytes); err != nil {
					return err
				}
				if d.flags&aggFlagInlineSum == 0 {
					d.flags |= aggFlagInlineSum
					d.smallCoeff = s.smallCoeff
					d.smallScale = s.smallScale
					d.numN = s.numN
					continue
				}
				if sum, scale, ok := addSmallDecimals(d.smallCoeff, d.smallScale, s.smallCoeff, s.smallScale); ok {
					d.smallCoeff = sum
					d.smallScale = scale
					d.numN += s.numN
					continue
				}
			}
			dn, err := d.number(budget)
			if err != nil {
				return err
			}
			if s.flags&aggFlagOverflow == 0 && s.flags&aggFlagInlineSum != 0 {
				if err := dn.sum.addCompact(s.smallCoeff, s.smallScale, intDigits64(s.smallCoeff), &d.lease, budget); err != nil {
					return err
				}
				dn.n += s.numN
			} else if s.num != nil {
				if err := dn.sum.addSum(&s.num.sum, &d.lease, budget); err != nil {
					return err
				}
				dn.n += s.num.n
			}
		case aggMin, aggMax:
			if err := d.mergeExtreme(columns[i].agg, ExtremeOrderOf(columns[i].argType), &s, budget); err != nil {
				return err
			}
		}
	}
	return nil
}

func (p *plan) compareFileRows(a, b fileRow) int {
	for i, o := range p.order {
		c := compareOrderedScalarSemantic(o.sem, a.order[i], b.order[i], o.dir)
		if c != 0 {
			return c
		}
	}
	return compareFileOrdinal(a, b)
}

func compareFileOrdinal(a, b fileRow) int {
	switch {
	case a.ordinal < b.ordinal:
		return -1
	case a.ordinal > b.ordinal:
		return 1
	default:
		return 0
	}
}

func (p *plan) compareFileGroups(a, b fileGroup) int {
	for _, o := range p.order {
		c := compareOrderedScalarSemantic(o.sem, a.scalars[o.slot], b.scalars[o.slot], o.dir)
		if c != 0 {
			return c
		}
	}
	switch {
	case a.first < b.first:
		return -1
	case a.first > b.first:
		return 1
	default:
		return 0
	}
}

func (p *plan) compareResultGroups(a, b fileGroup) int {
	if len(p.order) != 0 {
		return p.compareFileGroups(a, b)
	}
	switch {
	case a.first < b.first:
		return -1
	case a.first > b.first:
		return 1
	default:
		return 0
	}
}

func (p *plan) resultLimit() int {
	if p.hasLimit {
		return p.limit
	}
	return -1
}

func (p *plan) fileRowResultInto(result Result, rows []fileRow, cancel *CancelFlag) (Result, error) {
	if err := cancel.err(); err != nil {
		return result, err
	}
	if err := result.prepare(p, len(rows)); err != nil {
		return result, err
	}
	for row := range rows {
		if err := cancel.checkpoint(row); err != nil {
			return result, err
		}
		if err := result.fillFileRow(row, rows[row]); err != nil {
			return result, err
		}
	}
	return result, nil
}

func (result *Result) fillFileRow(row int, src fileRow) error {
	for col := range result.Columns {
		cell := cellFromScalar(src.values[col])
		if err := result.admitResultCell(cell); err != nil {
			return err
		}
		result.Columns[col].Cells[row] = result.ownFileCell(cell)
	}
	return nil
}

func (p *plan) fileGroupResultInto(
	result Result,
	groups []fileGroup,
	w *Workspace,
) (Result, error) {
	if err := w.cancel.err(); err != nil {
		return result, err
	}
	if p.hasLimit && p.limit < len(groups) {
		var topErr error
		groups, topErr = topNFuncCancelable(groups, p.limit, w.cancel, p.compareResultGroups)
		if topErr != nil {
			return result, topErr
		}
	} else {
		slices.SortStableFunc(groups, p.compareResultGroups)
		if err := w.cancel.err(); err != nil {
			return result, err
		}
	}
	if p.hasLimit && len(groups) > p.limit {
		groups = groups[:p.limit]
	}
	if err := result.prepare(p, len(groups)); err != nil {
		return result, err
	}
	for row := range groups {
		if err := w.cancel.checkpoint(row); err != nil {
			return result, err
		}
		if err := p.fillAggregateCells(&result, row, groups[row].accs, groups[row].scalars, w); err != nil {
			return result, err
		}
		for column := range result.Columns {
			result.Columns[column].Cells[row] =
				result.ownFileCell(result.Columns[column].Cells[row])
		}
	}
	return result, nil
}
