package query

import (
	"math/bits"

	"github.com/thesyncim/vibedb/store"
)

// buildSide materializes the joined table for a fan-out clause: every row
// that passes the clause's own filter, addressed by its join value.
//
// It reuses the same batched mask walk the semi-join table uses, for the
// same reason it exists there — an inner side of ten million rows is read
// joinBatchRows at a time rather than as one column per path — but it never
// stops early. A partial build is not a cheaper build, it is a wrong answer:
// the rows it did not see are pairs the query will not return.
func (j *planJoin) buildSide(
	b *joinBinding,
	inner store.Snapshot,
	budget *joinPairBudget,
	workBudget *heapWorkBudget,
) error {
	scan := &b.scan
	if err := scan.checkCanceled(); err != nil {
		return err
	}
	scan.heapWorkParent = workBudget
	scan.heapWorkTextReserved = 0
	scan.eval.setWork(workBudget)
	scan.candidateUsed = 0
	scan.storeMaskUsed = 0
	scan.text = scan.text[:0]

	chunks := inner.Chunks()
	if workBudget != nil {
		if err := workBudget.admitJoinCandidates(
			j.inner, inner.Len(), heapWorkSnapshot, false, chunks,
		); err != nil {
			return err
		}
	}
	var masks []store.Mask
	if !runtimeSQLJoinComparison(j) {
		var err error
		masks, err = j.inner.storeCandidateMasks(inner, scan)
		if err != nil {
			return err
		}
	}
	if err := scan.checkCanceled(); err != nil {
		return err
	}
	if masks == nil {
		b.masks = inner.AppendLiveMasks(b.masks[:0])
		masks = b.masks
	}
	candidates := 0
	for i, mask := range masks {
		if err := cancellationCheckpoint(scan.cancel, i); err != nil {
			return err
		}
		candidates += bits.OnesCount64(mask.Bits)
	}
	if workBudget != nil {
		if err := workBudget.admitJoinBatch(
			j.inner,
			min(candidates, joinBatchRows),
			heapWorkSnapshot,
			j.innerPath == joinPrimaryKey,
		); err != nil {
			return err
		}
	}
	b.rows = b.rows[:0]
	for i, mask := range masks {
		if err := cancellationCheckpoint(scan.cancel, i); err != nil {
			return err
		}
		for word := mask.Bits; word != 0; word &= word - 1 {
			b.rows = append(b.rows, store.Location{
				Chunk: mask.Chunk,
				Slot:  uint8(bits.TrailingZeros64(word)),
			})
			if len(b.rows) < joinBatchRows {
				continue
			}
			if err := j.drainBuild(b, inner, budget); err != nil {
				return err
			}
		}
	}
	if err := j.drainBuild(b, inner, budget); err != nil {
		return err
	}
	if err := b.build.index(); err != nil {
		return err
	}
	return scan.checkCanceled()
}

// drainBuild filters one batch of joined rows and records each survivor's join
// value and address. The batch is walked in ascending address order and the
// batches themselves arrive in mask order, so the build's entries end up in the
// joined table's own scan order — which is what the chain construction in
// joinBuild.index then preserves.
func (j *planJoin) drainBuild(
	b *joinBinding,
	inner store.Snapshot,
	budget *joinPairBudget,
) error {
	if len(b.rows) == 0 {
		return nil
	}
	scan := &b.scan
	if err := scan.checkCanceled(); err != nil {
		return err
	}
	ctx := &scan.ctx
	ctx.s, ctx.rows = nil, len(b.rows)
	if err := ctx.extractSnapshotValues(
		j.inner, inner, j.inner.filterCols, b.rows, true, &scan.text, scan,
	); err != nil {
		return err
	}
	j.observeSQLInnerKinds(b, ctx)
	selected, err := j.inner.selectRows(ctx, nil, true, scan)
	if err != nil {
		return err
	}
	if err := scan.eval.firstError(); err != nil {
		return err
	}
	if j.innerPath == joinPrimaryKey {
		b.keys = inner.AppendRowKeys(b.keys[:0], b.rows)
	}
	for at, row := range selected {
		if err := cancellationCheckpoint(scan.cancel, at); err != nil {
			return err
		}
		if j.innerPath == joinPrimaryKey {
			cell := scalar{kind: kindString, sval: b.keys[row]}
			if err := budget.admitBuild(joinBuildEntryBytes(cell)); err != nil {
				return err
			}
			b.build.text, _ = copyJoinString(b.build.text, b.keys[row])
			if err := b.build.add(
				lastJoinString(b.build.text, len(b.keys[row])),
				b.rows[row],
			); err != nil {
				return err
			}
			continue
		}
		if err := b.appendBuild(
			ctx.values[j.innerPath][row], b.rows[row], budget,
		); err != nil {
			return err
		}
	}
	b.rows = b.rows[:0]
	// The next batch refills the decoded-string arena in place, so nothing may
	// still be viewing it; every value kept has been copied into the build's.
	scan.text = scan.text[:0]
	return nil
}

// collect runs the inner predicate and appends the surviving rows' join-key
// values to b, reporting whether the set passed limit.
//
// It works in batches so the bound is a bound on work and memory, not only on
// what survives: an inner side of ten million rows extracts joinBatchRows of
// them at a time and abandons the materialized set on the first batch that
// carries it past the threshold.
//
// Past that point the scan either stops or continues into a Bloom filter, which
// is a summary of fixed size rather than a set that grows — so continuing costs
// scan time but no more memory. joinBloomWorthwhile decides which, before the
// first row is read, from cardinalities that are already known exactly.
func (j *planJoin) collect(
	b *joinBinding,
	inner store.Snapshot,
	limit, outerRows, ratio int,
	stoppable bool,
	workBudget *heapWorkBudget,
) (bool, error) {
	scan := &b.scan
	if err := scan.checkCanceled(); err != nil {
		return false, err
	}
	scan.heapWorkParent = workBudget
	scan.heapWorkTextReserved = 0
	scan.eval.setWork(workBudget)
	scan.candidateUsed = 0
	scan.storeMaskUsed = 0
	scan.text = scan.text[:0]

	chunks := inner.Chunks()
	if workBudget != nil {
		if err := workBudget.admitJoinCandidates(
			j.inner, inner.Len(), heapWorkSnapshot, false, chunks,
		); err != nil {
			return false, err
		}
	}
	var masks []store.Mask
	if !runtimeSQLJoinComparison(j) {
		var err error
		masks, err = j.inner.storeCandidateMasks(inner, scan)
		if err != nil {
			return false, err
		}
	}
	if err := scan.checkCanceled(); err != nil {
		return false, err
	}
	if masks == nil {
		// An unbounded inner predicate scans the whole inner table. The
		// live universe is one word per chunk, so naming it this way costs the
		// chunk count rather than the row count even on a large table.
		b.masks = inner.AppendLiveMasks(b.masks[:0])
		masks = b.masks
	}

	// The candidate count is the exact number of inner rows this scan will
	// read: one bit per row, already materialized as words. Counting them is a
	// popcount per chunk, and it is the input the filter decision needs — an
	// exact cardinality rather than an estimate of one.
	candidates := 0
	for i, mask := range masks {
		if err := cancellationCheckpoint(scan.cancel, i); err != nil {
			return false, err
		}
		candidates += bits.OnesCount64(mask.Bits)
	}
	b.candidates = candidates
	b.outerRows = outerRows
	b.ratio = joinBloomEffectiveRatio(ratio)
	b.filtering = stoppable && joinBloomWorthwhile(candidates, outerRows, limit, b.ratio)
	if workBudget != nil {
		if err := workBudget.admitJoinBatch(
			j.inner,
			min(candidates, joinBatchRows),
			heapWorkSnapshot,
			j.innerPath == joinPrimaryKey,
		); err != nil {
			return false, err
		}
	}

	b.rows = b.rows[:0]
	for i, mask := range masks {
		if err := cancellationCheckpoint(scan.cancel, i); err != nil {
			return false, err
		}
		for word := mask.Bits; word != 0; word &= word - 1 {
			b.rows = append(b.rows, store.Location{
				Chunk: mask.Chunk,
				Slot:  uint8(bits.TrailingZeros64(word)),
			})
			if len(b.rows) < joinBatchRows {
				continue
			}
			if over, err := j.drain(
				b, inner, limit, stoppable, workBudget,
			); over || err != nil {
				return over, err
			}
		}
	}
	over, err := j.drain(b, inner, limit, stoppable, workBudget)
	if err != nil {
		return false, err
	}
	// A filtering scan never returns early, so its overflow is reported by the
	// flag the seeding step set rather than by an early return.
	return over || b.overflowed, nil
}

// joinBloomWorthwhile decides whether a join that has outgrown its membership
// should keep scanning the inner side to build a filter, or stop now and probe
// every outer row.
//
// Both inputs are exact counts, not estimates: candidates is the popcount of
// the inner candidate masks and outerRows is the driving snapshot's length. The
// only judgement here is the ratio, and that is a ratio of two measured per-row
// costs rather than a guess about the data — see joinBloomScanRatio.
//
// The one thing genuinely unknown at this point is how many outer rows the
// filter would reject, and no amount of scanning the inner side reveals it. So
// the rule is written to bound the loss rather than to predict the gain: scan
// at most joinBloomScanRatio inner rows per outer row, which caps what a
// completely ineffective filter can cost at a fraction of what an effective one
// saves. A filter is never built where the lookup path is already cheap enough
// that it could not repay the scan.
// joinBloomEffectiveRatio resolves the caller's setting: zero means the
// measured default and a negative value declines the filter outright.
func joinBloomEffectiveRatio(ratio int) int {
	if ratio == 0 {
		return joinBloomScanRatio
	}
	return ratio
}

func joinBloomWorthwhile(candidates, outerRows, limit, ratio int) bool {
	if ratio < 0 {
		return false // the caller declined the filter outright
	}
	if candidates <= limit {
		// The set fits the membership; this scan will not overflow at all.
		return false
	}
	if outerRows <= 0 {
		return false // nothing to prefilter
	}
	high, low := bits.Mul64(uint64(outerRows), uint64(ratio))
	return high != 0 || uint64(candidates) <= low
}

// drain filters one accumulated batch of inner rows and collects the join-key
// value of each survivor, then empties the batch. It reports whether the
// collected set passed limit, which only a join that can fall back to a lookup
// ever asks about.
func (j *planJoin) drain(
	b *joinBinding,
	inner store.Snapshot,
	limit int,
	stoppable bool,
	workBudget *heapWorkBudget,
) (bool, error) {
	if len(b.rows) == 0 {
		return false, nil
	}
	scan := &b.scan
	if err := scan.checkCanceled(); err != nil {
		return false, err
	}
	ctx := &scan.ctx
	ctx.s, ctx.rows = nil, len(b.rows)
	if err := ctx.extractSnapshotValues(
		j.inner, inner, j.inner.filterCols, b.rows, true, &scan.text, scan,
	); err != nil {
		return false, err
	}
	j.observeSQLInnerKinds(b, ctx)
	selected, err := j.inner.selectRows(ctx, nil, true, scan)
	if err != nil {
		return false, err
	}
	if err := scan.eval.firstError(); err != nil {
		return false, err
	}
	if j.innerPath == joinPrimaryKey {
		b.keys = inner.AppendRowKeys(b.keys[:0], b.rows)
	}
	for at, row := range selected {
		if err := cancellationCheckpoint(scan.cancel, at); err != nil {
			return false, err
		}
		if b.overflowed {
			// Past the threshold the set is not grown any further, but the scan
			// is still running because a filter is being built out of it, and a
			// filter that saw only some of the keys would produce false
			// negatives — the one error a Bloom filter must never have, because
			// nothing downstream re-checks a rejection.
			b.bloom.insert(hashJoinKey(b.keys[row]))
			continue
		}
		if j.innerPath == joinPrimaryKey {
			if err := b.appendString(b.keys[row], workBudget); err != nil {
				return false, err
			}
		} else {
			value := ctx.values[j.innerPath][row]
			if value.kind == kindNull {
				continue
			}
			if err := b.appendValue(value, workBudget); err != nil {
				return false, err
			}
		}
		if !stoppable || len(b.lits) <= limit {
			continue
		}
		if !b.filtering {
			return true, nil
		}
		// The threshold is crossed and a filter is wanted. Seed it from the
		// alternatives already collected before they are released, so the
		// filter covers the whole inner side and not just its tail.
		if workBudget != nil {
			if err := workBudget.resetJoinBloom(&b.bloom, b.candidates); err != nil {
				return false, err
			}
		} else {
			b.bloom.reset(b.candidates)
		}
		b.overflowed = true
		for i := range b.lits {
			if err := cancellationCheckpoint(scan.cancel, i); err != nil {
				return false, err
			}
			b.bloom.insert(hashJoinKey(b.lits[i].sval))
		}
	}
	b.scanned += len(b.rows)
	b.rows = b.rows[:0]
	// The next batch's extraction refills the decoded-string arena in place, so
	// nothing may still be viewing it. appendString and appendValue have already
	// copied everything kept into b's own storage, and the filter keeps hashes
	// rather than bytes.
	scan.text = scan.text[:0]
	if b.overflowed && !b.keepFiltering() {
		// The filter cannot repay the rest of the scan. Abandoning it is always
		// sound — the probe behind it is what decides every row — so the only
		// thing lost is the scan already spent, which is why this is checked
		// after every batch rather than at the end.
		b.filtering = false
		b.bloom.disable()
		return true, nil
	}
	return false, nil
}

// recordSQLInnerKinds derives the live build-side domains once binding is
// complete. It is a cold SQL-only pass: builder joins pay one origin check per
// execution and keep every table/bucket row loop exactly unchanged.
// NULL/missing was already dropped by table and records no domain.
func (j *planJoin) recordSQLInnerKinds(b *joinBinding) {
	if !strictSQLJoinOrigin(j.origin) {
		return
	}
	switch b.mode {
	case joinBindProbe:
		// Only a physical-primary-key join can probe, and a key is text.
		b.sqlInnerKinds |= 1 << uint(kindString-1)
	case joinBindSet:
		for i := range b.lits {
			kind := b.lits[i].kind
			b.sqlInnerKinds |= 1 << uint(kind-1)
		}
	case joinBindBuild:
		for i := range b.build.values {
			kind := b.build.values[i].kind
			b.sqlInnerKinds |= 1 << uint(kind-1)
		}
	}
}

// observeSQLInnerKinds records join-key domains before the joined side's own
// WHERE runs. SQL resolves the ON equality first, so an inner predicate may
// remove rows from membership/build output but may not hide their operator
// domains. Runtime SQL joins already force the complete live inner scan; this
// loop only classifies the key column that scan extracted anyway.
func (j *planJoin) observeSQLInnerKinds(b *joinBinding, ctx *execCtx) {
	if !runtimeSQLJoinComparison(j) || j.innerPath == joinPrimaryKey {
		return
	}
	for row := 0; row < ctx.rows; row++ {
		kind := ctx.values[j.innerPath][row].kind
		if kind != kindNull {
			b.sqlInnerKinds |= 1 << uint(kind-1)
		}
	}
}

// keepFiltering re-decides, on the evidence of the rows already scanned,
// whether finishing the inner scan can still pay for itself.
//
// The pre-scan gate had to assume how much of the outer side a filter would
// reject. This does not: the inner predicate's selectivity is now observed on
// real rows, and a filter over an inner predicate that keeps nearly everything
// cannot reject much of anything, because a filter holding nearly every inner
// key admits every outer key that exists. That is the case the pre-scan gate
// cannot see and the case where a filter is pure loss.
//
// The comparison weighs the gain against the WHOLE scan, not against the part
// of it still to come. BenchmarkJoinBloomPrefilter rejects the tempting
// sunk-cost model: it accounts for none of what a surviving filter goes on to
// cost, including a test on every outer row and its blocks competing with the
// scan for cache. Charging the whole scan is the conservative rule that prices
// those in; the exact comparison lives in docs/performance.md.
//
// A completed scan is still never abandoned, for a reason the measurement does
// not contradict: at that point there is no scan left to save at all, only the
// per-row test, which a filter repays by rejecting almost anything.
// TestJoinBloomKeepsAFilterWhoseScanIsAlreadyPaid pins that branch.
//
// The proxy it rests on is worth stating plainly: it reads the inner
// predicate's selectivity as a stand-in for how many outer keys the filter will
// admit, which is exact only when the outer side's keys are spread across the
// inner table rather than concentrated on the part of it that matches. A
// layout that concentrates them defeats this — see
// TestJoinBloomClusteredSelectivityDegradesGracefully, where it costs one batch
// of scanning and no rows. The engine does not model data distributions, and
// this does not start.
func (b *joinBinding) keepFiltering() bool {
	if !b.filtering {
		return true
	}
	remaining := b.candidates - b.scanned
	if remaining <= 0 {
		return true // nothing left to save; the filter is already paid for
	}
	// Compared as full-width products: on a 64-bit build a row count times an
	// outer row count times a ratio needs up to 189 bits, long after every
	// individual count remains a valid int.
	rejected := int64(b.scanned) - int64(b.bloom.inserted)
	return joinProduct3GreaterThan2(
		uint64(rejected),
		uint64(b.outerRows),
		uint64(b.ratio),
		uint64(b.candidates),
		uint64(b.scanned),
	)
}

// joinProduct3GreaterThan2 compares a*b*c > x*y without narrowing either
// product. Join cardinalities are signed ints but non-negative at this point;
// on 64-bit systems their three-factor product needs up to 189 bits, so a
// three-limb multiply is both exact and cheaper than allocating a big.Int in a
// check that runs once per inner batch.
func joinProduct3GreaterThan2(a, b, c, x, y uint64) bool {
	abHigh, abLow := bits.Mul64(a, b)
	midFromLow, low := bits.Mul64(abLow, c)
	high, midFromHigh := bits.Mul64(abHigh, c)
	mid, carry := bits.Add64(midFromLow, midFromHigh, 0)
	high, _ = bits.Add64(high, 0, carry)

	rightHigh, rightLow := bits.Mul64(x, y)
	if high != 0 {
		return true
	}
	if mid != rightHigh {
		return mid > rightHigh
	}
	return low > rightLow
}
