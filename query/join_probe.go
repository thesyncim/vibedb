package query

import (
	"fmt"

	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/x/byteview"
)

// appendString collects one alternative spelled as a string: a table key,
// or a string-valued inner field. A table key is a string, so an outer
// join value of any other kind matches nothing — the same in-kind rule [Cmp]
// and [In] apply, reached here without a special case.
func (b *joinBinding) appendString(
	text string,
	workBudget *heapWorkBudget,
) error {
	if workBudget != nil {
		if err := workBudget.admitJoinMember(); err != nil {
			return err
		}
	}
	if err := b.reserveText(len(text), workBudget); err != nil {
		return err
	}
	b.text, _ = copyJoinString(b.text, text)
	b.lits = append(b.lits, lastJoinString(b.text, len(text)))
	return nil
}

// copyJoinString appends text to an arena and returns the arena plus the mark
// the copy starts at.
func copyJoinString(arena []byte, text string) ([]byte, int) {
	mark := len(arena)
	return append(arena, text...), mark
}

// lastJoinString views the final n bytes of an arena as a string scalar. The
// view is capped to its own length so a later append cannot extend it.
func lastJoinString(arena []byte, n int) scalar {
	return scalar{
		kind: kindString,
		sval: byteview.String(arena[len(arena)-n : len(arena) : len(arena)]),
	}
}

// copyJoinValue copies the bytes a join value compares by into arena and
// returns the copy alongside the grown arena. It is the shared half of
// collecting a value, used by the semi-join's alternative set and by the
// fan-out build side, which differ in what they do with the result rather than
// in what they have to copy.
func copyJoinValue(arena []byte, cell scalar) ([]byte, scalar) {
	switch cell.kind {
	case kindBool:
		return arena, scalar{kind: kindBool, bval: cell.bval}
	case kindNumber:
		arena, mark := copyJoinString(arena, byteview.String(cell.num))
		num := arena[mark:len(arena):len(arena)]
		return arena, scalar{
			kind: kindNumber, num: num, raw: num, isInt: cell.isInt, ival: cell.ival,
		}
	case kindString:
		arena, _ = copyJoinString(arena, cell.sval)
		return arena, lastJoinString(arena, len(cell.sval))
	default:
		arena, mark := copyJoinString(arena, byteview.String(cell.raw))
		return arena, scalar{
			kind: kindContainer, raw: arena[mark:len(arena):len(arena)],
		}
	}
}

// appendValue collects one selected inner row's join-key cell, copying the
// bytes it compares by into b's own storage. A null or absent inner key is
// dropped: it matches no outer value, so admitting it would only add an
// alternative nothing can equal, and dropping it keeps the collected count an
// honest measure of how selective the join is.
func (b *joinBinding) appendValue(
	cell scalar,
	workBudget *heapWorkBudget,
) error {
	if cell.kind == kindNull {
		return nil
	}
	if workBudget != nil {
		if err := workBudget.admitJoinMember(); err != nil {
			return err
		}
	}
	if err := b.reserveText(joinValuePayloadBytes(cell), workBudget); err != nil {
		return err
	}
	arena, copied := copyJoinValue(b.text, cell)
	b.text = arena
	b.lits = append(b.lits, copied)
	return nil
}

// reserveText makes an append safe for every scalar already viewing b.text.
//
// A plain append is not enough here: when it reallocates, every earlier scalar
// keeps its old backing array alive. Repeating that over a large membership
// retains every geometric generation, so charging only the final capacity is
// unsound. This grows under our control, admits the exact old+new peak before
// allocation, copies once, and rebases every existing view onto the new arena.
// After it returns the old generation is unreachable.
func (b *joinBinding) reserveText(
	additional int,
	workBudget *heapWorkBudget,
) error {
	if additional < 0 || len(b.text) > int(^uint(0)>>1)-additional {
		return fmt.Errorf("query: join membership text exceeds the address space")
	}
	required := len(b.text) + additional
	if required <= cap(b.text) {
		if workBudget == nil {
			return nil
		}
		return workBudget.admitJoinText(int64(required), &b.textReserved)
	}

	nextCapacity := required
	if nextCapacity < 64 {
		nextCapacity = 64
	}
	if current := cap(b.text); current <= int(^uint(0)>>1)/2 {
		if doubled := current * 2; doubled > nextCapacity {
			nextCapacity = doubled
		}
	}
	peak := saturatedBytes(int64(cap(b.text)), int64(nextCapacity))
	if workBudget != nil {
		if err := workBudget.admitJoinText(peak, &b.textReserved); err != nil {
			return err
		}
	}

	next := make([]byte, len(b.text), nextCapacity)
	copy(next, b.text)
	cursor := 0
	for i := range b.lits {
		n := joinValuePayloadBytes(b.lits[i])
		end := cursor + n
		switch b.lits[i].kind {
		case kindNumber:
			b.lits[i].num = next[cursor:end:end]
			b.lits[i].raw = b.lits[i].num
		case kindString:
			b.lits[i].sval = byteview.String(next[cursor:end:end])
		case kindContainer:
			b.lits[i].raw = next[cursor:end:end]
		}
		cursor = end
	}
	b.text = next
	return nil
}

func joinValuePayloadBytes(cell scalar) int {
	switch cell.kind {
	case kindNumber:
		return len(cell.num)
	case kindString:
		return len(cell.sval)
	case kindContainer:
		return len(cell.raw)
	default:
		return 0
	}
}

// appendBuild records one surviving joined row on the fan-out build side: its
// join value copied into the build's own arena, paired with the address the
// expansion will read its columns from. A null or absent join value is dropped
// for the same reason a semi-join drops it — it matches nothing — and dropping
// it here also keeps it out of a chain no probe can ever reach.
func (b *joinBinding) appendBuild(
	cell scalar,
	row store.Location,
	budget *joinPairBudget,
) error {
	if cell.kind == kindNull {
		return nil
	}
	if err := budget.admitBuild(joinBuildEntryBytes(cell)); err != nil {
		return err
	}
	arena, copied := copyJoinValue(b.build.text, cell)
	b.build.text = arena
	return b.build.add(copied, row)
}

// buildNeedles renders the collected set as exact-index needles, which is what
// lets candidate generation lower the whole join to one mask intersection
// instead of a search per row. It is skipped entirely when the outer path has
// no ready single-column exact index, because a needle nothing will probe is
// pure cost — one index build per alternative, paid on the binding path where
// the membership strategy is trying to stay cheap.
func (b *joinBinding) buildNeedles(
	path string,
	indexes []store.IndexInfo,
	workBudget *heapWorkBudget,
) error {
	b.needles = b.needles[:0]
	if len(b.lits) == 0 {
		return nil
	}
	if _, ok := singleColumnIndex(path, indexes); !ok {
		return nil
	}
	var payloadBytes int64
	for i, lit := range b.lits {
		if err := cancellationCheckpoint(b.scan.cancel, i); err != nil {
			return err
		}
		var bytes int
		switch lit.kind {
		case kindBool:
			if lit.bval {
				bytes = len(trueNeedle)
			} else {
				bytes = len(falseNeedle)
			}
		case kindNumber:
			bytes = len(lit.num)
		case kindString:
			bytes = jsonStringEncodedBytes(lit.sval)
		default:
			// A container alternative has no scalar needle, and one missing
			// needle makes the whole set unindexable rather than partially
			// bounded, which would be unsound. Detect it before growing any
			// needle storage.
			b.needleText = b.needleText[:0]
			b.starts = b.starts[:0]
			return nil
		}
		payloadBytes = saturatedBytes(payloadBytes, int64(bytes))
	}
	if workBudget != nil {
		if err := workBudget.admitJoinNeedles(
			len(b.lits), payloadBytes,
		); err != nil {
			return err
		}
	}
	// Rendered in one pass and indexed in a second, so every needle is built
	// over the final buffer. Growing between builds would in fact be safe —
	// append leaves the old array alive and unchanged behind the views holding
	// it — but having to reason about that at every call site is not worth the
	// two lines this costs.
	b.needleText = b.needleText[:0]
	starts := b.starts[:0]
	for i, lit := range b.lits {
		if err := cancellationCheckpoint(b.scan.cancel, i); err != nil {
			return err
		}
		starts = append(starts, len(b.needleText))
		switch lit.kind {
		case kindBool:
			if lit.bval {
				b.needleText = append(b.needleText, trueNeedle...)
			} else {
				b.needleText = append(b.needleText, falseNeedle...)
			}
		case kindNumber:
			b.needleText = append(b.needleText, lit.num...)
		case kindString:
			b.needleText = appendJSONString(b.needleText, lit.sval)
		}
	}
	starts = append(starts, len(b.needleText))
	b.starts = starts
	b.entries = resize(b.entries, len(b.lits))
	for i := range b.lits {
		if err := cancellationCheckpoint(b.scan.cancel, i); err != nil {
			return err
		}
		src := b.needleText[starts[i]:starts[i+1]:starts[i+1]]
		index, err := vibejson.BuildIndex(src, b.entries[i:i+1:i+1])
		if err != nil {
			b.needles = b.needles[:0]
			return nil
		}
		b.needles = append(b.needles, index)
	}
	return nil
}

func jsonStringEncodedBytes(text string) int {
	bytes := 2 // opening and closing quotes
	for i := 0; i < len(text); i++ {
		switch c := text[i]; {
		case c == '"' || c == '\\' || c == '\n' || c == '\r' || c == '\t':
			bytes += 2
		case c < 0x20:
			bytes += 6
		default:
			bytes++
		}
	}
	return bytes
}

// A joinProbe is one evaluator's mutable state for one join clause: the one-row
// columns a probe resolves the inner filter's paths into, the arena those
// columns decode escaped strings through, and the tallies of what the clause
// did.
//
// It is per evaluator rather than per binding because the filter phase runs on
// several goroutines: the binding they share is read-only after bind, and this
// is everything that is not. It is also exactly the split the durable backend
// will need, whose executor is parallel by construction.
type joinProbe struct {
	// cols is len(inner.valuePaths) columns of exactly one row. The inner
	// predicate indexes columns by row like any other, so giving it a one-row
	// column is what lets a probe reuse the ordinary evaluator rather than grow
	// a second one.
	cols [][]scalar
	// inner is the scratch the inner predicate itself evaluates through. It
	// carries no bindings, because a join's inner side may not itself join.
	inner evalScratch

	// raw is the durable probe's copy-out buffer: a durable snapshot reads
	// through evictable page frames, so the addressed document is copied here
	// rather than borrowed. Retaining it across rows and executions is what
	// makes the copy cost no allocation once the widest document seen fits.
	// The heap probe leaves it nil.
	raw []byte
	// err is the first I/O error a durable probe hit. Predicate evaluation
	// yields a bool with no error channel, so a fault is parked here and the
	// row rejected; the executor checks every worker's probe once the filter
	// phase is done and fails the execution rather than returning a result
	// whose rows were decided by a page that could not be read.
	err error

	probes   uint64
	tested   uint64
	admitted uint64
}

// reset clears a probe scratch for a new execution. The scalars are cleared
// rather than truncated because they view the previous execution's inner
// documents, the same discipline every other retained buffer here follows.
func (pr *joinProbe) reset() {
	for i := range pr.cols {
		clear(pr.cols[i])
	}
	pr.inner.entries = pr.inner.entries[:0]
	pr.inner.setWork(nil)
	pr.raw = pr.raw[:0]
	pr.err = nil
	pr.probes, pr.tested, pr.admitted = 0, 0, 0
}

// sized returns pr's one-row columns, grown to the inner plan's path count.
// Columns past that count are cleared before being cut loose, so a probe
// scratch reused by a narrower plan stops pinning the wider one's documents.
func (pr *joinProbe) sized(paths int) [][]scalar {
	for i := paths; i < len(pr.cols); i++ {
		clear(pr.cols[i])
	}
	pr.cols = resize(pr.cols, paths)
	for i := range pr.cols {
		pr.cols[i] = resize(pr.cols[i], 1)
	}
	return pr.cols
}

// matches reports whether one outer join-key cell has a partner on the inner
// side. It is the single existential test every strategy answers, which is why
// the adaptive choice can never change a result.
func (b *joinBinding) matches(cell scalar, pr *joinProbe) bool {
	// A null or absent outer key joins to nothing. This is one of the two
	// places the rule is enforced — appendValue drops a null inner key for the
	// same reason — and either one alone would keep the answers right, because
	// a set that holds no null cannot match a null and a null cannot name a
	// table key. Both are kept because the rule is symmetric and a reader
	// who found it stated on only one side would reasonably conclude the other
	// side was an oversight.
	if cell.kind == kindNull {
		return false
	}
	switch b.mode {
	case joinBindSet:
		return memberOf(b.lits, cell)
	case joinBindProbe:
		// One binding names one inner table, so the backend is fixed for
		// the whole execution and this branch is perfectly predicted rather
		// than being a per-row decision in any real sense.
		if b.file.snapshot != nil {
			return b.probeFile(cell, pr)
		}
		return b.probe(cell, pr)
	case joinBindBuild:
		// The filter phase asks the existential question even for a fan-out
		// clause, because a driving row with no partner contributes no pair and
		// dropping it here spares the expansion a lookup that would find
		// nothing — and because the driving join column has to be a filter
		// column for the expansion to read it at all.
		return b.build.has(cell)
	default:
		return false
	}
}

// matchesSQL is the SQL-only twin of matches. The compiled predicate kind
// chooses it before the row loop, leaving builder joins on matches unchanged.
// The build-side mask represents every live comparison the nested-loop SQL
// semantics would eventually evaluate, so a heterogeneous domain cannot hide
// behind a hash bucket or an exact candidate set as an innocent non-match.
func (b *joinBinding) matchesSQL(
	cell scalar,
	pr *joinProbe,
	slot int,
	origin joinOrigin,
) bool {
	if pr.err != nil {
		return false
	}
	if err := b.sqlComparisonError(cell, slot, origin); err != nil {
		pr.err = err
		return false
	}
	return b.matches(cell, pr)
}

// sqlComparisonError validates one live outer key against all live domains on
// the SQL JOIN's build side. NULL/missing is UNKNOWN and an empty live build
// side evaluates no comparison. JSON containers deliberately fail even when
// both operands are containers: this surface follows PostgreSQL's json type,
// which defines no equality operator.
func (b *joinBinding) sqlComparisonError(
	cell scalar,
	slot int,
	origin joinOrigin,
) error {
	if cell.kind == kindNull || b.sqlInnerKinds == 0 {
		return nil
	}
	leftBit := uint8(1 << uint(cell.kind-1))
	if cell.kind != kindContainer && b.sqlInnerKinds == leftBit {
		return nil
	}
	rightKind := cell.kind
	for kind := kindBool; kind <= kindContainer; kind++ {
		bit := uint8(1 << uint(kind-1))
		if b.sqlInnerKinds&bit != 0 && (cell.kind == kindContainer || kind != cell.kind) {
			rightKind = kind
			break
		}
	}
	return &sqlJoinPathComparisonError{
		slot:   slot,
		origin: origin,
		left:   sqlComparisonType(scalar{kind: cell.kind}),
		right:  sqlComparisonType(scalar{kind: rightKind}),
	}
}

// probe answers one outer row by looking its key up in the inner table and
// evaluating the inner filter against that one document. The lookup is a hash
// hit on borrowed bytes and the filter reads a fixed number of paths, so the
// cost is constant in the inner table's size — the property that makes
// this the sound fallback when a membership would be unbounded.
//
// It reads through GetRaw and resolves each path against the raw bytes, rather
// than through Get and the store's own tape. Get would parse each document at
// most once however many paths the filter names, but on a shape-taped chunk it
// takes a widening mutex and memoizes a classic tape — it mutates the
// table being read, on a path whose whole justification is that it
// materializes nothing, and it would do so from several filter-phase workers at
// once. The cost of that choice is one validating scan of the document per path
// rather than per probe, which is why a filter naming several paths is the
// shape most worth revisiting if this ever becomes the bottleneck; the common
// single-field filter pays exactly one scan either way.
func (b *joinBinding) probe(cell scalar, pr *joinProbe) bool {
	if err := cancellationError(b.scan.cancel); err != nil {
		if pr.err == nil {
			pr.err = err
		}
		return false
	}
	if cell.kind != kindString {
		return false // table keys are strings; nothing else can name one
	}
	if b.bloom.active && !b.bloom.admits(hashJoinKey(cell.sval), pr) {
		// The filter holds every key that survived the inner filter, so a
		// rejection here is certain and needs nothing behind it. This is the
		// case worth avoiding: the outer key usually exists in the inner
		// table and it is the inner predicate that rejects it, which
		// without the filter costs a lookup, a decode, and an evaluation to
		// learn.
		return false
	}
	pr.probes++
	raw, ok := b.snapshot.GetRaw(cell.sval)
	if err := cancellationError(b.scan.cancel); err != nil {
		if pr.err == nil {
			pr.err = err
		}
		return false
	}
	if !ok {
		return false
	}
	if b.plan.where == nil {
		return true
	}
	cols := pr.sized(len(b.plan.valuePaths))
	pr.inner.text = pr.inner.text[:0]
	for i := range b.plan.valuePaths {
		if err := cancellationCheckpoint(b.scan.cancel, i); err != nil {
			if pr.err == nil {
				pr.err = err
			}
			return false
		}
		value, found, err := raw.PointerCompiled(b.plan.valuePaths[i].pointer)
		if err != nil || !found {
			value = vibejson.RawValue{}
		}
		cols[i][0] = classifyRawInto(value, &pr.inner.text)
	}
	return b.plan.where.eval(cols, 0, &pr.inner)
}

// memberOf is [compiledPredicate.member] over a caller-supplied set: the same
// short-set linear scan and long-set binary search, reading a binding's
// alternatives instead of a compiled node's.
func memberOf(lits []scalar, cell scalar) bool {
	if len(lits) <= inLinearMax {
		for i := range lits {
			if compareScalar(lits[i], cell) == 0 {
				return true
			}
		}
		return false
	}
	lo, hi := 0, len(lits)
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if compareScalar(lits[mid], cell) < 0 {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	return lo < len(lits) && compareScalar(lits[lo], cell) == 0
}
