package query

import (
	"fmt"
	"regexp"
	"slices"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/document"
	"github.com/thesyncim/vibejson/x/byteview"
)

// A compiledPredicate is a WHERE tree resolved for repeated evaluation: leaf
// predicates reference a column by index, comparisons carry their classified
// literal, and containment carries its validated needle bytes. A leaf also
// carries its posting probe (postNone when unpostable), the descriptor
// candidates.go uses to prune candidate rows through Segment.Postings.
type compiledPredicate struct {
	kind        predKind
	sem         semanticOrder
	op          Op
	insensitive bool
	col         int
	lit         scalar
	needle      vibejson.Index
	pattern     string
	re          *regexp.Regexp
	probe       postProbe
	boundPath   string
	containPlan *compiledPredicate
	kids        []*compiledPredicate

	// In membership: lits is sorted by compareScalar and deduplicated, so
	// eval binary-searches it. needles holds the matching exact index needle
	// per alternative, in the same order, or is nil when any alternative has
	// no scalar needle and the whole membership is therefore unindexable.
	lits    []scalar
	needles []vibejson.Index

	// slot addresses this node's late binding in the executing [Workspace] for
	// predInBound and predAntiBound, the right extracted column for
	// predCmpPath, or the parsed-query slot bindMatches fills for predMatch.
	// It is an index rather than a pointer because a compiled plan
	// is immutable and shared by every concurrent execution: the values a join
	// collects belong to one Exec, so the plan may name where to find them but
	// must never hold them.
	slot int
}

// compilePredicate resolves a predicate tree, registering every path it reads
// in reg so the executor extracts each needed column once. Every node, child
// list, membership set, and needle tape comes from c's arenas, so a warmed
// recompilation of the same shape allocates none of them.
func (c *compiler) compilePredicate(p Predicate, reg *pathRegistry) (*compiledPredicate, error) {
	switch p.kind {
	case predCmpPath:
		left, err := c.addPath(reg, p.path)
		if err != nil {
			return nil, err
		}
		right, err := c.addPath(reg, p.json)
		if err != nil {
			return nil, err
		}
		cp := c.nodes.one()
		*cp = compiledPredicate{
			kind: predCmpPath, sem: p.sem, col: left, slot: right, op: p.op,
			lit: scalar{ival: int64(p.slot)},
		}
		return cp, nil
	case predCmpPathBound:
		col, err := c.addPath(reg, p.path)
		if err != nil {
			return nil, err
		}
		provenance, ok := p.value.(*boundPathComparison)
		if !ok || provenance == nil {
			return nil, fmt.Errorf("query: correlated path comparison has no provenance")
		}
		cp := c.nodes.one()
		*cp = compiledPredicate{
			kind: predCmpPathBound, sem: p.sem, col: col, slot: int(p.slot), op: p.op,
			lit: scalar{
				ival: int64(provenance.operatorPos),
				bval: provenance.reversed,
				sval: sqlast.CmpOp(provenance.authoredOp).String(),
			},
		}
		return cp, nil
	case predCmp:
		col, err := c.addPath(reg, p.path)
		if err != nil {
			return nil, err
		}
		lit, err := c.makeLiteral(p.value)
		if err != nil {
			return nil, err
		}
		cp := c.nodes.one()
		*cp = compiledPredicate{kind: predCmp, sem: p.sem, col: col, op: p.op, lit: classifyLiteral(lit)}
		// Semantic orders (INTERVAL, JSONB, TIMETZ) must not use byte-equality
		// needles or raw-order durable range probes.
		if p.sem == semanticDefault {
			// Every scalar comparison compiles one vibejson needle. Equality uses it
			// for exact probes; ordered durable indexes use the same typed bytes as a
			// lower or upper bound. The older Segment posting family remains equality-
			// only and limited to one top-level field.
			if needle, ok := c.eqNeedle(cp.lit); ok {
				idx, err := c.buildNeedleIndex(needle)
				if err != nil {
					return nil, err
				}
				cp.needle = idx
				if p.op == Eq && reg.paths[col].single {
					cp.probe = postProbe{kind: postEq, path: reg.paths[col].name, needle: idx}
				}
			}
		}
		return cp, nil
	case predCmpBound:
		col, err := c.addPath(reg, p.path)
		if err != nil {
			return nil, err
		}
		cp := c.nodes.one()
		*cp = compiledPredicate{
			kind: predCmpBound, sem: p.sem, col: col, op: p.op, slot: int(p.slot),
		}
		if p.sem == semanticDefault && p.op == Eq && reg.paths[col].single {
			cp.probe = postProbe{kind: postEq, path: reg.paths[col].name}
		}
		return cp, nil
	case predCorrelationKnown:
		cp := c.nodes.one()
		*cp = compiledPredicate{kind: predCorrelationKnown, col: -1, slot: int(p.slot)}
		return cp, nil
	case predIn:
		return c.compileInPredicate(p, reg)
	case predLike:
		col, err := c.addPath(reg, p.path)
		if err != nil {
			return nil, err
		}
		if err := validateLikePattern(p.pattern); err != nil {
			return nil, fmt.Errorf("%w: %v", ErrInvalidPattern, err)
		}
		cp := c.nodes.one()
		*cp = compiledPredicate{
			kind: predLike, col: col,
			pattern: c.internString(p.pattern), insensitive: p.insensitive,
		}
		return cp, nil
	case predRegex:
		col, err := c.addPath(reg, p.path)
		if err != nil {
			return nil, err
		}
		flags := ""
		if p.insensitive {
			flags = "i"
		}
		re, err := cachedPGRegexp(p.pattern, flags)
		if err != nil {
			return nil, fmt.Errorf("%w: %v", ErrInvalidPattern, err)
		}
		cp := c.nodes.one()
		*cp = compiledPredicate{
			kind: predRegex, col: col,
			pattern: c.internString(p.pattern), re: re, insensitive: p.insensitive,
		}
		return cp, nil
	case predJSONExists:
		col, err := c.addPath(reg, p.path)
		if err != nil {
			return nil, err
		}
		lits := make([]scalar, 0, len(p.values))
		for _, v := range p.values {
			lit, err := c.makeLiteral(v)
			if err != nil {
				return nil, err
			}
			if lit.kind != kindString {
				return nil, fmt.Errorf("query: JSONB key existence requires string keys")
			}
			lits = append(lits, scalar{kind: kindString, sval: c.internString(lit.sval)})
		}
		cp := c.nodes.one()
		*cp = compiledPredicate{
			kind: predJSONExists, col: col, lits: lits, insensitive: p.insensitive,
		}
		return cp, nil
	case predArrayQuant:
		col, err := c.addPath(reg, p.path)
		if err != nil {
			return nil, err
		}
		lit, err := c.makeLiteral(p.value)
		if err != nil {
			return nil, err
		}
		s := scalar{kind: lit.kind, bval: lit.bval, ival: lit.ival, isInt: lit.isInt}
		if lit.kind == kindString {
			s.sval = c.internString(lit.sval)
		} else if lit.kind == kindNumber {
			s.num = lit.num
		}
		cp := c.nodes.one()
		*cp = compiledPredicate{
			kind: predArrayQuant, col: col, op: p.op, lit: s, insensitive: p.insensitive, slot: int(p.slot),
		}
		return cp, nil
	case predMatch:
		col, err := c.addPath(reg, p.path)
		if err != nil {
			return nil, err
		}
		// The TINQL text is interned but not parsed: expansions resolve
		// against the executing snapshot's index dictionary, which compile
		// time cannot see. bindMatches parses it once per execution. Slot
		// numbering is a post-compile pass over the finished plan.
		cp := c.nodes.one()
		*cp = compiledPredicate{
			kind: predMatch, col: col, slot: -1,
			pattern: c.internString(p.pattern),
		}
		return cp, nil
	case predContains:
		col, err := c.addPath(reg, p.path)
		if err != nil {
			return nil, err
		}
		needle, scalarNeedle, err := c.containsNeedleIndex(p.json)
		if err != nil {
			return nil, fmt.Errorf("query: Contains literal: %w", err)
		}
		cp := c.nodes.one()
		*cp = compiledPredicate{kind: predContains, col: col, needle: needle}
		// Only a scalar needle over a single top-level field prunes: the value
		// buckets index scalars, and a structured needle would fall to a full
		// scan inside WhereContains anyway, so leaving it unpostable avoids
		// scanning twice.
		if scalarNeedle && reg.paths[col].single {
			cp.probe = postProbe{kind: postContains, path: reg.paths[col].name, needle: needle}
		}
		if key, value, ok, probeErr := c.singleScalarObjectContainmentProbe(needle); probeErr != nil {
			return nil, probeErr
		} else if ok {
			base := reg.paths[col].indexPath()
			// Segment postings address one top-level field. A root-object
			// containment predicate can therefore use the same derived scalar
			// equality as a sound candidate bound; nested forms are handled by
			// declared table indexes below.
			if base == "" {
				cp.probe = postProbe{kind: postEq, path: key, needle: value}
			}
		}
		cp.containPlan, err = c.scalarObjectContainmentPlan(
			needle, reg.paths[col].indexPath(),
		)
		if err != nil {
			return nil, err
		}
		return cp, nil
	case predExists:
		col, err := c.addPath(reg, p.path)
		if err != nil {
			return nil, err
		}
		cp := c.nodes.one()
		*cp = compiledPredicate{kind: predExists, col: col}
		if reg.paths[col].single {
			cp.probe = postProbe{kind: postExists, path: reg.paths[col].name}
		}
		return cp, nil
	case predIsNull:
		col, err := c.addPath(reg, p.path)
		if err != nil {
			return nil, err
		}
		cp := c.nodes.one()
		*cp = compiledPredicate{kind: predIsNull, col: col}
		return cp, nil
	case predIsString:
		col, err := c.addPath(reg, p.path)
		if err != nil {
			return nil, err
		}
		cp := c.nodes.one()
		*cp = compiledPredicate{kind: predIsString, col: col}
		return cp, nil
	case predAnd, predOr, predNot, predMarkBound:
		kids := c.kids.alloc(len(p.kids))[:0]
		for _, kid := range p.kids {
			ck, err := c.compilePredicate(kid, reg)
			if err != nil {
				return nil, err
			}
			kids = append(kids, ck)
		}
		if p.kind == predOr {
			kids = c.coalesceEqualityDisjuncts(kids, reg)
			if len(kids) == 1 {
				// A disjunction of one is that operand. Collapsing it means a
				// rewritten OR is indistinguishable from the membership a
				// caller could have written by hand, down to the plan.
				return kids[0], nil
			}
		}
		cp := c.nodes.one()
		*cp = compiledPredicate{kind: p.kind, kids: kids}
		return cp, nil
	default:
		return nil, fmt.Errorf("query: invalid predicate")
	}
}

func (c *compiler) compileInPredicate(p Predicate, reg *pathRegistry) (*compiledPredicate, error) {
	col, err := c.addPath(reg, p.path)
	if err != nil {
		return nil, err
	}
	lits := c.lits.alloc(len(p.values))[:0]
	for _, value := range p.values {
		lit, err := c.makeLiteral(value)
		if err != nil {
			return nil, err
		}
		lits = append(lits, classifyLiteral(lit))
	}
	if p.sem != semanticDefault {
		slices.SortStableFunc(lits, func(a, b scalar) int { return compareSemantic(p.sem, a, b) })
		lits = slices.CompactFunc(lits, func(a, b scalar) bool { return compareSemantic(p.sem, a, b) == 0 })
		cp := c.nodes.one()
		*cp = compiledPredicate{kind: predIn, sem: p.sem, col: col, op: Eq, lits: lits}
		return cp, nil
	}
	slices.SortStableFunc(lits, compareScalar)
	lits = slices.CompactFunc(lits, func(a, b scalar) bool { return compareScalar(a, b) == 0 })
	cp := c.nodes.one()
	*cp = compiledPredicate{kind: predIn, col: col, op: Eq, lits: lits}
	// One alternative without a scalar needle makes the whole membership
	// unindexable: the index could then answer only part of the set, and a
	// partial candidate mask is not a sound superset of the rows In accepts.
	needles := c.idxs.alloc(len(lits))[:0]
	for _, lit := range lits {
		raw, ok := c.eqNeedle(lit)
		if !ok {
			needles = nil
			break
		}
		idx, err := c.buildNeedleIndex(raw)
		if err != nil {
			return nil, err
		}
		needles = append(needles, idx)
	}
	cp.needles = needles
	// The Segment posting layer addresses one top-level field, so a
	// membership prunes there only when every alternative has a needle and
	// the path is that narrow shape. Declared table indexes are matched
	// later, against the snapshot's own catalog.
	if len(needles) == len(lits) && len(lits) > 0 && reg.paths[col].single {
		cp.probe = postProbe{kind: postIn, path: reg.paths[col].name}
	}
	return cp, nil
}

const maxIndexedContainmentLeaves = 64

type scalarContainmentLeaf struct {
	path string
	raw  []byte
}

// scalarObjectContainmentPlan lowers an object needle made entirely of
// non-container leaves to exact path equalities. Object containment is exactly
// the conjunction of those leaves under the core's last-duplicate rule.
// Arrays and empty objects carry structural information that equality indexes
// cannot prove, so the rewrite is deliberately all-or-nothing.
func (c *compiler) scalarObjectContainmentPlan(needle vibejson.Index, base string) (*compiledPredicate, error) {
	c.leaves = c.leaves[:0]
	if !c.appendScalarContainmentLeaves(needle.Root(), base) ||
		len(c.leaves) == 0 || len(c.leaves) > maxIndexedContainmentLeaves {
		return nil, nil
	}
	kids := c.kids.alloc(len(c.leaves))[:0]
	for _, leaf := range c.leaves {
		value, err := c.buildNeedleIndex(leaf.raw)
		if err != nil {
			return nil, err
		}
		kid := c.nodes.one()
		*kid = compiledPredicate{
			kind: predCmp, col: -1, op: Eq, needle: value,
			boundPath: leaf.path,
		}
		kids = append(kids, kid)
	}
	if len(kids) == 1 {
		return kids[0], nil
	}
	cp := c.nodes.one()
	*cp = compiledPredicate{kind: predAnd, kids: kids}
	return cp, nil
}

// indexPath returns the declared-index spelling for a comparison leaf.
// Scalar containment lowering sets boundPath without registering a value
// column: the derived equality exists only to choose an exact index and must
// never turn an array-shaped containment non-match into a JSON Pointer error.
func (p *compiledPredicate) indexPath(paths []compiledPath) string {
	if p.boundPath != "" {
		return p.boundPath
	}
	return paths[p.col].indexPath()
}

// An effectiveMember is one object member after the last-duplicate rule has
// been applied, paired with the node its final occurrence names.
type effectiveMember struct {
	key   string
	value vibejson.Node
}

func (c *compiler) appendScalarContainmentLeaves(node vibejson.Node, base string) bool {
	count, ok := node.ObjectLen()
	if !ok || count == 0 {
		return false
	}
	// The member list is carved off the shared scratch with stack discipline:
	// this walk recurses into nested objects, and one flat reused slice would
	// let an inner object's members overwrite the outer object's before the
	// outer loop had visited them.
	base0 := len(c.members)
	defer func() { c.members = c.members[:base0] }()
	iterator, _ := node.ObjectIter()
	for {
		key, value, ok := iterator.Next()
		if !ok {
			break
		}
		decoded, textOK := key.AppendText(c.tmp[:0])
		if !textOK {
			return false
		}
		c.tmp = decoded
		name := c.intern(decoded)
		if position := memberIndex(c.members[base0:], name); position >= 0 {
			c.members[base0+position].value = value
			continue
		}
		c.members = append(c.members, effectiveMember{key: name, value: value})
	}
	for i := base0; i < len(c.members); i++ {
		member := c.members[i]
		path := c.pointerChild(base, member.key)
		switch member.value.Kind() {
		case document.Object:
			if !c.appendScalarContainmentLeaves(member.value, path) {
				return false
			}
		case document.Array, document.Invalid:
			return false
		default:
			c.leaves = append(c.leaves, scalarContainmentLeaf{
				path: path, raw: member.value.Raw().Bytes(),
			})
			if len(c.leaves) > maxIndexedContainmentLeaves {
				return false
			}
		}
	}
	return true
}

// memberIndex finds an already-recorded member by name. A needle object holds
// a handful of members, so this scans rather than hashing, for the same reason
// pathRegistry does.
func memberIndex(members []effectiveMember, name string) int {
	for i := range members {
		if members[i].key == name {
			return i
		}
	}
	return -1
}

// pointerChild renders base + "/" + escaped(key) into the text arena, rather
// than concatenating two heap strings per needle leaf.
func (c *compiler) pointerChild(base, key string) string {
	buf := append(c.tmp[:0], base...)
	buf = append(buf, '/')
	buf = appendEscapedPointerSegment(buf, key)
	c.tmp = buf
	return c.intern(buf)
}

// singleScalarObjectContainmentProbe recognizes the exact implication
//
//	container @> {key: scalar}  =>  container/key = scalar
//
// for a one-member object needle. The derived equality is safe as a Segment
// posting bound because JSON object containment resolves that member through
// the same last-key and exact-scalar semantics as an exact index. Declared
// table indexes use scalarObjectContainmentPlan for wider nested scalar
// objects. Compilation may allocate for an escaped key or the tiny scalar
// tape; execution does not.
func (c *compiler) singleScalarObjectContainmentProbe(needle vibejson.Index) (string, vibejson.Index, bool, error) {
	root := needle.Root()
	count, ok := root.ObjectLen()
	if !ok || count != 1 {
		return "", vibejson.Index{}, false, nil
	}
	it, _ := root.ObjectIter()
	key, value, _ := it.Next()
	switch value.Kind() {
	case document.Array, document.Object, document.Invalid:
		return "", vibejson.Index{}, false, nil
	}
	decoded, _ := key.AppendText(c.tmp[:0])
	c.tmp = decoded
	valueNeedle, err := c.buildNeedleIndex(value.Raw().Bytes())
	if err != nil {
		return "", vibejson.Index{}, false, err
	}
	return c.intern(decoded), valueNeedle, true, nil
}

// containsNeedleScalar validates that s is exactly one JSON document — the
// requirement RawContains places on a containment needle — and reports whether
// that document is a scalar (as opposed to an array or object). It reuses the
// core validator by building the needle's index once; the root kind then tells
// the compiler whether the value postings can prune the leaf.
func (c *compiler) containsNeedleIndex(s string) (vibejson.Index, bool, error) {
	// The index reads the needle text and never writes it, so it views the
	// string in place instead of copying it. Copying would be a per-needle
	// allocation to duplicate bytes the predicate already retains — and the
	// arena spelling of the same needle is a view of arena storage anyway.
	idx, err := c.buildNeedleIndex(byteview.Bytes(s))
	if err != nil {
		return vibejson.Index{}, false, err
	}
	switch idx.Root().Kind() {
	case document.Array, document.Object:
		return idx, false, nil
	default:
		return idx, true, nil
	}
}

// buildNeedleIndex indexes one needle onto c's tape arena. src must outlive
// the plan, since the index borrows rather than copies it.
func (c *compiler) buildNeedleIndex(src []byte) (vibejson.Index, error) {
	entries, err := vibejson.RequiredIndexEntries(src)
	if err != nil {
		return vibejson.Index{}, err
	}
	return vibejson.BuildIndex(src, c.tape.alloc(entries))
}

// coalesceEqualityDisjuncts rewrites the equalities within a disjunction into
// memberships, one per column. A disjunction of equalities on one path is a
// membership by definition — x = 1 OR x = 2 is exactly x IN (1, 2) — so this
// is a normalization, not a heuristic, and it applies whatever front end
// produced the tree: the builder's Or and SQL's OR both reach it.
//
// The win is on the other side of candidate generation. A disjunction tests
// its operands one at a time, so a row costs one comparison per alternative
// until one matches; a membership compares against a sorted set. That is the
// difference between linear and logarithmic work on every row of a scan and on
// every candidate an index probe hands back for exact recheck.
//
// Operands that are not single-column equalities pass through untouched, and a
// column contributing only one equality keeps it — a membership of one would
// add a search over a one-element set to save nothing. Groups are emitted in
// order of first appearance so a rewritten plan is reproducible.
// A columnCount is one column's equality tally within a disjunction, plus the
// position of the membership it was merged into once one exists.
type columnCount struct {
	col  int
	n    int
	slot int // index in the rewritten operand list, or -1 before merging
}

// mergeableEquality reports whether a compiled operand can join a membership.
// A leaf whose literal has no scalar needle cannot merge: the membership would
// then be unindexable as a whole, trading an index probe for a search.
// Equality literals always have one, so this only excludes the derived
// containment equalities, which carry a boundPath instead of a registered
// column.
func (p *compiledPredicate) mergeableEquality() bool {
	return p.kind == predCmp && p.op == Eq && p.col >= 0 && p.boundPath == ""
}

func (c *compiler) coalesceEqualityDisjuncts(kids []*compiledPredicate, reg *pathRegistry) []*compiledPredicate {
	// The tally is a linearly scanned slice rather than the two maps this
	// used to build. A disjunction names one or two columns, so the maps were
	// two allocations and a hash per operand spent to avoid a comparison per
	// operand. It is safe to share one scratch slice across the whole
	// compilation because every operand is already compiled by the time this
	// runs, so no recursion can re-enter it.
	counts := c.counts[:0]
	for _, kid := range kids {
		if !kid.mergeableEquality() {
			continue
		}
		if i := countIndex(counts, kid.col); i >= 0 {
			counts[i].n++
		} else {
			counts = append(counts, columnCount{col: kid.col, n: 1, slot: -1})
		}
	}
	c.counts = counts

	merging := false
	for _, tally := range counts {
		if tally.n > 1 {
			merging = true
			break
		}
	}
	if !merging {
		return kids
	}

	out := c.kids.alloc(len(kids))[:0]
	for _, kid := range kids {
		i := -1
		if kid.mergeableEquality() {
			i = countIndex(counts, kid.col)
		}
		if i < 0 || counts[i].n < 2 {
			out = append(out, kid)
			continue
		}
		if counts[i].slot < 0 {
			counts[i].slot = len(out)
			merged := c.nodes.one()
			*merged = compiledPredicate{
				kind: predIn, col: kid.col, op: Eq,
				lits:    c.lits.alloc(counts[i].n)[:0],
				needles: c.idxs.alloc(counts[i].n)[:0],
			}
			out = append(out, merged)
		}
		merged := out[counts[i].slot]
		merged.lits = append(merged.lits, kid.lit)
		merged.needles = append(merged.needles, kid.needle)
	}

	for _, tally := range counts {
		if tally.slot >= 0 {
			out[tally.slot].finishMembership(reg)
		}
	}
	return out
}

// countIndex finds a column's tally, or -1.
func countIndex(counts []columnCount, col int) int {
	for i := range counts {
		if counts[i].col == col {
			return i
		}
	}
	return -1
}

// finishMembership puts a membership assembled from separate equalities into
// the same shape compilePredicate builds directly: alternatives sorted and
// deduplicated so eval can search them, needles kept in step, and the posting
// probe set when the path is the narrow shape the Segment posting layer
// addresses.
func (p *compiledPredicate) finishMembership(reg *pathRegistry) {
	// Sorted and compacted in place, in step, rather than through a permuted
	// copy: the permutation and the two output slices were three allocations
	// per rewritten disjunction, and a membership assembled this way holds a
	// handful of alternatives, which is where insertion sort belongs anyway.
	sortMembership(p.lits, p.needles)
	kept := 0
	for i := range p.lits {
		if kept > 0 && compareScalar(p.lits[kept-1], p.lits[i]) == 0 {
			continue // an alternative repeated in the source disjunction
		}
		p.lits[kept], p.needles[kept] = p.lits[i], p.needles[i]
		kept++
	}
	p.lits, p.needles = p.lits[:kept], p.needles[:kept]
	// A membership is indexable only if every alternative carries a needle, so
	// one missing needle drops the whole set rather than leaving a partial —
	// and therefore unsound — candidate bound. An equality literal always has
	// one; this holds the invariant against a future literal kind that does
	// not, which would otherwise fail silently as a wrong index probe.
	for _, needle := range p.needles {
		if needle.Root().Kind() == document.Invalid {
			p.needles = nil
			return
		}
	}
	if reg.paths[p.col].single {
		p.probe = postProbe{kind: postIn, path: reg.paths[p.col].name}
	}
}

// sortMembership stably sorts alternatives and their needles together, keeping
// the two in step. It is an insertion sort because the input is a handful of
// alternatives merged out of one disjunction, and because a stable sort is
// what makes the following compaction keep the first of each repeated
// alternative — the same alternative finishMembership's permuted predecessor
// kept.
func sortMembership(lits []scalar, needles []vibejson.Index) {
	for i := 1; i < len(lits); i++ {
		for j := i; j > 0 && compareScalar(lits[j-1], lits[j]) > 0; j-- {
			lits[j-1], lits[j] = lits[j], lits[j-1]
			needles[j-1], needles[j] = needles[j], needles[j-1]
		}
	}
}
