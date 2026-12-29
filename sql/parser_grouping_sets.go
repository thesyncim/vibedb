package sql

import (
	"strconv"
)

const (
	// groupingFuncSentinel is the internal ScalarFunc name used between parsing
	// and grouping-set lowering for SQL GROUPING(expr, ...).
	groupingFuncSentinel = "__vibedb_grouping"

	// maxGroupingSets caps the number of expanded grouping sets produced by
	// GROUPING SETS, ROLLUP, CUBE, and their Cartesian combinations.
	maxGroupingSets = 256

	// maxGroupingFuncArgs keeps GROUPING(...) bitmasks within non-negative int64.
	maxGroupingFuncArgs = 62
)

type groupingKey struct {
	path   *PathExpr
	scalar *ScalarExpr
}

type groupingSet struct {
	keys []groupingKey
}

type groupingSetsState struct {
	hasExt          bool
	hasGroupingFunc bool
	sets            []groupingSet
	union           []groupingKey
}

func (p *Parser) ensureGroupingSets() *groupingSetsState {
	if p.groupingSets == nil {
		p.groupingSets = &groupingSetsState{}
	}
	return p.groupingSets
}

// atGroupingFunc reports whether the current token begins a GROUPING(...) call.
func (p *Parser) atGroupingFunc() bool {
	if p.tok.kind != tokIdent || !tokenTextEqual(p.tok, "GROUPING") {
		return false
	}
	peek := p.lx
	return peek.next().kind == tokLParen
}

// parseGroupingFunc parses SQL GROUPING(arg1, arg2, ...) into a temporary
// ScalarFunc node lowered to its integer bitmask after validation.
func (p *Parser) parseGroupingFunc(ctx scalarExprContext) (*ScalarExpr, error) {
	pos := p.tok.pos
	if ctx == scalarWhere || ctx == scalarJoin || ctx == scalarUpdate {
		return nil, newFeatureNotSupportedError(
			p.lx.src, pos,
			"GROUPING() is not allowed in "+ctx.clause(),
		)
	}
	p.advance() // GROUPING
	if err := p.expect(tokLParen, "'(' after GROUPING"); err != nil {
		return nil, err
	}
	if p.tok.kind == tokRParen {
		return nil, p.errAt(pos, "GROUPING() requires at least one argument")
	}
	var args []ScalarWhen
	for {
		argPos := p.tok.pos
		arg, err := p.parseScalarExpression(ctx)
		if err != nil {
			return nil, err
		}
		if _, hasAgg := arg.dependencyKinds(); hasAgg {
			return nil, p.errAt(argPos, "GROUPING() arguments cannot contain aggregate functions")
		}
		args = append(args, ScalarWhen{Result: arg, Pos: argPos})
		if len(args) > maxGroupingFuncArgs {
			return nil, p.errfAt(pos, "GROUPING() accepts at most %d arguments", maxGroupingFuncArgs)
		}
		if p.tok.kind != tokComma {
			break
		}
		p.advance()
	}
	if err := p.expect(tokRParen, "')' after GROUPING arguments"); err != nil {
		return nil, err
	}
	p.ensureGroupingSets().hasGroupingFunc = true
	node := p.newScalar(ScalarFunc, pos)
	node.Value = Operand{Kind: OperandString, Text: groupingFuncSentinel, Pos: pos}
	node.Whens = args
	return node, nil
}

// isGroupingFunc reports whether e is a parsed GROUPING(...) placeholder node.
func isGroupingFunc(e *ScalarExpr) bool {
	return e != nil && e.Kind == ScalarFunc && e.Value.Text == groupingFuncSentinel
}

func (p *Parser) atGroupingSetKeyword() bool {
	if p.tok.kind != tokIdent {
		return false
	}
	return tokenTextEqual(p.tok, "GROUPING") ||
		tokenTextEqual(p.tok, "ROLLUP") ||
		tokenTextEqual(p.tok, "CUBE")
}

// parseGroupByWithSets parses a GROUP BY clause that contains one or more
// GROUPING SETS, ROLLUP, CUBE, empty (), or composite (a, b) items.
// firstItem is already parsed as a list of sets to combine via Cartesian product.
func (p *Parser) parseGroupByWithSets(firstSets []groupingSet) error {
	gs := p.ensureGroupingSets()
	gs.hasExt = true
	combined := firstSets
	for p.tok.kind == tokComma {
		p.advance()
		itemSets, _, err := p.parseGroupingElement()
		if err != nil {
			return err
		}
		combined, err = p.crossGroupingSets(combined, itemSets, p.tok.pos)
		if err != nil {
			return err
		}
	}
	gs.sets = combined
	gs.union = p.unionGroupingKeys(combined)
	p.out.GroupBy = nil
	if p.out.Extensions != nil {
		p.out.Extensions.GroupByScalars = nil
	}
	for _, k := range gs.union {
		if k.path != nil {
			p.out.GroupBy = append(p.out.GroupBy, k.path)
		} else if k.scalar != nil {
			ext := p.extensions()
			ext.GroupByScalars = append(ext.GroupByScalars, k.scalar)
		}
	}
	return nil
}

func (p *Parser) parseGroupingElement() (sets []groupingSet, isExt bool, err error) {
	pos := p.tok.pos
	if p.tok.kind == tokIdent && tokenTextEqual(p.tok, "GROUPING") {
		peek := p.lx
		if next := peek.next(); next.kind == tokIdent && tokenTextEqual(next, "SETS") {
			p.advance() // GROUPING
			p.advance() // SETS
			if err := p.expect(tokLParen, "'(' after GROUPING SETS"); err != nil {
				return nil, true, err
			}
			var out []groupingSet
			for {
				sub, _, err := p.parseGroupingElement()
				if err != nil {
					return nil, true, err
				}
				if len(out)+len(sub) > maxGroupingSets {
					return nil, true, p.errfAt(pos, "GROUP BY expands to more than %d grouping sets", maxGroupingSets)
				}
				out = append(out, sub...)
				if p.tok.kind != tokComma {
					break
				}
				p.advance()
			}
			if err := p.expect(tokRParen, "')' after GROUPING SETS items"); err != nil {
				return nil, true, err
			}
			return out, true, nil
		}
	}
	if p.tok.kind == tokIdent && tokenTextEqual(p.tok, "ROLLUP") {
		peek := p.lx
		if peek.next().kind == tokLParen {
			p.advance() // ROLLUP
			items, err := p.parseGroupingRollupCubeArgs(pos, "ROLLUP")
			if err != nil {
				return nil, true, err
			}
			out := make([]groupingSet, 0, len(items)+1)
			for n := len(items); n >= 0; n-- {
				var keys []groupingKey
				for i := 0; i < n; i++ {
					keys = p.appendUniqueKeys(keys, items[i])
				}
				out = append(out, groupingSet{keys: keys})
			}
			return out, true, nil
		}
	}
	if p.tok.kind == tokIdent && tokenTextEqual(p.tok, "CUBE") {
		peek := p.lx
		if peek.next().kind == tokLParen {
			p.advance() // CUBE
			items, err := p.parseGroupingRollupCubeArgs(pos, "CUBE")
			if err != nil {
				return nil, true, err
			}
			if len(items) >= 30 || (1<<uint(len(items))) > maxGroupingSets {
				return nil, true, p.errfAt(pos, "CUBE expands to more than %d grouping sets", maxGroupingSets)
			}
			total := 1 << uint(len(items))
			out := make([]groupingSet, 0, total)
			// Emit full set down to empty set to match PostgreSQL's conventional order.
			for mask := total - 1; mask >= 0; mask-- {
				var keys []groupingKey
				for i := 0; i < len(items); i++ {
					if mask&(1<<uint(len(items)-1-i)) != 0 {
						keys = p.appendUniqueKeys(keys, items[i])
					}
				}
				out = append(out, groupingSet{keys: keys})
			}
			return out, true, nil
		}
	}
	if p.tok.kind == tokLParen {
		p.advance() // '('
		if p.tok.kind == tokRParen {
			p.advance() // ')'
			return []groupingSet{{}}, true, nil
		}
		var keys []groupingKey
		for {
			k, err := p.parseSingleGroupKey(true)
			if err != nil {
				return nil, true, err
			}
			keys = p.appendUniqueKey(keys, k)
			if p.tok.kind != tokComma {
				break
			}
			p.advance()
		}
		if err := p.expect(tokRParen, "')' after grouping element"); err != nil {
			return nil, true, err
		}
		if len(keys) == 1 && scalarContinues(p.tok) {
			left := keys[0].scalar
			if left == nil && keys[0].path != nil {
				left = p.scalarFromColumn(ResultColumn{Path: keys[0].path, Pos: pos})
			}
			if left != nil {
				expr, err := p.continueScalarExpression(left, scalarSelect)
				if err != nil {
					return nil, false, err
				}
				if _, hasAgg := expr.dependencyKinds(); hasAgg {
					return nil, false, p.errAt(pos, "GROUP BY cannot group by an aggregate: an aggregate is computed per group, not per row")
				}
				return []groupingSet{{keys: []groupingKey{{scalar: expr}}}}, false, nil
			}
		}
		return []groupingSet{{keys: keys}}, len(keys) != 1, nil
	}
	k, err := p.parseSingleGroupKey(true)
	if err != nil {
		return nil, false, err
	}
	return []groupingSet{{keys: []groupingKey{k}}}, false, nil
}

func (p *Parser) parseGroupingRollupCubeArgs(pos int, kind string) ([][]groupingKey, error) {
	if err := p.expect(tokLParen, "'(' after "+kind); err != nil {
		return nil, err
	}
	if p.tok.kind == tokRParen {
		return nil, p.errfAt(pos, "%s requires at least one grouping element", kind)
	}
	var items [][]groupingKey
	for {
		if p.tok.kind == tokLParen {
			p.advance()
			if p.tok.kind == tokRParen {
				p.advance()
				items = append(items, nil)
			} else {
				var tuple []groupingKey
				for {
					k, err := p.parseSingleGroupKey(true)
					if err != nil {
						return nil, err
					}
					tuple = p.appendUniqueKey(tuple, k)
					if p.tok.kind != tokComma {
						break
					}
					p.advance()
				}
				if err := p.expect(tokRParen, "')' after "+kind+" tuple"); err != nil {
					return nil, err
				}
				items = append(items, tuple)
			}
		} else {
			k, err := p.parseSingleGroupKey(true)
			if err != nil {
				return nil, err
			}
			items = append(items, []groupingKey{k})
		}
		if len(items) > maxClauseItems {
			return nil, p.errfAt(pos, "%s may hold at most %d items", kind, maxClauseItems)
		}
		if p.tok.kind != tokComma {
			break
		}
		p.advance()
	}
	if err := p.expect(tokRParen, "')' after "+kind+" arguments"); err != nil {
		return nil, err
	}
	return items, nil
}

// parseSingleGroupKey parses one ordinal position, scalar expression, path, or
// SELECT output alias as a groupingKey without mutating p.out.GroupBy.
func (p *Parser) parseSingleGroupKey(clone bool) (groupingKey, error) {
	const aggErr = "GROUP BY cannot group by an aggregate: an aggregate is computed per group, not per row"
	wrapScalar := func(sc *ScalarExpr) *ScalarExpr {
		if clone {
			return cloneScalarExpr(sc)
		}
		return sc
	}
	wrapPath := func(path *PathExpr) *PathExpr {
		if clone {
			return clonePathExpr(path)
		}
		return path
	}
	pos := p.tok.pos
	switch {
	case p.tok.kind == tokNumber:
		text := p.tok.text
		position, err := strconv.ParseUint(text, 10, 63)
		if err != nil || position == 0 || int(position) > len(p.columns) {
			return groupingKey{}, p.errfAt(pos, "GROUP BY position %s is not in select list", text)
		}
		col := &p.columns[position-1]
		if col.Agg != AggNone || col.Window != nil {
			return groupingKey{}, p.errAt(pos, aggErr)
		}
		p.advance()
		if col.Scalar != nil {
			if _, hasAgg := col.Scalar.dependencyKinds(); hasAgg {
				return groupingKey{}, p.errAt(pos, aggErr)
			}
			return groupingKey{scalar: wrapScalar(col.Scalar)}, nil
		}
		return groupingKey{path: wrapPath(col.Path)}, nil
	case p.startsComputedGroupKey():
		expr, err := p.parseScalarExpression(scalarSelect)
		if err != nil {
			return groupingKey{}, err
		}
		if _, hasAgg := expr.dependencyKinds(); hasAgg {
			return groupingKey{}, p.errAt(pos, aggErr)
		}
		if expr.Kind == ScalarPath && expr.Path != nil {
			return groupingKey{path: expr.Path}, nil
		}
		return groupingKey{scalar: expr}, nil
	default:
		path, err := p.parseKeyPath(aggErr)
		if err != nil {
			return groupingKey{}, err
		}
		if scalarContinues(p.tok) {
			left := p.scalarFromColumn(ResultColumn{Path: path, Pos: pos})
			expr, err := p.continueScalarExpression(left, scalarSelect)
			if err != nil {
				return groupingKey{}, err
			}
			if _, hasAgg := expr.dependencyKinds(); hasAgg {
				return groupingKey{}, p.errAt(pos, aggErr)
			}
			return groupingKey{scalar: expr}, nil
		}
		if len(path.Segments) == 1 && path.Segments[0].Key != "" {
			name := path.Segments[0].Key
			for i := range p.columns {
				col := &p.columns[i]
				if col.Alias != "" && col.Alias == name && col.Agg == AggNone && col.Window == nil {
					if col.Scalar != nil {
						if _, hasAgg := col.Scalar.dependencyKinds(); hasAgg {
							return groupingKey{}, p.errAt(pos, aggErr)
						}
						if n := len(p.pending); n > 0 && p.pending[n-1].path == path {
							p.pending = p.pending[:n-1]
						}
						return groupingKey{scalar: wrapScalar(col.Scalar)}, nil
					}
					if col.Path != nil {
						if n := len(p.pending); n > 0 && p.pending[n-1].path == path {
							p.pending = p.pending[:n-1]
						}
						return groupingKey{path: wrapPath(col.Path)}, nil
					}
				}
			}
		}
		return groupingKey{path: path}, nil
	}
}

func (p *Parser) sameGroupingKey(a, b groupingKey) bool {
	if a.path != nil && b.path != nil {
		return p.sameResolvedPath(a.path, b.path)
	}
	if a.scalar != nil && b.scalar != nil {
		return SameScalarExpr(a.scalar, b.scalar)
	}
	if a.path != nil && b.scalar != nil && b.scalar.Kind == ScalarPath && b.scalar.Path != nil {
		return p.sameResolvedPath(a.path, b.scalar.Path)
	}
	if a.scalar != nil && a.scalar.Kind == ScalarPath && a.scalar.Path != nil && b.path != nil {
		return p.sameResolvedPath(a.scalar.Path, b.path)
	}
	return false
}

func (p *Parser) setContainsKey(keys []groupingKey, target groupingKey) bool {
	for _, k := range keys {
		if p.sameGroupingKey(k, target) {
			return true
		}
	}
	return false
}

func (p *Parser) appendUniqueKey(keys []groupingKey, k groupingKey) []groupingKey {
	if p.setContainsKey(keys, k) {
		return keys
	}
	return append(keys, k)
}

func (p *Parser) appendUniqueKeys(keys []groupingKey, more []groupingKey) []groupingKey {
	for _, k := range more {
		keys = p.appendUniqueKey(keys, k)
	}
	return keys
}

func (p *Parser) unionGroupingKeys(sets []groupingSet) []groupingKey {
	var union []groupingKey
	for _, s := range sets {
		union = p.appendUniqueKeys(union, s.keys)
	}
	return union
}

func (p *Parser) crossGroupingSets(a, b []groupingSet, pos int) ([]groupingSet, error) {
	if len(a)*len(b) > maxGroupingSets {
		return nil, p.errfAt(pos, "GROUP BY expands to more than %d grouping sets", maxGroupingSets)
	}
	out := make([]groupingSet, 0, len(a)*len(b))
	for _, sa := range a {
		for _, sb := range b {
			keys := make([]groupingKey, 0, len(sa.keys)+len(sb.keys))
			keys = p.appendUniqueKeys(keys, sa.keys)
			keys = p.appendUniqueKeys(keys, sb.keys)
			out = append(out, groupingSet{keys: keys})
		}
	}
	return out, nil
}

// lowerGroupingSets validates GROUPING(...) arguments and lowers GROUPING SETS,
// ROLLUP, CUBE, empty (), and GROUPING(...) into plain aggregate SELECTs
// combined with UNION ALL when there is more than one grouping set.
func (p *Parser) lowerGroupingSets() error {
	gs := p.groupingSets
	if gs == nil || (!gs.hasExt && !gs.hasGroupingFunc) {
		return nil
	}
	var sets []groupingSet
	var union []groupingKey
	if gs.hasExt {
		sets = gs.sets
		union = gs.union
	} else {
		// Regular GROUP BY (or no GROUP BY) with GROUPING(...) call(s).
		var single []groupingKey
		for _, path := range p.out.GroupBy {
			single = append(single, groupingKey{path: path})
		}
		for _, sc := range p.out.GroupByScalarExprs() {
			single = append(single, groupingKey{scalar: sc})
		}
		sets = []groupingSet{{keys: single}}
		union = single
	}
	if gs.hasGroupingFunc {
		if err := p.validateGroupingFuncs(union); err != nil {
			return err
		}
	}
	if len(sets) == 1 {
		// Single grouping set (e.g., GROUP BY () or regular GROUP BY with GROUPING(...)).
		p.out.Columns = p.rewriteGroupingColumns(p.out.Columns, sets[0].keys, union)
		if p.out.Having != nil {
			p.out.Having = p.rewriteGroupingExpr(p.out.Having, sets[0].keys, union)
		}
		if gs.hasExt {
			p.assignBranchGroupBy(p.out, sets[0].keys)
		}
		return nil
	}

	base := *p.out
	branches := make([]*SelectStmt, len(sets))
	for i, gset := range sets {
		b := new(SelectStmt)
		*b = base
		if i > 0 {
			b.With = nil
		}
		if base.Distinct {
			b.Distinct = false
			b.DistinctGrouped = false
		}
		b.Where = cloneExpr(base.Where)
		b.OrderBy = nil
		b.Limit = nil
		b.Offset = nil
		b.Set = nil
		b.Extensions = nil
		if base.Extensions != nil {
			ext := *base.Extensions
			ext.GroupByScalars = nil
			ext.FetchWithTies = false
			b.Extensions = &ext
		}
		p.assignBranchGroupBy(b, gset.keys)
		b.Columns = p.rewriteGroupingColumns(base.Columns, gset.keys, union)
		if base.Having != nil {
			b.Having = p.rewriteGroupingExpr(base.Having, gset.keys, union)
		}
		branches[i] = b
	}

	outputs := p.buildGroupingOutputs(base.Columns)
	tail, err := p.buildGroupingSetTail(&base, outputs)
	if err != nil {
		return err
	}

	newSelectSet := func(b *SelectStmt) *SetExpr {
		return &SetExpr{
			Kind: SetSelectExpr, Select: b, First: b,
			Columns: len(base.Columns), Params: base.Params, Pos: base.Columns[0].Pos, End: -1,
		}
	}
	combineOp := SetUnionAll
	if base.Distinct {
		combineOp = SetUnionDistinct
	}
	root := newSelectSet(branches[0])
	for i := 1; i < len(branches); i++ {
		root = &SetExpr{
			Kind: SetBinaryExpr, Operation: combineOp, Left: root, Right: newSelectSet(branches[i]),
			First: branches[0], Columns: len(base.Columns), Params: base.Params, Pos: base.Columns[0].Pos, End: -1,
		}
	}

	setExpr := &SetExpression{
		Root:    root,
		First:   branches[0],
		Outputs: outputs,
		Tail:    tail,
		Pos:     base.Columns[0].Pos,
		Params:  base.Params,
	}
	p.out.Columns = p.rewriteGroupingColumns(base.Columns, sets[0].keys, union)
	p.assignBranchGroupBy(p.out, sets[0].keys)
	p.out.Having = p.rewriteGroupingExpr(base.Having, sets[0].keys, union)
	if base.Distinct {
		p.out.Distinct = false
		p.out.DistinctGrouped = false
	}
	p.out.OrderBy = nil
	p.out.Limit = nil
	p.out.Offset = nil
	p.out.Set = setExpr
	return nil
}

func (p *Parser) assignBranchGroupBy(dst *SelectStmt, keys []groupingKey) {
	var paths []*PathExpr
	var scalars []*ScalarExpr
	for _, k := range keys {
		if k.path != nil {
			paths = append(paths, clonePathExpr(k.path))
		} else if k.scalar != nil {
			scalars = append(scalars, cloneScalarExpr(k.scalar))
		}
	}
	dst.GroupBy = paths
	if len(scalars) > 0 {
		if dst.Extensions == nil {
			dst.Extensions = &SelectExtensions{}
		}
		dst.Extensions.GroupByScalars = scalars
	} else if dst.Extensions != nil {
		dst.Extensions.GroupByScalars = nil
		if dst.Extensions.AsOf == nil && len(dst.Extensions.LockTables) == 0 && len(dst.Extensions.DistinctOn) == 0 {
			dst.Extensions = nil
		}
	}
}

func clonePathExpr(p *PathExpr) *PathExpr {
	if p == nil {
		return nil
	}
	cp := *p
	if len(p.Segments) > 0 {
		segs := make([]Segment, len(p.Segments))
		copy(segs, p.Segments)
		cp.Segments = segs
	}
	return &cp
}

func cloneScalarExpr(e *ScalarExpr) *ScalarExpr {
	if e == nil {
		return nil
	}
	cp := *e
	cp.Path = clonePathExpr(e.Path)
	cp.Left = cloneScalarExpr(e.Left)
	cp.Right = cloneScalarExpr(e.Right)
	cp.Else = cloneScalarExpr(e.Else)
	if len(e.Whens) > 0 {
		whens := make([]ScalarWhen, len(e.Whens))
		for i, w := range e.Whens {
			whens[i] = ScalarWhen{
				Match:     cloneScalarExpr(w.Match),
				Result:    cloneScalarExpr(w.Result),
				Predicate: cloneExpr(w.Predicate),
				Pos:       w.Pos,
			}
		}
		cp.Whens = whens
	}
	return &cp
}

func cloneExpr(e *Expr) *Expr {
	if e == nil {
		return nil
	}
	cp := *e
	cp.Path = clonePathExpr(e.Path)
	cp.RightPath = clonePathExpr(e.RightPath)
	cp.ScalarLeft = cloneScalarExpr(e.ScalarLeft)
	cp.ScalarRight = cloneScalarExpr(e.ScalarRight)
	if len(e.Kids) > 0 {
		kids := make([]*Expr, len(e.Kids))
		for i, kid := range e.Kids {
			kids[i] = cloneExpr(kid)
		}
		cp.Kids = kids
	}
	return &cp
}

func (p *Parser) validateGroupingFuncs(union []groupingKey) error {
	for i := range p.out.Columns {
		if err := p.validateGroupingInScalar(p.out.Columns[i].Scalar, union); err != nil {
			return err
		}
	}
	if p.out.Having != nil {
		if err := p.validateGroupingInExpr(p.out.Having, union); err != nil {
			return err
		}
	}
	for i := range p.out.OrderBy {
		if err := p.validateGroupingInScalar(p.out.OrderBy[i].Scalar, union); err != nil {
			return err
		}
	}
	return nil
}

func (p *Parser) validateGroupingInExpr(e *Expr, union []groupingKey) error {
	if e == nil {
		return nil
	}
	if err := p.validateGroupingInScalar(e.ScalarLeft, union); err != nil {
		return err
	}
	if err := p.validateGroupingInScalar(e.ScalarRight, union); err != nil {
		return err
	}
	for _, kid := range e.Kids {
		if err := p.validateGroupingInExpr(kid, union); err != nil {
			return err
		}
	}
	return nil
}

func (p *Parser) validateGroupingInScalar(e *ScalarExpr, union []groupingKey) error {
	if e == nil {
		return nil
	}
	if isGroupingFunc(e) {
		for i := range e.Whens {
			arg := e.Whens[i].Result
			if !p.isGroupingArgValid(arg, union) {
				return p.errAt(e.Whens[i].Pos, "arguments to GROUPING must be grouping expressions of the associated query level")
			}
		}
		return nil
	}
	if e.Kind == ScalarAggregate {
		return nil
	}
	if err := p.validateGroupingInScalar(e.Left, union); err != nil {
		return err
	}
	if err := p.validateGroupingInScalar(e.Right, union); err != nil {
		return err
	}
	if err := p.validateGroupingInScalar(e.Else, union); err != nil {
		return err
	}
	for i := range e.Whens {
		if err := p.validateGroupingInScalar(e.Whens[i].Match, union); err != nil {
			return err
		}
		if err := p.validateGroupingInScalar(e.Whens[i].Result, union); err != nil {
			return err
		}
		if err := p.validateGroupingInExpr(e.Whens[i].Predicate, union); err != nil {
			return err
		}
	}
	return nil
}

func (p *Parser) isGroupingArgValid(arg *ScalarExpr, union []groupingKey) bool {
	if arg == nil {
		return false
	}
	var key groupingKey
	if arg.Kind == ScalarPath && arg.Path != nil {
		key.path = arg.Path
	} else {
		key.scalar = arg
	}
	return p.setContainsKey(union, key)
}

func (p *Parser) groupingMask(e *ScalarExpr, gset []groupingKey) uint64 {
	n := len(e.Whens)
	var mask uint64
	for i := 0; i < n; i++ {
		arg := e.Whens[i].Result
		var key groupingKey
		if arg != nil && arg.Kind == ScalarPath && arg.Path != nil {
			key.path = arg.Path
		} else {
			key.scalar = arg
		}
		if !p.setContainsKey(gset, key) {
			mask |= uint64(1) << uint(n-1-i)
		}
	}
	return mask
}

func (p *Parser) rewriteGroupingColumns(cols []ResultColumn, gset, union []groupingKey) []ResultColumn {
	out := make([]ResultColumn, len(cols))
	for i := range cols {
		c := cols[i]
		if c.Scalar != nil {
			c.Scalar = p.rewriteGroupingScalar(c.Scalar, gset, union)
		} else if c.Agg == AggNone && c.Window == nil && c.Path != nil {
			k := groupingKey{path: c.Path}
			if p.setContainsKey(union, k) && !p.setContainsKey(gset, k) {
				if c.Alias == "" && len(c.Path.Segments) > 0 {
					c.Alias = c.Path.Segments[len(c.Path.Segments)-1].Key
				}
				c.Path = nil
				c.Scalar = &ScalarExpr{Kind: ScalarNull, Pos: c.Pos}
			} else {
				c.Path = clonePathExpr(c.Path)
			}
		} else if c.Path != nil {
			c.Path = clonePathExpr(c.Path)
		}
		if c.AggFilter != nil {
			c.AggFilter = cloneExpr(c.AggFilter)
		}
		out[i] = c
	}
	return out
}

func (p *Parser) rewriteGroupingExpr(e *Expr, gset, union []groupingKey) *Expr {
	if e == nil {
		return nil
	}
	cp := *e
	if cp.ScalarLeft != nil {
		cp.ScalarLeft = p.rewriteGroupingScalar(cp.ScalarLeft, gset, union)
	}
	if cp.ScalarRight != nil {
		cp.ScalarRight = p.rewriteGroupingScalar(cp.ScalarRight, gset, union)
	}
	if len(cp.Kids) > 0 {
		kids := make([]*Expr, len(cp.Kids))
		for i, kid := range cp.Kids {
			kids[i] = p.rewriteGroupingExpr(kid, gset, union)
		}
		cp.Kids = kids
	}
	if cp.Path != nil && cp.Agg == AggNone {
		k := groupingKey{path: cp.Path}
		if p.setContainsKey(union, k) && !p.setContainsKey(gset, k) {
			cp.Path = nil
			cp.ScalarLeft = &ScalarExpr{Kind: ScalarNull, Pos: cp.Pos}
		}
	}
	return &cp
}

func (p *Parser) rewriteGroupingScalar(e *ScalarExpr, gset, union []groupingKey) *ScalarExpr {
	if e == nil {
		return nil
	}
	if isGroupingFunc(e) {
		mask := p.groupingMask(e, gset)
		return &ScalarExpr{
			Kind:  ScalarLiteral,
			Value: Operand{Kind: OperandNumber, Text: strconv.FormatUint(mask, 10), Pos: e.Pos},
			Pos:   e.Pos,
		}
	}
	if e.Kind == ScalarAggregate {
		// Aggregate arguments run over raw input rows before rollup.
		return cloneScalarExpr(e)
	}
	if e.Kind == ScalarPath && e.Path != nil {
		k := groupingKey{path: e.Path}
		if p.setContainsKey(union, k) && !p.setContainsKey(gset, k) {
			return &ScalarExpr{Kind: ScalarNull, Pos: e.Pos}
		}
		return cloneScalarExpr(e)
	}
	// If the whole scalar expression is a rolled-up grouping key, replace with NULL.
	sk := groupingKey{scalar: e}
	if p.setContainsKey(union, sk) && !p.setContainsKey(gset, sk) {
		return &ScalarExpr{Kind: ScalarNull, Pos: e.Pos}
	}
	cp := *e
	if cp.Left != nil {
		cp.Left = p.rewriteGroupingScalar(cp.Left, gset, union)
	}
	if cp.Right != nil {
		cp.Right = p.rewriteGroupingScalar(cp.Right, gset, union)
	}
	if cp.Else != nil {
		cp.Else = p.rewriteGroupingScalar(cp.Else, gset, union)
	}
	if len(cp.Whens) > 0 {
		whens := make([]ScalarWhen, len(cp.Whens))
		for i, w := range cp.Whens {
			whens[i] = ScalarWhen{
				Match:     p.rewriteGroupingScalar(w.Match, gset, union),
				Result:    p.rewriteGroupingScalar(w.Result, gset, union),
				Predicate: p.rewriteGroupingExpr(w.Predicate, gset, union),
				Pos:       w.Pos,
			}
		}
		cp.Whens = whens
	}
	return &cp
}

func (p *Parser) buildGroupingOutputs(cols []ResultColumn) []SetOutputColumn {
	outputs := make([]SetOutputColumn, len(cols))
	for i := range cols {
		c := cols[i]
		name := c.Alias
		if name == "" {
			switch {
			case c.Agg != AggNone:
				if c.Path == nil {
					name = c.Agg.OutputName() + "(*)"
				} else {
					name = c.Agg.OutputName() + "(" + c.Path.Spec() + ")"
				}
			case c.Path != nil && len(c.Path.Segments) > 0:
				name = c.Path.Segments[len(c.Path.Segments)-1].Key
			case isGroupingFunc(c.Scalar):
				name = "grouping"
			case c.Path == nil:
				name = "*"
			}
		}
		outputs[i] = SetOutputColumn{Name: name, Pos: c.Pos}
	}
	return outputs
}

func (p *Parser) buildGroupingSetTail(base *SelectStmt, outputs []SetOutputColumn) (*SetTail, error) {
	if len(base.OrderBy) == 0 && base.Limit == nil && base.Offset == nil {
		return nil, nil
	}
	tail := &SetTail{
		Limit:         base.Limit,
		Offset:        base.Offset,
		FetchWithTies: base.FetchWithTies(),
	}
	if len(base.OrderBy) > 0 {
		tail.Pos = base.OrderBy[0].Pos
		terms := make([]SetOrderTerm, len(base.OrderBy))
		for i := range base.OrderBy {
			ob := &base.OrderBy[i]
			outIdx := p.resolveGroupingOrderOutput(base.Columns, outputs, ob)
			if outIdx < 0 {
				return nil, newFeatureNotSupportedError(
					p.lx.src, ob.Pos,
					"ORDER BY over GROUPING SETS/ROLLUP/CUBE must reference a projected SELECT column or alias",
				)
			}
			terms[i] = SetOrderTerm{
				Name:   outputs[outIdx].Name,
				Output: outIdx + 1,
				Desc:   ob.Desc,
				Nulls:  ob.Nulls,
				Pos:    ob.Pos,
			}
		}
		tail.OrderBy = terms
	} else if base.Limit != nil {
		tail.Pos = base.Limit.Pos
	} else {
		tail.Pos = base.Offset.Pos
	}
	return tail, nil
}

func (p *Parser) resolveGroupingOrderOutput(cols []ResultColumn, outputs []SetOutputColumn, ob *OrderTerm) int {
	if ob.Output > 0 && ob.Output <= len(cols) {
		return ob.Output - 1
	}
	if ob.Path != nil {
		if len(ob.Path.Segments) == 1 && ob.Path.Segments[0].Key != "" {
			name := ob.Path.Segments[0].Key
			for i := range cols {
				if cols[i].Alias == name {
					return i
				}
			}
		}
		for i := range cols {
			if cols[i].Path != nil && cols[i].Agg == AggNone && cols[i].Window == nil &&
				p.sameResolvedPath(cols[i].Path, ob.Path) {
				return i
			}
			if cols[i].Scalar != nil && cols[i].Scalar.Kind == ScalarPath && cols[i].Scalar.Path != nil &&
				p.sameResolvedPath(cols[i].Scalar.Path, ob.Path) {
				return i
			}
		}
		if len(ob.Path.Segments) == 1 && ob.Path.Segments[0].Key != "" {
			name := ob.Path.Segments[0].Key
			for i := range outputs {
				if outputs[i].Name == name {
					return i
				}
			}
		}
	}
	if ob.Scalar != nil {
		for i := range cols {
			if cols[i].Scalar != nil && SameScalarExpr(cols[i].Scalar, ob.Scalar) {
				return i
			}
			if ob.Scalar.Kind == ScalarPath && ob.Scalar.Path != nil && cols[i].Path != nil &&
				p.sameResolvedPath(cols[i].Path, ob.Scalar.Path) {
				return i
			}
		}
	}
	return -1
}
