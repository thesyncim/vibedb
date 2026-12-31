package query

import (
	"fmt"
	"strings"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb-ext/sqlscalar"
	"github.com/thesyncim/vibeexpr/pginput"
)

func mergeTimestampKind(a, b sqlast.TimestampTypeKind) sqlast.TimestampTypeKind {
	if a == sqlast.TimestampTypeWithTZ || b == sqlast.TimestampTypeWithTZ {
		return sqlast.TimestampTypeWithTZ
	}
	if a != sqlast.TimestampTypeNone {
		return a
	}
	return b
}

func (r *statementScalar) nodeTimestampKind(root int32) sqlast.TimestampTypeKind {
	if root < 0 || int(root) >= len(r.state.Nodes) || !r.state.Nodes[root].IsTimestamp {
		return sqlast.TimestampTypeNone
	}
	if k := r.state.Nodes[root].TimestampKind; k != sqlast.TimestampTypeNone {
		return k
	}
	return sqlast.TimestampTypeWithTZ
}

func (r *statementScalar) compileExpr(s *Statement, expr *sqlast.ScalarExpr) (int32, error) {
	if expr == nil {
		return 0, fmt.Errorf("query: nil scalar expression")
	}
	switch expr.Kind {
	case sqlast.ScalarPath:
		return r.compileDependency(s, expr.Path, sqlast.AggNone, expr.Pos)
	case sqlast.ScalarAggregate:
		if scalarAggregateExtended(expr) {
			// The grouped scan reduces one plain path per dependency; an
			// argument expression, FILTER, DISTINCT or ordered input it
			// cannot carry must not be silently dropped.
			return 0, sqlast.NewFeatureNotSupportedError(s.text, expr.Pos,
				"an expression over a DISTINCT, FILTER or ordered aggregate is not supported yet; select the aggregate as its own column")
		}
		return r.compileDependency(s, expr.Path, expr.Agg, expr.Pos)
	case sqlast.ScalarLiteral:
		representation := OutputJSON
		if expr.Value.Kind == sqlast.OperandParam && s != nil {
			representation = parameterTypeOutputRepresentation(
				s.ParameterType(expr.Value.Ordinal),
			)
		}
		r.state.Nodes = append(r.state.Nodes, statementScalarNode{
			Kind: statementScalarLiteral, Operand: expr.Value, Pos: expr.Pos,
			Representation: toScalarRep(representation),
			SQLType:        literalType(s, expr.Value),
		})
	case sqlast.ScalarNull:
		r.state.Nodes = append(r.state.Nodes, statementScalarNode{Kind: statementScalarNull, Pos: expr.Pos})
	case sqlast.ScalarUnary:
		if expr.Op != sqlast.ScalarPositive && expr.Op != sqlast.ScalarNegative && expr.Op != sqlast.ScalarBitNot {
			return 0, fmt.Errorf("query: invalid scalar unary operation %d", expr.Op)
		}
		left, err := r.compileExpr(s, expr.Left)
		if err != nil {
			return 0, err
		}
		r.state.Nodes = append(r.state.Nodes, statementScalarNode{
			Kind: statementScalarUnary, Op: expr.Op, Left: left, Right: -1, Pos: expr.Pos,
			IsInterval: r.state.Nodes[left].IsInterval,
			SQLType:    sqlast.NegateType(r.state.Nodes[left].SQLType),
		})
	case sqlast.ScalarBinary:
		return r.compileBinaryExpr(s, expr)
	case sqlast.ScalarCast:
		return r.compileCastExpr(s, expr)
	case sqlast.ScalarCase:
		root, err := r.compileCase(s, expr)
		if err == nil {
			r.state.Nodes[root].SQLType = sqlast.ScalarType(expr)
		}
		return root, err
	case sqlast.ScalarScore:
		// The ==> slot and the hidden text column resolve after ==> slots
		// are numbered; until the score pass runs, dependency stays -1 so
		// any evaluation before binding fails closed in evalNodes.
		r.state.Nodes = append(r.state.Nodes, statementScalarNode{
			Kind: statementScalarScore, Dependency: -1, Left: -1, Right: -1, Pos: expr.Pos,
		})
	case sqlast.ScalarFunc:
		return r.compileFuncExpr(s, expr)
	case sqlast.ScalarPredicate:
		return r.compileScalarPredicate(s, expr)
	case sqlast.ScalarSubquery:
		return r.compileScalarSubquery(s, expr)
	default:
		return 0, fmt.Errorf("query: invalid scalar expression kind %d", expr.Kind)
	}
	return int32(len(r.state.Nodes) - 1), nil
}

func (r *statementScalar) compileBinaryExpr(s *Statement, expr *sqlast.ScalarExpr) (int32, error) {
	if expr.Op.Conditional() {
		root, err := r.compileConditional(s, expr)
		if err == nil {
			r.state.Nodes[root].SQLType = sqlast.ScalarType(expr)
		}
		return root, err
	}
	if expr.Op > sqlast.ScalarConcat && !expr.Op.VectorDistance() && !expr.Op.Bitwise() &&
		expr.Op != sqlast.ScalarSubscript && expr.Op != sqlast.ScalarTSMatch &&
		expr.Op != sqlast.ScalarOverlaps && expr.Op != sqlast.ScalarContains {
		return 0, fmt.Errorf("query: invalid scalar binary operation %d", expr.Op)
	}
	left, err := r.compileExpr(s, expr.Left)
	if err != nil {
		return 0, err
	}
	right, err := r.compileExpr(s, expr.Right)
	if err != nil {
		return 0, err
	}
	if expr.Op.VectorDistance() || expr.Op == sqlast.ScalarTSMatch || expr.Op == sqlast.ScalarOverlaps || expr.Op == sqlast.ScalarContains {
		r.hasExtOrCustom = true
	} else if expr.Op == sqlast.ScalarModulo {
		if r.nodeDomain(left) != caseDomainNumeric && r.nodeDomain(right) != caseDomainNumeric {
			r.hasExtOrCustom = true
		}
	}
	isJSON, isInterval := false, false
	var tsKind sqlast.TimestampTypeKind
	lNode, rNode := &r.state.Nodes[left], &r.state.Nodes[right]
	bothInterval := (lNode.IsInterval || lNode.SQLType == sqlast.SQLTypeInterval) &&
		(rNode.IsInterval || rNode.SQLType == sqlast.SQLTypeInterval)
	switch expr.Op {
	case sqlast.ScalarConcat:
		isJSON = lNode.IsJSON || rNode.IsJSON
	case sqlast.ScalarSubtract:
		isJSON = lNode.IsJSON
		if lNode.IsTimestamp && rNode.IsInterval {
			tsKind = r.nodeTimestampKind(left)
		} else if bothInterval {
			isInterval = true
		}
	case sqlast.ScalarAdd:
		if lNode.IsTimestamp && rNode.IsInterval {
			tsKind = r.nodeTimestampKind(left)
		} else if lNode.IsInterval && rNode.IsTimestamp {
			tsKind = r.nodeTimestampKind(right)
		} else if bothInterval {
			isInterval = true
		}
	case sqlast.ScalarMultiply:
		isInterval = lNode.IsInterval || rNode.IsInterval
	case sqlast.ScalarDivide:
		isInterval = lNode.IsInterval
	}
	var sqlType sqlast.SQLType
	if expr.Op.BitShift() {
		if l := r.state.Nodes[left].SQLType; l.IsInteger() {
			sqlType = l
		} else {
			sqlType = sqlast.SQLTypeInt8
		}
	} else if isInterval {
		sqlType = sqlast.SQLTypeInterval
	} else if _, arithmetic := decimalOperation(expr.Op); arithmetic && tsKind == sqlast.TimestampTypeNone {
		inferParameterOperand(r, left, right)
		inferParameterOperand(r, right, left)
		sqlType = sqlast.ArithmeticType(r.state.Nodes[left].SQLType, r.state.Nodes[right].SQLType)
	}
	r.state.Nodes = append(r.state.Nodes, statementScalarNode{
		Kind: statementScalarBinary, Op: expr.Op, Left: left, Right: right, Pos: expr.Pos,
		IsJSON: isJSON, IsInterval: isInterval, IsTimestamp: tsKind != sqlast.TimestampTypeNone, TimestampKind: tsKind,
		SQLType: sqlType,
	})
	return int32(len(r.state.Nodes) - 1), nil
}

func (r *statementScalar) compileCastExpr(s *Statement, expr *sqlast.ScalarExpr) (int32, error) {
	if expr.Cast > sqlast.ScalarCastVector {
		return 0, fmt.Errorf("query: invalid scalar CAST target %d", expr.Cast)
	}
	if expr.TypedConstant && expr.Cast == sqlast.ScalarCastNumeric && expr.Left != nil && expr.Left.Kind == sqlast.ScalarLiteral && expr.Left.Value.Kind == sqlast.OperandNumber {
		// The parser already validated width and normalized the integer.
		r.state.Nodes = append(r.state.Nodes, statementScalarNode{Kind: statementScalarLiteral, Cast: expr.Cast, Operand: expr.Left.Value, Pos: expr.Pos, Representation: toScalarRep(OutputSQLNumber), SQLType: sqlast.CastType(expr.Cast, expr.CastHint)})
		return int32(len(r.state.Nodes) - 1), nil
	}
	castTSKind := expr.CastHint.TimestampTypeKind()
	node := statementScalarNode{
		Kind: statementScalarCast, Cast: expr.Cast, Left: -1, Right: -1, Pos: expr.Pos,
		SQLType:       sqlast.CastType(expr.Cast, expr.CastHint),
		IsJSON:        expr.Cast == sqlast.ScalarCastJSON,
		IsJSONB:       expr.CastHint == sqlast.ScalarCastHintJSONB,
		IsQChar:       expr.CastHint == sqlast.ScalarCastHintQChar,
		IsOID:         expr.CastHint == sqlast.ScalarCastHintOID,
		IsName:        expr.CastHint == sqlast.ScalarCastHintName,
		IsInterval:    expr.CastHint == sqlast.ScalarCastHintInterval,
		IsTimestamp:   castTSKind != sqlast.TimestampTypeNone,
		TimestampKind: castTSKind,
		TypeMod:       expr.TypeMod,
	}
	if operand, typed, ok, err := foldTextBooleanConstant(expr); err != nil {
		return 0, err
	} else if typed && ok {
		node.Kind, node.Operand = statementScalarLiteral, operand
		node.Representation = toScalarRep(OutputSQLText)
		if expr.Cast == sqlast.ScalarCastBoolean {
			node.Representation = toScalarRep(OutputSQLBool)
		}
	} else {
		left, err := r.compileExpr(s, expr.Left)
		if err != nil {
			return 0, err
		}
		node.Left = left
	}
	r.state.Nodes = append(r.state.Nodes, node)
	return int32(len(r.state.Nodes) - 1), nil
}

func (r *statementScalar) compileFuncExpr(s *Statement, expr *sqlast.ScalarExpr) (int32, error) {
	argNodes := make([]int32, len(expr.Whens))
	for i := range expr.Whens {
		compiledArg, err := r.compileExpr(s, expr.Whens[i].Result)
		if err != nil {
			return 0, err
		}
		argNodes[i] = compiledArg
	}
	name := expr.Value.Text
	compiledRegex := r.precompileRegexFunc(name, argNodes, false)
	switch name {
	case "graph_edges", "graph_path", "graph_cost", "graph_distance", "graph_reachable", "graph_node_count":
		if err := r.validateGraphFunc(name, argNodes); err != nil {
			return 0, err
		}
	default:
		if maybeExtOrCustomFuncName(name) {
			r.hasExtOrCustom = true
		}
	}
	fnTSKind := timestampReturningFuncKind(name)
	if name == "date_trunc" && len(argNodes) >= 2 && r.state.Nodes[argNodes[1]].IsTimestamp {
		fnTSKind = r.nodeTimestampKind(argNodes[1])
	}
	var funcType sqlast.SQLType
	isJSONFunc := isJSONReturningFunc(name)
	if name == "jsonb_build_array" && expr.Value.Type == sqlast.SQLTypeArray {
		funcType = sqlast.SQLTypeArray
		isJSONFunc = false
	} else if name == "jsonb_extract_path" || name == "to_jsonb" ||
		name == "jsonb_build_object" || name == "jsonb_build_array" {
		funcType = sqlast.SQLTypeJSONB
	} else if name == "abs" {
		// abs keeps its numeric argument's type (int2abs ... float8abs).
		funcType = sqlast.ScalarType(expr)
	}
	r.state.Nodes = append(r.state.Nodes, statementScalarNode{
		Kind: statementScalarFunc, Dependency: -1, Left: -1, Right: -1,
		Pos: expr.Pos, FuncName: name, FuncArgs: argNodes,
		CompiledRegex: compiledRegex, SQLType: funcType,
		IsJSON:        isJSONFunc,
		IsTimestamp:   fnTSKind != sqlast.TimestampTypeNone,
		TimestampKind: fnTSKind,
	})
	return int32(len(r.state.Nodes) - 1), nil
}

func (r *statementScalar) isNonEmptyStringLiteral(idx int32) bool {
	n := &r.state.Nodes[idx]
	return n.Kind == statementScalarLiteral && n.Operand.Kind == sqlast.OperandString && n.Operand.Text != ""
}

func (r *statementScalar) validateGraphFunc(name string, argNodes []int32) error {
	want := 2
	if name == "graph_node_count" {
		want = 0
	}
	if name == "graph_edges" || name == "graph_path" || name == "graph_cost" {
		if len(argNodes) < 3 || len(argNodes) > 6 {
			return fmt.Errorf("%w: %s expects a graph, two IDs, optional weight and optional filter pair", ErrScalarType, name)
		}
		want = len(argNodes) - 1
		for i := 3; i < len(argNodes) && !(len(argNodes) >= 5 && i == len(argNodes)-1); i++ {
			if !r.isNonEmptyStringLiteral(argNodes[i]) {
				return fmt.Errorf("%w: graph columns must be nonempty string literals", ErrScalarType)
			}
		}
	}
	if len(argNodes) == want+1 && !r.isNonEmptyStringLiteral(argNodes[0]) {
		return fmt.Errorf("%w: a named graph requires a nonempty string literal", ErrScalarType)
	}
	// Keep graph state off the common scalar program on both 32- and 64-bit targets.
	if r.extState == nil {
		r.extState = new(extEvalState)
	}
	if name == "graph_edges" {
		r.extState.graphEdges = true
	}
	return nil
}

func regexFuncArgPositions(funcName string, argc int) (patIdx, flagsIdx int, ok bool) {
	switch funcName {
	case "regexp_like", "regexp_count", "regexp_substr":
		if argc == 2 {
			return 1, -1, true
		}
		if argc == 3 {
			return 1, 2, true
		}
	case "regexp_replace":
		if argc == 3 {
			return 1, -1, true
		}
		if argc == 4 {
			return 1, 3, true
		}
	}
	return -1, -1, false
}

func (r *statementScalar) regexArgString(idx int32, bound bool) (string, bool) {
	n := &r.state.Nodes[idx]
	if n.Kind != statementScalarLiteral {
		return "", false
	}
	if bound {
		if !n.Known || n.Bound.Kind != kindString {
			return "", false
		}
		return n.Bound.SVal, true
	}
	if n.Operand.Kind != sqlast.OperandString {
		return "", false
	}
	return n.Operand.Text, true
}

func (r *statementScalar) precompileRegexFunc(funcName string, argNodes []int32, bound bool) *compiledPGRegexp {
	patPos, flagsPos, ok := regexFuncArgPositions(funcName, len(argNodes))
	if !ok {
		return nil
	}
	pat, ok := r.regexArgString(argNodes[patPos], bound)
	if !ok {
		return nil
	}
	flags := ""
	if flagsPos >= 0 {
		flags, ok = r.regexArgString(argNodes[flagsPos], bound)
		if !ok {
			return nil
		}
	}
	// Defer invalid-pattern errors until runtime so dead CASE arms,
	// filtered rows, and strict NULL propagation retain exact SQL semantics.
	cr, err := sqlscalar.CachedCompiledPGRegexp(pat, flags)
	if err != nil {
		return nil
	}
	return cr
}

// foldTextBooleanConstant performs PostgreSQL's analysis-time typinput for a
// source-independent BOOL/TEXT cast chain. The resulting program contains one
// literal node and no row-time cast. Parameters and data dependencies remain
// ordinary cast programs because their values are not known at prepare.
func foldTextBooleanConstant(expr *sqlast.ScalarExpr) (sqlast.Operand, bool, bool, error) {
	if expr == nil {
		return sqlast.Operand{}, false, false, nil
	}
	if expr.Kind == sqlast.ScalarLiteral {
		if expr.Value.Kind == sqlast.OperandParam {
			return sqlast.Operand{}, false, false, nil
		}
		return expr.Value, false, true, nil
	}
	if expr.Kind != sqlast.ScalarCast ||
		(expr.Cast != sqlast.ScalarCastText && expr.Cast != sqlast.ScalarCastBoolean) {
		return sqlast.Operand{}, false, false, nil
	}
	operand, typed, ok, err := foldTextBooleanConstant(expr.Left)
	if err != nil || !ok {
		return sqlast.Operand{}, typed, ok, err
	}
	typed = typed || expr.TypedConstant
	// Ordinary CAST remains lazy: a dead CASE arm or a projection eliminated
	// by WHERE/OFFSET must not start failing at prepare. PostgreSQL typed-string
	// constants are the explicit analysis-time exception represented here.
	if !typed {
		return operand, false, true, nil
	}
	if expr.Cast == sqlast.ScalarCastText {
		switch operand.Kind {
		case sqlast.OperandString:
			if tsKind := expr.CastHint.TimestampTypeKind(); tsKind != sqlast.TimestampTypeNone {
				canonical, ok := sqlast.CanonicalizeTimestampForKind(operand.Text, tsKind)
				if !ok {
					typeName := "timestamp"
					if tsKind == sqlast.TimestampTypeWithTZ {
						typeName = "timestamp with time zone"
					}
					return sqlast.Operand{}, true, false, fmt.Errorf("query: invalid input syntax for type %s: %q", typeName, operand.Text)
				}
				operand.Text = canonical
			} else if expr.CastHint == sqlast.ScalarCastHintBPChar && expr.TypeMod > 0 {
				operand.Text = strings.TrimRight(truncateRunes(operand.Text, int(expr.TypeMod)), " ")
			} else if expr.CastHint == sqlast.ScalarCastHintQChar {
				var buf [4]byte
				operand.Text = string(sqlscalar.AppendPGQChar(buf[:0], operand.Text))
			} else if expr.CastHint == sqlast.ScalarCastHintName {
				operand.Text = sqlast.TruncatePGName(operand.Text)
			}
			return operand, true, true, nil
		case sqlast.OperandBool:
			text := "false"
			if operand.Bool {
				text = "true"
			}
			return sqlast.Operand{Kind: sqlast.OperandString, Text: text, Pos: expr.Pos}, true, true, nil
		case sqlast.OperandNumber:
			return sqlast.Operand{Kind: sqlast.OperandString, Text: operand.Text, Pos: expr.Pos}, true, true, nil
		default:
			return sqlast.Operand{}, true, false, nil
		}
	}
	switch operand.Kind {
	case sqlast.OperandBool:
		return operand, true, true, nil
	case sqlast.OperandString:
		value, valid := pginput.Boolean(operand.Text)
		if !valid {
			// This is an ordinary outer cast over a valid typed TEXT constant,
			// not BOOL 'value' typinput. Keep it in the lazy runtime program so
			// an unreachable CASE arm or eliminated projection cannot fail at
			// prepare. A direct invalid BOOL typed constant was already rejected
			// by the parser before compilation.
			return sqlast.Operand{}, true, false, nil
		}
		return sqlast.Operand{Kind: sqlast.OperandBool, Bool: value, Pos: expr.Pos}, true, true, nil
	default:
		return sqlast.Operand{}, true, false, nil
	}
}

func (r *statementScalar) compileDependency(
	s *Statement,
	path *sqlast.PathExpr,
	agg sqlast.AggKind,
	pos int,
) (int32, error) {
	return r.compileDependencySpec(path, agg, s.spec(path), pos), nil
}

func (r *statementScalar) compileDependencySpec(path *sqlast.PathExpr, agg sqlast.AggKind, spec string, pos int) int32 {
	var pathType sqlast.SQLType
	jsonStep := path != nil && path.JSONStep
	if path != nil {
		pathType = path.Type
	}
	sqlType := pathType
	if agg != sqlast.AggNone {
		sqlType = sqlast.AggregateType(agg, pathType)
	}
	isInterval := sqlType == sqlast.SQLTypeInterval
	for i := range r.deps {
		dep := &r.deps[i]
		if dep.agg == agg && dep.spec == spec {
			r.state.Nodes = append(r.state.Nodes, statementScalarNode{
				Kind: statementScalarDependency, Dependency: int32(i), Right: -1, Pos: pos,
				SQLType: sqlType, JSONStep: jsonStep, IsInterval: isInterval,
			})
			return int32(len(r.state.Nodes) - 1)
		}
	}
	r.deps = append(r.deps, statementScalarDependencySpec{path: path, agg: agg, spec: spec})
	if agg != sqlast.AggNone {
		r.hasAggregate = true
	}
	r.state.Nodes = append(r.state.Nodes, statementScalarNode{
		Kind: statementScalarDependency, Dependency: int32(len(r.deps) - 1), Right: -1, Pos: pos,
		SQLType: sqlType, JSONStep: jsonStep, IsInterval: isInterval,
	})
	return int32(len(r.state.Nodes) - 1)
}

func (r *statementScalar) compileWhere(s *Statement, expr *sqlast.Expr) error {
	if expr == nil || !exprHasScalar(expr) {
		return nil
	}
	terms := []*sqlast.Expr{expr}
	if expr.Kind == sqlast.ExprAnd {
		terms = expr.Kids
	}
	for _, term := range terms {
		if !exprHasScalar(term) {
			continue
		}
		root, err := r.compileFilterPredicate(s, term)
		if err != nil {
			return err
		}
		r.state.PredRoots = append(r.state.PredRoots, root)
	}
	return nil
}

// WHERE and HAVING both retain exactly TRUE. Use the shared searched-CASE
// evaluator for mixed path/scalar trees to preserve NULL, short-circuiting,
// and runtime operand checks at the appropriate row or grouped stage.
func (r *statementScalar) compileFilterPredicate(s *Statement, expr *sqlast.Expr) (int32, error) {
	if exprEntirelyScalar(expr) {
		return r.compilePredicate(s, expr)
	}
	value := &sqlast.ScalarExpr{Kind: sqlast.ScalarCase, Pos: expr.Pos,
		Whens: []sqlast.ScalarWhen{{Predicate: expr, Result: &sqlast.ScalarExpr{Kind: sqlast.ScalarLiteral, Value: sqlast.Operand{Kind: sqlast.OperandBool, Bool: true}}}},
		Else:  &sqlast.ScalarExpr{Kind: sqlast.ScalarLiteral, Value: sqlast.Operand{Kind: sqlast.OperandBool}},
	}
	return r.compilePredicate(s, &sqlast.Expr{Kind: sqlast.ExprScalarTruth, ScalarLeft: value, Pos: expr.Pos})
}

func exprEntirelyScalar(expr *sqlast.Expr) bool {
	if expr == nil {
		return false
	}
	switch expr.Kind {
	case sqlast.ExprScalarCompare, sqlast.ExprScalarIsNull, sqlast.ExprScalarTruth:
		return true
	case sqlast.ExprArrayQuant:
		return expr.ScalarLeft != nil
	case sqlast.ExprLike:
		return expr.ScalarLeft != nil || expr.ScalarRight != nil
	case sqlast.ExprAnd, sqlast.ExprOr, sqlast.ExprNot:
		for _, kid := range expr.Kids {
			if !exprEntirelyScalar(kid) {
				return false
			}
		}
		return true
	default:
		return false
	}
}

func (r *statementScalar) compilePredicate(s *Statement, expr *sqlast.Expr) (int32, error) {
	if expr.Kind == sqlast.ExprExists {
		return r.compilePredicate(s, existsTruth(expr))
	}
	node := statementScalarPredicate{Kind: expr.Kind, Op: expr.Op, Left: -1, Right: -1, Negated: expr.Negated}
	if handled, err := r.compilePredicateShared(s, expr, &node, false); handled {
		if err != nil {
			return 0, err
		}
		r.state.Predicates = append(r.state.Predicates, node)
		return int32(len(r.state.Predicates) - 1), nil
	}
	switch expr.Kind {
	case sqlast.ExprAnd, sqlast.ExprOr, sqlast.ExprNot:
		for _, kid := range expr.Kids {
			index, err := r.compilePredicate(s, kid)
			if err != nil {
				return 0, err
			}
			node.Kids = append(node.Kids, index)
		}
	default:
		return 0, fmt.Errorf("query: invalid scalar predicate kind %d", expr.Kind)
	}
	r.state.Predicates = append(r.state.Predicates, node)
	return int32(len(r.state.Predicates) - 1), nil
}

func (r *statementScalar) ownsWhere(expr *sqlast.Expr) bool {
	return exprHasScalar(expr)
}

func bindArrayParam(node *statementScalarNode, comp *compiler, args []any, checkRange bool) error {
	var rawArg any
	switch node.Operand.Kind {
	case sqlast.OperandParam:
		if checkRange && (node.Operand.Ordinal < 0 || node.Operand.Ordinal >= len(args)) {
			return fmt.Errorf("query: ON placeholder ordinal is out of range")
		}
		rawArg = args[node.Operand.Ordinal]
	case sqlast.OperandString:
		rawArg = node.Operand.Text
	case sqlast.OperandNull:
		node.BoundArray = node.BoundArray[:0]
		node.BoundArrayHasNull = false
		node.BoundArrayIsNull = true
		node.Known = false
		return nil
	default:
		return fmt.Errorf("%w: ANY/ALL array operand must be an array parameter or literal", ErrParameterType)
	}
	tmp := make([]scalar, 0, len(node.BoundArray))
	parsed, hasNull, isNull, err := parseArrayParamScalars(tmp, comp, rawArg)
	if err != nil {
		return err
	}
	out := resizeSlice(node.BoundArray, len(parsed))
	for i, v := range parsed {
		out[i] = toSScalar(v)
	}
	node.BoundArray = out
	node.BoundArrayHasNull = hasNull
	node.BoundArrayIsNull = isNull
	node.Known = !isNull
	return nil
}

func (r *statementScalar) bindNodes(s *Statement, args []any, checkArrayRange bool) error {
	for i := range r.state.Nodes {
		node := &r.state.Nodes[i]
		if node.Kind == statementScalarFunc {
			if node.CompiledRegex == nil {
				node.BoundRegex = r.precompileRegexFunc(node.FuncName, node.FuncArgs, true)
			}
			continue
		}
		if node.Kind != statementScalarLiteral {
			continue
		}
		if node.ArrayParam {
			if !checkArrayRange && s.prepareMode && node.Operand.Kind == sqlast.OperandParam {
				node.BoundArray = node.BoundArray[:0]
				node.BoundArrayHasNull = false
				node.BoundArrayIsNull = false
				node.Known = true
				continue
			}
			var comp *compiler
			if s != nil {
				comp = &s.c
			}
			if err := bindArrayParam(node, comp, args, checkArrayRange); err != nil {
				return err
			}
			continue
		}
		var (
			value any
			known bool
			err   error
		)
		if s != nil {
			value, known, err = s.operand(node.Operand, args)
		} else {
			var tmp Statement
			value, known, err = tmp.operand(node.Operand, args)
		}
		if err != nil {
			return err
		}
		node.Known = known
		if !known {
			node.Bound = sqlscalar.Scalar{Kind: kindNull}
			continue
		}
		var lit literal
		if s != nil {
			lit, err = s.c.makeLiteral(value)
		} else {
			var tmp compiler
			lit, err = tmp.makeLiteral(value)
		}
		if err != nil {
			return err
		}
		node.Bound = toSScalar(classifyLiteral(lit))
		if !checkArrayRange && node.Operand.Kind == sqlast.OperandParam && node.SQLType.IsInteger() {
			if err := coerceIntegerParameter(node); err != nil {
				return err
			}
		}
	}
	return nil
}

func (r *statementScalar) buildColumns(s *Statement, args []any) error {
	if err := r.bindNodes(s, args, false); err != nil {
		return err
	}
	for i := range r.deps {
		dep := &r.deps[i]
		if r.cardinality && i == 0 {
			s.q.columns = append(s.q.columns, Column{
				header: "__scalar_cardinality", cardinalityOnly: true,
			})
			continue
		}
		header := dep.spec
		if dep.agg != sqlast.AggNone {
			header = s.header(aggName(dep.agg), dep.spec)
		}
		s.q.columns = append(s.q.columns, Column{
			agg: aggKind(dep.agg), spec: dep.spec, header: header,
			argType: pathSQLType(dep.path),
		})
	}
	semanticAggregate := false
	for i := range r.semanticDeps {
		dep := &r.semanticDeps[i]
		if dep.agg != sqlast.AggNone {
			semanticAggregate = true
			continue
		}
		if r.hasLiveDependency(dep) {
			continue
		}
		s.q.columns = append(s.q.columns, Column{
			spec: dep.spec, header: dep.spec, semanticOnly: true,
		})
	}
	if semanticAggregate && !r.hasAggregate {
		// COUNT(*) supplies aggregate/group cardinality without reading or
		// reducing a statically unreachable aggregate argument.
		s.q.columns = append(s.q.columns, Column{
			agg: aggCount, header: "__scalar_aggregate", semanticOnly: true,
		})
	}
	return nil
}

func (r *statementScalar) hasSemanticAggregate() bool {
	for i := range r.semanticDeps {
		if r.semanticDeps[i].agg != sqlast.AggNone {
			return true
		}
	}
	return false
}

func (r *statementScalar) hasLiveDependency(candidate *statementScalarDependencySpec) bool {
	for i := range r.deps {
		dep := &r.deps[i]
		if dep.agg == candidate.agg && dep.spec == candidate.spec {
			return true
		}
	}
	return false
}

func (r *statementScalar) binaryCaseDomain(root int32, node *statementScalarNode, checkModuloSQLType bool) scalarCaseDomain {
	if checkModuloSQLType && node.Op == sqlast.ScalarModulo && node.SQLType.IsNumeric() {
		return caseDomainNumeric
	}
	d := r.nodeDomain(root)
	switch node.Op {
	case sqlast.ScalarConcat, sqlast.ScalarSubtract:
		if d == caseDomainJSON {
			return caseDomainDynamic
		}
		return d
	default:
		return d
	}
}

func castCaseDomain(node *statementScalarNode) scalarCaseDomain {
	switch node.Cast {
	case sqlast.ScalarCastText, sqlast.ScalarCastVector:
		return caseDomainText
	case sqlast.ScalarCastBoolean:
		return caseDomainBoolean
	case sqlast.ScalarCastNumeric:
		return caseDomainNumeric
	default:
		return caseDomainDynamic
	}
}

func (r *statementScalar) nodeType(root int32) ValueType {
	if root < 0 || int(root) >= len(r.state.Nodes) {
		return TypeAny
	}
	node := &r.state.Nodes[root]
	switch node.Kind {
	case statementScalarDependency:
		if r.deps[node.Dependency].agg != sqlast.AggNone {
			return TypeNumber
		}
		return TypeAny
	case statementScalarLiteral:
		if valueType, ok := outputRepresentationValueType(fromScalarRep(node.Representation)); ok {
			return valueType
		}
		switch node.Operand.Kind {
		case sqlast.OperandString:
			return TypeString
		case sqlast.OperandNumber:
			return TypeNumber
		case sqlast.OperandBool:
			return TypeBool
		default:
			return TypeAny
		}
	case statementScalarNull:
		return TypeNull
	case statementScalarBooleanNode, statementScalarPredicateNode:
		return TypeBool
	case statementScalarUnary, statementScalarScore:
		return TypeNumber
	case statementScalarBinary:
		return caseDomainSchemaType(r.binaryCaseDomain(root, node, false))
	case statementScalarCast:
		return caseDomainSchemaType(castCaseDomain(node))
	case statementScalarCaseNode:
		return caseDomainSchemaType(r.state.Cases[node.CaseIndex].Domain)
	case statementScalarConditionalNode:
		if node.Op.NullSafeComparison() {
			return TypeBool
		}
		return caseDomainSchemaType(r.conditionals[node.ConditionalIndex].domain)
	case statementScalarFunc:
		return builtinScalarFuncValueType(node.FuncName)
	case statementScalarSubqueryNode:
		return r.subqueries.entries[node.SubqueryIndex].outType
	default:
		return TypeAny
	}
}

func (r *statementScalar) appendSchema(dst []OutputColumn, names []string) []OutputColumn {
	for i := range r.outputs {
		root := r.outputs[i]
		tsKind := r.nodeTimestampKind(root)
		representation := r.nodeRepresentation(root)
		if representation == OutputSQLNumber && root >= 0 && int(root) < len(r.state.Nodes) {
			representation = numericRepresentation(r.state.Nodes[root].SQLType)
		}
		dst = append(dst, OutputColumn{
			Header: names[i], Ordinal: uint32(i), Type: r.types[i],
			Representation: representation,
			IsTimestamp:    tsKind != sqlast.TimestampTypeNone,
			TimestampKind:  tsKind,
		})
	}
	return dst
}

// typedRepresentation is the representation that the values of an expression
// give it, or that of its static type if they give none.
func typedRepresentation(values OutputRepresentation, t sqlast.SQLType) OutputRepresentation {
	if values == OutputJSON && (t == sqlast.SQLTypeText || t == sqlast.SQLTypeBool || t.IsNumeric()) {
		return extremeRepresentation(t)
	}
	return values
}

func (r *statementScalar) nodeRepresentation(root int32) OutputRepresentation {
	if root < 0 || int(root) >= len(r.state.Nodes) {
		return OutputJSON
	}
	node := &r.state.Nodes[root]
	switch node.Kind {
	case statementScalarLiteral:
		return fromScalarRep(node.Representation)
	case statementScalarDependency:
		if r.deps[node.Dependency].agg == sqlast.AggNone {
			return OutputJSON
		}
		return extremeRepresentation(node.SQLType)
	case statementScalarUnary, statementScalarScore:
		return OutputSQLNumber
	case statementScalarBinary:
		return caseDomainRepresentation(r.binaryCaseDomain(root, node, true))
	case statementScalarCast:
		return caseDomainRepresentation(castCaseDomain(node))
	case statementScalarCaseNode:
		return typedRepresentation(caseDomainRepresentation(r.state.Cases[node.CaseIndex].Domain), node.SQLType)
	case statementScalarConditionalNode:
		if node.Op.NullSafeComparison() {
			return OutputSQLBool
		}
		return typedRepresentation(caseDomainRepresentation(r.conditionals[node.ConditionalIndex].domain), node.SQLType)
	case statementScalarFunc:
		return builtinScalarFuncRepresentation(node.FuncName)
	case statementScalarPredicateNode:
		return OutputSQLBool
	case statementScalarSubqueryNode:
		return r.subqueries.entries[node.SubqueryIndex].outRepr
	default:
		return OutputJSON
	}
}
