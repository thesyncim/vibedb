package query

import (
	"fmt"

	"github.com/thesyncim/vibedb/internal/pginput"
	sqlast "github.com/thesyncim/vibedb/sql"
)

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
		r.nodes = append(r.nodes, statementScalarNode{
			kind: statementScalarLiteral, operand: expr.Value, pos: expr.Pos,
			representation: representation,
			sqlType:        r.literalType(s, expr.Value),
		})
	case sqlast.ScalarNull:
		r.nodes = append(r.nodes, statementScalarNode{kind: statementScalarNull, pos: expr.Pos})
	case sqlast.ScalarUnary:
		if expr.Op != sqlast.ScalarPositive && expr.Op != sqlast.ScalarNegative {
			return 0, fmt.Errorf("query: invalid scalar unary operation %d", expr.Op)
		}
		left, err := r.compileExpr(s, expr.Left)
		if err != nil {
			return 0, err
		}
		isInterval := r.nodes[left].isInterval
		r.nodes = append(r.nodes, statementScalarNode{
			kind: statementScalarUnary, op: expr.Op, left: left, right: -1, pos: expr.Pos,
			isInterval: isInterval,
			sqlType:    sqlast.NegateType(r.nodes[left].sqlType),
		})
	case sqlast.ScalarBinary:
		if expr.Op.Conditional() {
			root, err := r.compileConditional(s, expr)
			if err == nil {
				r.nodes[root].sqlType = sqlast.ScalarType(expr)
			}
			return root, err
		}
		if expr.Op > sqlast.ScalarConcat && !expr.Op.VectorDistance() && !expr.Op.BitShift() &&
			expr.Op != sqlast.ScalarSubscript && expr.Op != sqlast.ScalarTSMatch &&
			expr.Op != sqlast.ScalarOverlaps {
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
		if expr.Op.VectorDistance() || expr.Op == sqlast.ScalarTSMatch || expr.Op == sqlast.ScalarOverlaps {
			r.hasExtOrCustom = true
		} else if expr.Op == sqlast.ScalarModulo {
			ld, rd := r.nodeDomain(left), r.nodeDomain(right)
			if ld != caseDomainNumeric && rd != caseDomainNumeric {
				r.hasExtOrCustom = true
			}
		}
		isJSON := false
		isInterval := false
		var tsKind sqlast.TimestampTypeKind
		switch expr.Op {
		case sqlast.ScalarConcat:
			isJSON = r.nodes[left].isJSON || r.nodes[right].isJSON
		case sqlast.ScalarSubtract:
			isJSON = r.nodes[left].isJSON
			if r.nodes[left].isTimestamp && r.nodes[right].isInterval {
				tsKind = r.nodes[left].timestampKind
				if tsKind == sqlast.TimestampTypeNone {
					tsKind = sqlast.TimestampTypeWithTZ
				}
			} else if (r.nodes[left].isInterval || r.nodes[left].sqlType == sqlast.SQLTypeInterval) && (r.nodes[right].isInterval || r.nodes[right].sqlType == sqlast.SQLTypeInterval) {
				isInterval = true
			}
		case sqlast.ScalarAdd:
			if r.nodes[left].isTimestamp && r.nodes[right].isInterval {
				tsKind = r.nodes[left].timestampKind
				if tsKind == sqlast.TimestampTypeNone {
					tsKind = sqlast.TimestampTypeWithTZ
				}
			} else if r.nodes[left].isInterval && r.nodes[right].isTimestamp {
				tsKind = r.nodes[right].timestampKind
				if tsKind == sqlast.TimestampTypeNone {
					tsKind = sqlast.TimestampTypeWithTZ
				}
			} else if (r.nodes[left].isInterval || r.nodes[left].sqlType == sqlast.SQLTypeInterval) && (r.nodes[right].isInterval || r.nodes[right].sqlType == sqlast.SQLTypeInterval) {
				isInterval = true
			}
		case sqlast.ScalarMultiply:
			isInterval = r.nodes[left].isInterval || r.nodes[right].isInterval
		case sqlast.ScalarDivide:
			isInterval = r.nodes[left].isInterval
		}
		var sqlType sqlast.SQLType
		if expr.Op.BitShift() {
			if l := r.nodes[left].sqlType; l.IsInteger() {
				sqlType = l
			} else {
				sqlType = sqlast.SQLTypeInt8
			}
		} else if isInterval {
			sqlType = sqlast.SQLTypeInterval
		} else if _, arithmetic := decimalOperation(expr.Op); arithmetic && tsKind == sqlast.TimestampTypeNone {
			r.inferParameterOperand(left, right)
			r.inferParameterOperand(right, left)
			sqlType = sqlast.ArithmeticType(r.nodes[left].sqlType, r.nodes[right].sqlType)
		}
		r.nodes = append(r.nodes, statementScalarNode{
			kind: statementScalarBinary, op: expr.Op, left: left, right: right, pos: expr.Pos,
			isJSON: isJSON, isInterval: isInterval, isTimestamp: tsKind != sqlast.TimestampTypeNone, timestampKind: tsKind,
			sqlType: sqlType,
		})
	case sqlast.ScalarCast:
		if expr.Cast > sqlast.ScalarCastVector {
			return 0, fmt.Errorf("query: invalid scalar CAST target %d", expr.Cast)
		}
		if expr.TypedConstant && expr.Cast == sqlast.ScalarCastNumeric && expr.Left != nil && expr.Left.Kind == sqlast.ScalarLiteral && expr.Left.Value.Kind == sqlast.OperandNumber {
			// The parser already validated width and normalized the integer.
			r.nodes = append(r.nodes, statementScalarNode{kind: statementScalarLiteral, cast: expr.Cast, operand: expr.Left.Value, pos: expr.Pos, representation: OutputSQLNumber, sqlType: sqlast.CastType(expr.Cast, expr.CastHint)})
			break
		}
		castTSKind := expr.CastHint.TimestampTypeKind()
		if operand, typed, ok, err := foldTextBooleanConstant(expr); err != nil {
			return 0, err
		} else if typed && ok {
			representation := OutputSQLText
			if expr.Cast == sqlast.ScalarCastBoolean {
				representation = OutputSQLBool
			}
			r.nodes = append(r.nodes, statementScalarNode{
				kind: statementScalarLiteral, cast: expr.Cast,
				operand: operand, pos: expr.Pos, representation: representation,
				sqlType:       sqlast.CastType(expr.Cast, expr.CastHint),
				isJSON:        expr.Cast == sqlast.ScalarCastJSON,
				isJSONB:       expr.CastHint == sqlast.ScalarCastHintJSONB,
				isQChar:       expr.CastHint == sqlast.ScalarCastHintQChar,
				isInterval:    expr.CastHint == sqlast.ScalarCastHintInterval,
				isTimestamp:   castTSKind != sqlast.TimestampTypeNone,
				timestampKind: castTSKind,
				typeMod:       expr.TypeMod,
			})
			break
		}
		left, err := r.compileExpr(s, expr.Left)
		if err != nil {
			return 0, err
		}
		r.nodes = append(r.nodes, statementScalarNode{
			kind: statementScalarCast, cast: expr.Cast, left: left, right: -1, pos: expr.Pos,
			sqlType:       sqlast.CastType(expr.Cast, expr.CastHint),
			isJSON:        expr.Cast == sqlast.ScalarCastJSON,
			isJSONB:       expr.CastHint == sqlast.ScalarCastHintJSONB,
			isQChar:       expr.CastHint == sqlast.ScalarCastHintQChar,
			isInterval:    expr.CastHint == sqlast.ScalarCastHintInterval,
			isTimestamp:   castTSKind != sqlast.TimestampTypeNone,
			timestampKind: castTSKind,
			typeMod:       expr.TypeMod,
		})
	case sqlast.ScalarCase:
		root, err := r.compileCase(s, expr)
		if err == nil {
			r.nodes[root].sqlType = sqlast.ScalarType(expr)
		}
		return root, err
	case sqlast.ScalarScore:
		// The ==> slot and the hidden text column resolve after ==> slots
		// are numbered; until the score pass runs, dependency stays -1 so
		// any evaluation before binding fails closed in evalNodes.
		r.nodes = append(r.nodes, statementScalarNode{
			kind: statementScalarScore, dependency: -1, left: -1, right: -1, pos: expr.Pos,
		})
	case sqlast.ScalarFunc:
		argNodes := make([]int32, len(expr.Whens))
		for i := range expr.Whens {
			compiledArg, err := r.compileExpr(s, expr.Whens[i].Result)
			if err != nil {
				return 0, err
			}
			argNodes[i] = compiledArg
		}
		compiledRegex := r.precompileRegexFunc(expr.Value.Text, argNodes, false)
		switch expr.Value.Text {
		case "graph_edges", "graph_path", "graph_cost", "graph_distance", "graph_reachable", "graph_node_count":
			want := 2
			if expr.Value.Text == "graph_node_count" {
				want = 0
			}
			if expr.Value.Text == "graph_edges" || expr.Value.Text == "graph_path" || expr.Value.Text == "graph_cost" {
				if len(argNodes) < 3 || len(argNodes) > 6 {
					return 0, fmt.Errorf("%w: %s expects a graph, two IDs, optional weight and optional filter pair", ErrScalarType, expr.Value.Text)
				}
				want = len(argNodes) - 1
				for i := 3; i < len(argNodes); i++ {
					if len(argNodes) >= 5 && i == len(argNodes)-1 {
						break
					}
					col := &r.nodes[argNodes[i]]
					if col.kind != statementScalarLiteral || col.operand.Kind != sqlast.OperandString || col.operand.Text == "" {
						return 0, fmt.Errorf("%w: graph columns must be nonempty string literals", ErrScalarType)
					}
				}
			}
			if len(argNodes) == want+1 {
				node := &r.nodes[argNodes[0]]
				if node.kind != statementScalarLiteral || node.operand.Kind != sqlast.OperandString || node.operand.Text == "" {
					return 0, fmt.Errorf("%w: a named graph requires a nonempty string literal", ErrScalarType)
				}
			}
			// Keep graph state off the common scalar program on both
			// 32- and 64-bit targets. Only the binding changes at execution.
			if r.extState == nil {
				r.extState = new(extEvalState)
			}
			if expr.Value.Text == "graph_edges" {
				r.extState.graphEdges = true
			}
		default:
			if maybeExtOrCustomFuncName(expr.Value.Text) {
				r.hasExtOrCustom = true
			}
		}
		fnTSKind := timestampReturningFuncKind(expr.Value.Text)
		if expr.Value.Text == "date_trunc" && len(argNodes) >= 2 && r.nodes[argNodes[1]].isTimestamp {
			fnTSKind = r.nodes[argNodes[1]].timestampKind
			if fnTSKind == sqlast.TimestampTypeNone {
				fnTSKind = sqlast.TimestampTypeWithTZ
			}
		}
		var funcType sqlast.SQLType
		isJSONFunc := isJSONReturningFunc(expr.Value.Text)
		if expr.Value.Text == "jsonb_build_array" && expr.Value.Type == sqlast.SQLTypeArray {
			funcType = sqlast.SQLTypeArray
			isJSONFunc = false
		} else if expr.Value.Text == "jsonb_extract_path" || expr.Value.Text == "to_jsonb" ||
			expr.Value.Text == "jsonb_build_object" || expr.Value.Text == "jsonb_build_array" {
			funcType = sqlast.SQLTypeJSONB
		} else if expr.Value.Text == "abs" {
			// abs keeps its numeric argument's type (int2abs ... float8abs).
			funcType = sqlast.ScalarType(expr)
		}
		r.nodes = append(r.nodes, statementScalarNode{
			kind: statementScalarFunc, dependency: -1, left: -1, right: -1,
			pos: expr.Pos, funcName: expr.Value.Text, funcArgs: argNodes,
			compiledRegex: compiledRegex, sqlType: funcType,
			isJSON:        isJSONFunc,
			isTimestamp:   fnTSKind != sqlast.TimestampTypeNone,
			timestampKind: fnTSKind,
		})
	case sqlast.ScalarPredicate:
		return r.compileScalarPredicate(s, expr)
	case sqlast.ScalarSubquery:
		return r.compileScalarSubquery(s, expr)
	default:
		return 0, fmt.Errorf("query: invalid scalar expression kind %d", expr.Kind)
	}
	return int32(len(r.nodes) - 1), nil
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
	n := &r.nodes[idx]
	if n.kind != statementScalarLiteral {
		return "", false
	}
	if bound {
		if !n.known || n.bound.kind != kindString {
			return "", false
		}
		return n.bound.sval, true
	}
	if n.operand.Kind != sqlast.OperandString {
		return "", false
	}
	return n.operand.Text, true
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
	cr, err := cachedCompiledPGRegexp(pat, flags)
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
				if canonical, ok := sqlast.CanonicalizeTimestampForKind(operand.Text, tsKind); ok {
					operand.Text = canonical
				}
			} else if expr.CastHint == sqlast.ScalarCastHintBPChar && expr.TypeMod > 0 {
				operand.Text = trimRightASCIISpace(truncateRunes(operand.Text, int(expr.TypeMod)))
			} else if expr.CastHint == sqlast.ScalarCastHintQChar {
				var buf [4]byte
				operand.Text = string(appendPGQChar(buf[:0], operand.Text))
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
			r.nodes = append(r.nodes, statementScalarNode{
				kind: statementScalarDependency, dependency: int32(i), right: -1, pos: pos,
				sqlType: sqlType, jsonStep: jsonStep, isInterval: isInterval,
			})
			return int32(len(r.nodes) - 1)
		}
	}
	r.deps = append(r.deps, statementScalarDependencySpec{path: path, agg: agg, spec: spec})
	if agg != sqlast.AggNone {
		r.hasAggregate = true
	}
	r.nodes = append(r.nodes, statementScalarNode{
		kind: statementScalarDependency, dependency: int32(len(r.deps) - 1), right: -1, pos: pos,
		sqlType: sqlType, jsonStep: jsonStep, isInterval: isInterval,
	})
	return int32(len(r.nodes) - 1)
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
		r.predRoots = append(r.predRoots, root)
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
	node := statementScalarPredicate{kind: expr.Kind, op: expr.Op, left: -1, right: -1, negated: expr.Negated}
	if handled, err := r.compilePredicateShared(s, expr, &node, false); handled {
		if err != nil {
			return 0, err
		}
		r.predicates = append(r.predicates, node)
		return int32(len(r.predicates) - 1), nil
	}
	switch expr.Kind {
	case sqlast.ExprAnd, sqlast.ExprOr, sqlast.ExprNot:
		for _, kid := range expr.Kids {
			index, err := r.compilePredicate(s, kid)
			if err != nil {
				return 0, err
			}
			node.kids = append(node.kids, index)
		}
	default:
		return 0, fmt.Errorf("query: invalid scalar predicate kind %d", expr.Kind)
	}
	r.predicates = append(r.predicates, node)
	return int32(len(r.predicates) - 1), nil
}

func (r *statementScalar) ownsWhere(expr *sqlast.Expr) bool {
	return exprHasScalar(expr)
}

func (node *statementScalarNode) bindArrayParam(comp *compiler, args []any, checkRange bool) error {
	var rawArg any
	switch node.operand.Kind {
	case sqlast.OperandParam:
		if checkRange && (node.operand.Ordinal < 0 || node.operand.Ordinal >= len(args)) {
			return fmt.Errorf("query: ON placeholder ordinal is out of range")
		}
		rawArg = args[node.operand.Ordinal]
	case sqlast.OperandString:
		rawArg = node.operand.Text
	case sqlast.OperandNull:
		node.boundArray = node.boundArray[:0]
		node.boundArrayHasNull = false
		node.boundArrayIsNull = true
		node.known = false
		return nil
	default:
		return fmt.Errorf("%w: ANY/ALL array operand must be an array parameter or literal", ErrParameterType)
	}
	parsed, hasNull, isNull, err := parseArrayParamScalars(node.boundArray, comp, rawArg)
	if err != nil {
		return err
	}
	node.boundArray = parsed
	node.boundArrayHasNull = hasNull
	node.boundArrayIsNull = isNull
	node.known = !isNull
	return nil
}

func (r *statementScalar) buildColumns(s *Statement, args []any) error {
	for i := range r.nodes {
		node := &r.nodes[i]
		if node.kind == statementScalarFunc {
			if node.compiledRegex == nil {
				node.boundRegex = r.precompileRegexFunc(node.funcName, node.funcArgs, true)
			}
			continue
		}
		if node.kind != statementScalarLiteral {
			continue
		}
		if node.arrayParam {
			if s.prepareMode && node.operand.Kind == sqlast.OperandParam {
				node.boundArray = node.boundArray[:0]
				node.boundArrayHasNull = false
				node.boundArrayIsNull = false
				node.known = true
				continue
			}
			if err := node.bindArrayParam(&s.c, args, false); err != nil {
				return err
			}
			continue
		}
		value, known, err := s.operand(node.operand, args)
		if err != nil {
			return err
		}
		node.known = known
		if !known {
			node.bound = scalar{kind: kindNull}
			continue
		}
		literal, err := s.c.makeLiteral(value)
		if err != nil {
			return err
		}
		node.bound = classifyLiteral(literal)
		if node.operand.Kind == sqlast.OperandParam && node.sqlType.IsInteger() {
			if err := node.coerceIntegerParameter(); err != nil {
				return err
			}
		}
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
	switch node.op {
	case sqlast.ScalarConcat:
		if r.nodeDomain(root) == caseDomainText {
			return caseDomainText
		}
		return caseDomainDynamic
	case sqlast.ScalarSubscript:
		return caseDomainDynamic
	case sqlast.ScalarTSMatch, sqlast.ScalarOverlaps:
		return caseDomainBoolean
	case sqlast.ScalarModulo:
		if checkModuloSQLType && node.sqlType.IsNumeric() {
			return caseDomainNumeric
		}
		ld, rd := r.nodeDomain(node.left), r.nodeDomain(node.right)
		if ld == caseDomainText || rd == caseDomainText {
			return caseDomainBoolean
		}
		if ld == caseDomainNumeric || rd == caseDomainNumeric {
			return caseDomainNumeric
		}
		return caseDomainDynamic
	case sqlast.ScalarSubtract:
		switch r.nodeDomain(root) {
		case caseDomainNumeric:
			return caseDomainNumeric
		case caseDomainText:
			return caseDomainText
		default:
			return caseDomainDynamic
		}
	case sqlast.ScalarAdd:
		if r.nodeDomain(root) == caseDomainText {
			return caseDomainText
		}
		return caseDomainNumeric
	case sqlast.ScalarMultiply, sqlast.ScalarDivide:
		if node.isInterval {
			return caseDomainText
		}
		return caseDomainNumeric
	default:
		return caseDomainNumeric
	}
}

func castCaseDomain(node *statementScalarNode) scalarCaseDomain {
	switch node.cast {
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
	if root < 0 || int(root) >= len(r.nodes) {
		return TypeAny
	}
	node := &r.nodes[root]
	switch node.kind {
	case statementScalarDependency:
		if r.deps[node.dependency].agg != sqlast.AggNone {
			return TypeNumber
		}
		return TypeAny
	case statementScalarLiteral:
		if valueType, ok := outputRepresentationValueType(node.representation); ok {
			return valueType
		}
		switch node.operand.Kind {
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
		return r.binaryCaseDomain(root, node, false).schemaType()
	case statementScalarCast:
		return castCaseDomain(node).schemaType()
	case statementScalarCaseNode:
		return r.cases[node.caseIndex].domain.schemaType()
	case statementScalarConditionalNode:
		if node.op.NullSafeComparison() {
			return TypeBool
		}
		return r.conditionals[node.conditionalIndex].domain.schemaType()
	case statementScalarFunc:
		return builtinScalarFuncValueType(node.funcName)
	case statementScalarSubqueryNode:
		return r.subqueries.entries[node.subqueryIndex].outType
	default:
		return TypeAny
	}
}

func (r *statementScalar) appendSchema(dst []OutputColumn, names []string) []OutputColumn {
	for i := range r.outputs {
		root := r.outputs[i]
		var tsKind sqlast.TimestampTypeKind
		if root >= 0 && int(root) < len(r.nodes) && r.nodes[root].isTimestamp {
			tsKind = r.nodes[root].timestampKind
			if tsKind == sqlast.TimestampTypeNone {
				tsKind = sqlast.TimestampTypeWithTZ
			}
		}
		representation := r.nodeRepresentation(root)
		if representation == OutputSQLNumber && root >= 0 && int(root) < len(r.nodes) {
			representation = numericRepresentation(r.nodes[root].sqlType)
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
	if root < 0 || int(root) >= len(r.nodes) {
		return OutputJSON
	}
	node := &r.nodes[root]
	switch node.kind {
	case statementScalarLiteral:
		return node.representation
	case statementScalarDependency:
		if r.deps[node.dependency].agg == sqlast.AggNone {
			return OutputJSON
		}
		return extremeRepresentation(node.sqlType)
	case statementScalarUnary, statementScalarScore:
		return OutputSQLNumber
	case statementScalarBinary:
		return r.binaryCaseDomain(root, node, true).representation()
	case statementScalarCast:
		return castCaseDomain(node).representation()
	case statementScalarCaseNode:
		return typedRepresentation(r.cases[node.caseIndex].domain.representation(), node.sqlType)
	case statementScalarConditionalNode:
		if node.op.NullSafeComparison() {
			return OutputSQLBool
		}
		return typedRepresentation(r.conditionals[node.conditionalIndex].domain.representation(), node.sqlType)
	case statementScalarFunc:
		return builtinScalarFuncRepresentation(node.funcName)
	case statementScalarPredicateNode:
		return OutputSQLBool
	case statementScalarSubqueryNode:
		return r.subqueries.entries[node.subqueryIndex].outRepr
	default:
		return OutputJSON
	}
}
