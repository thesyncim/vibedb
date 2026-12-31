package query

import (
	"fmt"
	"math"
	"strconv"
	"strings"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/x/byteview"
)

func (j *statementRelationJoin) evalJoinExpr(
	stage *relationJoinStage,
	expr *sqlast.Expr,
	left, right *relationSpool,
	lrow, rrow int,
	args []any,
) (tri, error) {
	switch expr.Kind {
	case sqlast.ExprConstant:
		if expr.Value.Kind != sqlast.OperandBool {
			return triFalse, fmt.Errorf("query: ON constant must be boolean")
		}
		return boolTri(expr.Value.Bool), nil
	case sqlast.ExprAnd, sqlast.ExprOr:
		short := triFalse
		if expr.Kind == sqlast.ExprOr {
			short = triTrue
		}
		out := notTri(short)
		for _, kid := range expr.Kids {
			value, err := j.evalJoinExpr(stage, kid, left, right, lrow, rrow, args)
			if err != nil {
				return triFalse, err
			}
			if value == short {
				return short, nil
			}
			if value == triUnknown {
				out = triUnknown
			}
		}
		return out, nil
	case sqlast.ExprNot:
		value, err := j.evalJoinExpr(stage, expr.Kids[0], left, right, lrow, rrow, args)
		return notTri(value), err
	}
	if handled, val, err := j.evalJoinOnScalarExpr(stage, expr, left, right, lrow, rrow, args); handled {
		return val, err
	}

	cell, err := j.joinExprPath(stage, expr.Path, left, right, lrow, rrow, &j.leftText)
	if err != nil {
		return triFalse, err
	}
	var value tri
	switch expr.Kind {
	case sqlast.ExprCompare:
		value, err = j.evalJoinCompare(stage, expr, cell, left, right, lrow, rrow, args)
	case sqlast.ExprIsNull:
		value = boolTri(cell.kind == kindNull)
	case sqlast.ExprIsMissing:
		value = boolTri(cell.kind == kindNull && len(cell.raw) == 0)
	case sqlast.ExprBetween:
		value, err = j.evalJoinBetween(expr, cell, args)
	case sqlast.ExprIn:
		value, err = j.evalJoinIn(expr, cell, args)
	case sqlast.ExprLike:
		value, err = j.evalJoinLike(expr, cell, args)
	case sqlast.ExprRegex:
		value, err = j.evalJoinRegex(stage, expr, cell, args)
	case sqlast.ExprContains:
		value, err = j.evalJoinContains(stage, expr, cell, args)
	case sqlast.ExprJSONExists:
		value, err = j.evalJoinJSONExists(expr, cell, args)
	default:
		return triFalse, fmt.Errorf("query: unsupported ON expression kind %d", expr.Kind)
	}
	if err != nil {
		return triFalse, err
	}
	if expr.Negated {
		value = notTri(value)
	}
	return value, nil
}

func (j *statementRelationJoin) evalJoinCompare(stage *relationJoinStage, expr *sqlast.Expr, cell scalar, left, right *relationSpool, lrow, rrow int, args []any) (tri, error) {
	if expr.RightPath != nil {
		rightCell, err := j.joinExprPath(stage, expr.RightPath, left, right, lrow, rrow, &j.rightText)
		if err != nil {
			return triFalse, err
		}
		sem := mergeSemanticOrder(semanticOrderOf(expr.Path.Type), semanticOrderOf(expr.RightPath.Type))
		return compareSQLPathScalarsSemantic(sem, expr.Value.Pos, cell, Op(expr.Op), rightCell)
	}
	lit, known, err := j.joinOperand(expr.Value, args)
	if err != nil {
		return triFalse, err
	}
	if sem := semanticOrderOf(expr.Path.Type); sem != semanticDefault {
		if !known || cell.kind == kindNull {
			return triUnknown, nil
		}
		return boolTri(acceptSign(compareSemantic(sem, cell, lit), Op(expr.Op))), nil
	}
	return compareTri(cell, havingLit{value: lit, known: known}, Op(expr.Op)), nil
}

func (j *statementRelationJoin) evalJoinBetween(expr *sqlast.Expr, cell scalar, args []any) (tri, error) {
	lo, okLo, err := j.joinOperand(expr.List[0], args)
	if err != nil {
		return triFalse, err
	}
	hi, okHi, err := j.joinOperand(expr.List[1], args)
	if err != nil {
		return triFalse, err
	}
	sem := semanticOrderOf(expr.Path.Type)
	return andTri(
		compareTriSemantic(sem, cell, havingLit{value: lo, known: okLo}, Ge),
		compareTriSemantic(sem, cell, havingLit{value: hi, known: okHi}, Le),
	), nil
}

func (j *statementRelationJoin) evalJoinIn(expr *sqlast.Expr, cell scalar, args []any) (tri, error) {
	if cell.kind == kindNull {
		return triUnknown, nil
	}
	value, sem := triFalse, semanticOrderOf(expr.Path.Type)
	for _, operand := range expr.List {
		lit, known, err := j.joinOperand(operand, args)
		if err != nil {
			return triFalse, err
		}
		if !known {
			value = triUnknown
			continue
		}
		if compareSemantic(sem, cell, lit) == 0 {
			return triTrue, nil
		}
	}
	return value, nil
}

func (j *statementRelationJoin) joinStringOperand(operand sqlast.Operand, args []any, msg string) (string, bool, error) {
	lit, known, err := j.joinOperand(operand, args)
	if err != nil || !known {
		return "", false, err
	}
	if lit.kind != kindString {
		return "", false, fmt.Errorf("%s", msg)
	}
	return lit.sval, true, nil
}

func (j *statementRelationJoin) evalJoinLike(expr *sqlast.Expr, cell scalar, args []any) (tri, error) {
	pat, known, err := j.joinStringOperand(expr.Value, args, "query: ON LIKE pattern must be a string")
	if err != nil {
		return triFalse, err
	}
	if !known || cell.kind == kindNull {
		return triUnknown, nil
	}
	if err := validateLikePattern(pat); err != nil {
		return triFalse, fmt.Errorf("query: invalid LIKE pattern: %w", err)
	}
	return boolTri(cell.kind == kindString && likeMatch(pat, cell.sval, expr.Insensitive)), nil
}

func (j *statementRelationJoin) evalJoinRegex(stage *relationJoinStage, expr *sqlast.Expr, cell scalar, args []any) (tri, error) {
	if expr.Value.Kind == sqlast.OperandString {
		if re := j.preparedRegex(stage, expr); re != nil {
			if cell.kind == kindNull {
				return triUnknown, nil
			}
			return boolTri(cell.kind == kindString && re.MatchString(cell.sval)), nil
		}
	}
	pat, known, err := j.joinStringOperand(expr.Value, args, "query: ON regex pattern must be a string")
	if err != nil {
		return triFalse, err
	}
	if !known || cell.kind == kindNull {
		return triUnknown, nil
	}
	flags := ""
	if expr.Insensitive {
		flags = "i"
	}
	re, err := cachedPGRegexp(pat, flags)
	if err != nil {
		return triFalse, fmt.Errorf("query: invalid regex pattern: %w", err)
	}
	return boolTri(cell.kind == kindString && re.MatchString(cell.sval)), nil
}

func (j *statementRelationJoin) evalJoinContains(stage *relationJoinStage, expr *sqlast.Expr, cell scalar, args []any) (tri, error) {
	if cell.kind == kindNull {
		return triUnknown, nil
	}
	var needle vibejson.Index
	if expr.Value.Kind != sqlast.OperandJSON {
		raw, known, err := j.joinStringOperand(expr.Value, args, "query: ON containment operand must be a JSON string")
		if err != nil {
			return triFalse, err
		}
		if !known {
			return triUnknown, nil
		}
		needle, err = vibejson.ContainsIndex(byteview.Bytes(raw))
		if err != nil {
			return triFalse, fmt.Errorf("query: invalid ON containment operand: %w", err)
		}
	} else {
		prepared := j.containsNeedle(stage, expr)
		if prepared == nil {
			return triFalse, fmt.Errorf("query: ON containment needle is not prepared")
		}
		needle = *prepared
	}
	haystack, err := j.eval.containsTape(cell.raw)
	if err != nil {
		return triFalse, err
	}
	return boolTri(haystack.Root().Contains(needle.Root())), nil
}

func (j *statementRelationJoin) evalJoinJSONExists(expr *sqlast.Expr, cell scalar, args []any) (tri, error) {
	if cell.kind == kindNull {
		return triUnknown, nil
	}
	raw := cell.raw
	if cell.kind == kindString {
		raw = byteview.Bytes(cell.sval)
	}
	ops := expr.List
	var single [1]sqlast.Operand
	if len(ops) == 0 {
		single[0] = expr.Value
		ops = single[:]
	}
	var keysBuf [4]scalar
	keys := keysBuf[:0]
	for _, op := range ops {
		s, known, err := j.joinStringOperand(op, args, "query: JSONB key existence requires string keys")
		if err != nil {
			return triFalse, err
		}
		if !known {
			return triUnknown, nil
		}
		keys = append(keys, scalar{kind: kindString, sval: s})
	}
	if len(raw) == 0 {
		return triFalse, nil
	}
	haystack, err := j.eval.containsTape(raw)
	if err != nil {
		return triFalse, nil
	}
	return boolTri(evalJSONKeyExists(haystack.Root(), keys, expr.Insensitive)), nil
}

func (j *statementRelationJoin) joinExprPath(
	stage *relationJoinStage,
	path *sqlast.PathExpr,
	left, right *relationSpool,
	lrow, rrow int,
	text *[]byte,
) (scalar, error) {
	*text = (*text)[:0]
	prepared := j.preparedPath(path)
	if prepared.column < 0 {
		return scalar{}, fmt.Errorf("query: ON path is not prepared")
	}
	if path.MergedUsing == 0 && prepared.source == stage.index {
		prepared.column -= j.sources[stage.index].offset
		return right.joinPathScalar(rrow, prepared, text)
	}
	return left.joinPathScalar(lrow, prepared, text)
}

func (j *statementRelationJoin) joinOperand(
	operand sqlast.Operand,
	args []any,
) (scalar, bool, error) {
	j.literalText = j.literalText[:0]
	switch operand.Kind {
	case sqlast.OperandNull:
		return scalar{}, false, nil
	case sqlast.OperandString:
		return scalar{kind: kindString, sval: operand.Text}, true, nil
	case sqlast.OperandNumber:
		return joinNumberScalar(byteview.Bytes(operand.Text)), true, nil
	case sqlast.OperandBool:
		return scalar{kind: kindBool, bval: operand.Bool}, true, nil
	case sqlast.OperandParam:
		if operand.Ordinal < 0 || operand.Ordinal >= len(args) {
			return scalar{}, false, fmt.Errorf("query: ON placeholder ordinal is out of range")
		}
		return j.joinArgument(args[operand.Ordinal])
	default:
		return scalar{}, false, fmt.Errorf("query: invalid ON operand")
	}
}

func joinNumberScalar(number []byte) scalar {
	value := scalar{kind: kindNumber, num: number, raw: number}
	if integer, ok := int64Spelling(byteview.String(number)); ok {
		value.isInt, value.ival = true, integer
	}
	return value
}

func (j *statementRelationJoin) joinArgument(arg any) (scalar, bool, error) {
	appendInt := func(value int64) scalar {
		j.literalText = strconv.AppendInt(j.literalText[:0], value, 10)
		out := joinNumberScalar(j.literalText)
		out.isInt, out.ival = true, value
		return out
	}
	appendUint := func(value uint64) scalar {
		j.literalText = strconv.AppendUint(j.literalText[:0], value, 10)
		return joinNumberScalar(j.literalText)
	}
	appendFloat := func(value float64, bits int) (scalar, bool, error) {
		if math.IsNaN(value) || math.IsInf(value, 0) {
			return scalar{}, false, fmt.Errorf("query: non-finite ON numeric literal %v", value)
		}
		j.literalText = strconv.AppendFloat(j.literalText[:0], value, 'g', -1, bits)
		return joinNumberScalar(j.literalText), true, nil
	}
	switch value := arg.(type) {
	case nil:
		return scalar{}, false, nil
	case bool:
		return scalar{kind: kindBool, bval: value}, true, nil
	case *bool:
		if value == nil {
			return scalar{}, false, nil
		}
		return scalar{kind: kindBool, bval: *value}, true, nil
	case string:
		return scalar{kind: kindString, sval: value}, true, nil
	case *string:
		if value == nil {
			return scalar{}, false, nil
		}
		return scalar{kind: kindString, sval: *value}, true, nil
	case *[]byte:
		if value == nil {
			return scalar{}, false, nil
		}
		return scalar{kind: kindString, sval: byteview.String(*value)}, true, nil
	case []byte:
		return scalar{kind: kindString, sval: byteview.String(value)}, true, nil
	case vibejson.RawValue:
		number, ok := value.NumberBytes()
		if !ok {
			return scalar{}, false, fmt.Errorf("query: raw ON literal is not a JSON number")
		}
		return joinNumberScalar(number), true, nil
	case Number:
		if err := value.validate(); err != nil {
			return scalar{}, false, fmt.Errorf("query: ON literal: %w", err)
		}
		return joinNumberScalar(byteview.Bytes(string(value))), true, nil
	case *Number:
		if value == nil {
			return scalar{}, false, nil
		}
		if err := value.validate(); err != nil {
			return scalar{}, false, fmt.Errorf("query: ON literal: %w", err)
		}
		return joinNumberScalar(byteview.Bytes(string(*value))), true, nil
	case int:
		return appendInt(int64(value)), true, nil
	case int8:
		return appendInt(int64(value)), true, nil
	case int16:
		return appendInt(int64(value)), true, nil
	case int32:
		return appendInt(int64(value)), true, nil
	case int64:
		return appendInt(value), true, nil
	case *int64:
		if value == nil {
			return scalar{}, false, nil
		}
		return appendInt(*value), true, nil
	case uint:
		return appendUint(uint64(value)), true, nil
	case uint8:
		return appendInt(int64(value)), true, nil
	case uint16:
		return appendInt(int64(value)), true, nil
	case uint32:
		return appendInt(int64(value)), true, nil
	case uint64:
		return appendUint(value), true, nil
	case float32:
		return appendFloat(float64(value), 32)
	case float64:
		return appendFloat(value, 64)
	case *float64:
		if value == nil {
			return scalar{}, false, nil
		}
		return appendFloat(*value, 64)
	default:
		return scalar{}, false, fmt.Errorf(
			"query: cannot bind %T as an ON literal", arg,
		)
	}
}

func (j *statementRelationJoin) resetTransientBuffers() {
	j.buckets = resetOrDropSlice(j.buckets, int32Bytes)
	j.next = resetOrDropSlice(j.next, int32Bytes)
	j.hashes = resetOrDropSlice(j.hashes, uint64Bytes)
	j.buildI64 = resetOrDropSlice(j.buildI64, int64Bytes)
	j.swissCtrl = resetOrDropSlice(j.swissCtrl, 1)
	j.swissSlots = resetOrDropSlice(j.swissSlots, int32Bytes)
	j.swissGroupMask = 0
	j.acquireScratch()
	j.buildIntOnly = false
	j.pinnedBuild = nil
	if int64(cap(j.matched))*uint32Bytes > maxRetainedOperatorSlabBytes {
		j.matched = nil
		j.epoch = 0
	}
	j.pairLeft = resetOrDropSlice(j.pairLeft, int32Bytes)
	j.pairRight = resetOrDropSlice(j.pairRight, int32Bytes)
	j.probeKeys = clearOrDropSlice(j.probeKeys, scalarStructBytes)
	j.probeText = resetOrDropSlice(j.probeText, 1)
	j.leftText = resetOrDropSlice(j.leftText, 1)
	j.rightText = resetOrDropSlice(j.rightText, 1)
	j.literalText = resetOrDropSlice(j.literalText, 1)
	j.inlj.resetTransient()
	for i := range j.stages {
		j.stages[i].onScalars.resetBind()
	}
}

func (j *statementRelationJoin) clearExecution(frame *statementFrame) {
	if j == nil {
		return
	}
	for i := range j.operands {
		op := &j.operands[i]
		op.exec.clearBorrowedViews()
		if op.stmt != nil {
			if frame != nil {
				op.stmt.releaseRelations(frame)
			} else {
				op.stmt.discardRelations()
			}
		}
		if op.cte != nil && (frame == nil || op.cte.mode() != cteSharedMaterialized) {
			op.cte.spool.reset()
			op.cte.activeBytes = 0
		}
		if op.lateral != nil {
			if frame != nil {
				op.lateral.releaseExecution(frame)
			} else {
				op.lateral.discardExecution()
			}
		}
		if frame != nil {
			op.fn.release(frame)
		} else {
			op.fn.discard()
		}
		op.spool.reset()
		if frame != nil {
			frame.intermediate.release(op.active)
		}
		op.active = 0
		op.bound = nil
		op.dimChunk = nil
		op.dimGen = 0
		op.dimLen = 0
		op.dimValid = false
	}
	for i := range j.spools {
		j.spools[i].reset()
		if frame != nil {
			frame.intermediate.release(j.activeBytes[i])
		}
		j.activeBytes[i] = 0
	}
	j.resetTransientBuffers()
	j.final = nil
}

func (j *statementRelationJoin) releaseExecution(frame *statementFrame) { j.clearExecution(frame) }
func (j *statementRelationJoin) discardExecution()                      { j.clearExecution(nil) }

func (j *statementRelationJoin) release() {
	if j == nil {
		return
	}
	for i := range j.operands {
		op := &j.operands[i]
		if op.stmt != nil {
			op.stmt.Release()
		}
		op.exec.releaseJoinBuffers()
		op.spool.release()
		if op.lateral != nil {
			op.lateral.release()
		}
	}
	for i := range j.spools {
		j.spools[i].release()
	}
	j.releaseScratch()
	j.inlj.release()
	for i := range j.stages {
		j.stages[i].onScalars.release()
	}
	*j = statementRelationJoin{}
}

func (j *statementRelationJoin) publishStats(spool *relationSpool) {
	if j == nil || spool == nil {
		return
	}
	for i, pairs := range j.lastPairs {
		spool.joinStats.pairs += pairs
		if i < len(j.lastAlgorithm) && j.lastAlgorithm[i] == joinAlgoIndexNestedLoop {
			spool.joinStats.lookups++
			spool.joinStats.probes += j.lastProbes[i]
		} else if j.lastHash[i] {
			spool.joinStats.builds++
			spool.joinStats.buildRows += j.lastBuildRows[i]
		}
	}
}

func (s *Statement) explainRelationJoins(analyze bool) []explainJoin {
	j := s.relationJoin()
	if j == nil {
		return nil
	}
	result := make([]explainJoin, 0, len(j.stages))
	for i := range j.stages {
		stage := &j.stages[i]
		if j.execPlan != nil && i < len(j.execPlan.stages) {
			stage = &j.execPlan.stages[i]
		}
		ref := stage.ref
		collection := ref.Name
		if collection == "" {
			collection = ref.Alias
		}
		algo := stage.algorithm
		if analyze && i < len(j.lastAlgorithm) && j.lastAlgorithm[i] != "" {
			algo = j.lastAlgorithm[i]
		}
		item := explainJoin{
			Table:      collection,
			Type:       relationJoinTypeName(ref.Join),
			AccessPath: "relation-spool",
			Algorithm:  stage.algorithm,
			KeyCount:   len(stage.keys),
			Cross:      ref.Join == sqlast.JoinCross,
		}
		if j.operands[stage.index].lateral != nil {
			item.AccessPath = "lateral-apply"
		} else if j.operands[stage.index].fn != nil {
			item.AccessPath = "function-apply"
			// A SELECT-list unnest(...) item has an internal, unspellable
			// alias; show the function name.
			item.Table = strings.TrimPrefix(collection, "\x00")
		} else if algo == joinAlgoIndexNestedLoop || stage.algorithm == joinAlgoIndexNestedLoop {
			item.AccessPath = joinAlgoIndexNestedLoop
			item.Algorithm = joinAlgoIndexNestedLoop
		}
		if algo == "composite-hash" || (!analyze && stage.algorithm == "composite-hash") {
			buildRight := ref.Join != sqlast.JoinRight
			if analyze {
				buildRight = j.lastBuildRight[i]
			} else if j.execPlan != nil && i < len(j.execPlan.buildRight) {
				buildRight = j.execPlan.buildRight[i]
			}
			if buildRight {
				item.BuildSide = "right"
			} else {
				item.BuildSide = "left"
			}
		}
		if ref.On != nil {
			item.Residual = ref.On.Residual
			item.Using = append(item.Using, ref.On.UsingColumns...)
			for k := range ref.On.Keys {
				item.Keys = append(item.Keys, explainJoinKey{
					Left:  s.explainRelationJoinPath(ref.On.Keys[k].Left),
					Right: s.explainRelationJoinPath(ref.On.Keys[k].Right),
				})
			}
		}
		if analyze {
			item.ActualAlgorithm = algo
			item.Pairs = &j.lastPairs[i]
		}
		result = append(result, item)
	}
	return result
}

func (s *Statement) explainRelationJoinPath(path *sqlast.PathExpr) string {
	if path == nil {
		return ""
	}
	spec := path.Spec()
	if path.MergedUsing != 0 {
		return "USING(" + spec + ")"
	}
	if path.Source >= 0 && path.Source < len(s.tree.From) {
		alias := s.tree.From[path.Source].Alias
		if spec == "" {
			return alias + ".*"
		}
		return alias + "." + spec
	}
	return spec
}

func relationJoinTypeName(kind sqlast.JoinKind) string {
	switch kind {
	case sqlast.JoinLeft:
		return "left"
	case sqlast.JoinRight:
		return "right"
	case sqlast.JoinFull:
		return "full"
	case sqlast.JoinCross:
		return "cross"
	default:
		return "inner"
	}
}

func (o *relationJoinOperand) boundRows() int {
	if o == nil || o.bound == nil {
		return 0
	}
	return o.bound.rows
}

func (j *statementRelationJoin) drivingTable() string {
	if j == nil {
		return ""
	}
	for i := range j.operands {
		op := &j.operands[i]
		switch {
		case op.physical:
			return op.ref.Name
		case op.stmt != nil && op.stmt.Table() != "":
			return op.stmt.Table()
		case op.cte != nil && op.cte.def != nil && op.cte.def.stmt != nil &&
			op.cte.def.stmt.Table() != "":
			return op.cte.def.stmt.Table()
		}
	}
	return ""
}
