package query

import (
	"fmt"
	"sync"

	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/document"
	"github.com/thesyncim/vibejson/x/byteview"
)

func (r *statementScalar) evalCase(
	result *Result,
	row int,
	node *statementScalarNode,
	arena *[]byte,
	budget *aggregateBudget,
	intermediate *intermediateBudget,
	intermediateCharge *int64,
	cancel *CancelFlag,
) (statementScalarValue, error) {
	program := &r.cases[node.caseIndex]
	var selector statementScalarValue
	if program.simple {
		if err := r.evalCaseRange(result, row, program.selector, arena, budget,
			intermediate, intermediateCharge, cancel); err != nil {
			return statementScalarValue{}, err
		}
		selector = r.values[program.selector.root]
		if err := validateScalarCaseComparisonValue(
			selector, program.selectorDom, program.simpleDom,
			program.selectorPos,
		); err != nil {
			return statementScalarValue{}, err
		}
	}
	arms := r.caseArms[program.armStart : program.armStart+program.armCount]
	for i := range arms {
		if err := cancellationCheckpoint(cancel, i); err != nil {
			return statementScalarValue{}, err
		}
		arm := &arms[i]
		matched := false
		if program.simple {
			if err := r.evalCaseRange(result, row, arm.match, arena, budget,
				intermediate, intermediateCharge, cancel); err != nil {
				return statementScalarValue{}, err
			}
			var err error
			matched, err = scalarCaseEqual(
				selector, program.selectorDom, r.values[arm.match.root],
				arm.matchDom, program.simpleDom, arm.matchPos,
			)
			if err != nil {
				return statementScalarValue{}, err
			}
		} else {
			truth, err := r.evalCasePredicate(
				result, row, arm.condition, arena, budget,
				intermediate, intermediateCharge, cancel,
			)
			if err != nil {
				return statementScalarValue{}, err
			}
			matched = truth == triTrue
		}
		if !matched {
			continue
		}
		if err := r.evalCaseRange(result, row, arm.result, arena, budget,
			intermediate, intermediateCharge, cancel); err != nil {
			return statementScalarValue{}, err
		}
		return validateScalarCaseResult(
			r.values[arm.result.root], arm.resultDom, program.domain, arm.resultPos,
		)
	}
	if program.fallback.root < 0 {
		return statementScalarValue{value: scalar{kind: kindNull}}, nil
	}
	if err := r.evalCaseRange(result, row, program.fallback, arena, budget,
		intermediate, intermediateCharge, cancel); err != nil {
		return statementScalarValue{}, err
	}
	return validateScalarCaseResult(
		r.values[program.fallback.root], program.fallbackDom, program.domain, program.fallbackPos,
	)
}

func (r *statementScalar) evalCaseRange(
	result *Result,
	row int,
	program statementScalarRange,
	arena *[]byte,
	budget *aggregateBudget,
	intermediate *intermediateBudget,
	intermediateCharge *int64,
	cancel *CancelFlag,
) error {
	if program.start < 0 || program.end < program.start ||
		program.root < program.start || program.root >= program.end {
		return fmt.Errorf("query: malformed scalar CASE branch range")
	}
	return r.evalNodes(result, row, int(program.start), int(program.end), arena,
		budget, intermediate, intermediateCharge, cancel)
}

func (r *statementScalar) evalCasePredicate(
	result *Result,
	row int,
	index int32,
	arena *[]byte,
	budget *aggregateBudget,
	intermediate *intermediateBudget,
	intermediateCharge *int64,
	cancel *CancelFlag,
) (tri, error) {
	node := &r.predicates[index]
	switch node.kind {
	case sqlast.ExprAnd:
		out := triTrue
		for i, kid := range node.kids {
			if err := cancellationCheckpoint(cancel, i); err != nil {
				return triFalse, err
			}
			value, err := r.evalCasePredicate(result, row, kid, arena, budget,
				intermediate, intermediateCharge, cancel)
			if err != nil {
				return triFalse, err
			}
			if value == triFalse {
				return triFalse, nil
			}
			if value == triUnknown {
				out = triUnknown
			}
		}
		return out, nil
	case sqlast.ExprOr:
		out := triFalse
		for i, kid := range node.kids {
			if err := cancellationCheckpoint(cancel, i); err != nil {
				return triFalse, err
			}
			value, err := r.evalCasePredicate(result, row, kid, arena, budget,
				intermediate, intermediateCharge, cancel)
			if err != nil {
				return triFalse, err
			}
			if value == triTrue {
				return triTrue, nil
			}
			if value == triUnknown {
				out = triUnknown
			}
		}
		return out, nil
	case sqlast.ExprNot:
		value, err := r.evalCasePredicate(result, row, node.kids[0], arena, budget,
			intermediate, intermediateCharge, cancel)
		return notTri(value), err
	case sqlast.ExprConstant:
		return boolTri(node.left != 0), nil
	}

	program := statementScalarRange{start: node.start, end: node.end, root: node.left}
	if err := r.evalCaseRange(result, row, program, arena, budget,
		intermediate, intermediateCharge, cancel); err != nil {
		return triFalse, err
	}
	left := r.values[node.left]
	var value tri
	switch node.kind {
	case sqlast.ExprIsNull, sqlast.ExprScalarIsNull:
		value = boolTri(left.value.kind == kindNull)
	case sqlast.ExprIsMissing:
		value = boolTri(left.direct && left.cell.flag == cellMissing)
	case sqlast.ExprIn:
		if left.value.kind == kindNull {
			if len(node.kids) == 0 {
				value = triFalse
			} else {
				value = triUnknown
			}
		} else {
			hasNull := false
			matched := false
			for _, kid := range node.kids {
				right := r.values[kid]
				if right.value.kind == kindNull {
					hasNull = true
					continue
				}
				if err := scalarCaseComparable(
					left, node.leftDom, right, r.nodeDomain(kid), node.pos,
				); err != nil {
					return triFalse, err
				}
				if compareScalar(left.value, right.value) == 0 {
					matched = true
					break
				}
			}
			switch {
			case matched:
				value = triTrue
			case hasNull:
				value = triUnknown
			default:
				value = triFalse
			}
		}
	case sqlast.ExprBetween:
		low := r.values[node.kids[0]]
		high := r.values[node.kids[1]]
		ge := triUnknown
		if left.value.kind != kindNull && low.value.kind != kindNull {
			if err := scalarCaseComparable(
				left, node.leftDom, low, r.nodeDomain(node.kids[0]), node.pos,
			); err != nil {
				return triFalse, err
			}
			ge = boolTri(compareScalar(left.value, low.value) >= 0)
		}
		le := triUnknown
		if left.value.kind != kindNull && high.value.kind != kindNull {
			if err := scalarCaseComparable(
				left, node.leftDom, high, r.nodeDomain(node.kids[1]), node.pos,
			); err != nil {
				return triFalse, err
			}
			le = boolTri(compareScalar(left.value, high.value) <= 0)
		}
		switch {
		case ge == triFalse || le == triFalse:
			value = triFalse
		case ge == triTrue && le == triTrue:
			value = triTrue
		default:
			value = triUnknown
		}
	case sqlast.ExprLike:
		right := r.values[node.right]
		if left.value.kind == kindNull || right.value.kind == kindNull {
			value = triUnknown
		} else if right.value.kind != kindString {
			return triFalse, &ScalarTypeError{
				Pos: node.pos, Operation: "LIKE pattern",
				Left: valueTypeOfScalar(right.value), Right: TypeString,
			}
		} else if err := validateLikePattern(right.value.sval); err != nil {
			return triFalse, fmt.Errorf("query: invalid LIKE pattern: %w", err)
		} else {
			value = boolTri(left.value.kind == kindString && likeMatch(right.value.sval, left.value.sval, node.insensitive))
		}
	case sqlast.ExprRegex:
		right := r.values[node.right]
		if left.value.kind == kindNull || right.value.kind == kindNull {
			value = triUnknown
		} else if right.value.kind != kindString {
			return triFalse, &ScalarTypeError{
				Pos: node.pos, Operation: "regular-expression pattern",
				Left: valueTypeOfScalar(right.value), Right: TypeString,
			}
		} else {
			re, err := cachedPGRegexp(right.value.sval, regexFlags(node.insensitive))
			if err != nil {
				return triFalse, fmt.Errorf("query: invalid regex pattern: %w", err)
			}
			value = boolTri(left.value.kind == kindString && re.MatchString(left.value.sval))
		}
	case sqlast.ExprContains:
		var needleRaw []byte
		var needleNull bool
		if len(node.kids) > 0 {
			start := len(*arena)
			*arena = append(*arena, '[')
			for idx, kid := range node.kids {
				if idx > 0 {
					*arena = append(*arena, ',')
				}
				kv := r.values[kid].value
				switch kv.kind {
				case kindNull:
					*arena = append(*arena, "null"...)
				case kindBool:
					if kv.bval {
						*arena = append(*arena, "true"...)
					} else {
						*arena = append(*arena, "false"...)
					}
				case kindNumber:
					*arena = append(*arena, kv.num...)
				case kindString:
					*arena = appendQueryJSONQuoted(*arena, kv.sval)
				default:
					*arena = append(*arena, kv.raw...)
				}
			}
			*arena = append(*arena, ']')
			needleRaw = (*arena)[start:]
		} else {
			right := r.values[node.right]
			if right.value.kind == kindNull {
				needleNull = true
			} else if right.value.kind != kindString {
				return triFalse, &ScalarTypeError{
					Pos: node.pos, Operation: "'@>' operand",
					Left: valueTypeOfScalar(right.value), Right: TypeString,
				}
			} else {
				needleRaw = byteview.Bytes(right.value.sval)
			}
		}
		if needleNull || left.value.kind == kindNull {
			value = triUnknown
		} else {
			raw := left.value.raw
			if len(raw) == 0 && left.direct && left.cell.flag != cellMissing {
				raw = left.cell.raw
			}
			if len(raw) == 0 && left.value.kind != kindNull {
				start := len(*arena)
				*arena = left.cell.AppendJSON(*arena)
				raw = (*arena)[start:]
			}
			if len(raw) == 0 {
				value = triFalse
			} else {
				tapes := getScalarJSONTapes()
				needle, err := buildPooledJSONIndex(&tapes.needle, needleRaw)
				if err != nil {
					putScalarJSONTapes(tapes)
					return triFalse, fmt.Errorf("query: Contains literal: %w", err)
				}
				haystack, err := buildPooledJSONIndex(&tapes.haystack, raw)
				if err != nil {
					value = triFalse
				} else {
					value = boolTri(haystack.Root().Contains(needle.Root()))
				}
				putScalarJSONTapes(tapes)
			}
		}
	case sqlast.ExprArrayQuant:
		rhsNode := &r.nodes[node.right]
		if rhsNode.arrayParam {
			value = evalArrayQuantScalars(left.value, rhsNode.boundArray, rhsNode.boundArrayHasNull, rhsNode.boundArrayIsNull, Op(node.op), node.insensitive)
		} else {
			rightVal := r.values[node.right]
			if rightVal.value.kind == kindNull {
				value = triUnknown
			} else {
				raw := rightVal.value.raw
				if rightVal.value.kind == kindString {
					raw = byteview.Bytes(rightVal.value.sval)
				}
				if len(raw) == 0 && rightVal.direct {
					raw = rightVal.cell.raw
				}
				if len(raw) == 0 {
					value = triFalse
				} else {
					tapes := getScalarJSONTapes()
					idx, err := buildPooledJSONIndex(&tapes.haystack, raw)
					if err != nil {
						value = triFalse
					} else {
						value = evalArrayQuantTri(idx.Root(), left.value, Op(node.op), node.insensitive)
					}
					putScalarJSONTapes(tapes)
				}
			}
		}
	case sqlast.ExprJSONExists:
		if left.value.kind == kindNull {
			value = triUnknown
		} else {
			raw := left.value.raw
			if left.value.kind == kindString {
				raw = byteview.Bytes(left.value.sval)
			}
			var keysBuf [4]scalar
			var keys []scalar
			unknown := false
			if len(node.kids) > 0 {
				keys = keysBuf[:0]
				for _, kid := range node.kids {
					kv := r.values[kid].value
					if kv.kind == kindNull {
						unknown = true
						break
					}
					if kv.kind != kindString {
						return triFalse, &ScalarTypeError{
							Pos: node.pos, Operation: "JSONB key existence",
							Left: valueTypeOfScalar(kv), Right: TypeString,
						}
					}
					keys = append(keys, kv)
				}
			} else {
				kv := r.values[node.right].value
				if kv.kind == kindNull {
					unknown = true
				} else if kv.kind != kindString {
					return triFalse, &ScalarTypeError{
						Pos: node.pos, Operation: "JSONB key existence",
						Left: valueTypeOfScalar(kv), Right: TypeString,
					}
				} else {
					keysBuf[0] = kv
					keys = keysBuf[:1]
				}
			}
			if unknown {
				value = triUnknown
			} else if len(raw) == 0 {
				value = triFalse
			} else {
				tapes := getScalarJSONTapes()
				idx, err := buildPooledJSONIndex(&tapes.haystack, raw)
				if err != nil {
					value = triFalse
				} else {
					value = boolTri(evalJSONKeyExists(idx.Root(), keys, node.insensitive))
				}
				putScalarJSONTapes(tapes)
			}
		}
	case sqlast.ExprScalarTruth:
		if left.value.kind == kindNull {
			value = triUnknown
		} else if left.value.kind != kindBool {
			return triFalse, &ScalarTypeError{
				Pos: node.pos, Operation: "CASE WHEN condition",
				Left: valueTypeOfScalar(left.value), Right: TypeBool,
			}
		} else {
			value = boolTri(left.value.bval)
		}
	default:
		right := r.values[node.right]
		if left.value.kind == kindNull || right.value.kind == kindNull {
			value = triUnknown
		} else if node.pathCompare {
			var err error
			value, err = compareSQLPathScalars(
				node.pos, left.value, Op(node.op), right.value,
			)
			if err != nil {
				return triFalse, err
			}
		} else if err := scalarCaseComparable(
			left, node.leftDom, right, node.rightDom, node.pos,
		); err != nil {
			return triFalse, err
		} else {
			value = boolTri(acceptSign(compareScalar(left.value, right.value), Op(node.op)))
		}
	}
	if node.negated {
		value = notTri(value)
	}
	return value, nil
}

func scalarCaseEqual(
	left statementScalarValue,
	leftDomain scalarCaseDomain,
	right statementScalarValue,
	rightDomain scalarCaseDomain,
	expected scalarCaseDomain,
	pos int,
) (bool, error) {
	if left.value.kind == kindNull || right.value.kind == kindNull {
		return false, nil
	}
	if err := validateScalarCaseComparisonValue(
		right, rightDomain, expected, pos,
	); err != nil {
		return false, err
	}
	if err := scalarCaseComparable(left, leftDomain, right, rightDomain, pos); err != nil {
		return false, err
	}
	return compareScalar(left.value, right.value) == 0, nil
}

func validateScalarCaseComparisonValue(
	value statementScalarValue,
	actual scalarCaseDomain,
	expected scalarCaseDomain,
	pos int,
) error {
	if value.value.kind == kindNull || expected == caseDomainDynamic ||
		expected == caseDomainNull {
		return nil
	}
	if actual == caseDomainDynamic {
		actual = scalarValueDomain(value.value)
	}
	if actual == expected {
		return nil
	}
	return &ScalarTypeError{
		Pos: pos, Operation: "CASE comparison",
		Left: actual.valueType(), Right: expected.valueType(),
	}
}

func scalarCaseComparable(
	left statementScalarValue,
	leftDomain scalarCaseDomain,
	right statementScalarValue,
	rightDomain scalarCaseDomain,
	pos int,
) error {
	liveLeft, liveRight := leftDomain, rightDomain
	if liveLeft == caseDomainDynamic {
		liveLeft = scalarValueDomain(left.value)
	}
	if liveRight == caseDomainDynamic {
		liveRight = scalarValueDomain(right.value)
	}
	if liveLeft == liveRight {
		return nil
	}
	return &ScalarTypeError{
		Pos: pos, Operation: "CASE comparison",
		Left: liveLeft.valueType(), Right: liveRight.valueType(),
	}
}

func validateScalarCaseResult(
	value statementScalarValue,
	actual scalarCaseDomain,
	expected scalarCaseDomain,
	pos int,
) (statementScalarValue, error) {
	if value.value.kind == kindNull || expected == caseDomainDynamic || expected == caseDomainNull {
		return value, nil
	}
	if actual == caseDomainDynamic {
		actual = scalarValueDomain(value.value)
	}
	if actual == expected {
		return value, nil
	}
	return statementScalarValue{}, &ScalarTypeError{
		Pos: pos, Operation: "CASE result",
		Left: actual.valueType(), Right: expected.valueType(),
	}
}

type scalarJSONTapes struct {
	haystack []vibejson.IndexEntry
	needle   []vibejson.IndexEntry
}

var scalarJSONTapePool = sync.Pool{
	New: func() any { return new(scalarJSONTapes) },
}

func getScalarJSONTapes() *scalarJSONTapes {
	return scalarJSONTapePool.Get().(*scalarJSONTapes)
}

func putScalarJSONTapes(t *scalarJSONTapes) {
	if cap(t.haystack) > 4096 {
		t.haystack = nil
	}
	if cap(t.needle) > 4096 {
		t.needle = nil
	}
	scalarJSONTapePool.Put(t)
}

func buildPooledJSONIndex(buf *[]vibejson.IndexEntry, src []byte) (vibejson.Index, error) {
	need := max(len(src)/8+8, 1)
	limit := len(src) + 2
	for {
		if cap(*buf) < need {
			*buf = make([]vibejson.IndexEntry, need)
		}
		idx, err := vibejson.BuildIndex(src, (*buf)[:cap(*buf)])
		if err != document.ErrIndexFull || cap(*buf) >= limit {
			return idx, err
		}
		next := cap(*buf) * 2
		if next < need || next > limit {
			next = limit
		}
		need = next
	}
}
