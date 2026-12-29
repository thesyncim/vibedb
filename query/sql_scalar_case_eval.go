package query

import (
	"fmt"

	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/document"
	"github.com/thesyncim/vibejson/x/byteview"
	"github.com/thesyncim/vibemem/memlife"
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
		if program.sem != semanticJSONB {
			if err := validateScalarCaseComparisonValue(
				selector, program.selectorDom, program.simpleDom,
				program.selectorPos,
			); err != nil {
				return statementScalarValue{}, err
			}
		}
	}
	arms := r.caseArms[program.armStart : program.armStart+program.armCount]
	for i := range arms {
		if err := cancel.checkpoint(i); err != nil {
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
			matched, err = scalarCaseEqualSemantic(
				program.sem,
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
			if err := cancel.checkpoint(i); err != nil {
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
			if err := cancel.checkpoint(i); err != nil {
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
		value = boolTri(left.isNull())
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
				if node.sem != semanticJSONB {
					if err := scalarCaseComparable(
						left, node.leftDom, right, r.nodeDomain(kid), node.pos,
					); err != nil {
						return triFalse, err
					}
				}
				if compareSemantic(node.sem, left.value, right.value) == 0 {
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
			if node.sem != semanticJSONB {
				if err := scalarCaseComparable(
					left, node.leftDom, low, r.nodeDomain(node.kids[0]), node.pos,
				); err != nil {
					return triFalse, err
				}
			}
			ge = boolTri(compareSemantic(node.sem, left.value, low.value) >= 0)
		}
		le := triUnknown
		if left.value.kind != kindNull && high.value.kind != kindNull {
			if node.sem != semanticJSONB {
				if err := scalarCaseComparable(
					left, node.leftDom, high, r.nodeDomain(node.kids[1]), node.pos,
				); err != nil {
					return triFalse, err
				}
			}
			le = boolTri(compareSemantic(node.sem, left.value, high.value) <= 0)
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
					*arena = appendJSONString(*arena, kv.sval)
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
				tapes := scalarJSONTapePool.Get()
				needle, err := buildPooledJSONIndex(&tapes.needle, needleRaw)
				if err != nil {
					scalarJSONTapePool.Put(tapes)
					return triFalse, fmt.Errorf("query: Contains literal: %w", err)
				}
				haystack, err := buildPooledJSONIndex(&tapes.haystack, raw)
				if err != nil {
					value = triFalse
				} else {
					value = boolTri(haystack.Root().Contains(needle.Root()))
				}
				scalarJSONTapePool.Put(tapes)
			}
		}
	case sqlast.ExprArrayQuant:
		value = r.evalArrayQuantNode(node, left.value)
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
				tapes := scalarJSONTapePool.Get()
				idx, err := buildPooledJSONIndex(&tapes.haystack, raw)
				if err != nil {
					value = triFalse
				} else {
					value = boolTri(evalJSONKeyExists(idx.Root(), keys, node.insensitive))
				}
				scalarJSONTapePool.Put(tapes)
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
			value, err = compareSQLPathScalarsSemantic(
				node.sem, node.pos, left.value, Op(node.op), right.value,
			)
			if err != nil {
				return triFalse, err
			}
		} else if node.sem == semanticJSONB {
			value = boolTri(acceptSign(compareJSONBScalars(left.value, right.value), Op(node.op)))
		} else if err := scalarCaseComparable(
			left, node.leftDom, right, node.rightDom, node.pos,
		); err != nil {
			return triFalse, err
		} else {
			value = boolTri(acceptSign(compareSemanticSQL(node.sem, left.value, right.value), Op(node.op)))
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
	return scalarCaseEqualSemantic(semanticDefault, left, leftDomain, right, rightDomain, expected, pos)
}

func scalarCaseEqualSemantic(
	sem semanticOrder,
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
	if sem == semanticJSONB {
		return compareJSONBScalars(left.value, right.value) == 0, nil
	}
	if err := validateScalarCaseComparisonValue(
		right, rightDomain, expected, pos,
	); err != nil {
		return false, err
	}
	if err := scalarCaseComparable(left, leftDomain, right, rightDomain, pos); err != nil {
		return false, err
	}
	return compareSemanticSQL(sem, left.value, right.value) == 0, nil
}

func checkScalarCaseDomain(
	value statementScalarValue,
	actual, expected scalarCaseDomain,
	op string,
	pos int,
) error {
	if value.value.kind == kindNull || expected == caseDomainDynamic || expected == caseDomainNull {
		return nil
	}
	if actual == caseDomainDynamic {
		actual = scalarValueDomain(value.value)
	}
	if actual == expected {
		return nil
	}
	return &ScalarTypeError{
		Pos: pos, Operation: op,
		Left: actual.valueType(), Right: expected.valueType(),
	}
}

func validateScalarCaseComparisonValue(
	value statementScalarValue,
	actual, expected scalarCaseDomain,
	pos int,
) error {
	return checkScalarCaseDomain(value, actual, expected, "CASE comparison", pos)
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
	actual, expected scalarCaseDomain,
	pos int,
) (statementScalarValue, error) {
	if err := checkScalarCaseDomain(value, actual, expected, "CASE result", pos); err != nil {
		return statementScalarValue{}, err
	}
	return value, nil
}

type scalarJSONTapes struct {
	haystack []vibejson.IndexEntry
	needle   []vibejson.IndexEntry
}

var scalarJSONTapePool = memlife.NewPool(nil, func(t *scalarJSONTapes) bool {
	// Index entries are offsets into the input, with no borrowed pointers.
	t.haystack = memlife.ReuseCap(t.haystack, 4096)
	t.needle = memlife.ReuseCap(t.needle, 4096)
	return true
})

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
