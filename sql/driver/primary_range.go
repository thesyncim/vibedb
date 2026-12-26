package driver

import (
	"bytes"
	"fmt"

	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson/x/byteview"
)

// primaryRangeProgram is the prepared, allocation-free description of the
// native ordered-primary bounds a top-level conjunction can supply. Terms are
// retained as parser-backed operands; execution only binds and compares their
// canonical storage bytes. The complete SQL predicate is still evaluated by
// query after the seek.
type primaryRangeProgram struct {
	path            string
	paths           []string
	prefixEq        []sqlast.Operand
	rangeCol        int
	terms           []primaryRangeTerm
	coversPredicate bool
	exactPoint      bool
}

type primaryRangeTerm struct {
	operand   sqlast.Operand
	list      []sqlast.Operand // of IN; its least or greatest value is the bound
	lower     bool
	inclusive bool
}

type primaryRangeBinding struct {
	lower          []byte
	upper          []byte
	lowerExclusive bool
}

// compilePrimaryRangeProgram recognizes range leaves only at the root or under
// top-level AND. A range below OR/NOT cannot safely prune the whole predicate.
// Multiple lower and upper terms are retained so bind can select their exact
// intersection after parameters acquire types.
func compilePrimaryRangeProgram(
	where *sqlast.Expr,
	primaryPath string,
) *primaryRangeProgram {
	if where == nil || primaryPath == "" || containsRuntimeSQLPathComparison(where) {
		return nil
	}
	var terms []primaryRangeTerm
	var collect func(*sqlast.Expr) bool
	collect = func(expr *sqlast.Expr) bool {
		if expr == nil {
			return false
		}
		if expr.Kind == sqlast.ExprAnd {
			covered := len(expr.Kids) != 0
			for i := range expr.Kids {
				covered = collect(expr.Kids[i]) && covered
			}
			return covered
		}
		var scratch [128]byte
		if expr.Path == nil || expr.Agg != sqlast.AggNone ||
			string(expr.Path.AppendPointer(scratch[:0])) != primaryPath {
			return false
		}
		switch expr.Kind {
		case sqlast.ExprCompare:
			if expr.Subquery != nil || expr.RightPath != nil {
				return false
			}
			term := primaryRangeTerm{operand: expr.Value}
			switch expr.Op {
			case sqlast.OpGt:
				term.lower = true
			case sqlast.OpGe:
				term.lower, term.inclusive = true, true
			case sqlast.OpLt:
			case sqlast.OpLe:
				term.inclusive = true
			default:
				return false
			}
			terms = append(terms, term)
			return true
		case sqlast.ExprBetween:
			if expr.Negated || len(expr.List) != 2 {
				return false
			}
			terms = append(terms,
				primaryRangeTerm{operand: expr.List[0], lower: true, inclusive: true},
				primaryRangeTerm{operand: expr.List[1], inclusive: true},
			)
			return true
		}
		return false
	}
	covered := collect(where)
	if len(terms) == 0 {
		return nil
	}
	return &primaryRangeProgram{path: primaryPath, terms: terms, coversPredicate: covered}
}

// compileCompositePrimaryRangeProgram extracts leading-prefix equalities and
// optional range bounds on the next primary-key column of a composite PK.
// The returned program always leaves coversPredicate=false so query still
// evaluates the complete SQL predicate after the bounded B-tree seek.
func compileCompositePrimaryRangeProgram(
	where *sqlast.Expr,
	primaryKeys []string,
) *primaryRangeProgram {
	if where == nil || len(primaryKeys) <= 1 || containsRuntimeSQLPathComparison(where) {
		return nil
	}
	n := len(primaryKeys)
	hasEq := make([]bool, n)
	eqOps := make([]sqlast.Operand, n)
	colTerms := make([][]primaryRangeTerm, n)
	var collect func(*sqlast.Expr)
	collect = func(expr *sqlast.Expr) {
		if expr == nil {
			return
		}
		if expr.Kind == sqlast.ExprAnd {
			for i := range expr.Kids {
				collect(expr.Kids[i])
			}
			return
		}
		if expr.Path == nil || expr.Agg != sqlast.AggNone {
			return
		}
		ptr := string(expr.Path.AppendPointer(nil))
		colIdx := -1
		for i, pk := range primaryKeys {
			if pk == ptr {
				colIdx = i
				break
			}
		}
		if colIdx < 0 {
			return
		}
		switch expr.Kind {
		case sqlast.ExprCompare:
			if expr.Subquery != nil || expr.RightPath != nil {
				return
			}
			switch expr.Op {
			case sqlast.OpEq:
				if !hasEq[colIdx] {
					hasEq[colIdx] = true
					eqOps[colIdx] = expr.Value
				}
			case sqlast.OpGt:
				colTerms[colIdx] = append(colTerms[colIdx], primaryRangeTerm{operand: expr.Value, lower: true})
			case sqlast.OpGe:
				colTerms[colIdx] = append(colTerms[colIdx], primaryRangeTerm{operand: expr.Value, lower: true, inclusive: true})
			case sqlast.OpLt:
				colTerms[colIdx] = append(colTerms[colIdx], primaryRangeTerm{operand: expr.Value})
			case sqlast.OpLe:
				colTerms[colIdx] = append(colTerms[colIdx], primaryRangeTerm{operand: expr.Value, inclusive: true})
			}
		case sqlast.ExprBetween:
			if expr.Negated || len(expr.List) != 2 {
				return
			}
			colTerms[colIdx] = append(colTerms[colIdx],
				primaryRangeTerm{operand: expr.List[0], lower: true, inclusive: true},
				primaryRangeTerm{operand: expr.List[1], inclusive: true},
			)
		case sqlast.ExprIn:
			if expr.Negated || expr.Subquery != nil || len(expr.List) == 0 {
				return
			}
			colTerms[colIdx] = append(colTerms[colIdx],
				primaryRangeTerm{list: expr.List, lower: true, inclusive: true},
				primaryRangeTerm{list: expr.List, inclusive: true},
			)
		}
	}
	collect(where)
	prefixLen := 0
	for prefixLen < n && hasEq[prefixLen] {
		prefixLen++
	}
	if prefixLen == n {
		return &primaryRangeProgram{
			path:       primaryKeys[0],
			paths:      cloneStringSlice(primaryKeys),
			prefixEq:   eqOps[:n],
			rangeCol:   n,
			exactPoint: true,
		}
	}
	terms := colTerms[prefixLen]
	if prefixLen == 0 && len(terms) == 0 {
		return nil
	}
	return &primaryRangeProgram{
		path:     primaryKeys[0],
		paths:    cloneStringSlice(primaryKeys),
		prefixEq: eqOps[:prefixLen],
		rangeCol: prefixLen,
		terms:    terms,
	}
}

// bindPrimaryRangeProgram intersects every prepared bound in native ordered-key
// space. eligible is false only when a legal operand is too large to encode
// under this table's storage-key ceiling; that case falls back to the full
// scan because a range comparison is not necessarily empty. A NULL bound makes
// its conjunct UNKNOWN and therefore makes the WHERE result empty.
func (c *conn) bindPrimaryRangeProgram(
	program *primaryRangeProgram,
	args []any,
	maxKeyBytes int,
) (binding primaryRangeBinding, eligible, empty bool, err error) {
	if program == nil {
		return primaryRangeBinding{}, false, false, nil
	}
	if len(program.paths) > 1 {
		return c.bindCompositePrimaryRangeProgram(program, args, maxKeyBytes)
	}
	if len(program.terms) == 0 {
		return primaryRangeBinding{}, false, false, nil
	}
	c.pointKeyRaw = c.pointKeyRaw[:0]
	lowerStart, lowerEnd := -1, -1
	upperStart, upperEnd := -1, -1
	lowerExclusive, upperExclusive := false, false
	for i := range program.terms {
		term := program.terms[i]
		start := len(c.pointKeyRaw)
		var matchable bool
		var null bool
		c.pointKeyRaw, matchable, null, err = appendPrimaryRangeOperand(
			c.pointKeyRaw, term.operand, args, maxKeyBytes,
		)
		if err != nil {
			return primaryRangeBinding{}, false, false,
				fmt.Errorf("vibedb: primary key range: %w", err)
		}
		if null {
			return primaryRangeBinding{}, true, true, nil
		}
		if !matchable {
			return primaryRangeBinding{}, false, false, nil
		}
		end := len(c.pointKeyRaw)
		candidate := c.pointKeyRaw[start:end]
		if term.lower {
			cmp := 1
			if lowerStart >= 0 {
				cmp = bytes.Compare(candidate, c.pointKeyRaw[lowerStart:lowerEnd])
			}
			if lowerStart < 0 || cmp > 0 {
				lowerStart, lowerEnd = start, end
				lowerExclusive = !term.inclusive
			} else if cmp == 0 && !term.inclusive {
				lowerExclusive = true
			}
			continue
		}
		cmp := -1
		if upperStart >= 0 {
			cmp = bytes.Compare(candidate, c.pointKeyRaw[upperStart:upperEnd])
		}
		if upperStart < 0 || cmp < 0 {
			upperStart, upperEnd = start, end
			upperExclusive = !term.inclusive
		} else if cmp == 0 && !term.inclusive {
			upperExclusive = true
		}
	}
	if lowerStart >= 0 && upperStart >= 0 {
		cmp := bytes.Compare(
			c.pointKeyRaw[lowerStart:lowerEnd], c.pointKeyRaw[upperStart:upperEnd],
		)
		if cmp > 0 || cmp == 0 && (lowerExclusive || upperExclusive) {
			return primaryRangeBinding{}, true, true, nil
		}
	}
	// The durable upper endpoint is exclusive. Appending a zero byte produces
	// the immediate lexical successor of the complete encoded key, including an
	// authored <= or BETWEEN upper value without decoding or type branching.
	if upperStart >= 0 && !upperExclusive {
		start := len(c.pointKeyRaw)
		c.pointKeyRaw = append(
			c.pointKeyRaw, c.pointKeyRaw[upperStart:upperEnd]...,
		)
		c.pointKeyRaw = append(c.pointKeyRaw, 0)
		upperStart, upperEnd = start, len(c.pointKeyRaw)
	}
	if lowerStart >= 0 {
		binding.lower = c.pointKeyRaw[lowerStart:lowerEnd:lowerEnd]
	}
	if upperStart >= 0 {
		binding.upper = c.pointKeyRaw[upperStart:upperEnd:upperEnd]
	}
	binding.lowerExclusive = lowerExclusive
	return binding, true, false, nil
}

func (c *conn) bindCompositePrimaryRangeProgram(
	program *primaryRangeProgram,
	args []any,
	maxKeyBytes int,
) (binding primaryRangeBinding, eligible, empty bool, err error) {
	c.pointKeyRaw = c.pointKeyRaw[:0]
	for i := range program.prefixEq {
		remaining := maxKeyBytes - len(c.pointKeyRaw)
		if remaining <= 0 {
			return primaryRangeBinding{}, false, false, nil
		}
		var matchable, null bool
		c.pointKeyRaw, matchable, null, err = appendPrimaryRangeOperand(
			c.pointKeyRaw, program.prefixEq[i], args, remaining,
		)
		if err != nil {
			return primaryRangeBinding{}, false, false,
				fmt.Errorf("vibedb: primary key range: %w", err)
		}
		if null {
			return primaryRangeBinding{}, true, true, nil
		}
		if !matchable {
			return primaryRangeBinding{}, false, false, nil
		}
	}
	prefixEnd := len(c.pointKeyRaw)
	if len(program.terms) == 0 {
		if prefixEnd == 0 {
			return primaryRangeBinding{}, false, false, nil
		}
		upperStart := len(c.pointKeyRaw)
		c.pointKeyRaw = append(c.pointKeyRaw, c.pointKeyRaw[:prefixEnd]...)
		if program.exactPoint {
			c.pointKeyRaw = append(c.pointKeyRaw, 0x00)
		} else {
			c.pointKeyRaw = append(c.pointKeyRaw, 0xff)
		}
		upperEnd := len(c.pointKeyRaw)
		binding.lower = c.pointKeyRaw[0:prefixEnd:prefixEnd]
		binding.upper = c.pointKeyRaw[upperStart:upperEnd:upperEnd]
		return binding, true, false, nil
	}
	remaining := maxKeyBytes - prefixEnd
	if remaining <= 0 {
		return primaryRangeBinding{}, false, false, nil
	}
	lowerStart, lowerEnd := -1, -1
	upperStart, upperEnd := -1, -1
	lowerExclusive, upperExclusive := false, false
	for i := range program.terms {
		term := program.terms[i]
		start := len(c.pointKeyRaw)
		var matchable, null bool
		c.pointKeyRaw, matchable, null, err = term.appendKey(c.pointKeyRaw, args, remaining)
		if err != nil {
			return primaryRangeBinding{}, false, false,
				fmt.Errorf("vibedb: primary key range: %w", err)
		}
		if null {
			return primaryRangeBinding{}, true, true, nil
		}
		if !matchable {
			return primaryRangeBinding{}, false, false, nil
		}
		end := len(c.pointKeyRaw)
		candidate := c.pointKeyRaw[start:end]
		if term.lower {
			cmp := 1
			if lowerStart >= 0 {
				cmp = bytes.Compare(candidate, c.pointKeyRaw[lowerStart:lowerEnd])
			}
			if lowerStart < 0 || cmp > 0 {
				lowerStart, lowerEnd = start, end
				lowerExclusive = !term.inclusive
			} else if cmp == 0 && !term.inclusive {
				lowerExclusive = true
			}
			continue
		}
		cmp := -1
		if upperStart >= 0 {
			cmp = bytes.Compare(candidate, c.pointKeyRaw[upperStart:upperEnd])
		}
		if upperStart < 0 || cmp < 0 {
			upperStart, upperEnd = start, end
			upperExclusive = !term.inclusive
		} else if cmp == 0 && !term.inclusive {
			upperExclusive = true
		}
	}
	if lowerStart >= 0 && upperStart >= 0 {
		cmp := bytes.Compare(
			c.pointKeyRaw[lowerStart:lowerEnd], c.pointKeyRaw[upperStart:upperEnd],
		)
		if cmp > 0 || cmp == 0 && (lowerExclusive || upperExclusive) {
			return primaryRangeBinding{}, true, true, nil
		}
	}
	isLastCol := program.rangeCol == len(program.paths)-1
	finalLowerStart, finalLowerEnd := -1, -1
	finalLowerExclusive := false
	if lowerStart >= 0 {
		finalLowerStart = len(c.pointKeyRaw)
		if prefixEnd > 0 {
			c.pointKeyRaw = append(c.pointKeyRaw, c.pointKeyRaw[:prefixEnd]...)
		}
		c.pointKeyRaw = append(c.pointKeyRaw, c.pointKeyRaw[lowerStart:lowerEnd]...)
		if lowerExclusive {
			if isLastCol {
				finalLowerExclusive = true
			} else {
				c.pointKeyRaw = append(c.pointKeyRaw, 0xff)
			}
		}
		finalLowerEnd = len(c.pointKeyRaw)
	} else if prefixEnd > 0 {
		finalLowerStart, finalLowerEnd = 0, prefixEnd
	}
	finalUpperStart, finalUpperEnd := -1, -1
	if upperStart >= 0 {
		finalUpperStart = len(c.pointKeyRaw)
		if prefixEnd > 0 {
			c.pointKeyRaw = append(c.pointKeyRaw, c.pointKeyRaw[:prefixEnd]...)
		}
		c.pointKeyRaw = append(c.pointKeyRaw, c.pointKeyRaw[upperStart:upperEnd]...)
		if !upperExclusive {
			if isLastCol {
				c.pointKeyRaw = append(c.pointKeyRaw, 0x00)
			} else {
				c.pointKeyRaw = append(c.pointKeyRaw, 0xff)
			}
		}
		finalUpperEnd = len(c.pointKeyRaw)
	} else if prefixEnd > 0 {
		finalUpperStart = len(c.pointKeyRaw)
		c.pointKeyRaw = append(c.pointKeyRaw, c.pointKeyRaw[:prefixEnd]...)
		c.pointKeyRaw = append(c.pointKeyRaw, 0xff)
		finalUpperEnd = len(c.pointKeyRaw)
	}
	if finalLowerStart >= 0 {
		binding.lower = c.pointKeyRaw[finalLowerStart:finalLowerEnd:finalLowerEnd]
	}
	if finalUpperStart >= 0 {
		binding.upper = c.pointKeyRaw[finalUpperStart:finalUpperEnd:finalUpperEnd]
	}
	binding.lowerExclusive = finalLowerExclusive
	return binding, true, false, nil
}

// rangeMutationRows visits the stored rows an UPDATE or DELETE has to test
// against its filter. Conditions on the key bound the scan to a key range,
// and conditions on indexed columns to the rows the indexes name. Without
// either it visits the table.
func (c *conn) rangeMutationRows(
	t *table,
	snapshot *durable.Snapshot,
	where *sqlast.Expr,
	args []any,
	maxKeyBytes int,
	filter *query.Filter,
	fn func(key, document []byte) error,
) error {
	if t.isColumnar() {
		return rangeTableSnapshotRaw(t, snapshot, maxKeyBytes, fn)
	}
	prog := keyRangeProgram(t, where)
	bounds, bounded, empty, err := c.bindPrimaryRangeProgram(prog, args, maxKeyBytes)
	if err != nil || empty {
		return err
	}
	var (
		masks   []store.Mask
		indexed bool
	)
	if prog == nil || !prog.exactPoint || !bounded {
		masks, indexed, err = filter.Candidates(snapshot)
		if err != nil {
			return err
		}
	}
	if !bounded && !indexed {
		return rangeTableSnapshotRaw(t, snapshot, maxKeyBytes, fn)
	}
	if schema := snapshot.TypedTupleSchema(); schema != nil {
		visit := fn
		var document []byte
		fn = func(key, row []byte) error {
			if durable.IsTypedTuple(row) {
				var err error
				if document, err = durable.AppendVRT1AsCanonicalJSON(document[:0], schema, row); err != nil {
					return err
				}
				row = document
			}
			return visit(key, row)
		}
	}
	// A subquery in the filter may bind its own key lookup in the connection's
	// arena while this scan is running.
	lower, upper := bytes.Clone(bounds.lower), bytes.Clone(bounds.upper)
	if !indexed {
		return snapshot.RangeBoundsRaw(lower, upper, bounds.lowerExclusive, fn)
	}
	_, err = snapshot.RangeMasksBoundsRawBuffer(masks, lower, upper, nil, bounds.lowerExclusive, fn)
	return err
}

func appendPrimaryRangeOperand(
	dst []byte,
	operand sqlast.Operand,
	args []any,
	maxKeyBytes int,
) (out []byte, matchable, null bool, err error) {
	if operand.Kind == sqlast.OperandNumber {
		out, matchable, err = appendBoundedPrimaryNumber(dst, byteview.Bytes(operand.Text), maxKeyBytes)
		return out, matchable, false, err
	}
	if operand.Kind == sqlast.OperandParam && operand.Ordinal < len(args) {
		if value, ok := args[operand.Ordinal].([]byte); ok {
			out, matchable, err = appendBoundedPrimaryString(dst, value, maxKeyBytes)
			return out, matchable, false, err
		}
	}
	value, err := operandValue(operand, args)
	if err != nil {
		return dst, false, false, err
	}
	if value == nil {
		return dst, false, true, nil
	}
	out, matchable, err = appendBoundedPrimaryScalarKey(dst, value, maxKeyBytes)
	return out, matchable, false, err
}

// appendKey appends the bound of t. A list is NULL when all its values are.
func (t *primaryRangeTerm) appendKey(
	dst []byte, args []any, maxKeyBytes int,
) (key []byte, matchable, null bool, err error) {
	if t.list == nil {
		return appendPrimaryRangeOperand(dst, t.operand, args, maxKeyBytes)
	}
	start, best := len(dst), len(dst)
	for i := range t.list {
		dst, matchable, null, err = appendPrimaryRangeOperand(dst, t.list[i], args, maxKeyBytes)
		if err != nil {
			return dst, false, false, err
		}
		if null {
			dst = dst[:best]
			continue
		}
		if !matchable {
			return dst, false, false, nil
		}
		if best != start {
			if order := bytes.Compare(dst[best:], dst[start:best]); order == 0 || order < 0 != t.lower {
				dst = dst[:best]
				continue
			}
		}
		dst = dst[:start+copy(dst[start:], dst[best:])]
		best = len(dst)
	}
	return dst, true, best == start, nil
}
