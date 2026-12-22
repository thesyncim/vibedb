package driver

import (
	"bytes"
	"errors"
	"fmt"
	"strconv"

	"github.com/thesyncim/vibedb/internal/orderedkey"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/x/byteview"
)

func primaryPredicateKeys(
	where *sqlast.Expr,
	primaryKey string,
	args []any,
	dst []string,
	maxKeyBytes int,
) ([]string, bool, error) {
	if !isPrimaryPredicate(where, primaryKey) {
		clear(dst)
		return dst[:0], false, nil
	}
	keys, err := bindPrimaryPredicateKeys(where, args, dst, maxKeyBytes)
	return keys, true, err
}

// rowKeyPath is the one column whose value names a row, or "" when the primary
// key has several columns. Every key lookup compares its predicate with this
// path: a value of only the first key column selects a range of rows.
func (t *table) rowKeyPath() string {
	if t == nil || t.meta == nil || len(t.primaries) > 1 {
		return ""
	}
	return t.meta.PrimaryKey
}

func (t *txTable) rowKeyPath() string {
	if len(t.primaryKeys) > 1 || t.incarnation != nil && len(t.incarnation.primaries) > 1 {
		return ""
	}
	return t.primaryKey
}

// isPrimaryPredicate performs the immutable shape check for a primary-key
// point predicate. Prepared SELECT statements cache this result, so their hot
// path only binds operands and never renders the JSON path again.
func isPrimaryPredicate(where *sqlast.Expr, primaryKey string) bool {
	return isPrimaryPredicateMatch(where, primaryKey)
}

func isPrimaryPredicateMatch(where *sqlast.Expr, primaryKey string) bool {
	if primaryKey == "" || where == nil || where.Path == nil || where.RightPath != nil {
		return false
	}
	switch where.Kind {
	case sqlast.ExprCompare:
		if where.Op != sqlast.OpEq || where.Subquery != nil {
			return false
		}
	case sqlast.ExprIn:
		if where.Negated || where.Subquery != nil {
			return false
		}
	default:
		return false
	}
	var scratch [128]byte
	return byteview.String(where.Path.AppendPointer(scratch[:0])) == primaryKey
}

// primaryPredicateIdentity captures the immutable shape and rendered path of a
// possible point predicate once at prepare time. Execution can then revalidate
// it against the current table incarnation with a string comparison and no
// allocation.
func primaryPredicateIdentity(where *sqlast.Expr) (path string, candidate bool) {
	if where == nil || where.Path == nil || where.RightPath != nil {
		return "", false
	}
	switch where.Kind {
	case sqlast.ExprCompare:
		candidate = where.Op == sqlast.OpEq && where.Subquery == nil
	case sqlast.ExprIn:
		candidate = !where.Negated && where.Subquery == nil
	default:
		return "", false
	}
	if !candidate {
		return "", false
	}
	var scratch [128]byte
	return string(where.Path.AppendPointer(scratch[:0])), true
}

// compilePrimaryPointPredicate recognizes a primary-key point leaf at the root
// or below only top-level AND nodes. Such a leaf is a sound source bound for the
// complete conjunction: execution materializes its keys and the query engine
// still evaluates the complete predicate over those documents. A point leaf
// below OR or NOT cannot bound the whole predicate and is never visited.
//
// When a conjunction contains more than one usable primary-key bound, equality
// is cheapest. Otherwise the shortest IN list minimizes point materialization.
// The returned expression is parser-owned and follows where's lifetime.
func compilePrimaryPointPredicate(
	where *sqlast.Expr,
	primaryPath string,
) *sqlast.Expr {
	if where == nil || primaryPath == "" || containsRuntimeSQLPathComparison(where) {
		return nil
	}
	var best *sqlast.Expr
	bestRank := 2
	bestKeys := int(^uint(0) >> 1)
	collectPrimaryPointPredicate(
		where, primaryPath, &best, &bestRank, &bestKeys,
	)
	return best
}

// containsRuntimeSQLPathComparison is the storage-routing safety gate for an
// authored operator whose domains come from live ANY/document values. A point
// read, primary range, or shard constraint may not remove rows before that
// operator is resolved. Predicate subqueries are included because their
// correlation keys are still analyzed as part of the enclosing statement.
func containsRuntimeSQLPathComparison(expr *sqlast.Expr) bool {
	return expressionContainsRuntimeSQLPathComparison(expr, nil)
}

func expressionContainsRuntimeSQLPathComparison(
	expr *sqlast.Expr,
	seen []*sqlast.SelectStmt,
) bool {
	if expr == nil {
		return false
	}
	if expr.Kind == sqlast.ExprCompare && expr.RightPath != nil {
		return true
	}
	if sqlast.NullSafePathComparison(expr.ScalarLeft) != nil || sqlast.NullSafePathComparison(expr.ScalarRight) != nil {
		return true
	}
	for _, child := range expr.Kids {
		if expressionContainsRuntimeSQLPathComparison(child, seen) {
			return true
		}
	}
	return selectContainsRuntimeSQLPathComparison(expr.Subquery, seen)
}

func selectContainsRuntimeSQLPathComparison(
	statement *sqlast.SelectStmt,
	seen []*sqlast.SelectStmt,
) bool {
	if statement == nil {
		return false
	}
	for _, prior := range seen {
		if prior == statement {
			return false
		}
	}
	seen = append(seen, statement)
	if expressionContainsRuntimeSQLPathComparison(statement.Where, seen) ||
		expressionContainsRuntimeSQLPathComparison(statement.Having, seen) {
		return true
	}
	for i := range statement.From {
		relation := &statement.From[i]
		if relation.On != nil &&
			expressionContainsRuntimeSQLPathComparison(relation.On.Expr, seen) ||
			selectContainsRuntimeSQLPathComparison(relation.Query, seen) {
			return true
		}
	}
	if statement.With != nil {
		for i := range statement.With.CTEs {
			if selectContainsRuntimeSQLPathComparison(
				statement.With.CTEs[i].Query, seen,
			) {
				return true
			}
		}
	}
	return false
}

func collectPrimaryPointPredicate(
	expr *sqlast.Expr,
	primaryPath string,
	best **sqlast.Expr,
	bestRank *int,
	bestKeys *int,
) {
	if expr == nil {
		return
	}
	if expr.Kind == sqlast.ExprAnd {
		for i := range expr.Kids {
			collectPrimaryPointPredicate(
				expr.Kids[i], primaryPath, best, bestRank, bestKeys,
			)
		}
		return
	}
	if expr.RightPath != nil || expr.Agg != sqlast.AggNone {
		return
	}
	if !isPrimaryPredicateMatch(expr, primaryPath) {
		return
	}
	rank, keys := 0, 1
	if expr.Kind == sqlast.ExprIn {
		rank = 1
		keys = len(expr.List)
	}
	if rank < *bestRank || rank == *bestRank && keys < *bestKeys {
		*best, *bestRank, *bestKeys = expr, rank, keys
	}
}

// bindPrimaryPredicateKeys binds a predicate already proven by
// isPrimaryPredicate to be either primary-key equality or a positive IN list.
func bindPrimaryPredicateKeys(
	where *sqlast.Expr,
	args []any,
	dst []string,
	maxKeyBytes int,
) ([]string, error) {
	clear(dst)
	keys := dst[:0]
	if where == nil || where.RightPath != nil {
		return keys, fmt.Errorf("vibedb: path comparison is not a primary-key point predicate")
	}
	var operands []sqlast.Operand
	switch where.Kind {
	case sqlast.ExprCompare:
		operands = []sqlast.Operand{where.Value}
	case sqlast.ExprIn:
		operands = where.List
	}
	for _, operand := range operands {
		value, err := operandValue(operand, args)
		if err != nil {
			return keys, err
		}
		if value == nil {
			// SQL equality with NULL is UNKNOWN. In an IN list that alternative
			// contributes no match; as the sole operand it yields the empty
			// point set.
			continue
		}
		key, matchable, err := boundedPrimaryScalarKey(value, maxKeyBytes)
		if err != nil {
			return keys, fmt.Errorf("vibedb: primary key predicate: %w", err)
		}
		if !matchable {
			if operand.Kind == sqlast.OperandParam {
				args[operand.Ordinal] = nil
			}
			continue
		}
		duplicate := false
		for _, prior := range keys {
			if prior == key {
				duplicate = true
				break
			}
		}
		if !duplicate {
			keys = append(keys, key)
		}
	}
	return keys, nil
}

// bindPointPredicateKeys is the borrowed counterpart to
// bindPrimaryPredicateKeys. It builds all encoded keys in one connection-owned
// arena, then creates zero-copy string views only after the arena is stable.
//
// Point reads and single-row autocommit updates consume keys synchronously.
// Transactional maps and sidecars that retain keys need the owning binder.
func (c *conn) bindPointPredicateKeys(
	where *sqlast.Expr,
	args []any,
	maxKeyBytes int,
) ([]string, error) {
	// Borrowed strings from the prior execution must stop being reachable
	// before their backing arena is reused.
	clear(c.pointKeys)
	c.pointKeys = c.pointKeys[:0]
	c.pointKeyRaw = c.pointKeyRaw[:0]
	c.pointKeyEnds = c.pointKeyEnds[:0]
	if where == nil || where.RightPath != nil {
		return c.pointKeys, fmt.Errorf("vibedb: path comparison is not a primary-key point predicate")
	}

	var operands []sqlast.Operand
	switch where.Kind {
	case sqlast.ExprCompare:
		operands = []sqlast.Operand{where.Value}
	case sqlast.ExprIn:
		operands = where.List
	}
	for _, operand := range operands {
		start := len(c.pointKeyRaw)
		var (
			matchable bool
			err       error
		)
		// Literal numbers already have validated scalar spelling. Bind the
		// parser's bytes directly instead of boxing a query.Number per call.
		if operand.Kind == sqlast.OperandNumber {
			c.pointKeyRaw, matchable, err = appendBoundedPrimaryNumber(c.pointKeyRaw, byteview.Bytes(operand.Text), maxKeyBytes)
		} else if operand.Kind == sqlast.OperandParam &&
			operand.Ordinal < len(args) {
			if value, ok := args[operand.Ordinal].([]byte); ok {
				c.pointKeyRaw, matchable, err =
					appendBoundedPrimaryString(
						c.pointKeyRaw, value, maxKeyBytes,
					)
			} else {
				var scalar any
				scalar, err = operandValue(operand, args)
				if err == nil && scalar != nil {
					c.pointKeyRaw, matchable, err =
						appendBoundedPrimaryScalarKey(
							c.pointKeyRaw, scalar, maxKeyBytes,
						)
				}
			}
		} else {
			var scalar any
			scalar, err = operandValue(operand, args)
			if err == nil && scalar != nil {
				c.pointKeyRaw, matchable, err =
					appendBoundedPrimaryScalarKey(
						c.pointKeyRaw, scalar, maxKeyBytes,
					)
			}
		}
		if err != nil {
			return c.pointKeys, fmt.Errorf(
				"vibedb: primary key predicate: %w", err)
		}
		if !matchable {
			c.pointKeyRaw = c.pointKeyRaw[:start]
			if operand.Kind == sqlast.OperandParam {
				args[operand.Ordinal] = nil
			}
			continue
		}
		candidate := c.pointKeyRaw[start:]
		duplicate := false
		priorStart := 0
		for _, priorEnd := range c.pointKeyEnds {
			if bytes.Equal(c.pointKeyRaw[priorStart:priorEnd], candidate) {
				duplicate = true
				break
			}
			priorStart = priorEnd
		}
		if duplicate {
			c.pointKeyRaw = c.pointKeyRaw[:start]
			continue
		}
		c.pointKeyEnds = append(c.pointKeyEnds, len(c.pointKeyRaw))
	}

	start := 0
	for _, end := range c.pointKeyEnds {
		c.pointKeys = append(c.pointKeys,
			byteview.String(c.pointKeyRaw[start:end:end]))
		start = end
	}
	return c.pointKeys, nil
}

// primaryScalarKey is the one storage-key encoding used by both document
// derivation and point predicates. orderedkey's type tags keep strings, bools,
// and numbers disjoint, and its exact-decimal encoding makes 1, 1.0, and 1e0
// identify one row without a float64 conversion or a decode-after-encode pass.
func primaryScalarKey(value any) (string, error) {
	var scratch [128]byte
	key, err := appendPrimaryScalarKey(scratch[:0], value)
	if err != nil {
		return "", err
	}
	return string(key), nil
}

func boundedPrimaryScalarKey(
	value any,
	maxKeyBytes int,
) (string, bool, error) {
	var scratch [128]byte
	key, matchable, err := appendBoundedPrimaryScalarKey(
		scratch[:0], value, maxKeyBytes)
	if err != nil || !matchable {
		return "", matchable, err
	}
	return string(key), true, nil
}

// appendBoundedPrimaryScalarKey refuses a valid but unstoreable key before
// appending any bytes. Point predicates treat that value as an exact
// non-match; invalid values remain errors. The distinction prevents one legal
// multi-megabyte SQL parameter from permanently growing a pooled connection's
// point-key arena even though SQL tables admit only a tiny encoded key.
func appendBoundedPrimaryScalarKey(
	dst []byte,
	value any,
	maxKeyBytes int,
) ([]byte, bool, error) {
	switch value := value.(type) {
	case string:
		return appendBoundedPrimaryString(
			dst, byteview.Bytes(value), maxKeyBytes,
		)
	case []byte:
		return appendBoundedPrimaryString(dst, value, maxKeyBytes)
	case bool:
		if maxKeyBytes < 1 {
			return dst, false, nil
		}
		key, _ := orderedkey.AppendBool(dst, value, orderedkey.Ascending)
		return key, true, nil
	case *bool:
		if value == nil {
			return dst, false, errors.New("a primary key cannot be NULL")
		}
		if maxKeyBytes < 1 {
			return dst, false, nil
		}
		key, _ := orderedkey.AppendBool(dst, *value, orderedkey.Ascending)
		return key, true, nil
	case int:
		var text [32]byte
		return appendBoundedPrimaryNumber(
			dst, strconv.AppendInt(text[:0], int64(value), 10), maxKeyBytes)
	case int8:
		var text [32]byte
		return appendBoundedPrimaryNumber(
			dst, strconv.AppendInt(text[:0], int64(value), 10), maxKeyBytes)
	case int16:
		var text [32]byte
		return appendBoundedPrimaryNumber(
			dst, strconv.AppendInt(text[:0], int64(value), 10), maxKeyBytes)
	case int32:
		var text [32]byte
		return appendBoundedPrimaryNumber(
			dst, strconv.AppendInt(text[:0], int64(value), 10), maxKeyBytes)
	case int64:
		var text [32]byte
		return appendBoundedPrimaryNumber(
			dst, strconv.AppendInt(text[:0], value, 10), maxKeyBytes)
	case *int64:
		if value == nil {
			return dst, false, errors.New("a primary key cannot be NULL")
		}
		var text [32]byte
		return appendBoundedPrimaryNumber(
			dst, strconv.AppendInt(text[:0], *value, 10), maxKeyBytes)
	case uint:
		var text [32]byte
		return appendBoundedPrimaryNumber(
			dst, strconv.AppendUint(text[:0], uint64(value), 10), maxKeyBytes)
	case uint8:
		var text [32]byte
		return appendBoundedPrimaryNumber(
			dst, strconv.AppendUint(text[:0], uint64(value), 10), maxKeyBytes)
	case uint16:
		var text [32]byte
		return appendBoundedPrimaryNumber(
			dst, strconv.AppendUint(text[:0], uint64(value), 10), maxKeyBytes)
	case uint32:
		var text [32]byte
		return appendBoundedPrimaryNumber(
			dst, strconv.AppendUint(text[:0], uint64(value), 10), maxKeyBytes)
	case uint64:
		var text [32]byte
		return appendBoundedPrimaryNumber(
			dst, strconv.AppendUint(text[:0], value, 10), maxKeyBytes)
	case float32:
		var text [32]byte
		return appendBoundedPrimaryNumber(
			dst, strconv.AppendFloat(
				text[:0], float64(value), 'g', -1, 64,
			), maxKeyBytes)
	case float64:
		var text [32]byte
		return appendBoundedPrimaryNumber(
			dst, strconv.AppendFloat(text[:0], value, 'g', -1, 64),
			maxKeyBytes)
	case *float64:
		if value == nil {
			return dst, false, errors.New("a primary key cannot be NULL")
		}
		var text [32]byte
		return appendBoundedPrimaryNumber(
			dst, strconv.AppendFloat(text[:0], *value, 'g', -1, 64),
			maxKeyBytes)
	case query.Number:
		return appendBoundedPrimaryNumber(
			dst, byteview.Bytes(string(value)), maxKeyBytes)
	case vibejson.RawValue:
		spelling, ok := value.NumberBytes()
		if !ok {
			return dst, false, errors.New("a raw primary key must be a JSON number")
		}
		return appendBoundedPrimaryNumber(dst, spelling, maxKeyBytes)
	case *query.Number:
		if value == nil {
			return dst, false, errors.New("a primary key cannot be NULL")
		}
		return appendBoundedPrimaryNumber(
			dst, byteview.Bytes(string(*value)), maxKeyBytes)
	case *string:
		if value == nil {
			return dst, false, errors.New("a primary key cannot be NULL")
		}
		return appendBoundedPrimaryString(
			dst, byteview.Bytes(*value), maxKeyBytes)
	case nil:
		return dst, false, errors.New("a primary key cannot be NULL")
	default:
		return dst, false, fmt.Errorf(
			"%T is not a JSON string, number, or bool", value)
	}
}

func appendBoundedPrimaryString(
	dst, value []byte,
	maxKeyBytes int,
) ([]byte, bool, error) {
	size, ok := orderedkey.StringEncodedSize(value)
	if !ok {
		return dst, false, errors.New(
			"string primary key is not valid UTF-8")
	}
	if size > maxKeyBytes {
		return dst, false, nil
	}
	key, _ := orderedkey.AppendString(
		dst, value, orderedkey.Ascending)
	return key, true, nil
}

func appendBoundedPrimaryNumber(
	dst, number []byte,
	maxKeyBytes int,
) ([]byte, bool, error) {
	size, ok := orderedkey.NumberEncodedSize(number)
	if !ok {
		return dst, false, errors.New(
			"numeric primary key is not a valid JSON number")
	}
	if size > maxKeyBytes {
		return dst, false, nil
	}
	key, _ := orderedkey.AppendNumber(dst, number, orderedkey.Ascending)
	return key, true, nil
}

func appendPrimaryScalarKey(dst []byte, value any) ([]byte, error) {
	key, matchable, err := appendBoundedPrimaryScalarKey(
		dst, value, int(^uint(0)>>1))
	if err != nil {
		return dst, err
	}
	if !matchable {
		return dst, errors.New("primary key exceeds the platform size bound")
	}
	return key, nil
}
