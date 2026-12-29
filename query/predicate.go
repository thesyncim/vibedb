package query

import (
	"fmt"
	"math"
	"strconv"

	"github.com/thesyncim/vibedb/internal/filterterm"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/x/byteview"
)

// An Op is a scalar comparison operator for Cmp.
type Op = filterterm.Op

const (
	Eq = filterterm.Eq // =
	Ne = filterterm.Ne // !=
	Lt = filterterm.Lt // <
	Le = filterterm.Le // <=
	Gt = filterterm.Gt // >
	Ge = filterterm.Ge // >=
)

// A Predicate is a WHERE condition: a leaf comparison, containment, existence,
// or null test, or a boolean combination of predicates. Predicates are plain
// values built by the constructors below; they compile with the query. The
// zero Predicate is not a valid condition — build one with a constructor.
type Predicate struct {
	kind predKind
	sem  semanticOrder
	// slot occupies padding that already preceded path. Internal leaves use it
	// for a late-binding slot or, before compilation, a positioned diagnostic;
	// ordinary builder predicates keep both their size and their hot behavior.
	slot        int32
	path        string
	op          Op
	value       any    // Cmp literal, inferred at compile
	json        string // Contains needle; predCmpPath right path
	pattern     string // LIKE pattern
	insensitive bool   // ILIKE uses Unicode simple case folding
	values      []any  // In alternatives, inferred at compile
	kids        []Predicate
}

type predKind uint8

const (
	predCmp predKind = iota
	predContains
	predExists
	predIsNull
	predAnd
	predOr
	predNot
	predIn
	// predInBound is a membership whose alternatives are not known when the
	// plan compiles: a join's inner side has to run before anyone can say what
	// the outer path must match. The node carries a slot instead of literals,
	// and the executor fills that slot before the scan starts. It is a separate
	// kind rather than a flag on predIn so the compile-time membership keeps
	// exactly the code it has today — no extra load, no extra branch — on the
	// path that already had its set.
	predInBound
	// predAntiBound is the explicitly two-valued anti-semi counterpart used by
	// decorrelated NOT EXISTS. It is not represented as predNot(predInBound):
	// NULL/missing outer keys have no partner and therefore match the anti leaf,
	// independent of SQL predicate-negation rewrites around ordinary leaves.
	predAntiBound
	// predCmpBound compares one extracted local column with one immutable scalar
	// slot supplied by the executing statement. predCorrelationKnown is its
	// column-free SQL three-valued-logic guard.
	predCmpBound
	predCorrelationKnown
	// predMarkBound is a grouped correlated predicate-subquery probe. Its slot
	// addresses an immutable execution binding; hidden predMarkRef children
	// advertise every driving column the probe reads without widening this
	// package's hot predicate or scalar layouts.
	predMarkBound
	predMarkRef
	// predLike matches a string column against a SQL LIKE pattern.
	predLike
	// predRegex matches a string column against a compiled RE2 regular expression
	// (~, ~*, !~, !~*, and SIMILAR TO). Compiled once at prepare time.
	predRegex
	// predJSONExists tests PostgreSQL JSONB key existence (?, ?|, ?&) directly
	// on the vibejson tape with zero per-row allocation.
	predJSONExists
	// predArrayQuant tests PostgreSQL Value <op> ANY(arr) / Value <op> ALL(arr)
	// directly on the vibejson tape with zero per-row allocation.
	predArrayQuant
	// predIsString is an internal SQL three-valued-logic guard for LIKE. It is
	// not exported because the builder surface has no general JSON type tests.
	predIsString
	// predCmpPath is SQL's comparison between two extracted columns. It stays
	// separate from predCmp so the literal comparison's optimized scan, probes,
	// and object layout remain unchanged.
	predCmpPath
	// predCmpPathBound is the correlated form of predCmpPath: one local path is
	// compared with one immutable outer scalar slot. It is deliberately not
	// predCmpBound. A schemaless local table may contain a live value whose
	// SQL domain disagrees with the slot, and a scalar index would prune that row
	// before the runtime can report PostgreSQL's undefined operator. Keeping a
	// distinct kind makes every existing candidate and direct-answer switch fail
	// closed to a full recheck unless a future schema proof explicitly lowers to
	// the proven-domain predCmpBound lane.
	predCmpPathBound
	// predSQLInBound is the SQL-authored legacy JOIN leaf. Keeping it distinct
	// from predInBound makes PostgreSQL domain validation opt-in at compile time:
	// builder joins retain their existing hot match loop and total JSON order,
	// while candidate planners that do not know this kind fail closed to a full
	// scan and cannot prune a row that must raise 42883.
	predSQLInBound
	// predSQLAntiBound is the NOT EXISTS twin. It must not reuse predAntiBound:
	// a live undefined equality operator aborts the statement before existential
	// negation can turn an ordinary non-match into TRUE.
	predSQLAntiBound
	// predMatch is SQL's Path ==> TINQL full-text predicate. The left column
	// holds the row's text and the right side is one TINQL query, parsed per
	// execution against the tin index covering the path: expansions resolve
	// against that index's dictionary, so parsing cannot happen at compile
	// time. It stays a separate kind rather than a flag on predLike so the
	// LIKE fast paths keep exactly the code they have today.
	predMatch
)

func comparePaths(left string, op Op, right string, operatorPos int) Predicate {
	return Predicate{
		kind: predCmpPath, slot: int32(operatorPos), path: left, op: op,
		json: right,
	}
}

// boundPathComparison is cold lowering provenance for a local-to-outer SQL
// path comparison. Execution uses the normalized local-left operator, while
// diagnostics retain the author's operand order and operator spelling. It is
// carried through Predicate.value and then packed into compiledPredicate.lit,
// so neither of the hot predicate structs grows.
type boundPathComparison struct {
	operatorPos int
	authoredOp  Op
	reversed    bool
}

func compareBoundPath(
	local string,
	op Op,
	slot int,
	comparison *boundPathComparison,
) Predicate {
	return Predicate{
		kind: predCmpPathBound, path: local, op: op, slot: int32(slot),
		value: comparison,
	}
}

// Cmp compares the value at path against a typed literal. The literal's Go
// type fixes the comparison type: bool, string, any signed or unsigned
// integer, or float32/float64. Comparison is within type — numbers by exact
// decimal value, strings by content, bools by value — with a defined
// cross-type order (null < bool < number < string); a null or absent value
// never satisfies a comparison (test it with IsNull or Exists). An unsupported
// literal type is reported when the query compiles.
func Cmp(path string, op Op, value any) Predicate {
	return Predicate{kind: predCmp, path: path, op: op, value: value}
}

// In tests whether the value at path equals any of the given literals, the
// membership form of [Cmp] with [Eq]. Each literal follows Cmp's typing rules,
// and a null or absent value satisfies no alternative (test it with IsNull).
// In with no values matches nothing.
//
// In is not sugar for a disjunction of equalities. The alternatives are sorted
// and deduplicated once at compile time, so the per-row test is a binary search
// rather than one comparison per alternative — the difference between O(log n)
// and O(n) work on every row of a scan, and on every candidate an index probe
// hands back for exact recheck.
func In(path string, values ...any) Predicate {
	return Predicate{kind: predIn, path: path, values: values}
}

// Like tests whether the string at path matches a SQL LIKE pattern. '%' matches
// any sequence, '_' matches one Unicode code point, and backslash escapes the
// following pattern character. Non-string, null, and absent values do not
// match. Use ILike for case-insensitive matching.
func Like(path, pattern string) Predicate {
	return Predicate{kind: predLike, path: path, pattern: pattern}
}

// ILike is Like with Unicode simple case folding for literal pattern
// characters. Wildcards and escapes retain the same meaning as Like.
func ILike(path, pattern string) Predicate {
	return Predicate{kind: predLike, path: path, pattern: pattern, insensitive: true}
}

// Regex tests whether the string at path matches a POSIX/RE2 regular expression.
func Regex(path, pattern string) Predicate {
	return Predicate{kind: predRegex, path: path, pattern: pattern}
}

// IRegex is Regex with case-insensitive matching (~*).
func IRegex(path, pattern string) Predicate {
	return Predicate{kind: predRegex, path: path, pattern: pattern, insensitive: true}
}

// JSONExists tests PostgreSQL JSONB key existence (?, ?|, ?&).
func JSONExists(path string, allKeys bool, keys ...any) Predicate {
	return Predicate{kind: predJSONExists, path: path, insensitive: allKeys, values: keys}
}

// ArrayQuant tests PostgreSQL value <op> ANY(path) / ALL(path).
func ArrayQuant(path string, op Op, isAll bool, value any) Predicate {
	return Predicate{kind: predArrayQuant, path: path, op: op, insensitive: isAll, value: value}
}

// Match tests whether the string at path satisfies a TINQL full-text query,
// the builder form of SQL's Path ==> 'query'. Non-string, null, and absent
// values do not match. Execution requires a tin index over path and parses
// the query against it once per execution, so a prepared Match works against
// every snapshot while expansions stay pinned to the snapshot being scanned.
func Match(path, tinql string) Predicate {
	return Predicate{kind: predMatch, path: path, pattern: tinql}
}

func isString(path string) Predicate {
	return Predicate{kind: predIsString, path: path}
}

// Contains tests PostgreSQL jsonb containment (@>): whether the value at path
// contains jsonLiteral, which must be one JSON document. It compiles to the
// core's RawContains, whose exact-decimal number comparison and structural
// semantics this inherits. An absent value contains nothing.
func Contains(path, jsonLiteral string) Predicate {
	return Predicate{kind: predContains, path: path, json: jsonLiteral}
}

// Exists tests whether path is present in the document, whatever its value —
// including an explicit null. An absent path is not present.
func Exists(path string) Predicate {
	return Predicate{kind: predExists, path: path}
}

// IsNull tests whether the value at path is null or the path is absent, the
// two the query treats as one.
func IsNull(path string) Predicate {
	return Predicate{kind: predIsNull, path: path}
}

// And is the conjunction of its operands; with no operands it is always true.
func And(preds ...Predicate) Predicate {
	return Predicate{kind: predAnd, kids: preds}
}

// Or is the disjunction of its operands; with no operands it is always false.
func Or(preds ...Predicate) Predicate {
	return Predicate{kind: predOr, kids: preds}
}

// Not is the negation of pred.
func Not(pred Predicate) Predicate {
	return Predicate{kind: predNot, kids: []Predicate{pred}}
}

// A literal is a typed WHERE constant, resolved from Cmp's value at compile.
type literal struct {
	kind  scalarKind
	bval  bool
	num   []byte
	isInt bool
	ival  int64
	sval  string
}

// makeLiteral infers a typed literal from a Go value. Integers keep an exact
// int64 fast path; a uint64 beyond int64 and every float keep an exact decimal
// spelling instead, so comparison never rounds. The spelling is copied into
// c's text arena, so it lives exactly as long as the plan that compares
// against it.
//
// *Number and *string are accepted alongside their value spellings because
// converting a string-shaped value to an any copies its header onto the heap,
// one allocation per literal on a path whose whole contract is to have none,
// while a pointer-shaped value needs no box at all. SQL lowering hands the
// arena's own pointer across; a caller writing Cmp by hand naturally uses the
// value spellings.
func (c *compiler) makeLiteral(value any) (literal, error) {
	switch v := value.(type) {
	case bool:
		return literal{kind: kindBool, bval: v}, nil
	case *bool:
		if v == nil {
			return literal{}, fmt.Errorf("query: nil *bool literal")
		}
		return literal{kind: kindBool, bval: *v}, nil
	case string:
		return literal{kind: kindString, sval: v}, nil
	case *string:
		if v == nil {
			return literal{}, fmt.Errorf("query: nil *string literal")
		}
		return literal{kind: kindString, sval: *v}, nil
	case Number:
		return c.numberLiteral(v)
	case vibejson.RawValue:
		raw, ok := v.NumberBytes()
		if !ok {
			return literal{}, fmt.Errorf("query: raw literal is not a JSON number")
		}
		return c.numberLiteral(Number(byteview.String(raw)))
	case *Number:
		if v == nil {
			return literal{}, fmt.Errorf("query: nil *query.Number literal")
		}
		return c.numberLiteral(*v)
	case int:
		return c.intLiteral(int64(v)), nil
	case int8:
		return c.intLiteral(int64(v)), nil
	case int16:
		return c.intLiteral(int64(v)), nil
	case int32:
		return c.intLiteral(int64(v)), nil
	case int64:
		return c.intLiteral(v), nil
	case *int64:
		if v == nil {
			return literal{}, fmt.Errorf("query: nil *int64 literal")
		}
		return c.intLiteral(*v), nil
	case uint:
		return c.uintLiteral(uint64(v)), nil
	case uint8:
		return c.intLiteral(int64(v)), nil
	case uint16:
		return c.intLiteral(int64(v)), nil
	case uint32:
		return c.intLiteral(int64(v)), nil
	case uint64:
		return c.uintLiteral(v), nil
	case float32:
		f := float64(v)
		if math.IsNaN(f) || math.IsInf(f, 0) {
			return literal{}, fmt.Errorf("query: non-finite numeric literal %v", v)
		}
		return c.floatLiteral(f), nil
	case float64:
		if math.IsNaN(v) || math.IsInf(v, 0) {
			return literal{}, fmt.Errorf("query: non-finite numeric literal %v", v)
		}
		return c.floatLiteral(v), nil
	case *float64:
		if v == nil {
			return literal{}, fmt.Errorf("query: nil *float64 literal")
		}
		if math.IsNaN(*v) || math.IsInf(*v, 0) {
			return literal{}, fmt.Errorf("query: non-finite numeric literal %v", *v)
		}
		return c.floatLiteral(*v), nil
	default:
		return literal{}, fmt.Errorf("query: unsupported literal type %T", value)
	}
}

// numberLiteral types an exact decimal spelling from SQL or a bound value.
// The int64 fast path is taken when the spelling denotes one, so a membership
// over ordinary integer keys compares by integer rather than by digits.
func (c *compiler) numberLiteral(v Number) (literal, error) {
	if err := v.validate(); err != nil {
		return literal{}, fmt.Errorf("query: literal: %w", err)
	}
	if i, ok := int64Spelling(string(v)); ok {
		return c.intLiteral(i), nil
	}
	return literal{kind: kindNumber, num: c.bytes(byteview.Bytes(string(v)))}, nil
}

// int64Spelling reads a plain decimal integer, reporting false for a fraction,
// an exponent, or a magnitude past int64.
//
// It does not call strconv.ParseInt, whose failure path builds a
// *strconv.NumError holding a copy of the input: two heap allocations spent on
// every non-integer literal in every compile, to describe a rejection the
// caller immediately discards for the exact-decimal path.
func int64Spelling(text string) (int64, bool) {
	negative := false
	if len(text) > 0 && text[0] == '-' {
		negative = true
		text = text[1:]
	}
	// Nineteen digits is the widest run that cannot overflow the uint64
	// accumulator, so the loop needs no per-digit overflow check.
	if len(text) == 0 || len(text) > 19 {
		return 0, false
	}
	var magnitude uint64
	for i := 0; i < len(text); i++ {
		c := text[i]
		if c < '0' || c > '9' {
			return 0, false
		}
		magnitude = magnitude*10 + uint64(c-'0')
	}
	if negative {
		// Written as a uint64 bound because the int64 minimum has no positive
		// counterpart to compare against; the conversion below wraps onto it
		// exactly, which is the answer wanted.
		if magnitude > 1<<63 {
			return 0, false
		}
		return -int64(magnitude), true
	}
	if magnitude > math.MaxInt64 {
		return 0, false
	}
	return int64(magnitude), true
}

func (c *compiler) intLiteral(i int64) literal {
	buf := strconv.AppendInt(c.tmp[:0], i, 10)
	c.tmp = buf
	return literal{kind: kindNumber, num: c.bytes(buf), isInt: true, ival: i}
}

func (c *compiler) uintLiteral(u uint64) literal {
	if u <= math.MaxInt64 {
		return c.intLiteral(int64(u))
	}
	buf := strconv.AppendUint(c.tmp[:0], u, 10)
	c.tmp = buf
	return literal{kind: kindNumber, num: c.bytes(buf)}
}

func (c *compiler) floatLiteral(f float64) literal {
	buf := strconv.AppendFloat(c.tmp[:0], f, 'g', -1, 64)
	c.tmp = buf
	return literal{kind: kindNumber, num: c.bytes(buf)}
}
