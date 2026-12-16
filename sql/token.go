package sql

// tokenKind enumerates the lexemes. Keywords are not distinct kinds: a keyword
// is a tokIdent whose kw field resolved, so an unquoted identifier that happens
// to spell a keyword is still available as a field name wherever the grammar is
// unambiguous — which matters more here than in a schema'd SQL, because a JSON
// document is free to contain a key named "order" or "count".
type tokenKind uint8

const (
	tokEOF tokenKind = iota
	tokError
	tokIdent       // unquoted identifier; kw names its keyword, if any
	tokQuotedIdent // "..."; never a keyword, whatever it spells
	tokNumber      // JSON number grammar, kept as its exact source spelling
	tokString      // '...'
	tokParam       // ?
	tokStar        // *
	tokComma
	tokSemicolon
	tokLParen
	tokRParen
	tokLBracket
	tokRBracket
	tokLBrace // begins a raw JSON object in document/containment positions
	tokDot
	tokEq
	tokNe
	tokLt
	tokLe
	tokGt
	tokGe
	tokContains // @>
	tokMatch    // ==>, full-text match against a TINQL query
	tokPlus
	tokMinus
	tokSlash
	tokPercent
	tokConcat          // ||
	tokDoubleColon     // ::, PostgreSQL's left-chaining postfix cast operator
	tokJSONArrow       // ->, constant JSON path segment
	tokJSONText        // ->>, terminal JSON path segment returned as text
	tokRegexMatch      // ~
	tokRegexIMatch     // ~*
	tokRegexNotMatch   // !~
	tokRegexNotIMatch  // !~*
	tokJSONAnyKey      // ?|
	tokJSONAllKeys     // ?&
	tokContainedBy     // <@
	tokVecCosineDist   // <=>
	tokVecL2Dist       // <->
	tokVecInnerProduct // <#>
	tokOverlaps        // &&
	tokTSMatch         // @@
)

// A token is one lexeme. text is a slice of the source for identifiers,
// numbers, and the undecoded body of a quoted token; esc says whether that body
// contains a doubled quote and therefore still needs decoding.
//
// Holding the raw body plus a flag, rather than a decoded string, is what keeps
// the lexer allocation-free. The obvious spelling — build the decoded value in
// a strings.Builder as the string is scanned — costs one heap allocation per
// string literal in every statement, on a package whose whole point is to reach
// a zero-allocation steady state. Almost no literal contains a doubled quote,
// so almost no literal needs decoding at all, and the ones that do decode into
// the parser's shared scratch on their way into the arena.
type token struct {
	kind tokenKind
	kw   keyword
	esc  bool
	text string
	pos  int
}

// A keyword identifies a reserved word. Keywords are matched case-insensitively
// (SQL's rule); identifiers are not (see the package documentation — they are
// JSON keys, and JSON keys are case-sensitive).
type keyword uint8

const (
	kwNone keyword = iota
	kwAll
	kwAnalyze
	kwAnd
	kwAs
	kwAsc
	kwAvg
	kwBetween
	kwBy
	kwCase
	kwCast
	kwAlter
	kwCollate
	kwConflict
	kwCount
	kwCreate
	kwCross
	kwCumeDist
	kwCurrent
	kwDefault
	kwDenseRank
	kwDelete
	kwDesc
	kwDistinct
	kwDo
	kwDrop
	kwElse
	kwEnd
	kwEscape
	kwExcept
	kwExclude
	kwExplain
	kwExists
	kwFalse
	kwFetch
	kwFirst
	kwFirstValue
	kwFollowing
	kwFrom
	kwFull
	kwGroup
	kwGroups
	kwHaving
	kwIf
	kwIlike
	kwIn
	kwIndex
	kwInner
	kwInsert
	kwIntersect
	kwInto
	kwIs
	kwJoin
	kwKey
	kwLast
	kwLastValue
	kwLateral
	kwLag
	kwLeft
	kwLead
	kwLike
	kwLimit
	kwMaterialized
	kwMax
	kwMerge
	kwMin
	kwMissing
	kwNatural
	kwNot
	kwNthValue
	kwNtile
	kwNo
	kwNull
	kwNulls
	kwNothing
	kwOffset
	kwOn
	kwOr
	kwOrder
	kwOthers
	kwOuter
	kwOver
	kwPartition
	kwPercentRank
	kwPrimary
	kwPreceding
	kwRange
	kwRank
	kwReplace
	kwRecursive
	kwRelease
	kwReturning
	kwRight
	kwRollback
	kwRow
	kwRows
	kwRowNumber
	kwSavepoint
	kwSelect
	kwSet
	kwSimilar
	kwSum
	kwTable
	kwThen
	kwTies
	kwTo
	kwTruncate
	kwTrue
	kwUnion
	kwUnbounded
	kwUnique
	kwUpdate
	kwUsing
	kwValues
	kwWhen
	kwWhere
	kwView
	kwWindow
	kwWith
	// kwScore is appended last so the existing keyword numbering — and any
	// diagnostic that prints it — never shifts.
	kwScore
)

const maxKeywordLen = 12 // MATERIALIZED

// The table indexes immutable spellings by token. Bucket heads and links
// contain only keyword IDs. Hashing touches three bytes regardless of key
// length, and a collision always requires an exact ASCII-folded comparison.
var keywordText = [...]string{
	kwAll:          "ALL",
	kwAnalyze:      "ANALYZE",
	kwAnd:          "AND",
	kwAs:           "AS",
	kwAsc:          "ASC",
	kwAvg:          "AVG",
	kwBetween:      "BETWEEN",
	kwBy:           "BY",
	kwCase:         "CASE",
	kwCast:         "CAST",
	kwAlter:        "ALTER",
	kwCollate:      "COLLATE",
	kwConflict:     "CONFLICT",
	kwCount:        "COUNT",
	kwCreate:       "CREATE",
	kwCross:        "CROSS",
	kwCumeDist:     "CUME_DIST",
	kwCurrent:      "CURRENT",
	kwDefault:      "DEFAULT",
	kwDenseRank:    "DENSE_RANK",
	kwDelete:       "DELETE",
	kwDesc:         "DESC",
	kwDistinct:     "DISTINCT",
	kwDo:           "DO",
	kwDrop:         "DROP",
	kwElse:         "ELSE",
	kwEnd:          "END",
	kwEscape:       "ESCAPE",
	kwExcept:       "EXCEPT",
	kwExclude:      "EXCLUDE",
	kwExplain:      "EXPLAIN",
	kwExists:       "EXISTS",
	kwFalse:        "FALSE",
	kwFetch:        "FETCH",
	kwFirst:        "FIRST",
	kwFirstValue:   "FIRST_VALUE",
	kwFollowing:    "FOLLOWING",
	kwFrom:         "FROM",
	kwFull:         "FULL",
	kwGroup:        "GROUP",
	kwGroups:       "GROUPS",
	kwHaving:       "HAVING",
	kwIf:           "IF",
	kwIlike:        "ILIKE",
	kwIn:           "IN",
	kwIndex:        "INDEX",
	kwInner:        "INNER",
	kwInsert:       "INSERT",
	kwIntersect:    "INTERSECT",
	kwInto:         "INTO",
	kwIs:           "IS",
	kwJoin:         "JOIN",
	kwKey:          "KEY",
	kwLast:         "LAST",
	kwLastValue:    "LAST_VALUE",
	kwLateral:      "LATERAL",
	kwLag:          "LAG",
	kwLeft:         "LEFT",
	kwLead:         "LEAD",
	kwLike:         "LIKE",
	kwLimit:        "LIMIT",
	kwMaterialized: "MATERIALIZED",
	kwMax:          "MAX",
	kwMerge:        "MERGE",
	kwMin:          "MIN",
	kwMissing:      "MISSING",
	kwNatural:      "NATURAL",
	kwNot:          "NOT",
	kwNthValue:     "NTH_VALUE",
	kwNtile:        "NTILE",
	kwNo:           "NO",
	kwNull:         "NULL",
	kwNulls:        "NULLS",
	kwNothing:      "NOTHING",
	kwOffset:       "OFFSET",
	kwOn:           "ON",
	kwOr:           "OR",
	kwOrder:        "ORDER",
	kwOthers:       "OTHERS",
	kwOuter:        "OUTER",
	kwOver:         "OVER",
	kwPartition:    "PARTITION",
	kwPercentRank:  "PERCENT_RANK",
	kwPrimary:      "PRIMARY",
	kwPreceding:    "PRECEDING",
	kwRange:        "RANGE",
	kwRank:         "RANK",
	kwReplace:      "REPLACE",
	kwRecursive:    "RECURSIVE",
	kwRelease:      "RELEASE",
	kwReturning:    "RETURNING",
	kwRight:        "RIGHT",
	kwRollback:     "ROLLBACK",
	kwRow:          "ROW",
	kwRows:         "ROWS",
	kwRowNumber:    "ROW_NUMBER",
	kwSavepoint:    "SAVEPOINT",
	kwScore:        "SCORE",
	kwSelect:       "SELECT",
	kwSet:          "SET",
	kwSimilar:      "SIMILAR",
	kwSum:          "SUM",
	kwTable:        "TABLE",
	kwThen:         "THEN",
	kwTies:         "TIES",
	kwTo:           "TO",
	kwTruncate:     "TRUNCATE",
	kwTrue:         "TRUE",
	kwUnion:        "UNION",
	kwUnbounded:    "UNBOUNDED",
	kwUnique:       "UNIQUE",
	kwUpdate:       "UPDATE",
	kwUsing:        "USING",
	kwValues:       "VALUES",
	kwWhen:         "WHEN",
	kwWhere:        "WHERE",
	kwView:         "VIEW",
	kwWindow:       "WINDOW",
	kwWith:         "WITH",
}

type keywordIndex struct {
	head [256]keyword
	next [len(keywordText)]keyword
}

var keywords = func() keywordIndex {
	var index keywordIndex
	for i := 1; i < len(keywordText); i++ {
		bucket := keywordBucket(keywordText[i])
		index.next[i] = index.head[bucket]
		index.head[bucket] = keyword(i)
	}
	return index
}()

func keywordBucket(s string) byte {
	return byte(len(s))*31 + (s[0]|0x20)*17 + (s[1]|0x20)*7 + (s[len(s)-1] | 0x20)
}

func keywordOf(s string) keyword {
	if len(s) < 2 || len(s) > maxKeywordLen {
		return kwNone
	}
	for kw := keywords.head[keywordBucket(s)]; kw != kwNone; kw = keywords.next[kw] {
		if equalFoldASCII(s, keywordText[kw]) {
			return kw
		}
	}
	return kwNone
}

// reserved reports whether kw may not name a field or a table unless it
// is quoted.
//
// The split between reserved and non-reserved words is SQL's, and it is worth
// keeping here even though a schemaless store makes unquoted keywords more
// tempting: JSON documents really do have keys called "order" and "from", and
// admitting all of them unquoted is the obvious accommodation. It is the wrong
// one. A clause keyword that can also start a path makes the commonest typo in
// SQL — a stray comma before FROM — parse as a column list ending in a field
// named FROM, and the error then surfaces two tokens later pointing at the
// table name. Reserving the words the grammar itself uses keeps the error where
// the mistake is, and `"order"` remains available for the field.
//
// The aggregate names are deliberately not reserved. They are only calls when a
// '(' follows, so `SELECT count FROM t` is unambiguous, and a document with a
// field called "count" is not exotic. MISSING is not reserved either: it is
// this dialect's own addition, and reserving a word SQL does not would surprise
// an author who has never seen it.
//
// CONFLICT, DEFAULT, DO, NOTHING, RETURNING, and the three refused statement kinds MERGE,
// REPLACE, and TRUNCATE are not reserved either, and the rule above says why.
// Reserving a word costs every document that has a field of that name, and
// these buy nothing in return: each is matched positionally, where a clause
// keyword is the only thing that could appear, so leaving them nameable cannot
// make any statement ambiguous. INTO and SET are the opposite case and are
// reserved: they are clause keywords of the grammar itself, in the position a
// path could also start, which is exactly where an unreserved word turns a
// missing comma into a misparse two tokens later.
func reserved(kw keyword) bool {
	switch kw {
	case kwNone,
		kwCount, kwSum, kwAvg, kwMin, kwMax, kwScore,
		kwCumeDist, kwDenseRank, kwFirstValue, kwLag, kwLastValue,
		kwLead, kwNthValue, kwNtile, kwPercentRank, kwRank, kwRowNumber,
		kwMissing, kwNulls, kwFirst, kwLast, kwEscape,
		kwConflict, kwDefault, kwDo, kwNothing, kwReturning, kwMerge, kwReplace, kwTruncate,
		kwAlter, kwCreate, kwDrop, kwIf, kwIndex, kwKey, kwPrimary, kwTable,
		kwUnique, kwView,
		kwSavepoint, kwRelease, kwRollback, kwTo:
		return false
	}
	return true
}

// aggregateOf maps the aggregate keywords to their AggKind. A keyword is an
// aggregate call only when a '(' follows it, so this answering non-zero is a
// necessary but not sufficient condition; see parseResultColumn.
func aggregateOf(kw keyword) (AggKind, bool) {
	switch kw {
	case kwCount:
		return AggCount, true
	case kwSum:
		return AggSum, true
	case kwAvg:
		return AggAvg, true
	case kwMin:
		return AggMin, true
	case kwMax:
		return AggMax, true
	}
	return AggNone, false
}
