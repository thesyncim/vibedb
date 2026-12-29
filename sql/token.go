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
	tokLShift          // <<
	tokRShift          // >>
	tokBitAnd          // &
	tokBitOr           // |
	tokBitXor          // #
)

// A token is one lexeme. text is a slice of the source for identifiers,
// numbers, and the undecoded body of a quoted token; esc says whether that body
// contains a doubled quote and therefore still needs decoding.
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

// keywordText indexes immutable uppercase keyword spellings by token ID.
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

var kwHash [256]keyword

func foldHash(s string) uint32 {
	n := len(s)
	h := (uint32(n) * 0x9e3779b1) ^
		(uint32(s[0]|0x20) * 0x85ebca6b) ^
		(uint32(s[n-1]|0x20) * 0xc2b2ae35) ^
		(uint32(s[n>>1]|0x20) * 0x27d4eb2f)
	return h ^ (h >> 16)
}

func init() {
	for kw := kwNone + 1; int(kw) < len(keywordText); kw++ {
		word := keywordText[kw]
		if word == "" {
			continue
		}
		for i := uint8(foldHash(word)); ; i++ {
			if kwHash[i] == kwNone {
				kwHash[i] = kw
				break
			}
		}
	}
}

func keywordOf(s string) keyword {
	if len(s) < 2 || len(s) > 12 {
		return kwNone
	}
	for i := uint8(foldHash(s)); ; i++ {
		kw := kwHash[i]
		if kw == kwNone {
			return kwNone
		}
		if equalFoldASCII(s, keywordText[kw]) {
			return kw
		}
	}
}

// reserved reports whether kw may not name a field or a table unless it
// is quoted.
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
