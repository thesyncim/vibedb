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

func keywordOf(s string) keyword {
	switch len(s) {
	case 2:
		switch (uint16(s[0]) | uint16(s[1])<<8) | 0x2020 {
		case 0x7361: // as
			return kwAs
		case 0x7962: // by
			return kwBy
		case 0x6f64: // do
			return kwDo
		case 0x6669: // if
			return kwIf
		case 0x6e69: // in
			return kwIn
		case 0x7369: // is
			return kwIs
		case 0x6f6e: // no
			return kwNo
		case 0x6e6f: // on
			return kwOn
		case 0x726f: // or
			return kwOr
		case 0x6f74: // to
			return kwTo
		}
	case 3:
		switch (uint32(s[0]) | uint32(s[1])<<8 | uint32(s[2])<<16) | 0x00202020 {
		case 0x6c6c61: // all
			return kwAll
		case 0x646e61: // and
			return kwAnd
		case 0x637361: // asc
			return kwAsc
		case 0x677661: // avg
			return kwAvg
		case 0x646e65: // end
			return kwEnd
		case 0x79656b: // key
			return kwKey
		case 0x67616c: // lag
			return kwLag
		case 0x78616d: // max
			return kwMax
		case 0x6e696d: // min
			return kwMin
		case 0x746f6e: // not
			return kwNot
		case 0x776f72: // row
			return kwRow
		case 0x746573: // set
			return kwSet
		case 0x6d7573: // sum
			return kwSum
		}
	case 4:
		switch (uint32(s[0]) | uint32(s[1])<<8 | uint32(s[2])<<16 | uint32(s[3])<<24) | 0x20202020 {
		case 0x65736163: // case
			return kwCase
		case 0x74736163: // cast
			return kwCast
		case 0x63736564: // desc
			return kwDesc
		case 0x706f7264: // drop
			return kwDrop
		case 0x65736c65: // else
			return kwElse
		case 0x6d6f7266: // from
			return kwFrom
		case 0x6c6c7566: // full
			return kwFull
		case 0x6f746e69: // into
			return kwInto
		case 0x6e696f6a: // join
			return kwJoin
		case 0x7473616c: // last
			return kwLast
		case 0x6461656c: // lead
			return kwLead
		case 0x7466656c: // left
			return kwLeft
		case 0x656b696c: // like
			return kwLike
		case 0x6c6c756e: // null
			return kwNull
		case 0x7265766f: // over
			return kwOver
		case 0x6b6e6172: // rank
			return kwRank
		case 0x73776f72: // rows
			return kwRows
		case 0x6e656874: // then
			return kwThen
		case 0x73656974: // ties
			return kwTies
		case 0x65757274: // true
			return kwTrue
		case 0x77656976: // view
			return kwView
		case 0x6e656877: // when
			return kwWhen
		case 0x68746977: // with
			return kwWith
		}
	case 5:
		w := (uint32(s[0]) | uint32(s[1])<<8 | uint32(s[2])<<16 | uint32(s[3])<<24) | 0x20202020
		c := s[4] | 0x20
		switch w {
		case 0x65746c61:
			if c == 'r' {
				return kwAlter
			}
		case 0x6e756f63:
			if c == 't' {
				return kwCount
			}
		case 0x736f7263:
			if c == 's' {
				return kwCross
			}
		case 0x736c6166:
			if c == 'e' {
				return kwFalse
			}
		case 0x63746566:
			if c == 'h' {
				return kwFetch
			}
		case 0x73726966:
			if c == 't' {
				return kwFirst
			}
		case 0x756f7267:
			if c == 'p' {
				return kwGroup
			}
		case 0x6b696c69:
			if c == 'e' {
				return kwIlike
			}
		case 0x65646e69:
			if c == 'x' {
				return kwIndex
			}
		case 0x656e6e69:
			if c == 'r' {
				return kwInner
			}
		case 0x696d696c:
			if c == 't' {
				return kwLimit
			}
		case 0x6772656d:
			if c == 'e' {
				return kwMerge
			}
		case 0x6c69746e:
			if c == 'e' {
				return kwNtile
			}
		case 0x6c6c756e:
			if c == 's' {
				return kwNulls
			}
		case 0x6564726f:
			if c == 'r' {
				return kwOrder
			}
		case 0x6574756f:
			if c == 'r' {
				return kwOuter
			}
		case 0x676e6172:
			if c == 'e' {
				return kwRange
			}
		case 0x68676972:
			if c == 't' {
				return kwRight
			}
		case 0x726f6373:
			if c == 'e' {
				return kwScore
			}
		case 0x6c626174:
			if c == 'e' {
				return kwTable
			}
		case 0x6f696e75:
			if c == 'n' {
				return kwUnion
			}
		case 0x6e697375:
			if c == 'g' {
				return kwUsing
			}
		case 0x72656877:
			if c == 'e' {
				return kwWhere
			}
		}
	case 6:
		w := (uint32(s[0]) | uint32(s[1])<<8 | uint32(s[2])<<16 | uint32(s[3])<<24) | 0x20202020
		t := (uint16(s[4]) | uint16(s[5])<<8) | 0x2020
		switch w {
		case 0x61657263:
			if t == 0x6574 {
				return kwCreate
			} // create
		case 0x656c6564:
			if t == 0x6574 {
				return kwDelete
			} // delete
		case 0x61637365:
			if t == 0x6570 {
				return kwEscape
			} // escape
		case 0x65637865:
			if t == 0x7470 {
				return kwExcept
			} // except
		case 0x73697865:
			if t == 0x7374 {
				return kwExists
			} // exists
		case 0x756f7267:
			if t == 0x7370 {
				return kwGroups
			} // groups
		case 0x69766168:
			if t == 0x676e {
				return kwHaving
			} // having
		case 0x65736e69:
			if t == 0x7472 {
				return kwInsert
			} // insert
		case 0x7366666f:
			if t == 0x7465 {
				return kwOffset
			} // offset
		case 0x6568746f:
			if t == 0x7372 {
				return kwOthers
			} // others
		case 0x656c6573:
			if t == 0x7463 {
				return kwSelect
			} // select
		case 0x71696e75:
			if t == 0x6575 {
				return kwUnique
			} // unique
		case 0x61647075:
			if t == 0x6574 {
				return kwUpdate
			} // update
		case 0x756c6176:
			if t == 0x7365 {
				return kwValues
			} // values
		case 0x646e6977:
			if t == 0x776f {
				return kwWindow
			} // window
		}
	case 7:
		w := (uint32(s[0]) | uint32(s[1])<<8 | uint32(s[2])<<16 | uint32(s[3])<<24) | 0x20202020
		t := (uint32(s[4]) | uint32(s[5])<<8 | uint32(s[6])<<16) | 0x00202020
		switch w {
		case 0x6c616e61:
			if t == 0x657a79 {
				return kwAnalyze
			} // analyze
		case 0x77746562:
			if t == 0x6e6565 {
				return kwBetween
			} // between
		case 0x6c6c6f63:
			if t == 0x657461 {
				return kwCollate
			} // collate
		case 0x72727563:
			if t == 0x746e65 {
				return kwCurrent
			} // current
		case 0x61666564:
			if t == 0x746c75 {
				return kwDefault
			} // default
		case 0x6c637865:
			if t == 0x656475 {
				return kwExclude
			} // exclude
		case 0x6c707865:
			if t == 0x6e6961 {
				return kwExplain
			} // explain
		case 0x6574616c:
			if t == 0x6c6172 {
				return kwLateral
			} // lateral
		case 0x7373696d:
			if t == 0x676e69 {
				return kwMissing
			} // missing
		case 0x7574616e:
			if t == 0x6c6172 {
				return kwNatural
			} // natural
		case 0x68746f6e:
			if t == 0x676e69 {
				return kwNothing
			} // nothing
		case 0x6d697270:
			if t == 0x797261 {
				return kwPrimary
			} // primary
		case 0x656c6572:
			if t == 0x657361 {
				return kwRelease
			} // release
		case 0x6c706572:
			if t == 0x656361 {
				return kwReplace
			} // replace
		case 0x696d6973:
			if t == 0x72616c {
				return kwSimilar
			} // similar
		}
	case 8:
		w := (uint64(s[0]) | uint64(s[1])<<8 | uint64(s[2])<<16 | uint64(s[3])<<24 | uint64(s[4])<<32 | uint64(s[5])<<40 | uint64(s[6])<<48 | uint64(s[7])<<56) | 0x2020202020202020
		switch w {
		case 0x7463696c666e6f63: // conflict
			return kwConflict
		case 0x74636e6974736964: // distinct
			return kwDistinct
		case 0x6b6361626c6c6f72: // rollback
			return kwRollback
		case 0x657461636e757274: // truncate
			return kwTruncate
		}
	case 9:
		w := (uint64(s[0]) | uint64(s[1])<<8 | uint64(s[2])<<16 | uint64(s[3])<<24 | uint64(s[4])<<32 | uint64(s[5])<<40 | uint64(s[6])<<48 | uint64(s[7])<<56) | 0x2020202020202020
		c := s[8] | 0x20
		switch w {
		case 0x6e69776f6c6c6f66:
			if c == 'g' {
				return kwFollowing
			}
		case 0x6365737265746e69:
			if c == 't' {
				return kwIntersect
			}
		case 0x6f69746974726170:
			if c == 'n' {
				return kwPartition
			}
		case 0x6e69646563657270:
			if c == 'g' {
				return kwPreceding
			}
		case 0x7669737275636572:
			if c == 'e' {
				return kwRecursive
			}
		case 0x6e696e7275746572:
			if c == 'g' {
				return kwReturning
			}
		case 0x6e696f7065766173:
			if c == 't' {
				return kwSavepoint
			}
		case 0x65646e756f626e75:
			if c == 'd' {
				return kwUnbounded
			}
		}
		if equalFoldASCII(s, keywordText[kwCumeDist]) {
			return kwCumeDist
		}
		if equalFoldASCII(s, keywordText[kwNthValue]) {
			return kwNthValue
		}
	case 10:
		if equalFoldASCII(s, keywordText[kwDenseRank]) {
			return kwDenseRank
		}
		if equalFoldASCII(s, keywordText[kwLastValue]) {
			return kwLastValue
		}
		if equalFoldASCII(s, keywordText[kwRowNumber]) {
			return kwRowNumber
		}
	case 11:
		if equalFoldASCII(s, keywordText[kwFirstValue]) {
			return kwFirstValue
		}
	case 12:
		w := (uint64(s[0]) | uint64(s[1])<<8 | uint64(s[2])<<16 | uint64(s[3])<<24 | uint64(s[4])<<32 | uint64(s[5])<<40 | uint64(s[6])<<48 | uint64(s[7])<<56) | 0x2020202020202020
		t := (uint32(s[8]) | uint32(s[9])<<8 | uint32(s[10])<<16 | uint32(s[11])<<24) | 0x20202020
		if w == 0x6c6169726574616d && t == 0x64657a69 {
			return kwMaterialized
		} // materialized
		if equalFoldASCII(s, keywordText[kwPercentRank]) {
			return kwPercentRank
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
