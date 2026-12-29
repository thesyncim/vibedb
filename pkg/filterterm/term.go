// Package filterterm holds what the query engine and the storage layers share
// to evaluate a WHERE condition at its source: the terms of a conjunction and
// the exact order of JSON numbers. It imports neither side.
package filterterm

// Op is a scalar comparison operator.
type Op uint8

const (
	Eq Op = iota // =
	Ne           // !=
	Lt           // <
	Le           // <=
	Gt           // >
	Ge           // >=
)

// LitKind is the JSON kind of a Term literal.
type LitKind uint8

const (
	LitNull LitKind = iota + 1
	LitBool
	LitNumber
	LitString
)

// Term is one conjunct of a WHERE in the shape a storage layer evaluates at
// its source: a top-level field compared with a literal, or a null test.
type Term struct {
	Field   string
	IsNull  bool // the field is absent or JSON null
	NotNull bool // the field is present and not JSON null
	Op      Op   // the comparison, when neither null test is set
	Kind    LitKind
	Bool    bool
	Text    []byte // number spelling or decoded string content
}
