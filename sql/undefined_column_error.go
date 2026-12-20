package sql

import (
	"errors"
	"fmt"
	"strings"
)

// ErrUndefinedColumn classifies a reference to a column that its relation
// does not have. Protocol adapters answer it with undefined_column (42703).
var ErrUndefinedColumn = errors.New("query: undefined column")

// UndefinedColumnError reports a name that binds to a relation with a
// declared column list that does not contain it. It unwraps to ParseError
// for positioning and to ErrUndefinedColumn for classification.
type UndefinedColumnError struct {
	ParseError
	// Relation is set when the name is an assignment or INSERT target, which
	// PostgreSQL reports as `column "c" of relation "t" does not exist`.
	Relation string
	// Qualifier is the range variable the reference was written with.
	Qualifier string
	Column    string
}

func (e *UndefinedColumnError) Unwrap() []error {
	if e == nil {
		return nil
	}
	return []error{&e.ParseError, ErrUndefinedColumn}
}

func newUndefinedColumnError(src string, pos int, qualifier, column string) *UndefinedColumnError {
	var msg string
	if qualifier != "" {
		msg = fmt.Sprintf("column %s.%s does not exist", quoteIdentifierIfNeeded(qualifier), quoteIdentifierIfNeeded(column))
	} else {
		msg = fmt.Sprintf("column %s does not exist", quoteSQLIdentifier(column))
	}
	return &UndefinedColumnError{
		ParseError: parseErrorAt(src, pos, msg),
		Qualifier:  strings.Clone(qualifier),
		Column:     strings.Clone(column),
	}
}

func newUndefinedTargetColumnError(src string, pos int, relation, column string) *UndefinedColumnError {
	return &UndefinedColumnError{
		ParseError: parseErrorAt(src, pos, fmt.Sprintf(
			"column %s of relation %s does not exist",
			quoteSQLIdentifier(column), quoteSQLIdentifier(relation),
		)),
		Relation: strings.Clone(relation),
		Column:   strings.Clone(column),
	}
}

// MissingFromEntryError reports a qualified reference whose qualifier names
// neither a range variable nor a column of the only relation in scope.
// Protocol adapters answer it with undefined_table (42P01).
type MissingFromEntryError struct {
	ParseError
	Table string
}

func (e *MissingFromEntryError) Unwrap() error {
	if e == nil {
		return nil
	}
	return &e.ParseError
}

func newMissingFromEntryError(src string, pos int, table string) *MissingFromEntryError {
	return &MissingFromEntryError{
		ParseError: parseErrorAt(src, pos, fmt.Sprintf(
			"missing FROM-clause entry for table %s", quoteSQLIdentifier(table),
		)),
		Table: strings.Clone(table),
	}
}

// quoteIdentifierIfNeeded follows PostgreSQL's quote_identifier: a name made
// of lowercase letters, digits and underscores that does not start with a
// digit is written bare.
func quoteIdentifierIfNeeded(name string) string {
	if name == "" {
		return `""`
	}
	for i := 0; i < len(name); i++ {
		c := name[i]
		switch {
		case c >= 'a' && c <= 'z', c == '_':
		case c >= '0' && c <= '9' && i > 0:
		default:
			return quoteSQLIdentifier(name)
		}
	}
	if kw := keywordOf(name); kw != kwNone && reserved(kw) {
		return quoteSQLIdentifier(name)
	}
	return name
}
