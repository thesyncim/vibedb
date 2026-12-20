package sql

import (
	"errors"
	"strings"
)

// AmbiguousColumnError reports a column reference whose source cannot be
// chosen without guessing. It unwraps to ParseError for ordinary position
// handling while giving protocol adapters a stable ambiguous-column class.
//
// INSERT ... ON CONFLICT DO UPDATE has two row namespaces with the same
// declared columns: the conflicting target row and EXCLUDED. PostgreSQL
// therefore requires those right-hand-side references to be qualified.
type AmbiguousColumnError struct {
	ParseError
	Name string
}

// ErrAmbiguousColumn classifies a column reference that more than one
// relation in scope could own. Protocol adapters answer it with 42702.
var ErrAmbiguousColumn = errors.New("query: ambiguous column")

func (e *AmbiguousColumnError) Unwrap() []error {
	if e == nil {
		return nil
	}
	return []error{&e.ParseError, ErrAmbiguousColumn}
}

func quoteSQLIdentifier(name string) string {
	return `"` + strings.ReplaceAll(name, `"`, `""`) + `"`
}

func newAmbiguousColumnReferenceError(src string, pos int, name string) *AmbiguousColumnError {
	return &AmbiguousColumnError{
		ParseError: parseErrorAt(src, pos, "column reference "+quoteSQLIdentifier(name)+" is ambiguous"),
		Name:       strings.Clone(name),
	}
}
