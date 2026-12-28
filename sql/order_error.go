package sql

import (
	"fmt"
	"strconv"
	"strings"
)

// AmbiguousOutputError reports an ORDER BY name that matches more than one
// explicit SELECT-list alias. It unwraps to ParseError for ordinary position
// handling while giving protocol adapters a stable ambiguous-column class.
type AmbiguousOutputError struct {
	ParseError
	Name string
}

func (e *AmbiguousOutputError) Unwrap() error {
	if e == nil {
		return nil
	}
	return &e.ParseError
}

func newAmbiguousOutputError(src string, pos int, name string) *AmbiguousOutputError {
	return &AmbiguousOutputError{
		ParseError: parseErrorAt(src, pos, fmt.Sprintf(
			"ORDER BY output name %q is ambiguous; give SELECT outputs unique aliases", name,
		)),
		Name: strings.Clone(name),
	}
}

// InvalidOrderPositionError reports an ORDER BY ordinal that is not a
// positive, existing SELECT-list position. It unwraps to ParseError for source
// positioning while giving protocol adapters a stable invalid-column-reference
// class instead of forcing them to inspect diagnostic prose.
type InvalidOrderPositionError struct {
	ParseError
	Position string
	Outputs  int
}

func (e *InvalidOrderPositionError) Unwrap() error {
	if e == nil {
		return nil
	}
	return &e.ParseError
}

func newInvalidOrderPositionError(
	src string,
	pos int,
	position string,
	outputs int,
) *InvalidOrderPositionError {
	message := fmt.Sprintf(
		"ORDER BY position %s is not in the SELECT list, which has %d outputs",
		position, outputs,
	)
	return &InvalidOrderPositionError{
		ParseError: parseErrorAt(src, pos, message),
		Position:   strings.Clone(position),
		Outputs:    outputs,
	}
}

// numberContinues reports whether the number at the current token is the
// first operand of an expression, so that ORDER BY 1 - a is not a position.
func (p *Parser) numberContinues() bool {
	peek := p.lx
	next := peek.next()
	switch next.kind {
	case tokEq, tokNe, tokLt, tokLe, tokGt, tokGe:
		return true
	}
	return scalarContinues(next)
}

// orderConstant returns the spelling of an ORDER BY term that is a constant.
// Only an integer can be valid; text is empty for the other types.
func (e *ScalarExpr) orderConstant() (text string, constant bool) {
	sign := ""
	if e.Kind == ScalarUnary && e.Op == ScalarNegative && e.Left != nil &&
		e.Left.Kind == ScalarLiteral && e.Left.Value.Kind == OperandNumber {
		e, sign = e.Left, "-"
	}
	switch {
	case e.Kind == ScalarNull:
		return "", true
	case e.Kind != ScalarLiteral || e.Value.Kind == OperandParam || e.Value.Type != 0:
		return "", false
	case e.Value.Kind == OperandNumber:
		return sign + e.Value.Text, true
	}
	return "", true
}

// orderPosition resolves a constant ORDER BY term to a 1-based output. An
// integer is a position, and no other constant is accepted, as in PostgreSQL.
func orderPosition(src string, pos int, text string, outputs int, deferred bool) (int, error) {
	n, err := strconv.ParseInt(text, 10, 32)
	if err != nil {
		e := parseErrorAt(src, pos, "non-integer constant in ORDER BY")
		return 0, &e
	}
	if n > 0 && deferred {
		return 0, newFeatureNotSupportedError(src, pos, "ORDER BY output positions cannot bind a wildcard whose expanded SELECT-list width is known only at prepare time")
	}
	if n <= 0 || n > int64(outputs) {
		return 0, newInvalidOrderPositionError(src, pos, text, outputs)
	}
	return int(n), nil
}
