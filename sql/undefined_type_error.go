package sql

// UndefinedTypeError is PostgreSQL's rejection of a type name the catalog
// does not define: SQLSTATE 42704 (undefined_object), with PostgreSQL's
// message `type "name" does not exist`. Hint, when set, says why a name
// another dialect defines has no counterpart here.
type UndefinedTypeError struct {
	ParseError
	Name string
	Hint string
}

func (e *UndefinedTypeError) Unwrap() error {
	if e == nil {
		return nil
	}
	return &e.ParseError
}

// Error keeps the reason in the text a database/sql caller sees; the wire
// sends PostgreSQL's message with the reason as its HINT.
func (e *UndefinedTypeError) Error() string {
	if e == nil {
		return ""
	}
	if e.Hint == "" {
		return e.ParseError.Error()
	}
	return e.ParseError.Error() + " (" + e.Hint + ")"
}

// SQLHint is the reason a name from another dialect is refused, if any.
func (e *UndefinedTypeError) SQLHint() string {
	if e == nil {
		return ""
	}
	return e.Hint
}

func (p *Parser) undefinedTypeError(pos int, name, hint string) error {
	if p.lx.cancelErr != nil {
		return p.lx.cancelErr
	}
	return &UndefinedTypeError{
		ParseError: parseErrorAt(p.lx.src, pos, `type "`+name+`" does not exist`),
		Name:       name,
		Hint:       hint,
	}
}
