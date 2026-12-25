package sql

// InvalidParameterError is PostgreSQL's rejection of a well-formed argument
// whose value is not allowed, such as VARCHAR(0): SQLSTATE 22023.
type InvalidParameterError struct {
	ParseError
}

func (e *InvalidParameterError) Unwrap() error {
	if e == nil {
		return nil
	}
	return &e.ParseError
}

func newInvalidParameterError(src string, pos int, message string) error {
	return &InvalidParameterError{ParseError: parseErrorAt(src, pos, message)}
}
