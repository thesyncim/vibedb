package gateway

// sqlStateError is a sentinel error carrying an authoritative PostgreSQL
// SQLSTATE so pgwire maps it directly instead of falling back to XX000.
type sqlStateError struct {
	code string
	msg  string
}

func (e sqlStateError) Error() string    { return e.msg }
func (e sqlStateError) SQLState() string { return e.code }
