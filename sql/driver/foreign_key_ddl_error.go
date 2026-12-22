package driver

import "fmt"

// ReferencedTableError refuses a TRUNCATE or DROP TABLE that would leave rows
// of another table without the rows they reference. Its text, detail and
// SQLSTATE are PostgreSQL's.
type ReferencedTableError struct {
	Table, Child, Constraint string
	Drop                     bool
}

func (e *ReferencedTableError) Error() string {
	if e.Drop {
		return fmt.Sprintf("cannot drop table %s because other objects depend on it", e.Table)
	}
	return "cannot truncate a table referenced in a foreign key constraint"
}

func (e *ReferencedTableError) SQLState() string {
	if e.Drop {
		return "2BP01"
	}
	return "0A000"
}

func (e *ReferencedTableError) SQLDetail() string {
	if e.Drop {
		return fmt.Sprintf("constraint %s on table %s depends on table %s", e.Constraint, e.Child, e.Table)
	}
	return fmt.Sprintf("Table %q references %q.", e.Child, e.Table)
}

func (e *ReferencedTableError) Is(target error) bool { return target == ErrDependentObjects }
