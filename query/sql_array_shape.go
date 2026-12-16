package query

import (
	"fmt"

	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/document"
)

// PostgreSQL arrays have at most six dimensions. Keep just the shape on
// the stack and visit scalar elements in row-major order, including NULLs.
type sqlArrayShape struct {
	lengths     [6]int64
	seen        [6]bool
	rank        int
	cardinality int64
}

func (a *sqlArrayShape) walk(raw []byte, depth int, cancel *CancelFlag, visit func(vibejson.RawValue) error) error {
	if depth == len(a.lengths) {
		return fmt.Errorf("%w: array exceeds %d dimensions", ErrScalarType, len(a.lengths))
	}
	var count int64
	var opErr error
	err := vibejson.EachArray(raw, func(i int, elem vibejson.RawValue) error {
		if err := cancellationCheckpoint(cancel, i); err != nil {
			opErr = err
			return err
		}
		count++
		if elem.Kind() == document.Array {
			opErr = a.walk(elem.Bytes(), depth+1, cancel, visit)
		} else {
			if a.rank == 0 {
				a.rank = depth + 1
			} else if a.rank != depth+1 {
				opErr = errSQLArrayShape
				return opErr
			}
			a.cardinality++
			if visit != nil {
				opErr = visit(elem)
			}
		}
		return opErr
	})
	if opErr != nil {
		return opErr
	}
	if err != nil {
		return fmt.Errorf("%w: expected a JSON array", ErrScalarType)
	}
	if count == 0 {
		if a.rank != 0 && a.rank != depth+1 {
			return errSQLArrayShape
		}
		a.rank = depth + 1
	}
	if a.seen[depth] && a.lengths[depth] != count {
		return errSQLArrayShape
	}
	a.seen[depth] = true
	a.lengths[depth] = count
	return nil
}

var errSQLArrayShape = fmt.Errorf("%w: multidimensional arrays must have matching dimensions", ErrScalarType)
