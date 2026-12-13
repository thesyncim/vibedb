package query

import sqlast "github.com/thesyncim/vibedb/sql"

// sqlOrderDirection maps one SQL ORDER BY key to the engine's direction. SQL
// follows PostgreSQL: without an explicit NULLS modifier, NULL sorts last
// ascending and first descending ([sqlast.WindowNullOrder.NullsFirst]). The
// engine's plain Asc and Desc keep NULL low, so they are what an explicit
// ASC NULLS FIRST or DESC NULLS LAST lowers to.
func sqlOrderDirection(desc bool, nulls sqlast.WindowNullOrder) Direction {
	nullsFirst := nulls.NullsFirst(desc)
	switch {
	case desc && nullsFirst:
		return DescNullsFirst
	case desc:
		return Desc
	case nullsFirst:
		return Asc
	default:
		return AscNullsLast
	}
}

// ascending reports whether d sorts non-NULL values in ascending order,
// whichever side NULL takes.
func (d Direction) ascending() bool {
	return d == Asc || d == AscNullsLast
}

func compareOrderedScalar(a, b scalar, direction Direction) int {
	if direction >= AscNullsLast && (a.kind == kindNull || b.kind == kindNull) {
		if a.kind == b.kind {
			return 0
		}
		if (a.kind == kindNull) == (direction == DescNullsFirst) {
			return -1
		}
		return 1
	}
	cmp := compareScalar(a, b)
	if direction == Desc || direction == DescNullsFirst {
		return -cmp
	}
	return cmp
}
