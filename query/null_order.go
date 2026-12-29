package query

import sqlast "github.com/thesyncim/vibedb-ext/sql"

// descending reports the order of values that are not NULL.
func (d Direction) descending() bool { return d == Desc || d == DescNullsLast }

// nullsFirst reports whether NULL sorts before every other value.
func (d Direction) nullsFirst() bool { return d == Desc || d == AscNullsFirst }

// sqlOrderDirection lowers one ORDER BY term. NULL counts as the largest
// value unless the term says otherwise: last in ASC, first in DESC.
func sqlOrderDirection(desc bool, nulls sqlast.WindowNullOrder) Direction {
	if desc {
		if nulls == sqlast.WindowNullsLast {
			return DescNullsLast
		}
		return Desc
	}
	if nulls == sqlast.WindowNullsFirst {
		return AscNullsFirst
	}
	return Asc
}

func compareOrderedScalar(a, b scalar, direction Direction) int {
	if a.kind == kindNull || b.kind == kindNull {
		return compareOrderedNulls(a.kind == kindNull, b.kind == kindNull, direction)
	}
	cmp := compareScalar(a, b)
	if direction.descending() {
		return -cmp
	}
	return cmp
}

func compareOrderedScalarSemantic(sem semanticOrder, a, b scalar, direction Direction) int {
	if sem == semanticDefault {
		return compareOrderedScalar(a, b, direction)
	}
	if a.kind == kindNull || b.kind == kindNull {
		return compareOrderedNulls(a.kind == kindNull, b.kind == kindNull, direction)
	}
	cmp := compareSemantic(sem, a, b)
	if direction.descending() {
		return -cmp
	}
	return cmp
}

// compareOrderedNulls orders two values of which at least one is NULL.
func compareOrderedNulls(aNull, bNull bool, direction Direction) int {
	switch {
	case aNull == bNull:
		return 0
	case aNull == direction.nullsFirst():
		return -1
	}
	return 1
}
