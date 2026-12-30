package query

import "github.com/thesyncim/vibedb-ext/sqlscalar"

// ValueType identifies one current result-value kind.
type ValueType = sqlscalar.ValueType

const (
	// TypeAny is a schema-level dynamic JSON value. A cell never has TypeAny;
	// its concrete type is carried per value.
	TypeAny    = sqlscalar.TypeAny
	TypeNull   = sqlscalar.TypeNull
	TypeBool   = sqlscalar.TypeBool
	TypeNumber = sqlscalar.TypeNumber
	TypeString = sqlscalar.TypeString
	// TypeJSON is an array or object retained as exact JSON bytes.
	TypeJSON = sqlscalar.TypeJSON
)
