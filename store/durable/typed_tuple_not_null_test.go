package durable

import (
	"errors"
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
	"github.com/thesyncim/vibedb/store"
)

func TestValidateTypedTupleNotNull(t *testing.T) {
	// Nine columns put the last one in the second bitmap byte.
	specs := make([]TypedColumnSpec, 9)
	for i := range specs {
		specs[i] = TypedColumnSpec{Name: string(rune('a' + i)), Kind: TypedColInt64}
	}
	specs[1].NotNull = true
	specs[8] = TypedColumnSpec{Name: "last", Kind: TypedColText, NotNull: true}
	schema, err := CompileTypedTupleSchema(specs)
	if err != nil {
		t.Fatal(err)
	}
	vals := make([]TypedValue, len(specs))
	for i := range vals {
		vals[i] = TypedValue{Kind: specs[i].Kind, Null: !specs[i].NotNull}
	}
	valid, err := EncodeTypedTupleInto(nil, schema, vals)
	if err != nil {
		t.Fatal(err)
	}
	if allocs := alloctest.PerRun(100, func() {
		if err := ValidateTypedTuple(schema, valid); err != nil {
			t.Fatal(err)
		}
	}); allocs != 0 {
		t.Fatalf("validation allocated %v times", allocs)
	}
	for _, col := range []int{1, 8} {
		vals[col].Null = true
		row, err := EncodeTypedTupleInto(nil, schema, vals)
		if err != nil {
			t.Fatal(err)
		}
		vals[col].Null = false
		err = ValidateTypedTuple(schema, row)
		var violation *store.SchemaViolationError
		if !errors.As(err, &violation) || !violation.NotNull() || violation.Path != "/"+specs[col].Name {
			t.Fatalf("NULL in column %d = %v", col, err)
		}
	}
}
