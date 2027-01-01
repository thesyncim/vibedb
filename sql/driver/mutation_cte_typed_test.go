package driver

import (
	sqldriver "database/sql/driver"
	"math"
	"testing"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/query"
)

func TestRound6MutationCTETypedLiteralFormatting(t *testing.T) {
	cases := []struct {
		name string
		val  sqldriver.Value
		kind query.ValueType
		ts   sqlast.TimestampTypeKind
		col  query.OutputColumn
		want string
	}{
		{
			name: "float64_nan",
			val:  math.NaN(),
			kind: query.TypeNumber,
			want: "CAST('NaN' AS DOUBLE PRECISION)",
		},
		{
			name: "float64_pos_inf",
			val:  math.Inf(1),
			kind: query.TypeNumber,
			want: "CAST('Infinity' AS DOUBLE PRECISION)",
		},
		{
			name: "float64_neg_inf",
			val:  math.Inf(-1),
			kind: query.TypeNumber,
			want: "CAST('-Infinity' AS DOUBLE PRECISION)",
		},
		{
			name: "bytes_nan",
			val:  []byte("NaN"),
			kind: query.TypeNumber,
			want: "CAST('NaN' AS DOUBLE PRECISION)",
		},
		{
			name: "bytes_pos_inf",
			val:  []byte("Infinity"),
			kind: query.TypeNumber,
			want: "CAST('Infinity' AS DOUBLE PRECISION)",
		},
		{
			name: "bytes_neg_inf",
			val:  []byte("-Infinity"),
			kind: query.TypeNumber,
			want: "CAST('-Infinity' AS DOUBLE PRECISION)",
		},
		{
			name: "bytes_numeric_unquoted",
			val:  []byte("12.340"),
			kind: query.TypeNumber,
			col:  query.OutputColumn{Type: query.TypeNumber, Representation: query.OutputSQLNumeric},
			want: "12.340",
		},
		{
			name: "bytes_float8_unquoted",
			val:  []byte("3.14159"),
			kind: query.TypeNumber,
			col:  query.OutputColumn{Type: query.TypeNumber, Representation: query.OutputSQLFloat8},
			want: "3.14159",
		},
		{
			name: "bytes_jsonb_cast",
			val:  []byte(`{"k":"it's"}`),
			kind: query.TypeJSON,
			col:  query.OutputColumn{Type: query.TypeJSON},
			want: `CAST('{"k":"it''s"}' AS JSONB)`,
		},
		{
			name: "null_float8",
			val:  nil,
			kind: query.TypeNull,
			col:  query.OutputColumn{Representation: query.OutputSQLFloat8},
			want: "CAST(NULL AS DOUBLE PRECISION)",
		},
		{
			name: "null_numeric",
			val:  nil,
			kind: query.TypeNull,
			col:  query.OutputColumn{Representation: query.OutputSQLNumeric},
			want: "CAST(NULL AS NUMERIC)",
		},
		{
			name: "null_jsonb",
			val:  nil,
			kind: query.TypeNull,
			col:  query.OutputColumn{Type: query.TypeJSON},
			want: "CAST(NULL AS JSONB)",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := sqlLiteralForCTEValueWithMeta(tc.val, tc.kind, tc.ts, tc.col); got != tc.want {
				t.Fatalf("got %q, want %q", got, tc.want)
			}
		})
	}
}
