package query

import (
	"errors"
	"testing"
)

func TestSQLArrayDimensions(t *testing.T) {
	docs := []string{`{"id":1,"m":[["a",null,"b"],["c","d","e"]],"cube":[[[1,2,3]],[[4,5,6]]],"missing":null,"empty":[],"nestedempty":[[],[]],"six":[[[[[[1,2]]]]]]}`}
	for _, tc := range []struct{ expr, want string }{
		{`array_dims(m)`, "[1:2][1:3]"},
		{`array_ndims(m)`, "2"},
		{`array_lower(m, 1)`, "1"},
		{`array_lower(m, 2)`, "1"},
		{`array_lower(m, 3)`, "null"},
		{`array_upper(m, 1)`, "2"},
		{`array_upper(m, 2)`, "3"},
		{`array_upper(m, 0)`, "null"},
		{`array_upper(m, -1)`, "null"},
		{`array_upper(m, NULL)`, "null"},
		{`array_dims(missing)`, "null"},
		{`array_ndims(missing)`, "null"},
		{`array_lower(missing, 1)`, "null"},
		{`array_upper(missing, 1)`, "null"},
		{`array_dims(empty)`, "null"},
		{`array_ndims(empty)`, "null"},
		{`array_lower(empty, 1)`, "null"},
		{`array_upper(empty, 1)`, "null"},
		{`array_dims(nestedempty)`, "null"},
		{`array_ndims(nestedempty)`, "null"},
		{`array_dims(cube)`, "[1:2][1:1][1:3]"},
		{`array_ndims(cube)`, "3"},
		{`array_upper(cube, array_ndims(cube))`, "3"},
		{`array_dims(six)`, "[1:1][1:1][1:1][1:1][1:1][1:2]"},
		{`array_ndims(six)`, "6"},
		{`array_upper(six, 6)`, "2"},
		{`array_lower(six, 7)`, "null"},
		{`array_dims(string_to_array('123456789012', NULL))`, "[1:12]"},
		{`array_length(m, 1)`, "2"},
		{`array_length(m, 2)`, "3"},
		{`array_length(m, 3)`, "null"},
		{`array_length(m, 0)`, "null"},
		{`array_length(m, -1)`, "null"},
		{`cardinality(m)`, "6"},
		{`array_to_string(m, '|', '?')`, "a|?|b|c|d|e"},
		{`array_to_string(m, '|')`, "a|b|c|d|e"},
		{`array_length(cube, 2)`, "1"},
		{`array_length(cube, 3)`, "3"},
		{`cardinality(cube)`, "6"},
		{`array_to_string(cube, ',')`, "1,2,3,4,5,6"},
		{`array_length(empty, 1)`, "null"},
		{`cardinality(empty)`, "0"},
		{`cardinality(nestedempty)`, "0"},
		{`array_length(nestedempty, 1)`, "null"},
		{`array_to_string(nestedempty, '|')`, ""},
		{`array_length(six, 6)`, "2"},
		{`array_length(six, 7)`, "null"},
		{`json_array_length(m)`, "2"},
		{`jsonb_array_length(cube)`, "2"},
	} {
		t.Run(tc.expr, func(t *testing.T) {
			result := mustRunScalarSQL(t, docs, "SELECT "+tc.expr+" FROM docs")
			cell := result.Columns[0].Cells[0]
			got := cell.String()
			if cell.Kind() == TypeString {
				got, _ = cell.Text()
			}
			if got != tc.want {
				t.Errorf("got %q want %q", got, tc.want)
			}
		})
	}
}

func TestSQLArrayInvalidDimensions(t *testing.T) {
	for _, raw := range []string{`[[1],[2,3]]`, `[1,[2]]`, `[[1],null]`, `[[],[1]]`, `[[],[[1]]]`, `[[[[[[[1]]]]]]]`} {
		seg := FromSegment(mustSegment(t, `{"id":1,"a":`+raw+`}`))
		for _, expr := range []string{`cardinality(a)`, `array_length(a, 2)`, `array_to_string(a, ',')`, `array_dims(a)`, `array_ndims(a)`, `array_lower(a, 1)`, `array_upper(a, 1)`} {
			stmt, err := PrepareStatement("SELECT " + expr + " FROM docs")
			if err != nil {
				t.Fatal(err)
			}
			var exec Exec
			_, err = stmt.RunInto(&exec, seg, nil)
			stmt.Release()
			if !errors.Is(err, ErrScalarType) {
				t.Errorf("%s on %s got %v, want ErrScalarType", expr, raw, err)
			}
		}
	}
}

func BenchmarkSQLArrayDimensions(b *testing.B) {
	for _, tc := range []struct{ name, expr string }{
		{"bounds", `array_lower(m, 2), array_upper(m, 2)`},
		{"shape", `array_dims(cube), array_ndims(cube)`},
		{"flat", `cardinality(tags), array_length(tags, 1), array_to_string(tags, ',')`},
		{"matrix", `cardinality(m), array_length(m, 2), array_to_string(m, '|', '?')`},
		{"cube", `cardinality(cube), array_length(cube, 3), array_to_string(cube, ',')`},
	} {
		b.Run(tc.name, func(b *testing.B) {
			docs := make([]string, 256)
			for i := range docs {
				docs[i] = `{"tags":["alpha","beta","gamma"],"m":[["a",null,"b"],["c","d","e"]],"cube":[[[1,2,3]],[[4,5,6]]]}`
			}
			benchmarkScalarFuncDocs(b, docs, "SELECT "+tc.expr+" FROM docs")
		})
	}
}
