package query

import (
	"errors"
	"testing"
)

func TestSQLArrayDimensions(t *testing.T) {
	docs := []string{`{"id":1,"m":[["a",null,"b"],["c","d","e"]],"cube":[[[1,2,3]],[[4,5,6]]],"empty":[],"nestedempty":[[],[]],"six":[[[[[[1,2]]]]]]}`}
	for _, tc := range []struct{ expr, want string }{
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
		for _, expr := range []string{`cardinality(a)`, `array_length(a, 2)`, `array_to_string(a, ',')`} {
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
