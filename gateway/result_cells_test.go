package gateway

import (
	"errors"
	"testing"

	"github.com/thesyncim/vibedb/internal/colwire"
	"github.com/thesyncim/vibedb/query"
)

// cellRows builds a result of JSON values and of cells that carry no JSON.
func cellRows(t *testing.T, rows ...[]any) *colwire.Rows {
	t.Helper()
	out := new(colwire.Rows)
	for _, row := range rows {
		cells := make([]query.Cell, len(row))
		for i, v := range row {
			switch v := v.(type) {
			case int:
				cells[i] = query.Int64Cell(int64(v))
			case bool:
				cells[i] = query.BoolCell(v)
			case string:
				cell, err := query.ParseJSONCell([]byte(v))
				if err != nil {
					t.Fatal(err)
				}
				cells[i] = cell
			}
		}
		out.AppendRow(cells...)
	}
	return out
}

func TestResultCells(t *testing.T) {
	rows := cellRows(t, []any{7, `"a\"\u00e9"`, `1.50`, true}, []any{-1, `null`, `{"k":[1]}`, `12`})
	keys, err := jsonKeys([]string{"id", `q"`, "v", "b", "missing"})
	if err != nil {
		t.Fatal(err)
	}
	want := []string{
		`{"id":7,"q\"":"a\"\u00e9","v":1.50,"b":true,"missing":null}`,
		`{"id":-1,"q\"":null,"v":{"k":[1]},"b":12,"missing":null}`,
	}
	for i, doc := range rowObjects(keys, rows) {
		if string(doc) != want[i] {
			t.Errorf("row %d is %s, want %s", i, doc, want[i])
		}
	}

	tuple, key, ok := rowToScalarTuple(rows, 0, 3)
	if !ok {
		t.Fatal("a row of keys gives no tuple")
	}
	if text, _ := tuple[1].StringValue(); text != `a"é` {
		t.Errorf("the second key is %q", text)
	}
	if _, same, _ := rowToScalarTuple(cellRows(t, []any{`7`, `"a\"é"`, `1.5`}), 0, 3); same != key {
		t.Errorf("equal values have the keys %q and %q", key, same)
	}
	for _, tc := range []struct{ row, arity int }{{0, 4}, {1, 2}, {1, 3}, {0, 0}, {0, 5}} {
		if _, _, ok := rowToScalarTuple(rows, tc.row, tc.arity); ok {
			t.Errorf("row %d gives a key of %d values", tc.row, tc.arity)
		}
	}

	if docs, err := resultDocuments(cellRows(t, []any{`{"a":1}`}, []any{`{}`})); err != nil || len(docs) != 2 || string(docs[0]) != `{"a":1}` {
		t.Errorf("documents %q, %v", docs, err)
	}
	if docs, err := resultDocuments(new(colwire.Rows)); err != nil || docs != nil {
		t.Errorf("an empty result gives %q, %v", docs, err)
	}
	for _, bad := range []*colwire.Rows{rows, cellRows(t, []any{`null`})} {
		if _, err := resultDocuments(bad); !errors.Is(err, ErrMalformedRequest) {
			t.Errorf("a result that is not documents gives %v", err)
		}
	}
}
