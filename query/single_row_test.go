package query

import (
	"strings"
	"testing"
)

func TestSingleRowAndPortalStorage(t *testing.T) {
	var e Exec
	defer e.Release()
	headers := []string{"a", "b", "c", "d", "e"}
	for _, width := range []int{1, 4, 2, 5, 3} {
		var buf []byte
		var cells []Cell
		for _, h := range headers[:width] {
			next, c, err := AppendTextCell(buf, strings.Repeat(h, 100))
			if err != nil {
				t.Fatal(err)
			}
			buf = next
			cells = append(cells, c)
		}
		if err := e.SetSingleRow(headers[:width], cells); err != nil {
			t.Fatal(err)
		}
		clear(buf)
		for i, col := range e.Result.Columns {
			if got, ok := col.Cells[0].Text(); !ok || got != strings.Repeat(headers[i], 100) {
				t.Fatalf("width %d col %d: %q", width, i, got)
			}
		}
		cells = cells[:0]
		for i := range 5 * width {
			_, c := AppendInt64Cell(nil, int64(i))
			cells = append(cells, c)
		}
		rows, err := e.PortalRows(headers[:width], cells, 0, 1, 5)
		if err != nil {
			t.Fatal(err)
		}
		for i := range 5 {
			if !rows.Next() {
				t.Fatal("missing row", i)
			}
			for j := range width {
				if got, ok := rows.Cell(j).Int64(); !ok || got != int64(i*width+j) {
					t.Fatalf("width %d row %d col %d: %d", width, i, j, got)
				}
			}
		}
	}
}
