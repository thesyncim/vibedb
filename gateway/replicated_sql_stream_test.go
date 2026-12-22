package gateway

import (
	"strconv"
	"testing"

	"github.com/thesyncim/vibedb/shardservice"
)

// Without ORDER BY a batch is a shard's page itself, cut by OFFSET and LIMIT.
func TestCursorStreamLendsUnorderedPages(t *testing.T) {
	page := func(from, to int) *cursorSource {
		src := &cursorSource{}
		cells := make([][]shardservice.Cell, 0, to-from)
		for i := from; i < to; i++ {
			cells = append(cells, []shardservice.Cell{{Bytes: strconv.AppendInt(nil, int64(i), 10)}})
		}
		src.run.rows = rowsOfJSON(cells)
		return src
	}
	for _, tc := range []struct {
		offset, limit int
		want          [][2]int // first value and rows of each batch
	}{
		{0, -1, [][2]int{{0, 3000}, {3000, 5}}},
		{2, -1, [][2]int{{2, 2998}, {3000, 5}}},
		{3001, -1, [][2]int{{3001, 4}}},
		{2999, 3, [][2]int{{2999, 1}, {3000, 2}}},
		{0, 10, [][2]int{{0, 10}}},
		{3005, -1, nil},
		{0, 0, nil},
	} {
		s := &cursorStream{
			columns: []shardservice.Column{{Name: "n"}},
			sources: []*cursorSource{page(0, 3000), page(3000, 3000), page(3000, 3005)},
			offset:  tc.offset, remaining: tc.limit,
		}
		for i := 0; ; i++ {
			_, ok, err := s.NextBatch()
			if err != nil {
				t.Fatal(err)
			}
			if !ok {
				if i != len(tc.want) {
					t.Errorf("OFFSET %d LIMIT %d: %d batches, want %d", tc.offset, tc.limit, i, len(tc.want))
				}
				break
			}
			if i >= len(tc.want) {
				t.Errorf("OFFSET %d LIMIT %d: more than %d batches", tc.offset, tc.limit, len(tc.want))
				break
			}
			cells := s.batch.Columns[0].Cells
			first, _ := cells[0].Int64()
			if first != int64(tc.want[i][0]) || len(cells) != tc.want[i][1] || s.batch.RowCount != len(cells) {
				t.Errorf("OFFSET %d LIMIT %d, batch %d: starts at %d with %d rows, want %v", tc.offset, tc.limit, i, first, len(cells), tc.want[i])
			}
			run := &s.sources[s.next].run
			if &cells[0] != &run.rows.Column(0)[run.pos-len(cells)] {
				t.Errorf("OFFSET %d LIMIT %d, batch %d is a copy", tc.offset, tc.limit, i)
			}
		}
	}
}
