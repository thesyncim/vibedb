package shardtest

import (
	"iter"

	"github.com/thesyncim/vibedb/internal/colwire"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/shardservice"
)

// JSONCell returns cell as JSON text. The text is the cell's own when it
// carries one, and is appended to text otherwise.
func JSONCell(text []byte, cell *query.Cell) (shardservice.Cell, []byte) {
	if cell.IsNull() {
		return shardservice.Cell{Null: true}, text
	}
	if raw := cell.Payload(); raw != nil {
		return shardservice.Cell{Bytes: raw}, text
	}
	at := len(text)
	text = cell.AppendJSON(text)
	return shardservice.Cell{Bytes: text[at:len(text):len(text)]}, text
}

// JSONRows spells rows one at a time, for test assertions. The slice of cells
// is reused; the bytes they refer to stay valid as long as rows does.
func JSONRows(rows *colwire.Rows) iter.Seq2[int, []shardservice.Cell] {
	return func(yield func(int, []shardservice.Cell) bool) {
		cells := make([]shardservice.Cell, rows.Columns())
		var text []byte
		for i := range rows.Len() {
			for c := range cells {
				cells[c], text = JSONCell(text, &rows.Column(c)[i])
			}
			if !yield(i, cells) {
				return
			}
		}
	}
}

// JSONRow spells one row for test assertions.
func JSONRow(rows *colwire.Rows, row int) []shardservice.Cell {
	cells := make([]shardservice.Cell, rows.Columns())
	var text []byte
	for c := range cells {
		cells[c], text = JSONCell(text, &rows.Column(c)[row])
	}
	return cells
}
