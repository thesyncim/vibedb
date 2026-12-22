package shardservice

import (
	"iter"

	"github.com/thesyncim/vibedb/internal/colwire"
	"github.com/thesyncim/vibedb/query"
)

// JSONCell returns cell as JSON text. The text is the cell's own when it
// carries one, and is appended to text otherwise.
func JSONCell(text []byte, cell *query.Cell) (Cell, []byte) {
	if cell.IsNull() {
		return Cell{Null: true}, text
	}
	if raw := cell.Payload(); raw != nil {
		return Cell{Bytes: raw}, text
	}
	at := len(text)
	text = cell.AppendJSON(text)
	return Cell{Bytes: text[at:len(text):len(text)]}, text
}

// JSONRows spells rows one at a time, for test assertions. The slice of cells
// is reused; the bytes they refer to stay valid as long as rows does.
func JSONRows(rows *colwire.Rows) iter.Seq2[int, []Cell] {
	return func(yield func(int, []Cell) bool) {
		cells := make([]Cell, rows.Columns())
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
func JSONRow(rows *colwire.Rows, row int) []Cell {
	cells := make([]Cell, rows.Columns())
	var text []byte
	for c := range cells {
		cells[c], text = JSONCell(text, &rows.Column(c)[row])
	}
	return cells
}

// rowsOfJSON builds the result whose cells have the given JSON texts.
func rowsOfJSON(cells [][]Cell) colwire.Rows {
	var rows colwire.Rows
	for _, texts := range cells {
		row := make([]query.Cell, len(texts))
		for i, text := range texts {
			row[i] = query.NullCell()
			if !text.Null {
				var err error
				if row[i], err = query.ParseJSONCell(text.Bytes); err != nil {
					panic(err)
				}
			}
		}
		rows.AppendRow(row...)
	}
	return rows
}
