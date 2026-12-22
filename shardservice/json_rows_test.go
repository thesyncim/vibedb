package shardservice

import (
	"runtime"

	"github.com/thesyncim/vibedb/internal/colwire"
	"github.com/thesyncim/vibedb/query"
)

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
					_, f, l, _ := runtime.Caller(1)
					println("BADJSON", f, l, string(text.Bytes))
				}
			}
		}
		rows.AppendRow(row...)
	}
	return rows
}
