package gateway

import (
	"runtime"

	"github.com/thesyncim/vibedb/internal/colwire"
	"github.com/thesyncim/vibedb/shardservice"
)

// rowsOfJSON builds the result whose cells have the given JSON texts.
func rowsOfJSON(cells [][]shardservice.Cell) colwire.Rows {
	var rows colwire.Rows
	for _, row := range cells {
		if err := appendSpelledRow(&rows, row); err != nil {
			_, f, l, _ := runtime.Caller(1)
			println("BADJSON", f, l)
		}
	}
	return rows
}

// cellsOf spells every row.
func cellsOf(rows colwire.Rows) [][]shardservice.Cell {
	out := make([][]shardservice.Cell, rows.Len())
	for i := range out {
		out[i] = shardservice.JSONRow(&rows, i)
	}
	return out
}
