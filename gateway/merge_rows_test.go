package gateway

import (
	"github.com/thesyncim/vibedb/internal/colwire"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/shardservice"
	"github.com/thesyncim/vibedb/shardservice/shardtest"
)

// rowsOfJSON builds the result whose cells have the given JSON texts.
func rowsOfJSON(cells [][]shardservice.Cell) colwire.Rows {
	var rows colwire.Rows
	for _, row := range cells {
		typed := make([]query.Cell, len(row))
		for i := range row {
			typed[i] = cellOfJSON(row[i])
		}
		rows.AppendRow(typed...)
	}
	return rows
}

func cellOfJSON(cell shardservice.Cell) query.Cell {
	if cell.Null {
		return query.NullCell()
	}
	out, err := query.ParseJSONCell(cell.Bytes)
	if err != nil {
		panic(err)
	}
	return out
}

// cellsOf spells every row.
func cellsOf(rows colwire.Rows) [][]shardservice.Cell {
	out := make([][]shardservice.Cell, rows.Len())
	for i := range out {
		out[i] = shardtest.JSONRow(&rows, i)
	}
	return out
}
