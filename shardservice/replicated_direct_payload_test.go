package shardservice

import (
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/query"
)

// The in-process (direct) reply of a SQL read reports the same cell payload
// its socket reply carries, so a gateway that bounds the retained result
// reaches one verdict for one result whichever path delivered it.
func TestDirectSQLTargetPayloadMatchesSocketCells(t *testing.T) {
	cell := func(raw string) query.Cell {
		parsed, err := query.ParseJSONCell([]byte(raw))
		if err != nil {
			t.Fatal(err)
		}
		return parsed
	}
	long := `"` + strings.Repeat("x", 6<<10) + `"`
	result := &query.Result{RowCount: 3, Columns: []query.ResultColumn{
		{Header: "id", Cells: []query.Cell{cell(`"a"`), cell(`"b"`), query.NullCell()}},
		{Header: "v", Cells: []query.Cell{cell(long), cell(`42`), cell(`{"k":[1,true]}`)}},
	}}
	names := []string{"id", "v"}
	socketCursor, err := query.NewResultCursor(result)
	if err != nil {
		t.Fatal(err)
	}
	socket, _, err := materializeSQLReadCursor(socketCursor, names, MaxReplicatedSQLResultBytes, nil)
	if err != nil {
		t.Fatal(err)
	}
	var want uint64
	for _, row := range socket.Rows {
		for _, c := range row {
			want += uint64(len(c.Bytes))
		}
	}
	directCursor, err := query.NewResultCursor(result)
	if err != nil {
		t.Fatal(err)
	}
	var materialized query.Result
	var arena []byte
	target := &DirectSQLTarget{Result: &materialized, Arena: &arena}
	if _, err := materializeSQLReadCursorDirect(directCursor, names, MaxReplicatedSQLResultBytes, nil, target); err != nil {
		t.Fatal(err)
	}
	if !target.Populated || target.RowCount != 3 || target.PayloadBytes != want || want == 0 {
		t.Fatalf("direct payload %d rows %d, socket payload %d", target.PayloadBytes, target.RowCount, want)
	}
}
