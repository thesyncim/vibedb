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
	newCursor := func() query.Cursor {
		c, err := query.NewResultCursor(result)
		if err != nil {
			t.Fatal(err)
		}
		return c
	}
	var materialized query.Result
	var arena []byte
	direct := &DirectSQLTarget{Result: &materialized, Arena: &arena}
	if _, err := materializeSQLReadCursorDirect(newCursor(), names, MaxReplicatedSQLResultBytes, nil, direct); err != nil {
		t.Fatal(err)
	}
	if !direct.Populated || direct.RowCount != 3 || direct.PayloadBytes == 0 {
		t.Fatalf("direct target = %+v", direct)
	}
	check := func(path string, resp *ShardResponse) {
		t.Helper()
		var got query.Result
		var garena []byte
		target := &DirectSQLTarget{Result: &got, Arena: &garena}
		if err := target.Materialize(resp); err != nil {
			t.Fatal(err)
		}
		if target.RowCount != direct.RowCount || target.PayloadBytes != direct.PayloadBytes || target.WireBytes != direct.WireBytes {
			t.Fatalf("%s: rows %d payload %d wire %d, direct rows %d payload %d wire %d", path,
				target.RowCount, target.PayloadBytes, target.WireBytes, direct.RowCount, direct.PayloadBytes, direct.WireBytes)
		}
		for c := range got.Columns {
			for r := range got.Columns[c].Cells {
				a, b := got.Columns[c].Cells[r].AppendJSON(nil), materialized.Columns[c].Cells[r].AppendJSON(nil)
				if string(a) != string(b) {
					t.Fatalf("%s: cell (%d,%d) = %s, want %s", path, r, c, a, b)
				}
			}
		}
	}
	semantic, err := materializeSQLReadCursor(newCursor(), names, MaxReplicatedSQLResultBytes, nil)
	if err != nil {
		t.Fatal(err)
	}
	check("in-process semantic", semantic)
	frame, err := encodeSQLReadCursorInto(nil, newCursor(), names, MaxReplicatedSQLResultBytes, nil)
	if err != nil {
		t.Fatal(err)
	}
	owned, err := DecodeReplicatedSQLResponse(frame)
	if err != nil {
		t.Fatal(err)
	}
	check("socket owned", owned)
	var ws ResponseDecodeWorkspace
	borrowed, err := DecodeReplicatedSQLResponseInto(frame, &ws)
	if err != nil {
		t.Fatal(err)
	}
	check("socket workspace", borrowed)
}
