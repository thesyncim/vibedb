package shardservice

import (
	"bytes"
	"errors"
	"fmt"
	"testing"

	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/store"
)

// materializeSQLCursor is the collectRows + EncodeResponse path, retained as
// the wire oracle and benchmark comparison for direct cursor encoding.
func materializeSQLCursor(cursor query.Cursor, names []string) ([]byte, error) {
	columns := make([]Column, len(names))
	for i, name := range names {
		columns[i] = Column{Name: name, TypeOID: pgOIDJSON}
	}
	var cells []query.Cell
	var arena []byte
	for cursor.Next() {
		for i := range names {
			var cell query.Cell
			cell, arena = query.OwnCellInto(arena, cursor.Cell(i))
			cells = append(cells, cell)
		}
	}
	var encoded bytes.Buffer
	err := EncodeResponse(&encoded, &ShardResponse{Kind: ResponseRows, Columns: columns, Data: TypedRows(len(names), cells)})
	return encoded.Bytes(), err
}

// sqlReadBudget is the frame budget encodeSQLReadCursorInto charges cursor:
// the smallest limit that admits it.
func sqlReadBudget(t testing.TB, cursor query.Cursor, names []string) int {
	t.Helper()
	budget, ok := newSQLRowBudget(names, maxFrameBody)
	if !ok {
		t.Fatal("names exceed the frame")
	}
	for cursor.Next() {
		for i := range names {
			if !budget.cell(cursor.Cell(i)) {
				t.Fatal("cursor exceeds the frame")
			}
		}
	}
	return budget.size
}

func TestSQLReadCursorEncodingMatchesCodec(t *testing.T) {
	var docs store.Segment
	for _, raw := range []string{
		`{"id":1,"g":1,"text":"a\"é","value":9007199254740993,"obj":{"a":1}}`,
		`{"id":2,"g":1,"text":null,"value":-1.25,"obj":[1,null,true]}`,
		`{"id":3,"g":2,"text":"","value":3.125}`,
		`{"id":4,"g":3,"value":null}`,
	} {
		if _, err := docs.Append([]byte(raw)); err != nil {
			t.Fatal(err)
		}
	}
	for _, sql := range []string{
		`SELECT id,text,value,obj FROM docs ORDER BY id`,
		`SELECT id,text FROM docs ORDER BY id LIMIT 2 OFFSET 1`,
		`SELECT g,COUNT(*),AVG(value) FROM docs GROUP BY g HAVING COUNT(*) > 1 ORDER BY g`,
		`SELECT id FROM docs WHERE id > 99`,
		`SELECT COUNT(*) FROM docs`,
	} {
		t.Run(sql, func(t *testing.T) {
			statement, err := query.PrepareStatement(sql)
			if err != nil {
				t.Fatal(err)
			}
			var exec query.Exec
			defer exec.Release()
			cursor, err := statement.RunInto(&exec, query.FromSegment(&docs), nil)
			if err != nil {
				t.Fatal(err)
			}
			want, err := materializeSQLCursor(cursor, statement.Columns())
			if err != nil {
				t.Fatal(err)
			}
			limit := sqlReadBudget(t, cursor, statement.Columns())
			if limit < len(want) {
				t.Fatalf("budget %d below the %d-byte frame", limit, len(want))
			}
			got, err := encodeSQLReadCursor(cursor, statement.Columns(), limit, nil)
			if err != nil || !bytes.Equal(got, want) || cap(got) != len(got) {
				t.Fatalf("wire mismatch: %v\n got %x\nwant %x", err, got, want)
			}
			if partial, err := encodeSQLReadCursor(cursor, statement.Columns(), limit-1, nil); partial != nil || !errors.Is(err, errSQLReadFrameBound) {
				t.Fatalf("exact frame bound: bytes=%d err=%v", len(partial), err)
			}
			var cancel query.CancelFlag
			cancel.Cancel()
			if partial, err := encodeSQLReadCursor(cursor, statement.Columns(), limit, &cancel); partial != nil || !errors.Is(err, query.ErrCanceled) {
				t.Fatalf("cancellation: bytes=%d err=%v", len(partial), err)
			}
			// Once encoded, neither source nor execution storage is retained.
			exec.Release()
			if !bytes.Equal(got, want) {
				t.Fatal("encoded result lost ownership")
			}
		})
	}
}

func TestOrdinaryResponseOwnsFrameAndClipsCells(t *testing.T) {
	want := RowsResponse([]Column{{Name: "x", TypeOID: pgOIDJSON}}, [][]Cell{
		{{Bytes: []byte(`"first"`)}}, {{Bytes: []byte(`"second"`)}}, {{Null: true}}, {{Bytes: []byte{}}},
	})
	raw := encodeResponse(t, want)
	got, err := DecodeResponse(bytes.NewReader(raw))
	if err != nil {
		t.Fatal(err)
	}
	clear(raw)
	for i, row := range got.JSONRows() {
		if cap(row) != len(row) || cap(row[0].Bytes) != len(row[0].Bytes) ||
			row[0].Null != want.JSONRows()[i][0].Null || !bytes.Equal(row[0].Bytes, want.JSONRows()[i][0].Bytes) {
			t.Fatalf("owned row %d: %+v", i, row)
		}
	}
	_ = append(got.JSONRows()[0][0].Bytes, 'x')
	_ = append(got.JSONRows()[0], Cell{Null: true})
	if string(got.JSONRows()[1][0].Bytes) != `"second"` {
		t.Fatal("append crossed an ownership boundary")
	}
}

func indexedWireCursor(b *testing.B, count int) (query.Cursor, []string) {
	b.Helper()
	result := query.Result{RowCount: count, Columns: []query.ResultColumn{{Header: "id"}, {Header: "score"}}}
	for i := range count {
		for col, raw := range []string{fmt.Sprintf(`"key-%08d"`, i), fmt.Sprint(i % 100)} {
			cell, err := query.ParseJSONCell([]byte(raw))
			if err != nil {
				b.Fatal(err)
			}
			result.Columns[col].Cells = append(result.Columns[col].Cells, cell)
		}
	}
	cursor, err := query.NewResultCursor(&result)
	if err != nil {
		b.Fatal(err)
	}
	return cursor, []string{"id", "score"}
}

func BenchmarkSQLReadCursorEncoding(b *testing.B) {
	for _, count := range []int{1, 32, 64, 256} {
		cursor, names := indexedWireCursor(b, count)
		for _, direct := range []bool{false, true} {
			b.Run(fmt.Sprintf("rows=%d/direct=%t", count, direct), func(b *testing.B) {
				b.ReportAllocs()
				for b.Loop() {
					var err error
					if direct {
						_, err = encodeSQLReadCursor(cursor, names, 64<<10, nil)
					} else {
						_, err = materializeSQLCursor(cursor, names)
					}
					if err != nil {
						b.Fatal(err)
					}
				}
			})
		}
	}
}

func TestSQLReadCursorSinglePassBoundariesAndComputedCells(t *testing.T) {
	t.Run("stack_pool_and_oversize_tiers", func(t *testing.T) {
		for _, rows := range []int{0, 1, 20, 120, 2600} {
			var docs store.Segment
			for i := range rows {
				raw := fmt.Sprintf(`{"id":%d,"v":%d,"label":"val-%06d","flag":%t}`, i, i+1, i, i%2 == 0)
				if _, err := docs.Append([]byte(raw)); err != nil {
					t.Fatal(err)
				}
			}
			statement, err := query.PrepareStatement(`SELECT id, v + 1, label, flag FROM docs ORDER BY id`)
			if err != nil {
				t.Fatal(err)
			}
			var exec query.Exec
			defer exec.Release()
			cursor, err := statement.RunInto(&exec, query.FromSegment(&docs), nil)
			if err != nil {
				t.Fatal(err)
			}
			names := statement.Columns()
			want, err := materializeSQLCursor(cursor, names)
			if err != nil {
				t.Fatal(err)
			}
			limit := sqlReadBudget(t, cursor, names)
			got, err := encodeSQLReadCursor(cursor, names, limit, nil)
			if err != nil || !bytes.Equal(got, want) || cap(got) != len(got) {
				t.Fatalf("rows=%d mismatch: err=%v len=%d cap=%d want=%d", rows, err, len(got), cap(got), len(want))
			}
			if partial, err := encodeSQLReadCursor(cursor, names, limit-1, nil); partial != nil || !errors.Is(err, errSQLReadFrameBound) {
				t.Fatalf("rows=%d exact bound: bytes=%d err=%v", rows, len(partial), err)
			}
		}
	})

	t.Run("tiny_limits_and_zero_columns", func(t *testing.T) {
		empty := query.Result{}
		cursor, err := query.NewResultCursor(&empty)
		if err != nil {
			t.Fatal(err)
		}
		if got, err := encodeSQLReadCursor(cursor, nil, sqlRowsFixedBytes-1, nil); got != nil || !errors.Is(err, errSQLReadFrameBound) {
			t.Fatalf("limit=%d: got=%d err=%v", sqlRowsFixedBytes-1, len(got), err)
		}
		got, err := encodeSQLReadCursor(cursor, nil, sqlRowsFixedBytes, nil)
		if err != nil || len(got) > sqlRowsFixedBytes || cap(got) != len(got) {
			t.Fatalf("limit=%d empty: len=%d cap=%d err=%v", sqlRowsFixedBytes, len(got), cap(got), err)
		}
		if decoded, err := DecodeReplicatedSQLResponse(got); err != nil || decoded.RowCount() != 0 || len(decoded.Columns) != 0 {
			t.Fatalf("empty frame decode: %+v %v", decoded, err)
		}
		tooManyCols := make([]string, colwireMaxCols+1)
		if got, err := encodeSQLReadCursor(cursor, tooManyCols, MaxReplicatedSQLResultBytes, nil); got != nil || !errors.Is(err, errFieldTooLarge) {
			t.Fatalf("tooManyCols: got=%d err=%v", len(got), err)
		}
	})

	t.Run("oversize_and_cancel_keep_pool_clean", func(t *testing.T) {
		var docs store.Segment
		for i := range 8000 {
			raw := fmt.Sprintf(`{"id":%d,"label":"payload-%06d-%x"}`, i, i, i*2654435761)
			if _, err := docs.Append([]byte(raw)); err != nil {
				t.Fatal(err)
			}
		}
		statement, err := query.PrepareStatement(`SELECT id, label FROM docs ORDER BY id`)
		if err != nil {
			t.Fatal(err)
		}
		var exec query.Exec
		defer exec.Release()
		cursor, err := statement.RunInto(&exec, query.FromSegment(&docs), nil)
		if err != nil {
			t.Fatal(err)
		}
		names := statement.Columns()
		want, err := materializeSQLCursor(cursor, names)
		if err != nil {
			t.Fatal(err)
		}
		if len(want) <= sqlReadEncodeMaxPoolCap {
			t.Fatalf("expected oversize fixture > %d bytes, got %d", sqlReadEncodeMaxPoolCap, len(want))
		}
		got, err := encodeSQLReadCursor(cursor, names, MaxReplicatedSQLResultBytes, nil)
		if err != nil || !bytes.Equal(got, want) {
			t.Fatalf("oversize encode mismatch: err=%v len=%d want=%d", err, len(got), len(want))
		}
		var cancel query.CancelFlag
		cancel.Cancel()
		if got, err := encodeSQLReadCursor(cursor, names, MaxReplicatedSQLResultBytes, &cancel); got != nil || !errors.Is(err, query.ErrCanceled) {
			t.Fatalf("canceled oversize encode: got=%d err=%v", len(got), err)
		}
	})
}

func BenchmarkSQLReadCursorEncodingComputed(b *testing.B) {
	for _, count := range []int{1, 32, 256} {
		var docs store.Segment
		for i := range count {
			raw := fmt.Sprintf(`{"id":%d,"v":%d}`, i, i*3+1)
			if _, err := docs.Append([]byte(raw)); err != nil {
				b.Fatal(err)
			}
		}
		statement, err := query.PrepareStatement(`SELECT id, v + 1, v * 2 FROM docs ORDER BY id`)
		if err != nil {
			b.Fatal(err)
		}
		var exec query.Exec
		defer exec.Release()
		cursor, err := statement.RunInto(&exec, query.FromSegment(&docs), nil)
		if err != nil {
			b.Fatal(err)
		}
		names := statement.Columns()
		b.Run(fmt.Sprintf("rows=%d", count), func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				if _, err := encodeSQLReadCursor(cursor, names, MaxReplicatedSQLResultBytes, nil); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
