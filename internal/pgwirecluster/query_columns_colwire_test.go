package pgwirecluster

import (
	"fmt"
	"path/filepath"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/internal/colwire"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/sql/driver"
)

// TestQueryColumnsColwireRoundTrip verifies driver.Prepared.QueryColumnsInto
// streaming through colwire.StreamWriter and decoding back via colwire.Decoder
// matches the ordinary cursor path row-for-row.
func TestQueryColumnsColwireRoundTrip(t *testing.T) {
	ctx := t.Context()
	db, err := driver.Open(filepath.Join(t.TempDir(), "colwire.vdb"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	s, err := db.NewSession(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	for _, stmt := range []string{
		`CREATE TABLE docs (id TEXT PRIMARY KEY, n INTEGER, label TEXT, doc JSONB)`,
	} {
		if _, err := s.Exec(ctx, stmt); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.Begin(ctx, driver.TxOptions{}); err != nil {
		t.Fatal(err)
	}
	for i := range 650 {
		label := []string{"x", "", "é\n\"", strings.Repeat("long ", 300)}[i%4]
		p, err := s.Prepare(ctx, `INSERT INTO docs (id, n, label, doc) VALUES (?, ?, ?, ?)`)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := p.Exec(ctx, []any{fmt.Sprintf("k%05d", i), i, label, `{"a":1}`}); err != nil {
			p.Close()
			t.Fatal(err)
		}
		p.Close()
	}
	if err := s.Commit(ctx); err != nil {
		t.Fatal(err)
	}

	if err := s.Begin(ctx, driver.TxOptions{Isolation: driver.IsolationSnapshot}); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Rollback(ctx) }()

	for _, tc := range []struct {
		sql     string
		args    []any
		columns bool
	}{
		{`SELECT id, n, label, doc FROM docs`, nil, true},
		{`SELECT label, doc->'a' FROM docs LIMIT 333`, nil, true},
		{`SELECT id, label FROM docs WHERE id > ? AND id <= ?`, []any{"k00100", "k00500"}, true},
		{`SELECT id, n + 1 FROM docs`, nil, false},
	} {
		p, err := s.Prepare(ctx, tc.sql)
		if err != nil {
			t.Fatal(tc.sql, err)
		}
		columns := len(p.Columns())
		w := colwire.NewStreamWriter(columns, colwire.StreamOptions{BatchRows: 300})
		var cursor driver.Cursor
		streamed, err := p.QueryColumnsInto(ctx, tc.args, w, &cursor)
		if err != nil {
			p.Close()
			t.Fatal(tc.sql, err)
		}
		if streamed != tc.columns {
			p.Close()
			t.Fatalf("%s: streamed=%v want %v", tc.sql, streamed, tc.columns)
		}
		var got []string
		if streamed {
			var dec colwire.Decoder
			for wire := w.Finish(); len(wire) != 0; {
				if wire, err = dec.Decode(wire); err != nil {
					p.Close()
					t.Fatal(err)
				}
				cells := make([][]query.Cell, columns)
				for c := range cells {
					if cells[c], err = dec.Column(c); err != nil {
						p.Close()
						t.Fatal(err)
					}
				}
				for r := range dec.Rows() {
					var row strings.Builder
					for c := range cells {
						row.Write(cells[c][r].AppendJSON(nil))
						row.WriteByte('|')
					}
					got = append(got, row.String())
				}
			}
			if cursor.Next() {
				p.Close()
				t.Fatal("streamed columns also opened a cursor")
			}
		} else {
			if w.Rows() != 0 {
				p.Close()
				t.Fatalf("declined read delivered %d rows", w.Rows())
			}
			for cursor.Next() {
				var row strings.Builder
				for c := range columns {
					row.Write(cursor.Cell(c).AppendJSON(nil))
					row.WriteByte('|')
				}
				got = append(got, row.String())
			}
		}
		if err := cursor.Close(); err != nil {
			p.Close()
			t.Fatal(err)
		}
		if err := p.QueryInto(ctx, tc.args, &cursor); err != nil {
			p.Close()
			t.Fatal(err)
		}
		var want []string
		for cursor.Next() {
			var row strings.Builder
			for c := range columns {
				row.Write(cursor.Cell(c).AppendJSON(nil))
				row.WriteByte('|')
			}
			want = append(want, row.String())
		}
		if err := cursor.Close(); err != nil {
			p.Close()
			t.Fatal(err)
		}
		p.Close()
		if len(want) != len(got) {
			t.Fatalf("%s: got %d rows, want %d", tc.sql, len(got), len(want))
		}
		for i := range want {
			if want[i] != got[i] {
				t.Fatalf("%s: row %d = %s, want %s", tc.sql, i, got[i], want[i])
			}
		}
	}
}
