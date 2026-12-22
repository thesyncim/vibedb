package shardservice

import (
	"fmt"
	"testing"

	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/store"
)

// Gateway operators keep the rows of a cursor page while they ask for more
// pages. Later pages, and the end of the statement, must not change them.
func TestSQLCursorPagesOwnTheirRows(t *testing.T) {
	const rows, pages = 900, 6
	// Text in templates, dictionaries and plain, escaped text, a float that
	// keeps its spelling, a document and a NULL.
	doc := func(i, salt int) string {
		note := "null"
		if i%5 != 0 {
			note = fmt.Sprintf(`"line\n%d of %x"`, i, (i+salt)*7919)
		}
		return fmt.Sprintf(`{"id":%d,"day":"2024-03-%02d","kind":"kind-%d","price":%d.50,"note":%s,"tags":{"n":%d,"s":"t%d"}}`,
			i+salt, 1+(i+salt)%28, (i+salt)%3, i+salt, note, i+salt, i+salt)
	}
	const sql = `SELECT id, day, kind, price, note, tags FROM docs`
	// A page producer reads every input page into one segment.
	docs := new(store.Segment)
	segment := func(salt int) *store.Segment {
		docs.Reset()
		for i := range rows {
			if _, err := docs.Append([]byte(doc(i, salt))); err != nil {
				t.Fatal(err)
			}
		}
		return docs
	}
	for _, inProcess := range []bool{false, true} {
		t.Run(fmt.Sprintf("inProcess=%v", inProcess), func(t *testing.T) {
			statement, err := query.PrepareStatement(sql)
			if err != nil {
				t.Fatal(err)
			}
			var exec query.Exec
			defer exec.Release()
			c := &sqlCursor{id: 1}
			for _, name := range statement.Columns() {
				c.columns = append(c.columns, Column{Name: name, TypeOID: pgOIDJSON})
			}
			spell := func(r *ShardResponse) (out []string) {
				for i := range r.Rows.Len() {
					for _, cell := range JSONRow(&r.Rows, i) {
						out = append(out, fmt.Sprintf("%v %s", cell.Null, cell.Bytes))
					}
				}
				return out
			}
			run := func(salt int) (kept []*ShardResponse, want [][]string) {
				if c.pending, err = statement.RunInto(&exec, query.FromSegment(segment(salt)), nil); err != nil {
					t.Fatal(err)
				}
				for range pages {
					response, more, err := c.page(t.Context(), 4096, inProcess, nil)
					if err != nil || !more {
						t.Fatalf("page: more=%v, %v", more, err)
					}
					page := response.sqlResult
					if !inProcess {
						if page, err = DecodeReplicatedSQLResponseInto(response.Value, nil); err != nil {
							t.Fatal(err)
						}
					}
					if page.Rows.Len() == 0 {
						t.Fatal("empty page")
					}
					kept, want = append(kept, page), append(want, spell(page))
				}
				return kept, want
			}
			kept, want := run(0)
			// Another input of the same size reuses the segment, the
			// executor, the writers and the decoders.
			run(100_000)
			for i, page := range kept {
				got := spell(page)
				if len(got) != len(want[i]) {
					t.Fatalf("page %d has %d cells, had %d", i, len(got), len(want[i]))
				}
				for j := range got {
					if got[j] != want[i][j] {
						t.Fatalf("page %d cell %d became %q, was %q", i, j, got[j], want[i][j])
					}
				}
			}
		})
	}
}
