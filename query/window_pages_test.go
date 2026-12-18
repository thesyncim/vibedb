package query

import (
	"fmt"
	"testing"

	"github.com/thesyncim/vibedb/store"
)

func TestWindowPages(t *testing.T) {
	for _, sql := range []string{
		"SELECT id,ROW_NUMBER() OVER () FROM t",
		"SELECT k,RANK() OVER (ORDER BY k DESC) FROM t ORDER BY k DESC",
		"SELECT k,RANK() OVER (ORDER BY k NULLS FIRST) FROM t ORDER BY k NULLS FIRST",
		"SELECT id,ROW_NUMBER() OVER (ORDER BY id),LAG(id) OVER (ORDER BY id) FROM t ORDER BY id LIMIT 6 OFFSET 2",
		"SELECT k,RANK() OVER (ORDER BY k),DENSE_RANK() OVER (ORDER BY k) FROM t ORDER BY k",
		"SELECT k,id,ROW_NUMBER() OVER (PARTITION BY k ORDER BY id DESC), SUM(id) OVER (PARTITION BY k ORDER BY id DESC ROWS UNBOUNDED PRECEDING),AVG(id) OVER (PARTITION BY k ORDER BY id DESC ROWS UNBOUNDED PRECEDING) FROM t ORDER BY k,id DESC",
	} {
		t.Run(sql, func(t *testing.T) {
			s, err := PrepareStatement(sql)
			if err != nil {
				t.Fatal(err)
			}
			defer s.Release()
			var all, page store.Segment
			var out, ref Exec
			defer out.Release()
			defer ref.Release()
			p, err := s.OpenWindowPages(&out, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer p.Close()
			var got []string
			drain := func() {
				for {
					cur, ok, err := p.Next(&out, 3)
					if err != nil {
						t.Fatal(err)
					}
					if !ok {
						break
					}
					for cur.Next() {
						for i := range s.Columns() {
							got = append(got, string(cur.Cell(i).JSON()))
						}
					}
					if !p.Ordered() {
						break
					}
				}
			}
			for i := 0; i < 15; i++ {
				doc := []byte(fmt.Sprintf(`{"id":%d,"k":%d}`, 15-i, i%3))
				if i == 6 {
					doc = []byte(`{"id":9,"k":null}`)
				}
				if _, err := page.Append(doc); err != nil {
					t.Fatal(err)
				}
				if _, err := all.Append(doc); err != nil {
					t.Fatal(err)
				}
				if i%3 == 2 {
					if err := p.Add(&page, nil); err != nil {
						t.Fatal(err)
					}
					if !p.Ordered() {
						drain()
					}
					page.Reset()
				}
			}
			if p.Ordered() {
				drain()
			}
			cur, err := s.RunInto(&ref, FromSegment(&all), nil)
			if err != nil {
				t.Fatal(err)
			}
			var want []string
			for cur.Next() {
				for i := range s.Columns() {
					want = append(want, string(cur.Cell(i).JSON()))
				}
			}
			if fmt.Sprint(got) != fmt.Sprint(want) {
				t.Fatalf("got %v want %v", got, want)
			}
		})
	}
}
