package query

import (
	"fmt"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/store"
)

func TestWindowPages(t *testing.T) {
	for _, sql := range []string{
		"SELECT id, LEAD(id) OVER (ORDER BY id),LEAD(id,5,-1) OVER (ORDER BY id) FROM t ORDER BY id LIMIT 8 OFFSET 3",
		"SELECT id, LEAD(id,0) OVER (ORDER BY id) FROM t ORDER BY id",
		"SELECT id, LEAD(id,2,99) OVER (PARTITION BY k ORDER BY id),SUM(id) OVER (PARTITION BY k ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND 2 FOLLOWING),COUNT(*) OVER (PARTITION BY k ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND 2 FOLLOWING),LAST_VALUE(id) OVER (PARTITION BY k ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND 2 FOLLOWING) FROM t ORDER BY k,id",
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
			if strings.Contains(sql, "LEAD") {
				out.Options.IntermediateBytes = 128
				out.Options.SpillDirectory = t.TempDir()
			}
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
				if p.lookahead > 0 && len(p.sorted.runs) == 0 {
					t.Fatal("did not exercise spill merge")
				}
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

func TestWindowPagesDistant(t *testing.T) {
	const sql = `SELECT id, LEAD(id,65,-1) OVER (PARTITION BY k ORDER BY id),
	LEAD(id,2000000000,99) OVER (PARTITION BY k ORDER BY id),
	SUM(id) OVER (PARTITION BY k ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND 65 FOLLOWING),
	COUNT(*) OVER (PARTITION BY k ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND 65 FOLLOWING),
	LAST_VALUE(id) OVER (PARTITION BY k ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND 90 FOLLOWING),
	LEAD(id,2) OVER (PARTITION BY k ORDER BY id),
	AVG(id) OVER (PARTITION BY k ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)
	FROM t ORDER BY k,id`
	s, err := PrepareStatement(sql)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Release()
	var all store.Segment
	for i := 299; i >= 0; i-- {
		if _, err := all.Append([]byte(fmt.Sprintf(`{"k":%d,"id":%d}`, i/100, i))); err != nil {
			t.Fatal(err)
		}
	}
	for _, budget := range []int64{0, 4096, 0} {
		var out Exec
		out.Options.IntermediateBytes = budget
		out.Options.SpillDirectory = t.TempDir()
		p, err := s.OpenWindowPages(&out, nil)
		if err != nil {
			t.Fatal(err)
		}
		if err = p.Add(&all, nil); err != nil {
			t.Fatal(err)
		}
		if (len(p.sorted.runs) > 0) != (budget > 0) {
			t.Fatal("unexpected spill")
		}
		n := 0
		for {
			c, ok, err := p.Next(&out, 7)
			if err != nil {
				t.Fatal(err)
			}
			if !ok {
				break
			}
			for c.Next() {
				base := n / 100 * 100
				end := base + 99
				last := min(n+65, end)
				lead := n + 65
				if lead > end {
					lead = -1
				}
				for i, v := range []int{n, lead, 99, (base + last) * (last - base + 1) / 2, last - base + 1, min(n+90, end)} {
					if got, ok := c.Cell(i).Float64(); !ok || got != float64(v) {
						t.Fatalf("budget %d row %d column %d: got %s want %d", budget, n, i, c.Cell(i).JSON(), v)
					}
				}
				if got, ok := c.Cell(7).Float64(); !ok || got != float64(base)+49.5 {
					t.Fatal("unbounded AVG", n, got)
				}
				if got, ok := c.Cell(6).Float64(); n+2 <= end && (!ok || got != float64(n+2)) || n+2 > end && !c.Cell(6).IsNull() {
					t.Fatal("short LEAD", n, got)
				}
				n++
			}
		}
		if n != 300 {
			t.Fatal(n)
		}
		if err = p.Close(); err != nil {
			t.Fatal(err)
		}
		out.Release()
	}
}
