package clusterdriver

import (
	"fmt"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"testing"
)

func BenchmarkReplicatedPagesShapes(b *testing.B) {
	for _, sql := range []string{
		"SELECT id,source_id FROM docs",
		"SELECT id FROM docs LIMIT 10",
		"SELECT id FROM docs ORDER BY target_id DESC, id LIMIT 10",
		"SELECT source_id,count(*) FROM docs GROUP BY source_id",
		"SELECT count(*),sum(source_id) FROM docs",
	} {
		for _, input := range []int{32, 1024} {
			b.Run(fmt.Sprintf("%s/%d", sql, input), func(b *testing.B) {
				p, _ := partialCursorInput(b, sql)
				var pages sqldriver.ReplicatedPages
				run := func() {
					if err := p.OpenPages(b.Context(), nil, &pages); err != nil {
						b.Fatal(err)
					}
					for {
						c, ok, err := pages.Next(b.Context(), input)
						if err != nil {
							b.Fatal(err)
						}
						if !ok {
							break
						}
						for c.Next() {
						}
					}
					if err := pages.Close(); err != nil {
						b.Fatal(err)
					}
				}
				for range 3 {
					run()
				}
				b.ReportAllocs()
				b.ResetTimer()
				for range b.N {
					run()
				}
			})
		}
	}
}
