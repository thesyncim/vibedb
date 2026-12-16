//go:build !race

package gateway

import (
	"testing"

	"github.com/thesyncim/vibedb"
)

func TestUnifiedSQLSessionZeroAlloc(t *testing.T) {
	for _, mode := range []string{"memory", "file", "gateway", "gateway-shards", "network"} {
		t.Run(mode, func(t *testing.T) {
			db := unifiedSession(t, mode)
			defer db.Close()
			ctx := t.Context()
			const q = "SELECT graph_distance(?, ?)"
			p, err := db.Prepare(ctx, q)
			if err != nil {
				t.Fatal(err)
			}
			defer p.Close()
			var rows vibedb.Cursor
			args := []any{0, 2}
			for _, prepared := range []bool{false, true} {
				run := func() {
					var err error
					if prepared {
						err = p.QueryInto(ctx, args, &rows)
					} else {
						err = db.QueryInto(ctx, q, args, &rows)
					}
					if err != nil || !rows.Next() {
						t.Fatal("missing row", err)
					}
					if got, ok := rows.Cell(0).Int64(); !ok || got != 2 {
						t.Fatal(got, ok)
					}
					if err := rows.Close(); err != nil {
						t.Fatal(err)
					}
				}
				run()
				if n := testing.AllocsPerRun(1000, run); n != 0 {
					t.Errorf("prepared=%v: %v allocations per read", prepared, n)
				}
			}
		})
	}
}
