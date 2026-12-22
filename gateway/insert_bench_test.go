package gateway

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/hlc"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/sql/driver"
)

// newInsertHarness serves a plain and a checked table on two shards from
// in-memory participants that count round trips.
func newInsertHarness(tb testing.TB) (*Executor, *distributedtxn.InteractiveCoordinator, *countingParticipants) {
	tb.Helper()
	exec, _ := buildFKTestSnapshot(tb, []struct {
		name string
		ddl  string
	}{
		{"plain", `CREATE TABLE plain (id TEXT PRIMARY KEY, grp TEXT, qty INTEGER)`},
		{"checked", `CREATE TABLE checked (id TEXT PRIMARY KEY, grp TEXT NOT NULL DEFAULT 'none', qty INTEGER CHECK (qty > 0))`},
	}, false)
	parts := &countingParticipants{ShardParticipantAdapter: NewShardParticipantAdapter(distributedtxn.NewMemoryParticipantStore())}
	coord, err := distributedtxn.NewInteractiveCoordinator(distributedtxn.InteractiveConfig{
		Clock:        hlc.NewClock(nil, 0),
		Decisions:    distributedtxn.NewMemoryDecisionStore(),
		Participants: parts,
		Isolation:    distributedtxn.IsolationSerializable,
	})
	if err != nil {
		tb.Fatal(err)
	}
	return exec, coord, parts
}

// BenchmarkInteractiveInsert measures one INSERT statement inside an
// interactive cluster transaction, from the parsed statement to staged
// writes, against in-memory participants. rt/op counts participant round
// trips; ns/row is gateway work per row, rollback included.
func BenchmarkInteractiveInsert(b *testing.B) {
	exec, coord, parts := newInsertHarness(b)
	ctx := context.Background()
	for _, c := range []struct {
		name, prefix string
		rows         int
	}{
		{"plain/rows=1", "INSERT INTO plain (id, grp, qty) VALUES ", 1},
		{"plain/rows=100", "INSERT INTO plain (id, grp, qty) VALUES ", 100},
		{"plain/rows=1000", "INSERT INTO plain (id, grp, qty) VALUES ", 1000},
		{"checked/rows=1", "INSERT INTO checked (id, qty) VALUES ", 1},
		{"checked/rows=100", "INSERT INTO checked (id, qty) VALUES ", 100},
	} {
		b.Run(c.name, func(b *testing.B) {
			var text strings.Builder
			text.WriteString(c.prefix)
			for i := range c.rows {
				if i > 0 {
					text.WriteString(", ")
				}
				if strings.HasPrefix(c.name, "plain") {
					fmt.Fprintf(&text, "('k%06d', 'group-%d', %d)", i, i%7, i+1)
				} else {
					fmt.Fprintf(&text, "('k%06d', %d)", i, i+1)
				}
			}
			var parser sqlast.Parser
			var parsed sqlast.Statement
			if err := parser.ParseStatement(&parsed, text.String()); err != nil {
				b.Fatal(err)
			}
			var ws DistributedTxWorkspace
			run := func() {
				s, err := exec.BeginDistributedTxInto(ctx, coord, driver.TxOptions{}, &ws)
				if err != nil {
					b.Fatal(err)
				}
				res, err := s.ExecParsed(ctx, &parsed, text.String(), nil)
				if err != nil || res.RowsAffected != int64(c.rows) {
					b.Fatalf("%d rows, %v", res.RowsAffected, err)
				}
				if err := s.Rollback(ctx); err != nil {
					b.Fatal(err)
				}
			}
			run()
			parts.reset()
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				run()
			}
			b.StopTimer()
			trips := parts.points.Load() + parts.batches.Load() + parts.pages.Load()
			b.ReportMetric(float64(trips)/float64(b.N), "rt/op")
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*c.rows), "ns/row")
		})
	}
}
