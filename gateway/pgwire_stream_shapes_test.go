package gateway

import (
	"context"
	"fmt"
	"testing"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/pgwire"
	"github.com/thesyncim/vibedb/sql/driver"
)

// requestCountingParticipants counts the requests a stream sends to its shards.
type requestCountingParticipants struct {
	*distributedtxn.MemoryParticipantStore
	keyPages, valuePages int
}

func (c *requestCountingParticipants) ScanKeyPageInto(ctx context.Context, group uint64, prefix, after []byte, limit int, s *distributedtxn.ScanScratch) ([][]byte, []byte, error) {
	c.keyPages++
	return c.MemoryParticipantStore.ScanKeyPageInto(ctx, group, prefix, after, limit, s)
}

func (c *requestCountingParticipants) ReadMVCCBatch(ctx context.Context, group uint64, keys [][]byte, cut hlc.ReadCut, reader uint64) ([]distributedtxn.ParticipantReadResult, error) {
	c.valuePages++
	return c.MemoryParticipantStore.ReadMVCCBatch(ctx, group, keys, cut, reader)
}

func (c *requestCountingParticipants) ReadMVCCBatchInto(ctx context.Context, group uint64, keys [][]byte, cut hlc.ReadCut, reader uint64, s *distributedtxn.ScanScratch) ([]distributedtxn.ParticipantReadResult, error) {
	c.valuePages++
	return c.MemoryParticipantStore.ReadMVCCBatchInto(ctx, group, keys, cut, reader, s)
}

// countedStreamSession commits rows whose n runs from 0 and whose g repeats
// four times, then opens a transaction so that reads stream from the shards.
func countedStreamSession(b testing.TB, rows int) (*postgresSession, *requestCountingParticipants) {
	b.Helper()
	executor, _ := newSQLRF3TestExecutor(b)
	store := &requestCountingParticipants{MemoryParticipantStore: distributedtxn.NewMemoryParticipantStore()}
	coord, err := distributedtxn.NewInteractiveCoordinator(distributedtxn.InteractiveConfig{
		Clock: hlc.NewClock(nil, 0), Decisions: distributedtxn.NewMemoryDecisionStore(),
		Participants: store, Isolation: distributedtxn.IsolationSerializable,
	})
	if err != nil {
		b.Fatal(err)
	}
	ctx := b.Context()
	session, err := procedureTestBackend(executor, coord, &procedureTestStore{}).NewSession(ctx, pgwire.SessionIdentity{User: "alice", Database: "app"})
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { session.Close() })
	s := session.(*postgresSession)
	begin := func() {
		if err := s.Begin(ctx, driver.TxOptions{}); err != nil {
			b.Fatal(err)
		}
	}
	begin()
	put, err := s.Prepare(ctx, "INSERT INTO messages(id,n,g) VALUES(?,?,?)")
	if err != nil {
		b.Fatal(err)
	}
	for i := range rows {
		if _, err := put.Exec(ctx, []any{fmt.Sprintf("key-%06d", i), int64(i), int64(i / 4)}); err != nil {
			b.Fatal(err)
		}
	}
	put.Close()
	if err := s.Commit(ctx); err != nil {
		b.Fatal(err)
	}
	begin()
	return s, store
}

// BenchmarkStreamShapes runs every stream operator at one, 32 and 4,096
// rows and reports the shard requests of one statement.
func BenchmarkStreamShapes(b *testing.B) {
	for _, n := range []int{1, 32, 4096} {
		s, store := countedStreamSession(b, n)
		for _, tc := range []struct{ name, sql string }{
			{"scan", "SELECT n FROM messages WHERE n>=0"},
			{"limit", "SELECT n FROM messages LIMIT 10"},
			{"order", "SELECT n FROM messages ORDER BY n DESC LIMIT 10"},
			{"sort", "SELECT n FROM messages ORDER BY n DESC"},
			{"aggregate", "SELECT COUNT(*),SUM(n) FROM messages"},
			{"group", "SELECT g,COUNT(*) FROM messages GROUP BY g"},
			{"window", "SELECT n,ROW_NUMBER() OVER (ORDER BY n) FROM messages"},
			{"rows", "SELECT n,ROW_NUMBER() OVER () FROM messages"},
			{"union", "SELECT n FROM messages UNION ALL SELECT g FROM messages"},
			{"join", "SELECT a.n,b.n FROM messages a JOIN messages b ON a.g=b.n"},
			{"left", "SELECT a.n,b.n FROM messages a LEFT JOIN messages b ON a.n=b.g"},
			{"right", "SELECT a.n,b.n FROM messages a RIGHT JOIN messages b ON a.g=b.n"},
			{"full", "SELECT a.n,b.n FROM messages a FULL JOIN messages b ON a.g=b.n"},
			{"range", "SELECT a.n,b.n FROM messages a JOIN messages b ON a.n=b.n+0 AND a.n<b.n+1"},
			{"three", "SELECT a.n,b.n,c.n FROM messages a JOIN messages b ON a.n=b.n JOIN messages c ON b.n=c.n"},
			{"mixed", "SELECT a.n,b.n,c.n FROM messages a LEFT JOIN messages b ON a.n=b.g RIGHT JOIN messages c ON a.n=c.n"},
		} {
			if n == 4096 && (tc.name == "range" || tc.name == "three" || tc.name == "mixed" || tc.name == "full") {
				continue // pairs of pages grow with the square of the input
			}
			b.Run(fmt.Sprintf("%s/%d", tc.name, n), func(b *testing.B) {
				st, err := s.Prepare(b.Context(), tc.sql)
				if err != nil {
					b.Skip(err)
				}
				defer st.Close()
				var rows pgwire.BackendRows
				rows.AllowStreaming(true)
				run := func() {
					if err := st.QueryInto(b.Context(), nil, &rows); err != nil {
						b.Fatal(err)
					}
					if !s.stmtCtxActive {
						b.Skip("materialized")
					}
					for rows.Next() {
					}
					if err := rows.Close(); err != nil {
						b.Fatal(err)
					}
				}
				for range 3 {
					run()
				}
				store.keyPages, store.valuePages = 0, 0
				b.ReportAllocs()
				b.ResetTimer()
				for range b.N {
					run()
				}
				b.ReportMetric(float64(store.keyPages)/float64(b.N), "keypages/op")
				b.ReportMetric(float64(store.valuePages)/float64(b.N), "valuepages/op")
			})
		}
	}
}

// A window without an ordering returns every row of a read page that is
// larger than an output page.
func TestDistributedStreamUnorderedWindowRows(t *testing.T) {
	const n = 3*readPageRows + 5
	s, _ := prepareStreamSelect(t, 0)
	ctx := t.Context()
	put, err := s.Prepare(ctx, "INSERT INTO messages(id,n) VALUES(?,?)")
	if err != nil {
		t.Fatal(err)
	}
	for i := range n {
		if _, err := put.Exec(ctx, []any{fmt.Sprintf("r-%05d", i), int64(i)}); err != nil {
			t.Fatal(err)
		}
	}
	put.Close()
	st, err := s.Prepare(ctx, "SELECT n,ROW_NUMBER() OVER () FROM messages")
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	var rows pgwire.BackendRows
	rows.AllowStreaming(true)
	if err := st.QueryInto(ctx, nil, &rows); err != nil {
		t.Fatal(err)
	}
	count := 0
	for rows.Next() {
		count++
		if got := string(rows.Cell(1).JSON()); got != fmt.Sprint(count) {
			t.Fatalf("row %d is numbered %s", count, got)
		}
	}
	if err := rows.Close(); err != nil || count != n {
		t.Fatalf("%d of %d rows: %v", count, n, err)
	}
}
