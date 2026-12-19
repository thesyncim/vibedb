package gateway

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"testing"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/pgwire"
	"github.com/thesyncim/vibedb/sql/driver"
)

func prepareStreamSelect(b testing.TB, n int) (*postgresSession, pgwire.BackendStatement) {
	b.Helper()
	executor, _ := newSQLRF3TestExecutor(b)
	coord, err := distributedtxn.NewInteractiveCoordinator(distributedtxn.InteractiveConfig{
		Clock: hlc.NewClock(nil, 0), Decisions: distributedtxn.NewMemoryDecisionStore(),
		Participants: NewShardParticipantAdapter(distributedtxn.NewMemoryParticipantStore()), Isolation: distributedtxn.IsolationSerializable,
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
	if err := s.Begin(ctx, driver.TxOptions{}); err != nil {
		b.Fatal(err)
	}
	ins, err := s.Prepare(ctx, "INSERT INTO messages(id,n) VALUES(?,?)")
	if err != nil {
		b.Fatal(err)
	}
	for i := range n {
		if _, err := ins.Exec(ctx, []any{fmt.Sprintf("key-%06d", i), int64(i)}); err != nil {
			b.Fatal(i, err)
		}
	}
	ins.Close()
	st, err := s.Prepare(ctx, "SELECT n FROM messages WHERE n>=0")
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { st.Close() })
	return s, st
}

func TestDistributedStreamSelect(t *testing.T) {
	const n = 3*readPageRows + 1
	s, st := prepareStreamSelect(t, n)
	var rows pgwire.BackendRows
	rows.AllowStreaming(true)
	if err := st.QueryInto(t.Context(), nil, &rows); err != nil {
		t.Fatal(err)
	}
	if !s.stmtCtxActive {
		t.Fatal("expected streaming statement")
	}
	seen := make(map[int64]bool)
	for rows.Next() {
		v, err := strconv.ParseInt(string(rows.Cell(0).JSON()), 10, 64)
		if err != nil || seen[v] || v < 0 || v >= n {
			t.Fatalf("invalid value %d", v)
		}
		seen[v] = true
	}
	if err := rows.Close(); err != nil {
		t.Fatal(err)
	}
	if s.stmtCtxActive || len(seen) != n {
		t.Fatalf("statement active=%t rows=%d", s.stmtCtxActive, len(seen))
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	if err := st.QueryInto(ctx, nil, &rows); err != nil {
		t.Fatal(err)
	}
	if !rows.Next() {
		t.Fatal("missing first row")
	}
	cancel()
	s.Cancel()
	count := 1
	for rows.Next() {
		count++
	}
	if err := rows.Close(); !errors.Is(err, context.Canceled) || count > scanPageKeys {
		t.Fatalf("canceled scan rows=%d err=%v", count, err)
	}
	s.rows = readPageRows + 1
	if err := st.QueryInto(t.Context(), nil, &rows); err != nil {
		t.Fatal(err)
	}
	// A stream retains one page, so the session quota (which bounds a
	// materialized result) never cuts it short.
	streamed := 0
	for rows.Next() {
		streamed++
	}
	if err := rows.Close(); err != nil || streamed != n {
		t.Fatalf("quota-free stream: rows=%d err=%v want %d", streamed, err, n)
	}
}

func BenchmarkDistributedStreamSelect(b *testing.B) {
	_, st := prepareStreamSelect(b, 3*readPageRows+1)
	for _, tc := range []struct {
		name          string
		stream, early bool
	}{{"materialized", false, false}, {"stream", true, false}, {"first_row", true, true}} {
		b.Run(tc.name, func(b *testing.B) {
			var rows pgwire.BackendRows
			rows.AllowStreaming(tc.stream)
			ctx := b.Context()
			b.ReportAllocs()
			for b.Loop() {
				if err := st.QueryInto(ctx, nil, &rows); err != nil {
					b.Fatal(err)
				}
				for rows.Next() {
					if tc.early {
						break
					}
				}
				if err := rows.Close(); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func TestDistributedStreamWindow(t *testing.T) {
	s, _ := prepareStreamSelect(t, 103)
	for _, tc := range []struct {
		sql   string
		args  []any
		count int
	}{
		{"SELECT n FROM messages WHERE n>=40 LIMIT ? OFFSET ?", []any{int64(33), int64(24)}, 33},
		{"SELECT n FROM messages WHERE n>=40 LIMIT 99 OFFSET 40", nil, 23},
		{"SELECT n FROM messages WHERE n>=40 LIMIT 0", nil, 0},
		{"SELECT n FROM messages WHERE n>=40 OFFSET 62", nil, 1},
		{"SELECT n FROM messages WHERE n>=40 OFFSET 99", nil, 0},
		{"SELECT n FROM messages WHERE n>=40 LIMIT 1 OFFSET 32", nil, 1},
	} {
		t.Run(tc.sql, func(t *testing.T) {
			st, err := s.Prepare(t.Context(), tc.sql)
			if err != nil {
				t.Fatal(err)
			}
			defer st.Close()
			for range 2 {
				var rows pgwire.BackendRows
				rows.AllowStreaming(true)
				if err := st.QueryInto(t.Context(), tc.args, &rows); err != nil {
					t.Fatal(err)
				}
				if !s.stmtCtxActive {
					t.Fatal("materialized")
				}
				var seen [103]bool
				n := 0
				for rows.Next() {
					v, err := strconv.Atoi(string(rows.Cell(0).JSON()))
					if err != nil || v < 40 || v >= len(seen) || seen[v] {
						t.Fatalf("bad row %d (%v)", v, err)
					}
					seen[v] = true
					n++
				}
				if err := rows.Close(); err != nil {
					t.Fatal(err)
				}
				if n != tc.count {
					t.Fatalf("got %d rows, want %d", n, tc.count)
				}
			}
		})
	}
}

func TestStreamPageCapability(t *testing.T) {
	type legacy struct {
		distributedtxn.ParticipantStore
		distributedtxn.ParticipantKeyScanner
	}
	m := distributedtxn.NewMemoryParticipantStore()
	if distributedtxn.CanPageKeys(NewShardParticipantAdapter(legacy{m, m})) {
		t.Fatal("adapter advertised unavailable pager")
	}
	if !distributedtxn.CanPageKeys(NewShardParticipantAdapter(m)) {
		t.Fatal("memory pager not detected")
	}
}

func TestDistributedStreamWorkspaceReuse(t *testing.T) {
	if raceDetectorEnabled {
		t.Skip("race runtime randomly evicts pooled scratch")
	}
	s, _ := prepareStreamSelect(t, 97)
	ctx := t.Context()
	for _, tc := range []struct {
		sql string
		n   int
	}{
		{"SELECT n FROM messages WHERE n>=0", 97},
		{"SELECT n FROM messages ORDER BY n DESC LIMIT 10", 10},
		{"SELECT COUNT(*), SUM(n), MIN(n), MAX(n), AVG(n) FROM messages WHERE n>=2", 1},
	} {
		t.Run(tc.sql, func(t *testing.T) {
			st, err := s.Prepare(ctx, tc.sql)
			if err != nil {
				t.Fatal(err)
			}
			var rows pgwire.BackendRows
			rows.AllowStreaming(true)
			run := func() {
				if err := st.QueryInto(ctx, nil, &rows); err != nil {
					t.Fatal(err)
				}
				n := 0
				for rows.Next() {
					n++
				}
				if err := rows.Close(); err != nil || n != tc.n {
					t.Fatal(n, err)
				}
			}
			for range 4 {
				run()
			}
			if got := testing.AllocsPerRun(100, run); got != 0 {
				t.Errorf("%v allocs per warmed scan", got)
			}
			if s.idleStream == nil || s.idleStream.dtx != nil || s.idleStream.ctx != nil || s.idleStream.snap != nil || s.idleStream.args != nil {
				t.Fatal("idle stream retained execution inputs")
			}
			if err := st.Close(); err != nil || s.idleStream != nil {
				t.Fatalf("workspace outlived plan: %v", err)
			}
		})
	}
}

func TestDistributedStreamAlternatingPlans(t *testing.T) {
	s, _ := prepareStreamSelect(t, 17)
	ctx := t.Context()
	var plans [5]pgwire.BackendStatement
	for i := range plans {
		st, err := s.Prepare(ctx, "SELECT n FROM messages WHERE n>="+strconv.Itoa(i))
		if err != nil {
			t.Fatal(err)
		}
		plans[i] = st
	}
	var rows pgwire.BackendRows
	rows.AllowStreaming(true)
	for _, i := range []int{0, 1, 2, 3, 0, 4, 2, 3, 4, 1} {
		if err := plans[i].QueryInto(ctx, nil, &rows); err != nil {
			t.Fatal(err)
		}
		count := 0
		for rows.Next() {
			count++
		}
		if err := rows.Close(); err != nil || count != 17-i {
			t.Fatalf("plan %d returned %d rows: %v", i, count, err)
		}
	}
	for _, idle := range s.otherStreams {
		if idle == nil || idle.dtx != nil || idle.ctx != nil || idle.snap != nil || idle.args != nil {
			t.Fatal("expected detached workspace")
		}
	}
	for _, st := range plans {
		if err := st.Close(); err != nil {
			t.Fatal(err)
		}
	}
	if s.idleStream != nil || s.otherStreams != [3]*distributedRowStream{} {
		t.Fatal("closed plan retained scan workspace")
	}
}
