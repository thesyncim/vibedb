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
	"github.com/thesyncim/vibedb/query"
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
	if err := rows.Close(); !errors.Is(err, context.Canceled) || count > readPageRows {
		t.Fatalf("canceled scan rows=%d err=%v", count, err)
	}
	s.rows = readPageRows + 1
	if err := st.QueryInto(t.Context(), nil, &rows); err != nil {
		t.Fatal(err)
	}
	for rows.Next() {
	}
	if err := rows.Close(); !errors.Is(err, query.ErrResultBudget) {
		t.Fatalf("budget reset across batches: %v", err)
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
