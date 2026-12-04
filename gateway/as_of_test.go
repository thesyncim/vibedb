package gateway

import (
	"errors"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/shardservice"
	sqlast "github.com/thesyncim/vibedb/sql"
)

func TestApplyAsOfSystemTimeResolvesRelativeAbsoluteAndFollowerRead(t *testing.T) {
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	clock := hlc.NewClock(func() int64 { return now.UnixNano() }, hlc.DefaultMaxOffset)

	t.Run("relative duration", func(t *testing.T) {
		var q Query
		p := Profile{}
		err := applyAsOfSystemTime(&sqlast.AsOfSystemTime{Raw: "-5s"}, clock, &q, &p)
		if err != nil {
			t.Fatalf("applyAsOfSystemTime: %v", err)
		}
		if p.ReadPolicy != shardservice.ReadStale || p.Staleness != 5*time.Second {
			t.Fatalf("profile = (%v, %v), want (ReadStale, 5s)", p.ReadPolicy, p.Staleness)
		}
		want := now.Add(-5 * time.Second).UnixNano()
		if q.ReadCut.WallTime != want {
			t.Fatalf("ReadCut = %d, want %d", q.ReadCut.WallTime, want)
		}
	})

	t.Run("follower_read_timestamp", func(t *testing.T) {
		var q Query
		p := Profile{}
		err := applyAsOfSystemTime(&sqlast.AsOfSystemTime{FollowerRead: true}, clock, &q, &p)
		if err != nil {
			t.Fatalf("applyAsOfSystemTime: %v", err)
		}
		if p.ReadPolicy != shardservice.ReadStale || p.Staleness != defaultFollowerReadStaleness {
			t.Fatalf("profile = (%v, %v)", p.ReadPolicy, p.Staleness)
		}
	})

	t.Run("absolute rfc3339", func(t *testing.T) {
		var q Query
		p := Profile{}
		target := now.Add(-10 * time.Second)
		err := applyAsOfSystemTime(&sqlast.AsOfSystemTime{Raw: target.Format(time.RFC3339Nano)}, clock, &q, &p)
		if err != nil {
			t.Fatalf("applyAsOfSystemTime: %v", err)
		}
		if p.ReadPolicy != shardservice.ReadStale || q.ReadCut.WallTime != target.UnixNano() {
			t.Fatalf("got (%v, %d), want (ReadStale, %d)", p.ReadPolicy, q.ReadCut.WallTime, target.UnixNano())
		}
	})

	t.Run("future timestamp rejected", func(t *testing.T) {
		var q Query
		p := Profile{}
		future := now.Add(hlc.DefaultMaxOffset + time.Second)
		err := applyAsOfSystemTime(&sqlast.AsOfSystemTime{Raw: future.Format(time.RFC3339Nano)}, clock, &q, &p)
		if !errors.Is(err, ErrReadStaleness) {
			t.Fatalf("future err = %v, want ErrReadStaleness", err)
		}
	})

	t.Run("invalid literal rejected", func(t *testing.T) {
		var q Query
		p := Profile{}
		err := applyAsOfSystemTime(&sqlast.AsOfSystemTime{Raw: "not-a-timestamp"}, clock, &q, &p)
		if !errors.Is(err, ErrReadStaleness) {
			t.Fatalf("invalid err = %v, want ErrReadStaleness", err)
		}
	})
}

func TestAsOfSystemTimePropagatesSingleReadCutAcrossMultiGroupJoin(t *testing.T) {
	client, _ := newTwoShardCluster(t, 3)
	t.Cleanup(func() { _ = client.Close() })
	config := testConfig(t)
	config.Placements = append(config.Placements, distribution.TablePlacement{
		Table: "users", Distribution: "tenant_data", Columns: []string{"/tenant_id"},
	})
	snap, err := NewSnapshot(config, testEndpoints(), 9)
	if err != nil {
		t.Fatal(err)
	}
	executor := NewExecutor(client, NewCatalogHolder(snap), Options{})

	joinSQL := `SELECT messages.n, users.name FROM messages JOIN users ON messages.tenant_id = users.tenant_id AS OF SYSTEM TIME '-5s'`
	prepared, err := snap.Prepare(t.Context(), joinSQL)
	if err != nil {
		t.Fatalf("Prepare: %v", err)
	}
	asOf := prepared.statement.Select.AsOfSystemTimeClause()
	if asOf == nil || asOf.Raw != "-5s" {
		t.Fatalf("AsOfSystemTimeClause = %+v, want -5s", asOf)
	}
	q := Query{SQL: joinSQL, Class: ClassBatch}
	profile := DefaultProfiles()[ClassBatch]
	if err := applyAsOfSystemTime(asOf, executor.HLCClock(), &q, &profile); err != nil {
		t.Fatalf("applyAsOfSystemTime: %v", err)
	}
	if q.ReadCut.IsEmpty() || profile.ReadPolicy != shardservice.ReadStale {
		t.Fatalf("expected non-empty ReadCut and ReadStale, got (%v, %v)", q.ReadCut, profile.ReadPolicy)
	}
	sp, err := executor.planCoordinator(t.Context(), snap, q, prepared, profile, nil)
	if err != nil {
		t.Fatalf("planCoordinator: %v", err)
	}
	if len(sp.dispatch.calls) == 0 {
		t.Fatal("expected shard calls for multi-table join")
	}
	for i, call := range sp.dispatch.calls {
		if call.req.ReadPolicy != shardservice.ReadStale {
			t.Fatalf("call[%d] ReadPolicy = %v, want ReadStale", i, call.req.ReadPolicy)
		}
		if call.req.ReadCut != q.ReadCut {
			t.Fatalf("call[%d] ReadCut = %v, want single gateway ReadCut %v", i, call.req.ReadCut, q.ReadCut)
		}
	}
}
