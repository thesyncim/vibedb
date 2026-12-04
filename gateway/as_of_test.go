package gateway

import (
	"errors"
	"testing"
	"time"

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
