package elle_test

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/integration/pgcompat/elle"
	"github.com/thesyncim/vibedb/integration/pgcompat/isolation"
	"github.com/thesyncim/vibedb/integration/pgcompat/pgdiff"
	"github.com/thesyncim/vibedb/pgwire"
	vibedriver "github.com/thesyncim/vibedb/sql/driver"
)

func startInProcessVibeDB(t *testing.T) string {
	t.Helper()
	catalogPath := filepath.Join(t.TempDir(), "catalog.vdb")
	db, err := vibedriver.Open(catalogPath)
	if err != nil {
		t.Fatalf("open vibedb catalog: %v", err)
	}
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Errorf("close vibedb catalog: %v", err)
		}
	})
	srv, err := pgwire.NewServer(db, pgwire.Options{
		Auth:                pgwire.Trust(),
		DefaultTypedResults: true,
	})
	if err != nil {
		t.Fatalf("new pgwire server: %v", err)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		_ = srv.Close()
		t.Fatalf("listen loopback: %v", err)
	}
	done := make(chan error, 1)
	go func() {
		done <- srv.Serve(ln)
	}()
	t.Cleanup(func() {
		if err := srv.Close(); err != nil {
			t.Errorf("close pgwire server: %v", err)
		}
		select {
		case err := <-done:
			if err != nil && !errors.Is(err, pgwire.ErrServerClosed) {
				t.Errorf("pgwire serve error: %v", err)
			}
		case <-time.After(5 * time.Second):
			t.Errorf("timed out waiting for pgwire server shutdown")
		}
	})
	return fmt.Sprintf("postgres://regress@%s/regression?sslmode=disable", ln.Addr().String())
}

func activeTargets(t *testing.T) []isolation.Target {
	t.Helper()
	var targets []isolation.Target
	if dsn := strings.TrimSpace(os.Getenv("VIBEDB_PGDIFF_VIBEDB_DSN")); dsn != "" {
		targets = append(targets, isolation.Target{Kind: isolation.TargetVibeDB, Name: "vibedb", DSN: dsn})
	} else {
		targets = append(targets, isolation.Target{Kind: isolation.TargetVibeDB, Name: "vibedb", DSN: startInProcessVibeDB(t)})
	}
	if pgDSN := strings.TrimSpace(os.Getenv("VIBEDB_PGDIFF_PG_DSN")); pgDSN != "" {
		targets = append(targets, isolation.Target{Kind: isolation.TargetPostgres, Name: "postgres18.6", DSN: pgDSN})
	}
	return targets
}

// TestElleStandalone runs concurrent black-box Elle list-append workloads over
// real pgwire across READ COMMITTED, REPEATABLE READ, and SERIALIZABLE.
func TestElleStandalone(t *testing.T) {
	targets := activeTargets(t)
	levels := []struct {
		iso       string
		forbidden []elle.AnomalyKind
	}{
		{
			iso: "READ COMMITTED",
			forbidden: []elle.AnomalyKind{
				elle.AnomalyG0, elle.AnomalyG1a, elle.AnomalyG1b,
				elle.AnomalyDuplicateAppend, elle.AnomalyInternalRead, elle.AnomalyUnexplainedAppend,
			},
		},
		{
			iso: "REPEATABLE READ",
			forbidden: []elle.AnomalyKind{
				elle.AnomalyG0, elle.AnomalyG1a, elle.AnomalyG1b, elle.AnomalyG1c, elle.AnomalyGSingle,
				elle.AnomalyDuplicateAppend, elle.AnomalyInternalRead, elle.AnomalyUnexplainedAppend,
			},
		},
		{
			iso: "SERIALIZABLE",
			forbidden: []elle.AnomalyKind{
				elle.AnomalyG0, elle.AnomalyG1a, elle.AnomalyG1b, elle.AnomalyG1c,
				elle.AnomalyGSingle, elle.AnomalyGSIa, elle.AnomalyGSIb, elle.AnomalyG2Item,
				elle.AnomalyLostAppend, elle.AnomalyDuplicateAppend, elle.AnomalyInternalRead, elle.AnomalyUnexplainedAppend,
			},
		},
	}

	for _, target := range targets {
		target := target
		t.Run(target.Name, func(t *testing.T) {
			for i, lvl := range levels {
				lvl := lvl
				t.Run(lvl.iso, func(t *testing.T) {
					ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
					defer cancel()
					tbl := fmt.Sprintf("elle_sa_%d_%d", i, time.Now().UnixNano()%1000000)
					rep, err := elle.RunListAppend(ctx, elle.WorkloadConfig{
						Target:        target,
						Table:         tbl,
						Isolation:     lvl.iso,
						Keys:          []int{1, 2, 3, 4},
						Clients:       4,
						TxnsPerClient: 15,
						MinOps:        2,
						MaxOps:        4,
						MaxRetries:    16,
						Seed:          0x5604 + int64(i)*100,
						ReadOnlyRatio: 0.25,
						Timeout:       10 * time.Second,
					})
					if err != nil {
						t.Fatalf("RunListAppend failed: %v", err)
					}
					t.Cleanup(func() {
						dctx, dcancel := context.WithTimeout(context.Background(), 5*time.Second)
						defer dcancel()
						if c, derr := pgdiff.Dial(dctx, target.DSN); derr == nil {
							_, _ = c.Exec(dctx, "DROP TABLE IF EXISTS "+tbl)
							_ = c.Close()
						}
					})
					t.Logf("[%s/%s] committed=%d 40001=%d 40P01=%d other=%d retries=%d max_exceeded=%d edges=%v (ww=%d wr=%d rw=%d) anomalies=%d dur=%s",
						target.Name, lvl.iso,
						rep.Stats.Committed, rep.Stats.Aborted40001, rep.Stats.Aborted40P01, rep.Stats.AbortedOther,
						rep.Stats.Retries, rep.Stats.MaxRetriesExceeded,
						rep.Check.Stats.Edges,
						rep.Check.EdgeCounts[elle.EdgeWW], rep.Check.EdgeCounts[elle.EdgeWR], rep.Check.EdgeCounts[elle.EdgeRW],
						len(rep.Check.Anomalies), rep.Stats.Duration.Round(time.Millisecond),
					)
					if len(rep.Check.Anomalies) > 0 {
						t.Logf("[%s/%s] observed anomalies:\n%s", target.Name, lvl.iso, rep.Check.FormatAnomalies())
					}
					bad := rep.Check.AnomaliesMatching(lvl.forbidden...)
					if len(bad) > 0 {
						t.Errorf("[%s/%s] forbidden isolation anomalies detected (%d):\n%s",
							target.Name, lvl.iso, len(bad), formatWitnesses(bad))
					}
				})
			}
		})
	}
}

// TestElleRF3MultiShard exercises cross-shard 2PC Elle list-append, distributed
// SSI, cross-shard Wait-Die (40P01), and leader-failover fault injection over
// real pgwire backed by two live RF3 Raft shard groups.
func TestElleRF3MultiShard(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping live RF3 multi-shard Elle suite in short mode")
	}
	h := newRF3ClusterHarness(t)
	gw1DSN := h.openGatewayDSN(t)
	gw2DSN := h.openGatewayDSN(t)
	target1 := isolation.Target{Kind: isolation.TargetVibeDB, Name: "rf3-gw1", DSN: gw1DSN}

	keys := []int{h.leftKeys[0], h.leftKeys[1], h.rightKeys[0], h.rightKeys[1]}

	t.Run("cross_shard_2pc_ssi", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
		defer cancel()
		rep, err := elle.RunListAppend(ctx, elle.WorkloadConfig{
			Target:          target1,
			Table:           "elle_kv",
			Isolation:       "SERIALIZABLE",
			Keys:            keys,
			Clients:         4,
			TxnsPerClient:   10,
			MinOps:          2,
			MaxOps:          3,
			MaxRetries:      16,
			Seed:            0x20265604,
			ReadOnlyRatio:   0.2,
			CrossKeyForce:   true,
			SkipCreateTable: true,
			UnwrapJSONText:  true,
			Timeout:         10 * time.Second,
		})
		if err != nil {
			t.Fatalf("RF3 cross-shard RunListAppend failed: %v", err)
		}
		t.Logf("[rf3/SERIALIZABLE] committed=%d 40001=%d 40P01=%d other=%d retries=%d max_exceeded=%d edges=%d (ww=%d wr=%d rw=%d) anomalies=%d dur=%s",
			rep.Stats.Committed, rep.Stats.Aborted40001, rep.Stats.Aborted40P01, rep.Stats.AbortedOther,
			rep.Stats.Retries, rep.Stats.MaxRetriesExceeded,
			rep.Check.Stats.Edges,
			rep.Check.EdgeCounts[elle.EdgeWW], rep.Check.EdgeCounts[elle.EdgeWR], rep.Check.EdgeCounts[elle.EdgeRW],
			len(rep.Check.Anomalies), rep.Stats.Duration.Round(time.Millisecond),
		)
		if !rep.Check.Valid {
			t.Errorf("[rf3/SERIALIZABLE] anomalies detected:\n%s", rep.Check.FormatAnomalies())
		}
	})

	t.Run("cross_shard_wait_die_40P01", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		c1, err := pgdiff.Dial(ctx, gw1DSN)
		if err != nil {
			t.Fatalf("dial gw1: %v", err)
		}
		defer c1.Close()
		c2, err := pgdiff.Dial(ctx, gw2DSN)
		if err != nil {
			t.Fatalf("dial gw2: %v", err)
		}
		defer c2.Close()

		leftK, rightK := h.leftKeys[0], h.rightKeys[0]
		// Ensure rows exist (may already exist from prior subtest).
		_, _ = c1.Exec(ctx, fmt.Sprintf("INSERT INTO elle_kv (id, vals) VALUES (%d, 'wd1')", leftK))
		_, _ = c1.Exec(ctx, fmt.Sprintf("INSERT INTO elle_kv (id, vals) VALUES (%d, 'wd2')", rightK))

		// tx1 (older) locks leftK on left shard via gw1.
		if res, err := c1.Exec(ctx, "BEGIN"); err != nil || res.Err != nil {
			t.Fatalf("tx1 BEGIN: err=%v sql=%v", err, res.Err)
		}
		if res, err := c1.Exec(ctx, fmt.Sprintf("SELECT id FROM elle_kv WHERE id = %d FOR UPDATE", leftK)); err != nil || res.Err != nil {
			t.Fatalf("tx1 lock left: err=%v sql=%v", err, res.Err)
		}

		// Ensure tx2 starts strictly younger across independent gateway HLC clocks.
		time.Sleep(20 * time.Millisecond)

		// tx2 (younger) locks rightK on right shard via gw2.
		if res, err := c2.Exec(ctx, "BEGIN"); err != nil || res.Err != nil {
			t.Fatalf("tx2 BEGIN: err=%v sql=%v", err, res.Err)
		}
		if res, err := c2.Exec(ctx, fmt.Sprintf("SELECT id FROM elle_kv WHERE id = %d FOR UPDATE", rightK)); err != nil || res.Err != nil {
			t.Fatalf("tx2 lock right: err=%v sql=%v", err, res.Err)
		}

		// Older tx1 requests rightK -> waits under Wait-Die.
		tx1Done := make(chan pgdiff.QueryResult, 1)
		tx1Err := make(chan error, 1)
		go func() {
			r, e := c1.Exec(ctx, fmt.Sprintf("SELECT id FROM elle_kv WHERE id = %d FOR UPDATE", rightK))
			if e != nil {
				tx1Err <- e
				return
			}
			tx1Done <- r
		}()
		time.Sleep(60 * time.Millisecond)

		// Younger tx2 requests leftK -> must die with SQLSTATE 40P01!
		res2, err := c2.Exec(ctx, fmt.Sprintf("SELECT id FROM elle_kv WHERE id = %d FOR UPDATE", leftK))
		if err != nil {
			t.Fatalf("tx2 lock left transport: %v", err)
		}
		if res2.Err == nil || res2.Err.Code != "40P01" {
			t.Fatalf("younger tx2 expected SQLSTATE 40P01, got err=%v", res2.Err)
		}
		t.Logf("[rf3/Wait-Die] younger tx2 aborted with SQLSTATE %s as expected", res2.Err.Code)

		_, _ = c2.Exec(ctx, "ROLLBACK")
		select {
		case e := <-tx1Err:
			t.Fatalf("older tx1 error: %v", e)
		case r := <-tx1Done:
			if r.Err != nil {
				t.Fatalf("older tx1 failed after tx2 abort: %v", r.Err)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("older tx1 did not unblock after younger tx2 aborted with 40P01")
		}
		if r, e := c1.Exec(ctx, "COMMIT"); e != nil || r.Err != nil {
			t.Fatalf("older tx1 COMMIT: err=%v sql=%v", e, r.Err)
		}
	})

	t.Run("leader_failover_cross_shard_elle", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
		defer cancel()

		// Clear table before failover workload.
		if c, err := pgdiff.Dial(ctx, gw1DSN); err == nil {
			for _, k := range keys {
				_, _ = c.Exec(ctx, fmt.Sprintf("DELETE FROM elle_kv WHERE id = %d", k))
			}
			_ = c.Close()
		}

		var transfers atomic.Int32
		rep, err := elle.RunListAppend(ctx, elle.WorkloadConfig{
			Target:          target1,
			Table:           "elle_kv",
			Isolation:       "SERIALIZABLE",
			Keys:            keys,
			Clients:         3,
			TxnsPerClient:   15,
			MinOps:          2,
			MaxOps:          3,
			MaxRetries:      20,
			Seed:            0xFA1101,
			ReadOnlyRatio:   0.2,
			CrossKeyForce:   true,
			SkipCreateTable: true,
			UnwrapJSONText:  true,
			AllowUnknown:    true,
			Timeout:         10 * time.Second,
			FaultInjectHook: func(fctx context.Context, committed *atomic.Int64) error {
				// Trigger real Raft leader transfers on both left and right shards while txns run.
				for _, target := range []*rf3ShardGroup{h.left, h.right} {
					waitStart := committed.Load() + 2
					for committed.Load() < waitStart {
						select {
						case <-fctx.Done():
							return nil
						case <-time.After(10 * time.Millisecond):
						}
					}
					// Use outer ctx so leader failover completes cleanly while txns run.
					oldL, newL, oldT, newT, err := h.failoverLeader(ctx, target)
					if err != nil {
						return fmt.Errorf("failover leader on shard %s: %w", target.shard, err)
					}
					transfers.Add(1)
					t.Logf("[rf3/failover] shard=%s leader %d->%d term %d->%d", target.shard, oldL+1, newL+1, oldT, newT)
				}
				return nil
			},
		})
		if err != nil {
			t.Fatalf("RF3 failover RunListAppend failed: %v", err)
		}
		if transfers.Load() < 2 {
			t.Errorf("[rf3/failover] expected 2 real leader transfers (left+right), got %d", transfers.Load())
		}
		t.Logf("[rf3/failover] transfers=%d committed=%d 40001=%d 40P01=%d unknown=%d retries=%d edges=%d (ww=%d wr=%d rw=%d) anomalies=%d dur=%s",
			transfers.Load(), rep.Stats.Committed, rep.Stats.Aborted40001, rep.Stats.Aborted40P01,
			rep.Stats.Unknown, rep.Stats.Retries, rep.Check.Stats.Edges,
			rep.Check.EdgeCounts[elle.EdgeWW], rep.Check.EdgeCounts[elle.EdgeWR], rep.Check.EdgeCounts[elle.EdgeRW],
			len(rep.Check.Anomalies), rep.Stats.Duration.Round(time.Millisecond),
		)
		if !rep.Check.Valid {
			t.Errorf("[rf3/failover] anomalies detected:\n%s", rep.Check.FormatAnomalies())
		}
	})
}

func formatWitnesses(ws []elle.CycleWitness) string {
	var b strings.Builder
	for i, w := range ws {
		if i > 0 {
			b.WriteByte('\n')
		}
		b.WriteString(w.String())
	}
	return b.String()
}
