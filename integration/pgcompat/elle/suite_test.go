package elle_test

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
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
				elle.AnomalyG0, elle.AnomalyG1a, elle.AnomalyG1b, elle.AnomalyG1c, elle.AnomalyGSingle, elle.AnomalyGSIa,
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
