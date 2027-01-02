package elle_test

import (
	"context"
	"fmt"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/integration/pgcompat/elle"
	"github.com/thesyncim/vibedb/integration/pgcompat/isolation"
	"github.com/thesyncim/vibedb/integration/pgcompat/pgdiff"
)

type layerSpec struct {
	name          string
	kind          isolation.TargetKind
	tables        []elle.TableSpec
	crossKeyForce bool
}

type isoSpec struct {
	iso       string
	forbidden []elle.AnomalyKind
}

func allLayerIsoSpecs() []isoSpec {
	return []isoSpec{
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
				elle.AnomalyG0, elle.AnomalyG1a, elle.AnomalyG1b, elle.AnomalyG1c,
				elle.AnomalyGSingle, elle.AnomalyGSIa,
				elle.AnomalyLostAppend, elle.AnomalyDuplicateAppend,
				elle.AnomalyInternalRead, elle.AnomalyUnexplainedAppend,
			},
		},
		{
			iso: "SERIALIZABLE",
			forbidden: []elle.AnomalyKind{
				elle.AnomalyG0, elle.AnomalyG1a, elle.AnomalyG1b, elle.AnomalyG1c,
				elle.AnomalyGSingle, elle.AnomalyGSIa, elle.AnomalyGSIb, elle.AnomalyG2Item,
				elle.AnomalyLostAppend, elle.AnomalyDuplicateAppend,
				elle.AnomalyInternalRead, elle.AnomalyUnexplainedAppend,
			},
		},
	}
}

func envInt(name string, def int) int {
	v := strings.TrimSpace(os.Getenv(name))
	if v == "" {
		return def
	}
	n, err := strconv.Atoi(v)
	if err != nil || n <= 0 {
		return def
	}
	return n
}

func makeLayerSpecs(prefix string, suffix int64) []layerSpec {
	docKeys := []int{1, 2, 3, 4}
	mixedDocKeys := []int{1, 2}
	mixedColKeys := []int{3, 4}
	specs := []layerSpec{
		{
			name: "document",
			kind: isolation.TargetVibeDB,
			tables: []elle.TableSpec{
				{Name: fmt.Sprintf("%s_doc_%d", prefix, suffix), Using: "", Keys: docKeys},
			},
		},
		{
			name: "columnar",
			kind: isolation.TargetVibeDB,
			tables: []elle.TableSpec{
				{Name: fmt.Sprintf("%s_col_%d", prefix, suffix), Using: "columnar", Keys: docKeys},
			},
		},
		{
			name: "mixed_doc_col",
			kind: isolation.TargetVibeDB,
			tables: []elle.TableSpec{
				{Name: fmt.Sprintf("%s_mx_d_%d", prefix, suffix), Using: "", Keys: mixedDocKeys},
				{Name: fmt.Sprintf("%s_mx_c_%d", prefix, suffix), Using: "columnar", Keys: mixedColKeys},
			},
			crossKeyForce: true,
		},
	}
	if strings.TrimSpace(os.Getenv("VIBEDB_PGDIFF_PG_DSN")) != "" {
		specs = append(specs, layerSpec{
			name: "postgres18.6",
			kind: isolation.TargetPostgres,
			tables: []elle.TableSpec{
				{Name: fmt.Sprintf("%s_pg_%d", prefix, suffix), Using: "", Keys: docKeys},
			},
		})
	}
	return specs
}

func targetForLayer(t *testing.T, kind isolation.TargetKind, name string) isolation.Target {
	t.Helper()
	if kind == isolation.TargetPostgres {
		return isolation.Target{
			Kind: isolation.TargetPostgres,
			Name: name,
			DSN:  strings.TrimSpace(os.Getenv("VIBEDB_PGDIFF_PG_DSN")),
		}
	}
	if dsn := strings.TrimSpace(os.Getenv("VIBEDB_PGDIFF_VIBEDB_DSN")); dsn != "" {
		return isolation.Target{Kind: isolation.TargetVibeDB, Name: name, DSN: dsn}
	}
	return isolation.Target{Kind: isolation.TargetVibeDB, Name: name, DSN: startInProcessVibeDB(t)}
}

func cleanupTables(t *testing.T, target isolation.Target, tables []elle.TableSpec) {
	t.Helper()
	t.Cleanup(func() {
		dctx, dcancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer dcancel()
		c, derr := pgdiff.Dial(dctx, target.DSN)
		if derr != nil {
			return
		}
		defer c.Close()
		for _, ts := range tables {
			_, _ = c.Exec(dctx, "DROP TABLE IF EXISTS "+ts.Name)
		}
	})
}

func anomalySummary(res elle.CheckResult) string {
	if len(res.Anomalies) == 0 {
		return "none"
	}
	counts := make(map[elle.AnomalyKind]int)
	var order []elle.AnomalyKind
	for _, a := range res.Anomalies {
		if counts[a.Anomaly] == 0 {
			order = append(order, a.Anomaly)
		}
		counts[a.Anomaly]++
	}
	var parts []string
	for _, k := range order {
		parts = append(parts, fmt.Sprintf("%s=%d", k, counts[k]))
	}
	return strings.Join(parts, ",")
}

// TestElleAllLayersListAppend runs high-contention black-box Elle list-append
// workloads across VibeDB document, USING columnar, mixed doc+columnar, and
// (when VIBEDB_PGDIFF_PG_DSN is set) live PostgreSQL 18.6.
func TestElleAllLayersListAppend(t *testing.T) {
	clients := envInt("VIBEDB_ELLE_CLIENTS", 16)
	txnsPerClient := envInt("VIBEDB_ELLE_TXNS", 80)
	maxRetries := envInt("VIBEDB_ELLE_MAX_RETRIES", 24)
	if testing.Short() {
		clients = 8
		txnsPerClient = 15
	}
	layerFilter := strings.TrimSpace(os.Getenv("VIBEDB_ELLE_LAYER"))
	isoFilter := strings.TrimSpace(os.Getenv("VIBEDB_ELLE_ISO"))

	levels := allLayerIsoSpecs()
	baseLayers := makeLayerSpecs("ella", time.Now().UnixNano()%1000000)

	for li, base := range baseLayers {
		if layerFilter != "" && !strings.Contains(base.name, layerFilter) {
			continue
		}
		base := base
		t.Run(base.name, func(t *testing.T) {
			for ii, lvl := range levels {
				if isoFilter != "" && !strings.EqualFold(lvl.iso, isoFilter) {
					continue
				}
				lvl := lvl
				t.Run(lvl.iso, func(t *testing.T) {
					target := targetForLayer(t, base.kind, base.name)
					tables := make([]elle.TableSpec, len(base.tables))
					for ti, ts := range base.tables {
						tables[ti] = elle.TableSpec{
							Name:  fmt.Sprintf("%s_%d", ts.Name, ii),
							Using: ts.Using,
							Keys:  ts.Keys,
						}
					}
					cleanupTables(t, target, tables)

					ctx, cancel := context.WithTimeout(context.Background(), 180*time.Second)
					defer cancel()

					rep, err := elle.RunListAppend(ctx, elle.WorkloadConfig{
						Target:        target,
						Tables:        tables,
						Isolation:     lvl.iso,
						Clients:       clients,
						TxnsPerClient: txnsPerClient,
						MinOps:        2,
						MaxOps:        4,
						MaxRetries:    maxRetries,
						Seed:          0x6100 + int64(li)*1000 + int64(ii)*100,
						ReadOnlyRatio: 0.2,
						CrossKeyForce: base.crossKeyForce,
						Timeout:       60 * time.Second,
					})
					if err != nil {
						t.Fatalf("RunListAppend failed: %v", err)
					}

					t.Logf("SUMMARY workload=list-append layer=%s iso=%q clients=%d committed=%d 40001=%d 40P01=%d other=%d unknown=%d retries=%d max_exceeded=%d edges=%d (ww=%d wr=%d rw=%d) anomalies=[%s] dur=%s",
						base.name, lvl.iso, clients,
						rep.Stats.Committed, rep.Stats.Aborted40001, rep.Stats.Aborted40P01, rep.Stats.AbortedOther, rep.Stats.Unknown,
						rep.Stats.Retries, rep.Stats.MaxRetriesExceeded,
						rep.Check.Stats.Edges,
						rep.Check.EdgeCounts[elle.EdgeWW], rep.Check.EdgeCounts[elle.EdgeWR], rep.Check.EdgeCounts[elle.EdgeRW],
						anomalySummary(rep.Check), rep.Stats.Duration.Round(time.Millisecond),
					)
					if len(rep.Check.Anomalies) > 0 {
						t.Logf("[%s/%s] observed anomalies:\n%s", base.name, lvl.iso, rep.Check.FormatAnomalies())
					}
					bad := rep.Check.AnomaliesMatching(lvl.forbidden...)
					if len(bad) > 0 {
						t.Errorf("[%s/%s] forbidden list-append anomalies (%d):\n%s",
							base.name, lvl.iso, len(bad), formatWitnesses(bad))
					}
				})
			}
		})
	}
}

// TestElleAllLayersRWRegister runs high-contention black-box versioned
// rw-register workloads across VibeDB document, USING columnar, mixed
// doc+columnar, and (when VIBEDB_PGDIFF_PG_DSN is set) live PostgreSQL 18.6,
// cross-checking serializability with vibekit/histcheck.CheckSerializable.
func TestElleAllLayersRWRegister(t *testing.T) {
	clients := envInt("VIBEDB_ELLE_CLIENTS", 16)
	txnsPerClient := envInt("VIBEDB_ELLE_TXNS", 80)
	maxRetries := envInt("VIBEDB_ELLE_MAX_RETRIES", 24)
	if testing.Short() {
		clients = 8
		txnsPerClient = 15
	}
	layerFilter := strings.TrimSpace(os.Getenv("VIBEDB_ELLE_LAYER"))
	isoFilter := strings.TrimSpace(os.Getenv("VIBEDB_ELLE_ISO"))

	levels := allLayerIsoSpecs()
	baseLayers := makeLayerSpecs("elrw", time.Now().UnixNano()%1000000)

	for li, base := range baseLayers {
		if layerFilter != "" && !strings.Contains(base.name, layerFilter) {
			continue
		}
		base := base
		t.Run(base.name, func(t *testing.T) {
			for ii, lvl := range levels {
				if isoFilter != "" && !strings.EqualFold(lvl.iso, isoFilter) {
					continue
				}
				lvl := lvl
				t.Run(lvl.iso, func(t *testing.T) {
					target := targetForLayer(t, base.kind, base.name)
					tables := make([]elle.TableSpec, len(base.tables))
					for ti, ts := range base.tables {
						tables[ti] = elle.TableSpec{
							Name:  fmt.Sprintf("%s_%d", ts.Name, ii),
							Using: ts.Using,
							Keys:  ts.Keys,
						}
					}
					cleanupTables(t, target, tables)

					ctx, cancel := context.WithTimeout(context.Background(), 180*time.Second)
					defer cancel()

					rep, err := elle.RunRWRegister(ctx, elle.RWWorkloadConfig{
						Target:        target,
						Tables:        tables,
						Isolation:     lvl.iso,
						Clients:       clients,
						TxnsPerClient: txnsPerClient,
						MinOps:        2,
						MaxOps:        4,
						MaxRetries:    maxRetries,
						Seed:          0x7200 + int64(li)*1000 + int64(ii)*100,
						ReadOnlyRatio: 0.2,
						CrossKeyForce: base.crossKeyForce,
						Timeout:       60 * time.Second,
					})
					if err != nil {
						t.Fatalf("RunRWRegister failed: %v", err)
					}

					hcStatus := "skipped"
					if rep.HistcheckErr != nil {
						hcStatus = "err:" + rep.HistcheckErr.Error()
					} else if rep.HistcheckRan {
						if len(rep.HistcheckRes.Violations) == 0 {
							hcStatus = "ok"
						} else {
							hcStatus = fmt.Sprintf("violations=%d(%s)", len(rep.HistcheckRes.Violations), rep.HistcheckRes.Violations[0].Check)
						}
					}

					t.Logf("SUMMARY workload=rw-register layer=%s iso=%q clients=%d committed=%d 40001=%d 40P01=%d other=%d unknown=%d retries=%d max_exceeded=%d edges=%d (ww=%d wr=%d rw=%d) anomalies=[%s] histcheck=%s dur=%s",
						base.name, lvl.iso, clients,
						rep.Stats.Committed, rep.Stats.Aborted40001, rep.Stats.Aborted40P01, rep.Stats.AbortedOther, rep.Stats.Unknown,
						rep.Stats.Retries, rep.Stats.MaxRetriesExceeded,
						rep.Check.Stats.Edges,
						rep.Check.EdgeCounts[elle.EdgeWW], rep.Check.EdgeCounts[elle.EdgeWR], rep.Check.EdgeCounts[elle.EdgeRW],
						anomalySummary(rep.Check), hcStatus, rep.Stats.Duration.Round(time.Millisecond),
					)
					if len(rep.Check.Anomalies) > 0 {
						t.Logf("[%s/%s] observed anomalies:\n%s", base.name, lvl.iso, rep.Check.FormatAnomalies())
					}
					if rep.HistcheckRan && len(rep.HistcheckRes.Violations) > 0 {
						t.Logf("[%s/%s] histcheck first violation: %s", base.name, lvl.iso, rep.HistcheckRes.Violations[0].String())
					}
					bad := rep.Check.AnomaliesMatching(lvl.forbidden...)
					if len(bad) > 0 {
						t.Errorf("[%s/%s] forbidden rw-register anomalies (%d):\n%s",
							base.name, lvl.iso, len(bad), formatWitnesses(bad))
					}
					if lvl.iso == "SERIALIZABLE" {
						if rep.HistcheckErr != nil {
							t.Errorf("[%s/%s] histcheck error: %v", base.name, lvl.iso, rep.HistcheckErr)
						} else if rep.HistcheckRan && len(rep.HistcheckRes.Violations) > 0 {
							t.Errorf("[%s/%s] histcheck reported non-serializable: %s", base.name, lvl.iso, rep.HistcheckRes.Violations[0].String())
						}
					}
				})
			}
		})
	}
}
