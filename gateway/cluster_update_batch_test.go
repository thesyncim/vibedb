package gateway

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/hlc"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/sql/driver"
)

func newUpdateBatchHarness(tb testing.TB, rows int) (*Executor, *distributedtxn.InteractiveCoordinator, *countingParticipants) {
	tb.Helper()
	exec0, base := buildFKTestSnapshot(tb, []struct {
		name string
		ddl  string
	}{
		{"items", `CREATE TABLE items (id INTEGER PRIMARY KEY, u INTEGER UNIQUE, n INTEGER)`},
	}, false)
	cfg := base.config
	cfg.Distributions = append([]distribution.DistributionSpec(nil), cfg.Distributions...)
	cfg.Manifests = append(base.config.Manifests[:0:0], base.config.Manifests...)
	cfg.Placements = append([]distribution.TablePlacement(nil), cfg.Placements...)
	replicatedDescs := append([]ReplicatedShardDescriptor(nil), base.replicatedDescriptors()...)
	profiles := append([]ReplicatedTableProfile(nil), base.replicatedTableProfiles()...)
	decls := append([]ReplicatedTableDeclaration(nil), base.ReplicatedTableDeclarations()...)
	indexes := append([]IndexDescriptor(nil), base.indexDescriptors()...)

	idxDist := distribution.DistributionName("dist_items_uq_u")
	dSpec := base.config.Distributions[0]
	dSpec.Name = idxDist
	cfg.Distributions = append(cfg.Distributions, dSpec)
	baseManifest := base.config.Manifests[0]
	shards := make([]distribution.Shard, baseManifest.ShardCount())
	for sIdx := range shards {
		sh, _ := baseManifest.ShardInfo(sIdx)
		shards[sIdx] = sh
	}
	mCfg, err := distribution.NewManifest(idxDist, baseManifest.Version(), shards)
	if err != nil {
		tb.Fatal(err)
	}
	cfg.Manifests = append(cfg.Manifests, mCfg)
	cfg.Placements = append(cfg.Placements, distribution.TablePlacement{Table: "items__uq_u", Distribution: idxDist, Columns: []string{"/u"}})
	prof := base.replicatedTableProfiles()[0]
	prof.Table = "items__uq_u"
	prof.Relation = 9
	prof.PrimaryKeys = []string{"/u"}
	profiles = append(profiles, prof)
	for _, rd := range base.replicatedDescriptors() {
		if rd.Distribution == base.config.Distributions[0].Name {
			copyRD := rd
			copyRD.Distribution = idxDist
			copyRD.Group.GroupID[0] += 99
			replicatedDescs = append(replicatedDescs, copyRD)
		}
	}
	indexes = append(indexes, IndexDescriptor{
		IndexID:      501,
		Incarnation:  1,
		Table:        "items",
		Name:         "uq_u",
		Relation:     "items__uq_u",
		Paths:        []string{"/u"},
		LocatorPaths: []string{"/id"},
		PrimaryPaths: []string{"/id"},
		Flags:        IndexGlobal | IndexUnique | IndexOrdered,
		Lifecycle:    IndexReady,
	})
	snap, err := NewSnapshotWithReplicatedTableMetadata(
		cfg, base.endpoints, base.Generation()+1,
		indexes, base.statistics.Descriptors(), replicatedDescs,
		profiles, decls,
	)
	if err != nil {
		tb.Fatal(err)
	}
	exec := NewExecutor(exec0.client, NewCatalogHolder(snap), Options{})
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
	if rows > 0 {
		ctx := context.Background()
		var ws DistributedTxWorkspace
		sess, err := exec.BeginDistributedTxInto(ctx, coord, driver.TxOptions{}, &ws)
		if err != nil {
			tb.Fatal(err)
		}
		var b strings.Builder
		b.WriteString("INSERT INTO items (id, u, n) VALUES ")
		for i := range rows {
			if i > 0 {
				b.WriteByte(',')
			}
			fmt.Fprintf(&b, "(%d, %d, %d)", i, i, i)
		}
		text := b.String()
		var parser sqlast.Parser
		var parsed sqlast.Statement
		if err := parser.ParseStatement(&parsed, text); err != nil {
			tb.Fatal(err)
		}
		if _, err := sess.ExecParsed(ctx, &parsed, text, nil); err != nil {
			tb.Fatal(err)
		}
		if _, err := sess.Commit(ctx); err != nil {
			tb.Fatal(err)
		}
	}
	return exec, coord, parts
}

func runTxSQL(tb testing.TB, exec *Executor, coord *distributedtxn.InteractiveCoordinator, parts *countingParticipants, text string) (driver.Result, int64, int64, int64, error) {
	tb.Helper()
	ctx := context.Background()
	var parser sqlast.Parser
	var parsed sqlast.Statement
	if err := parser.ParseStatement(&parsed, text); err != nil {
		tb.Fatal(err)
	}
	var ws DistributedTxWorkspace
	sess, err := exec.BeginDistributedTxInto(ctx, coord, driver.TxOptions{}, &ws)
	if err != nil {
		tb.Fatal(err)
	}
	defer func() { _ = sess.Rollback(ctx) }()
	parts.reset()
	res, err := sess.ExecParsed(ctx, &parsed, text, nil)
	return res, parts.points.Load(), parts.batches.Load(), parts.pages.Load(), err
}

func TestClusterUpdateDeleteBatchReads(t *testing.T) {
	exec, coord, parts := newUpdateBatchHarness(t, 100)

	// 1. UPDATE 100 rows changing a unique global index (no collision).
	res, pts, batches, pages, err := runTxSQL(t, exec, coord, parts, "UPDATE items SET u = u + 1000")
	if err != nil || res.RowsAffected != 100 {
		t.Fatalf("update u+1000: rows=%d err=%v", res.RowsAffected, err)
	}
	t.Logf("UPDATE 100 unique: points=%d batches=%d pages=%d", pts, batches, pages)

	// 2. UPDATE 100 rows shifting u = u + 1 collides with row 1's old u (PG16: 23505).
	_, pts, batches, pages, err = runTxSQL(t, exec, coord, parts, "UPDATE items SET u = u + 1")
	if !errors.Is(err, driver.ErrUniqueConstraint) {
		t.Fatalf("update u+1: want ErrUniqueConstraint, got %v", err)
	}
	t.Logf("UPDATE 100 u+1 collision: points=%d batches=%d pages=%d", pts, batches, pages)

	// 3. UPDATE 100 rows shifting u = u - 1 succeeds because each earlier row frees its value first.
	res, pts, batches, pages, err = runTxSQL(t, exec, coord, parts, "UPDATE items SET u = u - 1")
	if err != nil || res.RowsAffected != 100 {
		t.Fatalf("update u-1: rows=%d err=%v", res.RowsAffected, err)
	}
	t.Logf("UPDATE 100 u-1 chain: points=%d batches=%d pages=%d", pts, batches, pages)

	// 4. UPDATE 2 rows swapping unique values (0 <-> 1) fails with 23505.
	_, _, _, _, err = runTxSQL(t, exec, coord, parts, "UPDATE items SET u = 1 - u WHERE id IN (0, 1)")
	if !errors.Is(err, driver.ErrUniqueConstraint) {
		t.Fatalf("update swap: want ErrUniqueConstraint, got %v", err)
	}

	// 5. UPDATE 100 rows shifting primary key id = id + 1000.
	res, pts, batches, pages, err = runTxSQL(t, exec, coord, parts, "UPDATE items SET id = id + 1000")
	if err != nil || res.RowsAffected != 100 {
		t.Fatalf("update id+1000: rows=%d err=%v", res.RowsAffected, err)
	}
	t.Logf("UPDATE 100 pk move: points=%d batches=%d pages=%d", pts, batches, pages)

	// 6. UPDATE 100 rows shifting primary key id = id - 1 succeeds (chain).
	res, pts, batches, pages, err = runTxSQL(t, exec, coord, parts, "UPDATE items SET id = id - 1")
	if err != nil || res.RowsAffected != 100 {
		t.Fatalf("update id-1: rows=%d err=%v", res.RowsAffected, err)
	}
	t.Logf("UPDATE 100 pk chain: points=%d batches=%d pages=%d", pts, batches, pages)

	// 7. UPDATE 1 row changing unique column.
	res, pts, batches, pages, err = runTxSQL(t, exec, coord, parts, "UPDATE items SET u = 9999 WHERE id = 0")
	if err != nil || res.RowsAffected != 1 {
		t.Fatalf("update 1 unique: rows=%d err=%v", res.RowsAffected, err)
	}
	t.Logf("UPDATE 1 unique: points=%d batches=%d pages=%d", pts, batches, pages)

	// 8. DELETE 100 rows with global unique index.
	res, pts, batches, pages, err = runTxSQL(t, exec, coord, parts, "DELETE FROM items")
	if err != nil || res.RowsAffected != 100 {
		t.Fatalf("delete 100: rows=%d err=%v", res.RowsAffected, err)
	}
	t.Logf("DELETE 100 indexed: points=%d batches=%d pages=%d", pts, batches, pages)
}

func BenchmarkClusterUpdateDeleteUnique(b *testing.B) {
	for _, tc := range []struct {
		name string
		rows int
		sql  string
	}{
		{"update-1-unique", 100, "UPDATE items SET u = 9999 WHERE id = 0"},
		{"update-100-unique", 100, "UPDATE items SET u = u + 1000"},
		{"update-100-pk-move", 100, "UPDATE items SET id = id + 1000"},
		{"delete-100-indexed", 100, "DELETE FROM items"},
	} {
		b.Run(tc.name, func(b *testing.B) {
			exec, coord, parts := newUpdateBatchHarness(b, tc.rows)
			var parser sqlast.Parser
			var parsed sqlast.Statement
			if err := parser.ParseStatement(&parsed, tc.sql); err != nil {
				b.Fatal(err)
			}
			ctx := context.Background()
			var ws DistributedTxWorkspace
			run := func() {
				sess, err := exec.BeginDistributedTxInto(ctx, coord, driver.TxOptions{}, &ws)
				if err != nil {
					b.Fatal(err)
				}
				if _, err := sess.ExecParsed(ctx, &parsed, tc.sql, nil); err != nil {
					b.Fatal(err)
				}
				if err := sess.Rollback(ctx); err != nil {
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
			b.ReportMetric(float64(parts.points.Load()+parts.batches.Load()+parts.pages.Load())/float64(b.N), "rt/op")
		})
	}
}
