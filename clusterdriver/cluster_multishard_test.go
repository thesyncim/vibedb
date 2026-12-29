package clusterdriver

import (
	stdsql "database/sql"
	"errors"
	"testing"

	"github.com/thesyncim/vibedb/distribution"
)

func twoShardClusterConfig(t *testing.T, table string) (cfg distribution.ClusterConfig, same, diff [2]string) {
	t.Helper()
	binding, _, same, diff := twoShardFixture(t)
	cfg = distribution.ClusterConfig{
		Distributions: []distribution.DistributionSpec{
			{Name: "d", Arity: 1, MapperVersion: distribution.NativeMapperVersion},
		},
		Placements: []distribution.TablePlacement{
			{Table: table, Distribution: "d", Columns: []string{"/tenant_id"}},
		},
		Manifests: []*distribution.Manifest{binding.Manifest},
	}
	return cfg, same, diff
}

func openTwoShardDocs(t *testing.T) (db *stdsql.DB, same, diff [2]string) {
	t.Helper()
	cfg, same, diff := twoShardClusterConfig(t, "docs")
	db = openTestCluster(t, cfg)
	if _, err := db.Exec(`CREATE TABLE docs (tenant_id STRING PRIMARY KEY, state STRING)`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	return db, same, diff
}

func countDocs(t *testing.T, db *stdsql.DB) int {
	t.Helper()
	var n int
	if err := db.QueryRow(`SELECT count(*) FROM docs`).Scan(&n); err != nil {
		t.Fatalf("SELECT count: %v", err)
	}
	return n
}

func TestClusterMultiShardSameShardInsertAccepted(t *testing.T) {
	db, same, _ := openTwoShardDocs(t)
	if _, err := db.Exec(`INSERT INTO docs VALUES (?), (?)`,
		tenantDoc(same[0], "a"), tenantDoc(same[1], "b")); err != nil {
		t.Fatalf("same-shard multi-row INSERT: %v", err)
	}
	if got := countDocs(t, db); got != 2 {
		t.Fatalf("rows after same-shard INSERT = %d, want 2", got)
	}
}

func TestClusterMultiShardCrossShardInsertRejectedBeforeExecution(t *testing.T) {
	db, _, diff := openTwoShardDocs(t)
	_, err := db.Exec(`INSERT INTO docs VALUES (?), (?)`,
		tenantDoc(diff[0], "a"), tenantDoc(diff[1], "b"))
	if !errors.Is(err, ErrCrossShardWrite) {
		t.Fatalf("cross-shard INSERT error = %v, want ErrCrossShardWrite", err)
	}
	if got := countDocs(t, db); got != 0 {
		t.Fatalf("rows persisted after rejected cross-shard INSERT = %d, want 0", got)
	}
}

func TestClusterMultiShardTransactionCrossShardInsertRejected(t *testing.T) {
	db, _, diff := openTwoShardDocs(t)
	tx, err := db.Begin()
	if err != nil {
		t.Fatalf("Begin: %v", err)
	}
	_, err = tx.Exec(`INSERT INTO docs VALUES (?), (?)`,
		tenantDoc(diff[0], "a"), tenantDoc(diff[1], "b"))
	if !errors.Is(err, ErrCrossShardWrite) {
		t.Fatalf("tx cross-shard INSERT error = %v, want ErrCrossShardWrite", err)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatalf("Rollback: %v", err)
	}
	if got := countDocs(t, db); got != 0 {
		t.Fatalf("rows after rejected tx INSERT = %d, want 0", got)
	}
}

func TestClusterMultiShardShardKeyImmutable(t *testing.T) {
	db, _, diff := openTwoShardDocs(t)
	if _, err := db.Exec(`INSERT INTO docs VALUES (?)`, tenantDoc(diff[0], "old")); err != nil {
		t.Fatalf("seed INSERT: %v", err)
	}
	_, err := db.Exec(`UPDATE docs SET "$doc" = ? WHERE tenant_id = ?`,
		tenantDoc(diff[1], "moved"), diff[0])
	if !errors.Is(err, ErrShardKeyImmutable) {
		t.Fatalf("shard-key move UPDATE error = %v, want ErrShardKeyImmutable", err)
	}
	var state string
	if err := db.QueryRow(`SELECT state FROM docs WHERE tenant_id = ?`, diff[0]).Scan(&state); err != nil {
		t.Fatalf("SELECT original row: %v", err)
	}
	if state != "old" {
		t.Fatalf("original row state = %q, want old", state)
	}
	var moved int
	if err := db.QueryRow(`SELECT count(*) FROM docs WHERE tenant_id = ?`, diff[1]).Scan(&moved); err != nil {
		t.Fatalf("SELECT moved row: %v", err)
	}
	if moved != 0 {
		t.Fatalf("moved rows = %d, want 0", moved)
	}
	_, err = db.Exec(`UPDATE docs SET tenant_id = ? WHERE tenant_id = ?`, diff[1], diff[0])
	if !errors.Is(err, ErrShardKeyImmutable) {
		t.Fatalf("column shard-key move error = %v, want ErrShardKeyImmutable", err)
	}
	tx, err := db.Begin()
	if err != nil {
		t.Fatalf("Begin: %v", err)
	}
	_, err = tx.Exec(`UPDATE docs SET tenant_id = ? WHERE tenant_id = ?`, diff[1], diff[0])
	if !errors.Is(err, ErrShardKeyImmutable) {
		_ = tx.Rollback()
		t.Fatalf("transaction column shard-key move error = %v, want ErrShardKeyImmutable", err)
	}
	_ = tx.Rollback()
	if err := db.QueryRow(`SELECT state FROM docs WHERE tenant_id = ?`, diff[0]).Scan(&state); err != nil || state != "old" {
		t.Fatalf("row after refused column moves = (%q, %v), want (old, nil)", state, err)
	}
}

func TestClusterMultiShardRejectsMultiShardDeleteAndUpdate(t *testing.T) {
	db, _, diff := openTwoShardDocs(t)
	if _, err := db.Exec(`INSERT INTO docs VALUES (?)`, tenantDoc(diff[0], "old")); err != nil {
		t.Fatalf("seed s0: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO docs VALUES (?)`, tenantDoc(diff[1], "old")); err != nil {
		t.Fatalf("seed s1: %v", err)
	}
	_, err := db.Exec(`DELETE FROM docs WHERE tenant_id = ? OR tenant_id = ?`, diff[0], diff[1])
	if !errors.Is(err, ErrScatterWrite) {
		t.Fatalf("multi-shard DELETE error = %v, want ErrScatterWrite", err)
	}
	_, err = db.Exec(`UPDATE docs SET "$doc" = ? WHERE tenant_id = ? OR tenant_id = ?`,
		tenantDoc(diff[0], "new"), diff[0], diff[1])
	if !errors.Is(err, ErrScatterWrite) {
		t.Fatalf("multi-shard UPDATE error = %v, want ErrScatterWrite", err)
	}
	if got := countDocs(t, db); got != 2 {
		t.Fatalf("rows after refused multi-shard writes = %d, want 2", got)
	}
}

func TestClusterMultiShardSingleShardDeleteAndUpdate(t *testing.T) {
	db, _, diff := openTwoShardDocs(t)
	if _, err := db.Exec(`INSERT INTO docs VALUES (?)`, tenantDoc(diff[0], "old")); err != nil {
		t.Fatalf("seed s0: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO docs VALUES (?)`, tenantDoc(diff[1], "keep")); err != nil {
		t.Fatalf("seed s1: %v", err)
	}
	if _, err := db.Exec(`UPDATE docs SET "$doc" = ? WHERE tenant_id = ?`,
		tenantDoc(diff[0], "new"), diff[0]); err != nil {
		t.Fatalf("single-shard UPDATE: %v", err)
	}
	if _, err := db.Exec(`DELETE FROM docs WHERE tenant_id = ?`, diff[0]); err != nil {
		t.Fatalf("single-shard DELETE: %v", err)
	}
	var count int
	if err := db.QueryRow(`SELECT count(*) FROM docs WHERE tenant_id = ?`, diff[0]).Scan(&count); err != nil {
		t.Fatalf("SELECT deleted row: %v", err)
	}
	if count != 0 {
		t.Fatalf("s0 rows after DELETE = %d, want 0", count)
	}
	var kept string
	if err := db.QueryRow(`SELECT state FROM docs WHERE tenant_id = ?`, diff[1]).Scan(&kept); err != nil {
		t.Fatalf("SELECT kept s1 row: %v", err)
	}
	if kept != "keep" {
		t.Fatalf("s1 state = %q, want keep", kept)
	}
}
