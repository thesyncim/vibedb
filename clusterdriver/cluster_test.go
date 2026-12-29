package clusterdriver

import (
	stdsql "database/sql"
	"errors"
	"fmt"
	"path/filepath"
	"sort"
	"strconv"
	"testing"

	"github.com/thesyncim/vibedb/distribution"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	vibejson "github.com/thesyncim/vibejson"
)

func fullManifest(t *testing.T) *distribution.Manifest {
	t.Helper()
	m, err := distribution.NewManifest("d", 1, []distribution.Shard{{
		ID:                   "s0",
		AllocationGeneration: 1,
		Range:                distribution.KeyRange{Start: distribution.KeyspacePoint{}, End: distribution.KeyspaceEnd{Max: true}},
		Leaders:              []distribution.EndpointID{"e0"},
	}})
	if err != nil {
		t.Fatalf("NewManifest full: %v", err)
	}
	return m
}

func newTestBinding(t *testing.T, columns []string, manifest *distribution.Manifest) *PlacementBinding {
	t.Helper()
	pointers := make([]vibejson.CompiledPointer, len(columns))
	for i, col := range columns {
		p, err := vibejson.CompilePointer(col)
		if err != nil {
			t.Fatalf("CompilePointer(%q): %v", col, err)
		}
		pointers[i] = p
	}
	native := distribution.NewNativeMapper(len(columns))
	return &PlacementBinding{
		Placement: distribution.TablePlacement{Table: "t", Distribution: "d", Columns: columns},
		Spec:      distribution.DistributionSpec{Name: "d", Arity: len(columns), MapperVersion: distribution.NativeMapperVersion},
		Mapper:    native,
		Native:    native,
		Manifest:  manifest,
		Pointers:  pointers,
	}
}

func twoShardFixture(t *testing.T) (binding *PlacementBinding, router *distribution.Router, same, diff [2]string) {
	t.Helper()
	mapper := distribution.NewNativeMapper(1)
	type valuePoint struct {
		value string
		point distribution.KeyspacePoint
	}
	points := make([]valuePoint, 0, 64)
	for i := 0; i < 64; i++ {
		v := fmt.Sprintf("tenant-%d", i)
		p, err := mapper.PointFor([]distribution.Scalar{distribution.NewString(v)})
		if err != nil {
			t.Fatalf("PointFor(%q): %v", v, err)
		}
		points = append(points, valuePoint{v, p})
	}
	sort.Slice(points, func(i, j int) bool {
		return distribution.ComparePoints(points[i].point, points[j].point) < 0
	})
	mid := -1
	for k := len(points) / 2; k < len(points); k++ {
		if distribution.ComparePoints(points[k-1].point, points[k].point) < 0 {
			mid = k
			break
		}
	}
	if mid < 2 {
		t.Fatalf("probe values did not yield a usable shard boundary")
	}
	boundary := points[mid].point
	manifest, err := distribution.NewManifest("d", 1, []distribution.Shard{
		{
			ID: "s0", AllocationGeneration: 1,
			Range:   distribution.KeyRange{Start: distribution.KeyspacePoint{}, End: distribution.KeyspaceEnd{Point: boundary}},
			Leaders: []distribution.EndpointID{"e0"},
		},
		{
			ID: "s1", AllocationGeneration: 2,
			Range:   distribution.KeyRange{Start: boundary, End: distribution.KeyspaceEnd{Max: true}},
			Leaders: []distribution.EndpointID{"e1"},
		},
	})
	if err != nil {
		t.Fatalf("NewManifest two-shard: %v", err)
	}
	binding = newTestBinding(t, []string{"/tenant_id"}, manifest)
	router = distribution.NewRouter()
	same = [2]string{points[0].value, points[1].value}
	diff = [2]string{points[0].value, points[mid].value}
	return binding, router, same, diff
}

func oneShardConfig(t *testing.T, table string, columns ...string) distribution.ClusterConfig {
	t.Helper()
	return distribution.ClusterConfig{
		Distributions: []distribution.DistributionSpec{
			{Name: "d", Arity: len(columns), MapperVersion: distribution.NativeMapperVersion},
		},
		Placements: []distribution.TablePlacement{
			{Table: table, Distribution: "d", Columns: columns},
		},
		Manifests: []*distribution.Manifest{fullManifest(t)},
	}
}

func openTestCluster(t *testing.T, cfg distribution.ClusterConfig) *stdsql.DB {
	t.Helper()
	db, err := OpenCluster(filepath.Join(t.TempDir(), "catalog.vdb"), cfg)
	if err != nil {
		t.Fatalf("OpenCluster: %v", err)
	}
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Error(err)
		}
	})
	return db
}

func tenantDoc(tenant, state string) string {
	return fmt.Sprintf(`{"tenant_id":%s,"state":%s}`, strconv.Quote(tenant), strconv.Quote(state))
}

func TestOpenClusterSingleShardEndToEnd(t *testing.T) {
	db := openTestCluster(t, oneShardConfig(t, "docs", "/id"))
	if _, err := db.Exec(`CREATE TABLE docs (id STRING PRIMARY KEY, state STRING)`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO docs VALUES (?)`, `{"id":"a","state":"old"}`); err != nil {
		t.Fatalf("INSERT single: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO docs VALUES (?), (?)`, `{"id":"b","state":"old"}`, `{"id":"c","state":"old"}`); err != nil {
		t.Fatalf("INSERT same-shard multi-row: %v", err)
	}
	if _, err := db.Exec(`UPDATE docs SET "$doc" = ? WHERE id = ?`, `{"id":"a","state":"new"}`, "a"); err != nil {
		t.Fatalf("UPDATE by shard key: %v", err)
	}
	if _, err := db.Exec(`DELETE FROM docs WHERE id = ?`, "c"); err != nil {
		t.Fatalf("DELETE by shard key: %v", err)
	}
	var remaining int
	if err := db.QueryRow(`SELECT count(*) FROM docs`).Scan(&remaining); err != nil {
		t.Fatalf("SELECT count: %v", err)
	}
	if remaining != 2 {
		t.Fatalf("rows after mutations = %d, want 2", remaining)
	}
}

func TestOpenClusterTransactionRoutesThroughPreflight(t *testing.T) {
	db := openTestCluster(t, oneShardConfig(t, "docs", "/id"))
	if _, err := db.Exec(`CREATE TABLE docs (id STRING PRIMARY KEY)`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	tx, err := db.Begin()
	if err != nil {
		t.Fatalf("Begin: %v", err)
	}
	if _, err := tx.Exec(`INSERT INTO docs VALUES (?), (?)`, `{"id":"a"}`, `{"id":"b"}`); err != nil {
		t.Fatalf("tx INSERT: %v", err)
	}
	if _, err := tx.Exec(`DELETE FROM docs WHERE id = ?`, "a"); err != nil {
		t.Fatalf("tx DELETE by shard key: %v", err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	var remaining int
	if err := db.QueryRow(`SELECT count(*) FROM docs`).Scan(&remaining); err != nil {
		t.Fatalf("SELECT count: %v", err)
	}
	if remaining != 1 {
		t.Fatalf("rows after tx = %d, want 1", remaining)
	}
}

func TestOpenClusterRejectsScatterUpdateAndDelete(t *testing.T) {
	db := openTestCluster(t, oneShardConfig(t, "docs", "/id"))
	if _, err := db.Exec(`CREATE TABLE docs (id STRING PRIMARY KEY, state STRING)`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO docs VALUES (?)`, `{"id":"a","state":"old"}`); err != nil {
		t.Fatalf("INSERT: %v", err)
	}
	_, err := db.Exec(`DELETE FROM docs WHERE state = ?`, "old")
	if !errors.Is(err, ErrScatterWrite) {
		t.Fatalf("scatter DELETE error = %v, want ErrScatterWrite", err)
	}
	_, err = db.Exec(`UPDATE docs SET "$doc" = ? WHERE state = ?`, `{"id":"a","state":"new"}`, "old")
	if !errors.Is(err, ErrScatterWrite) {
		t.Fatalf("scatter UPDATE error = %v, want ErrScatterWrite", err)
	}
	var state string
	if err := db.QueryRow(`SELECT state FROM docs WHERE id = ?`, "a").Scan(&state); err != nil {
		t.Fatalf("SELECT state: %v", err)
	}
	if state != "old" {
		t.Fatalf("state after refused writes = %q, want old", state)
	}
}

func TestOpenClusterValidatesConfig(t *testing.T) {
	cfg := distribution.ClusterConfig{
		Distributions: []distribution.DistributionSpec{
			{Name: "d", Arity: 2, MapperVersion: distribution.NativeMapperVersion},
		},
		Placements: []distribution.TablePlacement{
			{Table: "docs", Distribution: "d", Columns: []string{"/id"}},
		},
		Manifests: []*distribution.Manifest{fullManifest(t)},
	}
	_, err := OpenCluster(filepath.Join(t.TempDir(), "catalog.vdb"), cfg)
	if !errors.Is(err, distribution.ErrInvalidPlacement) {
		t.Fatalf("OpenCluster invalid config = %v, want ErrInvalidPlacement", err)
	}
}

func TestOpenClusterRejectsNonLocalShardKeyAtCreate(t *testing.T) {
	db := openTestCluster(t, oneShardConfig(t, "docs", "/tenant"))
	_, err := db.Exec(`CREATE TABLE docs (id STRING PRIMARY KEY, tenant STRING)`)
	if !errors.Is(err, ErrShardKeyNotLocal) {
		t.Fatalf("CREATE non-local placement = %v, want ErrShardKeyNotLocal", err)
	}
	if _, err := db.Exec(`INSERT INTO docs VALUES (?)`, `{"id":"a"}`); !errors.Is(err, sqldriver.ErrTableNotFound) {
		t.Fatalf("INSERT after refused CREATE = %v, want ErrTableNotFound", err)
	}
}

func TestOpenClusterValidatesOpenedSchema(t *testing.T) {
	path := filepath.Join(t.TempDir(), "catalog.vdb")
	plain, err := stdsql.Open("vibedb", path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := plain.Exec(`CREATE TABLE docs (id STRING PRIMARY KEY, tenant STRING)`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	if err := plain.Close(); err != nil {
		t.Fatal(err)
	}
	_, err = OpenCluster(path, oneShardConfig(t, "docs", "/tenant"))
	if !errors.Is(err, ErrShardKeyNotLocal) {
		t.Fatalf("OpenCluster non-local existing schema = %v, want ErrShardKeyNotLocal", err)
	}
	db, err := OpenCluster(path, oneShardConfig(t, "docs", "/id"))
	if err != nil {
		t.Fatalf("OpenCluster after released lock: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestOpenClusterLeavesUnplacedTablesUnrouted(t *testing.T) {
	db := openTestCluster(t, oneShardConfig(t, "docs", "/id"))
	if _, err := db.Exec(`CREATE TABLE notes (id STRING PRIMARY KEY, body STRING)`); err != nil {
		t.Fatalf("CREATE TABLE notes: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO notes VALUES (?)`, `{"id":"a","body":"x"}`); err != nil {
		t.Fatalf("INSERT notes: %v", err)
	}
	if _, err := db.Exec(`DELETE FROM notes WHERE body = ?`, "x"); err != nil {
		t.Fatalf("DELETE unplaced by non-key predicate: %v", err)
	}
	var remaining int
	if err := db.QueryRow(`SELECT count(*) FROM notes`).Scan(&remaining); err != nil {
		t.Fatalf("SELECT count: %v", err)
	}
	if remaining != 0 {
		t.Fatalf("notes rows after delete = %d, want 0", remaining)
	}
}
