package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/dbimage"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibejson"
)

func promotionFixture(t testing.TB, dir string) (string, string) {
	t.Helper()
	path := filepath.Join(dir, "local")
	schema := filepath.Join(dir, "schema")
	ddl := "CREATE TABLE dev_local (id TEXT PRIMARY KEY, kind TEXT NOT NULL)"
	idx := "CREATE INDEX by_kind ON dev_local (kind)"
	localExec(t, path, ddl, idx, "INSERT INTO dev_local (id,kind) VALUES ('a','b')")
	if err := os.WriteFile(schema, []byte(ddl+"; "+idx), 0600); err != nil {
		t.Fatal(err)
	}
	return path, schema
}

func localExec(t testing.TB, path string, sql ...string) {
	t.Helper()
	db, err := sqldriver.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	s, err := db.NewSession(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, q := range sql {
		if _, err = s.Exec(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	if err = errors.Join(s.Close(), db.Close()); err != nil {
		t.Fatal(err)
	}
}

func TestPromotion(t *testing.T) {
	shard := os.Getenv("VIBEDB_PHYSICAL_TEST_SHARD_BINARY")
	if shard == "" {
		t.Skip("requires vibedb-shard")
	}
	if phase := os.Getenv("VDB_PROMOTION_CRASH"); phase != "" {
		args := os.Args[len(os.Args)-4:]
		var schemas []string
		if args[3] != "" {
			schemas = []string{args[3]}
		}
		err := promote(args[0], args[1], args[2], shard, schemas, func(point string) error {
			if point == phase {
				os.Exit(76)
			}
			return nil
		})
		t.Fatalf("did not crash at %s: %v", phase, err)
	}
	dir, err := os.MkdirTemp("/tmp", "vdbp-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(dir)
	path, schema := promotionFixture(t, dir)
	localExec(t, path, "CREATE FUNCTION check_id() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN IF NEW.id = 'denied' THEN RAISE EXCEPTION 'blocked id'; END IF; RETURN NEW; END; $$",
		"CREATE TRIGGER check_key BEFORE INSERT OR UPDATE ON dev_local FOR EACH ROW EXECUTE FUNCTION check_id()",
		"CREATE FUNCTION uppercase_kind() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN NEW.kind := UPPER(NEW.kind); RETURN NEW; END; $$",
		"CREATE TRIGGER normalize_kind BEFORE INSERT ON dev_local FOR EACH ROW EXECUTE FUNCTION uppercase_kind()",
		"CREATE PROCEDURE imported(k TEXT) LANGUAGE SQL AS $$ INSERT INTO dev_local (id,kind) VALUES ($1,'retained') $$")
	root := filepath.Join(dir, "rf3")
	ports, err := reserveDevPorts(1)
	if err != nil {
		t.Fatal(err)
	}
	crash := func(phase, source, listen, ddl string) {
		cmd := exec.Command(os.Args[0], "-test.run=^TestPromotion$", "--", root, source, listen, ddl)
		cmd.Env = append(os.Environ(), "VDB_PROMOTION_CRASH="+phase)
		out, err := cmd.CombinedOutput()
		if cmd.ProcessState == nil || cmd.ProcessState.ExitCode() != 76 {
			t.Fatalf("%v %s", err, out)
		}
		if unlock, e := lockDevCluster(root); e == nil {
			unlock()
			t.Fatal("unpublished cluster available")
		}
	}
	crash("seed", path, ports[0], schema)
	localExec(t, path)
	crash("fenced", "", "", "")
	if err = cancelPromotion(root); err == nil {
		t.Fatal("cancelled after fence")
	}
	if db, e := sqldriver.Open(path); e == nil {
		db.Close()
		t.Fatal("promoted source writable")
	}
	unlock, err := lockClusterRoot(root)
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- awaitPromotion(t.Context(), root, shard) }()
	select {
	case e := <-done:
		unlock()
		t.Fatal("standby bypassed owner", e)
	case <-time.After(100 * time.Millisecond):
	}
	unlock()
	if err = <-done; err != nil {
		t.Fatal(err)
	}
	if err = promote(root, "", "", shard, nil, nil); err != nil {
		t.Fatal(err)
	}
	j, err := dbimage.ReadJob(root)
	if err != nil || j.Phase != "active" || j.Completed != 3 {
		t.Fatal(j, err)
	}
	if _, err = exec.LookPath("psql"); err == nil {
		checkPromotionQuorum(t, root, ports[0], shard)
	}
}

func checkPromotionQuorum(t *testing.T, root, listen, shard string) {
	checkPromotionRead(t, root, listen, shard,
		promotionRead{"SELECT id FROM dev_local WHERE kind = 'b'", "a"},
		promotionRead{"CALL imported('denied')", "ERROR:  blocked id"},
		promotionRead{"CALL imported('replayed')", "CALL"},
		promotionRead{"SELECT kind FROM dev_local WHERE id = 'replayed'", "RETAINED"},
		promotionRead{"DROP PROCEDURE imported(TEXT)", "DROP PROCEDURE"},
	)
	// Restart the quorum from the original job. A repeated import would
	// resurrect the dropped definition and make CREATE fail.
	checkPromotionRead(t, root, listen, shard,
		promotionRead{"CREATE PROCEDURE imported(k TEXT) LANGUAGE SQL AS $$ INSERT INTO dev_local (id,kind) VALUES ($1,'fresh') $$", "CREATE PROCEDURE"},
		promotionRead{"CALL imported('new')", "CALL"},
		promotionRead{"SELECT kind FROM dev_local WHERE id = 'new'", "FRESH"},
	)
}

type promotionRead struct{ query, want string }

func checkPromotionRead(t *testing.T, root, listen, shard string, checks ...promotionRead) {
	t.Helper()
	var cluster devClusterManifest
	b, err := os.ReadFile(filepath.Join(root, "cluster.vibejson"))
	if err != nil {
		t.Fatal(err)
	}
	if err = vibejson.Unmarshal(b, &cluster); err != nil {
		t.Fatal(err)
	}
	var children []*devChild
	defer func() {
		stopDevChildren(children)
		if t.Failed() {
			for _, child := range children {
				t.Log(child.diagnostics.String())
			}
		}
	}()
	// Keep one voter unreachable throughout election and the first read.
	for _, node := range cluster.NodeManifests[:2] {
		child, err := startDevChild(shard, []string{"serve-node", "-manifest", node.ServeManifest}, "vibedb-shard RF3 ready")
		if err != nil {
			t.Fatal(err)
		}
		children = append(children, child)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	var out []byte
	for _, check := range checks {
		for {
			cmd := exec.CommandContext(ctx, "psql", "-XAt", "postgresql://local@"+listen+"/vibedb?sslmode=disable", "-c", check.query)
			out, err = cmd.CombinedOutput()
			if err != nil && strings.HasPrefix(check.want, "ERROR:") && strings.Contains(string(out), strings.TrimSpace(strings.TrimPrefix(check.want, "ERROR:"))) {
				break
			}
			if err == nil && strings.Trim(strings.TrimSpace(string(out)), "\"") == check.want {
				break
			}
			select {
			case <-ctx.Done():
				t.Fatalf("no quorum read %s: %v: %s", check.query, err, out)
			case <-children[0].done:
				t.Fatalf("node exited: %s", out)
			case <-time.After(150 * time.Millisecond):
			}
		}
	}
}

func columnarSource(t testing.TB, dir string) (string, string) {
	t.Helper()
	src, schema := emptyColumnarSource(t, dir)
	localExec(t, src, "INSERT INTO dev_local (id,kind) VALUES ('a','b'), ('x','y')")
	return src, schema
}

func emptyColumnarSource(t testing.TB, dir string) (string, string) {
	t.Helper()
	src, schema := filepath.Join(dir, "local"), filepath.Join(dir, "schema")
	const ddl = "CREATE TABLE dev_local (id TEXT PRIMARY KEY, kind TEXT NOT NULL) USING columnar"
	localExec(t, src, ddl)
	if err := os.WriteFile(schema, []byte(ddl), 0600); err != nil {
		t.Fatal(err)
	}
	return src, schema
}

func TestPromotionColumnar(t *testing.T) {
	shard := os.Getenv("VIBEDB_PHYSICAL_TEST_SHARD_BINARY")
	if shard == "" {
		t.Skip("requires vibedb-shard")
	}
	dir, err := os.MkdirTemp("/tmp", "vcol-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(dir)
	path, schema := columnarSource(t, dir)
	active := filepath.Join(dir, "rf3")
	ports, err := reserveDevPorts(1)
	if err != nil {
		t.Fatal(err)
	}
	if err := promote(active, path, ports[0], shard, []string{schema}, nil); err != nil {
		t.Fatal(err)
	}
	// The store checks the physical layout against this identity on open.
	// Verify all three members retained the declared storage format.
	inv, err := readDevTableInventory(filepath.Join(active, "tables.vibejson"))
	if err != nil {
		t.Fatal(err)
	}
	verified := 0
	for _, table := range inv.Tables {
		if table.Table != "dev_local" {
			continue
		}
		for _, member := range table.GroupRoots {
			raw, err := readDevFile(filepath.Join(member, "sql-identity.vibejson"), 1<<20)
			if err != nil {
				t.Fatal(err)
			}
			var id sqldriver.ReplicatedShardStoreIdentity
			if err = id.UnmarshalJSON(raw); err != nil || len(id.Relations) != 1 || !id.Relations[0].Columnar {
				t.Fatalf("wrong promoted layout in %s: %v", member, err)
			}
			verified++
		}
	}
	if verified != 3 {
		t.Fatalf("verified %d members", verified)
	}
	if _, err = exec.LookPath("psql"); err == nil {
		checkPromotionRead(t, active, ports[0], shard,
			promotionRead{"SELECT kind FROM dev_local WHERE id = 'a'", "b"},
			promotionRead{"SELECT count(*) FROM dev_local", "2"},
			promotionRead{"UPDATE dev_local SET kind='changed' WHERE id='x'", "UPDATE 1"},
			promotionRead{"SELECT kind FROM dev_local WHERE id='x'", "changed"})
	}
}

func BenchmarkPromotion(b *testing.B) { benchmarkPromotion(b, benchmarkSource) }
func BenchmarkPromotionColumnar(b *testing.B) {
	benchmarkPromotion(b, func(b *testing.B, dir string) (string, string) {
		path, schema := columnarSource(b, dir)
		return fillBenchmarkSource(b, path, schema)
	})
}
func benchmarkPromotion(b *testing.B, source func(*testing.B, string) (string, string)) {
	shard := os.Getenv("VIBEDB_PHYSICAL_TEST_SHARD_BINARY")
	if shard == "" {
		b.Skip("requires vibedb-shard")
	}
	dir := b.TempDir()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		b.StopTimer()
		src := filepath.Join(dir, fmt.Sprint(i))
		if err := os.Mkdir(src, 0700); err != nil {
			b.Fatal(err)
		}
		path, schema := source(b, src)
		b.StartTimer()
		if err := promote(filepath.Join(src, "rf3"), path, "", shard, []string{schema}, nil); err != nil {
			b.Fatal(err)
		}
	}
}

func benchmarkSource(b *testing.B, dir string) (string, string) {
	b.Helper()
	src, schema := promotionFixture(b, dir)
	return fillBenchmarkSource(b, src, schema)
}

func fillBenchmarkSource(b *testing.B, src, schema string) (string, string) {
	b.Helper()
	var inserts []string
	for i := 0; i < 10000; i += 50 {
		var values []string
		for k := i; k < i+50; k++ {
			values = append(values, fmt.Sprintf("('key%d','kind%d')", k, k%100))
		}
		inserts = append(inserts, "INSERT INTO dev_local (id,kind) VALUES "+strings.Join(values, ","))
	}
	localExec(b, src, inserts...)
	return src, schema
}

func BenchmarkImagePreparedPoint(b *testing.B) {
	ctx := b.Context()
	for _, mode := range []string{"memory", "local"} {
		b.Run(mode, func(b *testing.B) {
			var s *sqldriver.Session
			var err error
			if mode == "local" {
				db, e := sqldriver.Open(filepath.Join(b.TempDir(), "local"))
				if e != nil {
					b.Fatal(e)
				}
				defer db.Close()
				s, err = db.NewSession(ctx)
				if err != nil {
					b.Fatal(err)
				}
			} else {
				s = sqldriver.NewMemorySession()
			}
			defer s.Close()
			for _, q := range []string{"CREATE TABLE points (id INTEGER PRIMARY KEY, n INTEGER NOT NULL)", "INSERT INTO points (id,n) VALUES (1,42)"} {
				if _, err = s.Exec(ctx, q); err != nil {
					b.Fatal(err)
				}
			}
			p, err := s.Prepare(ctx, "SELECT n FROM points WHERE id = ?")
			if err != nil {
				b.Fatal(err)
			}
			defer p.Close()
			args := []any{int64(1)}
			var rows sqldriver.Cursor
			b.ReportAllocs()
			for b.Loop() {
				if err = p.QueryInto(ctx, args, &rows); err != nil || !rows.Next() {
					b.Fatal(err)
				}
				if err = rows.Close(); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// BenchmarkPromotionMultiTable keeps data tiny to expose the cost of
// repeated plan and identity checks as additional groups are provisioned.
func BenchmarkPromotionMultiTable(b *testing.B) {
	shard := os.Getenv("VIBEDB_PHYSICAL_TEST_SHARD_BINARY")
	if shard == "" {
		b.Skip("requires vibedb-shard")
	}
	b.ReportAllocs()
	for b.Loop() {
		b.StopTimer()
		dir, err := os.MkdirTemp("/tmp", "vdbmulti-")
		if err != nil {
			b.Fatal(err)
		}
		b.Cleanup(func() { os.RemoveAll(dir) })
		path, schema := promotionFixture(b, dir)
		schemas := []string{schema}
		for i := 1; i < 4; i++ {
			ddl := fmt.Sprintf("CREATE TABLE dev_items%d (id TEXT PRIMARY KEY, kind TEXT NOT NULL)", i)
			localExec(b, path, ddl, fmt.Sprintf("INSERT INTO dev_items%d (id,kind) VALUES ('a','b')", i))
			file := filepath.Join(dir, fmt.Sprintf("items%d.sql", i))
			if err := os.WriteFile(file, []byte(ddl), 0600); err != nil {
				b.Fatal(err)
			}
			schemas = append(schemas, file)
		}
		root := filepath.Join(dir, "rf3")
		b.StartTimer()
		if err := promote(root, path, "", shard, schemas, nil); err != nil {
			b.Fatal(err)
		}
	}
}
