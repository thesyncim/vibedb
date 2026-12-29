package gateway

import (
	"context"
	"fmt"
	"strings"
	"testing"

	queryplanner "github.com/thesyncim/vibedb-ext/planner"
	"github.com/thesyncim/vibedb/internal/serviceauthz"

	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/sql/driver"
)

func TestDistributedTxnSearch(t *testing.T) {
	h := newDistributedPGWireTestHarness(t)
	installSearchIndex(t, h.executor)
	c := openSQLDiagnosticWireSession(t, h.server)
	run := func(q string) [][]string { m := c.query(t, q); wireRequireOK(t, m, 'T'); return wireRows(t, m) }
	run("BEGIN")
	run(fmt.Sprintf("INSERT INTO messages(id,n) VALUES('%s','quiet river'),('%s','river bank')", h.leftKey, h.rightKey))
	if rows := run("SELECT id FROM messages WHERE n ==> 'river'"); len(rows) != 2 {
		t.Fatal(rows)
	}
	run(fmt.Sprintf("UPDATE messages SET n='quiet lake' WHERE id='%s'", h.leftKey))
	if rows := run(fmt.Sprintf("SELECT id,SCORE() FROM messages WHERE id='%s' AND n ==> 'lake'", h.leftKey)); len(rows) != 1 || rows[0][0] != fmt.Sprintf("%q", h.leftKey) {
		t.Fatal(rows)
	}
	if rows := run("SELECT id FROM messages WHERE n ==> 'river'"); len(rows) != 1 || rows[0][0] != fmt.Sprintf("%q", h.rightKey) {
		t.Fatal(rows)
	}
	wireRequireOK(t, c.query(t, "ROLLBACK"), 'I')
}

func installSearchIndex(t testing.TB, e *Executor) {
	t.Helper()
	snap := e.catalog.Current()
	indexes, _, err := snap.schemaDDLPlanIndexes("messages", "CREATE INDEX msg_tin ON messages(n) USING tin")
	if err != nil {
		t.Fatal(err)
	}
	next, err := NewSnapshotWithReplicatedTableMetadata(snap.config, snap.endpoints, snap.Generation()+1, indexes, nil, snap.ReplicatedShardDescriptors(), snap.ReplicatedTableProfiles())
	if err != nil {
		t.Fatal(err)
	}
	e.catalog = NewCatalogHolder(next)
}

func TestDistributedTxnSearchCatalog(t *testing.T) {
	next, err := NewSnapshotWithIndexes(testConfig(t), testEndpoints(), 1, []IndexDescriptor{{IndexID: 1, Incarnation: 1, Table: "messages", Name: "msg_tin", Paths: []string{"/n"}, Flags: IndexLocal | IndexTin, Lifecycle: IndexReady}})
	if err != nil {
		t.Fatal(err)
	}
	path := t.TempDir() + "/search.json"
	if err := SaveSnapshot(path, next); err != nil {
		t.Fatal(err)
	}
	restored, err := LoadSnapshot(path)
	if err != nil {
		t.Fatal(err)
	}
	if idx, ok := restored.Index("messages", "msg_tin"); !ok || idx.Flags != IndexLocal|IndexTin || idx.PathCount != 1 || idx.Paths[0] != "/n" {
		t.Fatalf("restored index %+v", idx)
	}
	var spec queryplanner.JoinRelationSpec
	restored.populateCoordinatorJoinRelationMetadata("messages", &spec)
	for _, idx := range spec.Indexes {
		if idx.Name == "msg_tin" {
			t.Fatal("TIN offered for equality join")
		}
	}
	var ddl string
	session := postgresSession{backend: &PostgreSQLBackend{Executor: &Executor{catalog: NewCatalogHolder(restored)}, DDL: func(_ context.Context, _ serviceauthz.Authority, text string) error { ddl = text; return nil }}}
	if err := session.recreateMatViewIndexes(t.Context(), "messages", "next"); err != nil || !strings.HasSuffix(ddl, " USING tin") {
		t.Fatalf("DDL %q: %v", ddl, err)
	}
}
func BenchmarkDistributedTxnSearch(b *testing.B) {
	e, c := newHandleFixture(b)
	installSearchIndex(b, e)
	ctx := b.Context()
	tx, err := e.BeginDistributedTx(ctx, c, driver.TxOptions{})
	if err != nil {
		b.Fatal(err)
	}
	defer tx.Rollback(ctx)
	for i := range 32 {
		if _, err := tx.ExecSQL(ctx, fmt.Sprintf("INSERT INTO messages(id,n) VALUES('key%d','river bank')", i), nil); err != nil {
			b.Fatal(err)
		}
	}
	const sql = "SELECT id,SCORE() FROM messages WHERE n ==> 'river' ORDER BY SCORE() DESC LIMIT 5"
	tree, err := sqlast.Parse(sql)
	if err != nil {
		b.Fatal(err)
	}
	compiled, err := query.PrepareStatement(sql)
	if err != nil {
		b.Fatal(err)
	}
	defer compiled.Release()
	b.ReportAllocs()
	for b.Loop() {
		cur, release, err := tx.QueryPrepared(ctx, compiled, tree, nil, query.ExecOptions{})
		if err != nil {
			b.Fatal(err)
		}
		count := 0
		for cur.Next() {
			count++
		}
		if err := release(); err != nil {
			b.Fatal(err)
		}
		if count != 5 {
			b.Fatal(count)
		}
	}
}
