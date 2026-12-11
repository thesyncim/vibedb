package gateway

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/pgwire"
	"github.com/thesyncim/vibedb/shardservice"
	sqlast "github.com/thesyncim/vibedb/sql"
)

func TestRenderReplicatedCreateTablePreservesDefaultsAndChecks(t *testing.T) {
	ddl := `CREATE TABLE accounts (id TEXT PRIMARY KEY, status TEXT DEFAULT 'active', balance INTEGER NOT NULL DEFAULT 100 CHECK (balance >= 0), CHECK (balance <= 10000))`
	stmt, err := sqlast.ParseStatement(ddl)
	if err != nil {
		t.Fatalf("ParseStatement: %v", err)
	}
	rendered := renderReplicatedCreateTable(stmt.CreateTable)
	for _, want := range []string{
		"DEFAULT 'active'",
		"DEFAULT 100",
		"CHECK (balance >= 0)",
		"CHECK (balance <= 10000)",
	} {
		if !strings.Contains(rendered, want) {
			t.Fatalf("renderReplicatedCreateTable = %q, missing %q", rendered, want)
		}
	}
	reparsed, err := sqlast.ParseStatement(rendered)
	if err != nil {
		t.Fatalf("re-parse rendered DDL %q: %v", rendered, err)
	}
	if err := ValidateClusterDDL(rendered, reparsed); err != nil {
		t.Fatalf("ValidateClusterDDL(rendered): %v", err)
	}
}

func TestClusterUpdateSetDefaultAndWholeDocGenerated(t *testing.T) {
	ddl := `CREATE TABLE products (id TEXT PRIMARY KEY, status TEXT DEFAULT 'active', note TEXT, price INTEGER DEFAULT 10, qty INTEGER DEFAULT 2, total INTEGER GENERATED ALWAYS AS (price * qty) STORED)`
	fkExec, snap := buildFKTestSnapshot(t, []struct {
		name string
		ddl  string
	}{
		{"products", ddl},
	}, true)

	// 1. Autocommit replicated_sql_transaction path: SET col = DEFAULT (simple + expression) and whole-doc UPDATE GENERATED STORED.
	routes := make(map[raftmember.GroupKey]ReplicatedRoute)
	for _, rd := range snap.replicatedDescriptors() {
		if r, ok := snap.ResolveReplicatedRoute(rd.Distribution, rd.Shard, nil); ok {
			routes[r.Group] = r
		}
	}
	p1Key, _ := appendReplicatedSQLScalarKey(nil, distribution.NewString("p1"))
	transport := &fkBatchingTransport{
		routes: routes,
		pointDocs: map[string][]byte{
			string(p1Key): []byte(`{"id":"p1","note":"old","price":20,"qty":5,"status":"archived","total":100}`),
		},
	}
	data, err := NewReplicatedExecutor(transport, 3, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	ctx, err := serviceauthz.WithAuthority(context.Background(), serviceauthz.Authority{Node: [16]byte{0x55}, Generation: 1})
	if err != nil {
		t.Fatal(err)
	}

	// 1a. Simple SET col = DEFAULT (status -> 'active', qty -> 2, note -> null, total recomputed -> 40).
	targets, handled, err := fkExec.planReplicatedSQLTransactionWithData(
		ctx, snap,
		[]Query{{SQL: `UPDATE products SET status = DEFAULT, qty = DEFAULT, note = DEFAULT WHERE id = 'p1'`, Class: ClassBatch}},
		fkExec.profileFor(ClassBatch), data,
	)
	if err != nil || !handled || len(targets) != 1 || len(targets[0].Batches) != 1 || len(targets[0].Batches[0].Mutations) != 1 {
		t.Fatalf("UPDATE SET DEFAULT targets=%+v handled=%v err=%v", targets, handled, err)
	}
	gotDoc := string(targets[0].Batches[0].Mutations[0].Value)
	wantDoc := `{"id":"p1","note":null,"price":20,"qty":2,"status":"active","total":40}`
	if gotDoc != wantDoc {
		t.Fatalf("autocommit UPDATE SET DEFAULT doc = %s, want %s", gotDoc, wantDoc)
	}

	// 1b. Mixed SET col = DEFAULT + computed expression (price = price + 5, qty = DEFAULT -> total = 25 * 2 = 50).
	targets, handled, err = fkExec.planReplicatedSQLTransactionWithData(
		ctx, snap,
		[]Query{{SQL: `UPDATE products SET status = DEFAULT, qty = DEFAULT, price = price + 5 WHERE id = 'p1'`, Class: ClassBatch}},
		fkExec.profileFor(ClassBatch), data,
	)
	if err != nil || !handled || len(targets) != 1 {
		t.Fatalf("mixed UPDATE SET DEFAULT targets=%+v handled=%v err=%v", targets, handled, err)
	}
	gotMixed := string(targets[0].Batches[0].Mutations[0].Value)
	wantMixed := `{"id":"p1","note":"old","price":25,"qty":2,"status":"active","total":50}`
	if gotMixed != wantMixed {
		t.Fatalf("autocommit mixed UPDATE SET DEFAULT doc = %s, want %s", gotMixed, wantMixed)
	}

	// 1c. Whole-document UPDATE recomputes GENERATED ALWAYS AS (...) STORED column!
	wholeParam := shardservice.DocumentParam(`{"id":"p1","note":"replaced","price":7,"qty":6,"status":"draft"}`)
	targets, handled, err = fkExec.planReplicatedSQLTransactionWithData(
		ctx, snap,
		[]Query{{SQL: `UPDATE products SET "$doc" = ? WHERE id = 'p1'`, Params: []shardservice.Param{wholeParam}, Class: ClassBatch}},
		fkExec.profileFor(ClassBatch), data,
	)
	if err != nil || !handled || len(targets) != 1 {
		t.Fatalf("whole-document UPDATE targets=%+v handled=%v err=%v", targets, handled, err)
	}
	gotWhole := string(targets[0].Batches[0].Mutations[0].Value)
	wantWhole := `{"id":"p1","note":"replaced","price":7,"qty":6,"status":"draft","total":42}`
	if gotWhole != wantWhole {
		t.Fatalf("whole-document UPDATE doc = %s, want %s", gotWhole, wantWhole)
	}

	// 2. Interactive DistributedTxSession path: SET col = DEFAULT evaluates defaults and recomputes GENERATED STORED.
	coord, err := distributedtxn.NewInteractiveCoordinator(distributedtxn.InteractiveConfig{
		Clock:        hlc.NewClock(nil, 0),
		Decisions:    distributedtxn.NewMemoryDecisionStore(),
		Participants: NewShardParticipantAdapter(distributedtxn.NewMemoryParticipantStore()),
		Isolation:    distributedtxn.IsolationSerializable,
	})
	if err != nil {
		t.Fatalf("NewInteractiveCoordinator: %v", err)
	}
	authority := serviceauthz.Authority{Generation: 1}
	authority.Node[0] = 6
	server, err := pgwire.NewServerWithBackend(
		&PostgreSQLBackend{
			Executor:       fkExec,
			Authorize:      func(pgwire.SessionIdentity) (serviceauthz.Authority, error) { return authority, nil },
			DistributedTxn: coord,
		},
		pgwire.Options{Auth: pgwire.Trust(), Database: "app"},
	)
	if err != nil {
		t.Fatalf("NewServerWithBackend: %v", err)
	}
	defer server.Close()

	c := openSQLDiagnosticWireSession(t, server)
	wireRequireOK(t, c.query(t, `BEGIN`), 'T')
	wireRequireOK(t, c.query(t, `INSERT INTO products (id, status, note, price, qty) VALUES ('p1', 'paused', 'memo', 15, 4)`), 'T')
	wireRequireOK(t, c.query(t, `UPDATE products SET status = DEFAULT, qty = DEFAULT, note = DEFAULT WHERE id = 'p1'`), 'T')
	wireRequireOK(t, c.query(t, `COMMIT`), 'I')

	wireRequireOK(t, c.query(t, `BEGIN`), 'T')
	rows := wireRows(t, c.query(t, `SELECT status, note, price, qty, total FROM products WHERE id = 'p1'`))
	if len(rows) != 1 || rows[0][0] != `"active"` || rows[0][1] != "<NULL>" || rows[0][2] != "15" || rows[0][3] != "2" || rows[0][4] != "30" {
		t.Fatalf("interactive UPDATE SET DEFAULT rows = %v, want [active <NULL> 15 2 30]", rows)
	}
	wireRequireOK(t, c.query(t, `ROLLBACK`), 'I')
}

func TestAlterTableNamedCheckAndInlineFKDropConstraintPlan(t *testing.T) {
	_, snap := buildFKTestSnapshot(t, []struct {
		name string
		ddl  string
	}{
		{"orders", `CREATE TABLE orders (id TEXT PRIMARY KEY, user_id TEXT REFERENCES users (id) ON DELETE CASCADE, amount INTEGER)`},
	}, true)

	// 1. ALTER TABLE ADD CONSTRAINT chk_pos CHECK (amount > 0) preserves constraint name.
	decls, noOp, err := schemaDDLPlanDeclarations(snap, "orders", `ALTER TABLE orders ADD CONSTRAINT chk_pos CHECK (amount > 0)`)
	if err != nil || noOp {
		t.Fatalf("ADD CONSTRAINT chk_pos err=%v noOp=%v", err, noOp)
	}
	var ordersDDL string
	for _, d := range decls {
		if d.Table == "orders" {
			ordersDDL = d.CreateTable
		}
	}
	if !strings.Contains(ordersDDL, `CONSTRAINT "chk_pos" CHECK (amount > 0)`) {
		t.Fatalf("rendered DDL after ADD CONSTRAINT = %q, missing named CHECK", ordersDDL)
	}
	// Verify no duplicate FK clause in rendered DDL.
	if got := strings.Count(ordersDDL, "REFERENCES"); got != 1 {
		t.Fatalf("rendered DDL has %d REFERENCES clauses (%q), want 1", got, ordersDDL)
	}

	// Build successor snapshot with the added named CHECK.
	snap2, err := NewSnapshotWithReplicatedTableMetadata(
		snap.config, snap.endpoints, snap.Generation()+1,
		snap.indexDescriptors(), snap.statistics.Descriptors(), snap.replicatedDescriptors(),
		snap.replicatedTableProfiles(), decls,
	)
	if err != nil {
		t.Fatalf("NewSnapshotWithReplicatedTableMetadata: %v", err)
	}

	// 2. ALTER TABLE DROP CONSTRAINT chk_pos drops the named CHECK!
	declsAfterCheckDrop, noOp, err := schemaDDLPlanDeclarations(snap2, "orders", `ALTER TABLE orders DROP CONSTRAINT chk_pos`)
	if err != nil || noOp {
		t.Fatalf("DROP CONSTRAINT chk_pos err=%v noOp=%v", err, noOp)
	}
	for _, d := range declsAfterCheckDrop {
		if d.Table == "orders" && strings.Contains(d.CreateTable, "chk_pos") {
			t.Fatalf("rendered DDL still contains dropped CHECK: %q", d.CreateTable)
		}
	}

	// 3. ALTER TABLE DROP CONSTRAINT orders_user_id_fkey drops the inline REFERENCES FK!
	declsAfterFKDrop, noOp, err := schemaDDLPlanDeclarations(snap2, "orders", `ALTER TABLE orders DROP CONSTRAINT orders_user_id_fkey`)
	if err != nil || noOp {
		t.Fatalf("DROP CONSTRAINT orders_user_id_fkey err=%v noOp=%v", err, noOp)
	}
	for _, d := range declsAfterFKDrop {
		if d.Table == "orders" && strings.Contains(d.CreateTable, "REFERENCES") {
			t.Fatalf("rendered DDL still contains dropped inline FK: %q", d.CreateTable)
		}
	}
}

func TestExecutorClusterIDGenDeterministicWorkerID(t *testing.T) {
	nodeA := serviceauthz.Authority{Node: [16]byte{0x01, 0x02, 0x03, 0x04}, Generation: 1}
	nodeB := serviceauthz.Authority{Node: [16]byte{0x0a, 0x0b, 0x0c, 0x0d}, Generation: 1}

	execA1 := NewExecutor(nil, nil, Options{InternalAuthority: nodeA})
	execA2 := NewExecutor(nil, nil, Options{InternalAuthority: nodeA})
	execB := NewExecutor(nil, nil, Options{InternalAuthority: nodeB})

	workerA1 := (execA1.clusterIDGen().Next() >> 12) & 0x3ff
	workerA2 := (execA2.clusterIDGen().Next() >> 12) & 0x3ff
	workerB := (execB.clusterIDGen().Next() >> 12) & 0x3ff

	wantA := clusterWorkerIDForAuthority(nodeA)
	wantB := clusterWorkerIDForAuthority(nodeB)
	if workerA1 != wantA || workerA2 != wantA {
		t.Fatalf("deterministic worker ID mismatch for nodeA: got (%d, %d), want %d", workerA1, workerA2, wantA)
	}
	if workerB != wantB {
		t.Fatalf("deterministic worker ID mismatch for nodeB: got %d, want %d", workerB, wantB)
	}
	if wantA == wantB {
		t.Fatalf("expected distinct worker IDs for distinct nodes, both got %d", wantA)
	}
	if got := clusterWorkerIDForAuthority(serviceauthz.Authority{}); got != -1 {
		t.Fatalf("zero authority worker ID = %d, want -1 (random fallback)", got)
	}
}
