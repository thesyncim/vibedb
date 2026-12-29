package clusterdriver

import (
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/query"
	ast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibeexpr/sqlfunc"
)

func testStatementTrigger(t testing.TB, after bool) TriggerInfo {
	t.Helper()
	fn, err := sqlfunc.CompileTrigger("BEGIN INSERT INTO audit(id) VALUES(123); RETURN NULL; END;")
	if err != nil {
		t.Fatal(err)
	}
	tr, err := BindRowTrigger(&ast.CreateTriggerStmt{Name: "note", Table: "source", Function: "note_fn", After: after, Statement: true, Events: ast.TriggerInsert | ast.TriggerUpdate}, fn, "/id", nil, false)
	if err != nil {
		t.Fatal(err)
	}
	name, predicate, err := ReplicatedTriggerCheck(tr)
	if err != nil {
		t.Fatal(err)
	}
	decoded, ok, err := ParseReplicatedTriggerCheck(name, predicate)
	if err != nil || !ok || decoded != tr {
		t.Fatal(decoded, ok, err)
	}
	return tr
}

func TestTriggerStatementScopeBinding(t *testing.T) {
	for _, after := range []bool{false, true} {
		tr := testStatementTrigger(t, after)
		m := &tableMeta{Triggers: []TriggerInfo{tr}}
		c := &ClusterTableConstraints{meta: m}
		if !c.HasStatementTriggers(ast.TriggerInsert) || !c.HasStatementTriggers(ast.TriggerUpdate) || m.hasAfterTriggers() || c.HasStatementTriggers(ast.TriggerDelete) {
			t.Fatalf("bad event binding %+v", tr)
		}
		calls := 0
		emit := func(stmt *ast.Statement, text string, args []any) error {
			calls++
			if len(args) != 0 || stmt.Table() != "audit" {
				t.Fatalf("bad insert %s %#v", text, args)
			}
			return nil
		}
		for _, phase := range []bool{false, true} {
			if err := c.FireStatementTriggers(ast.TriggerInsert, phase, emit, nil); err != nil {
				t.Fatal(err)
			}
			if err := c.FireStatementTriggers(ast.TriggerDelete, phase, emit, nil); err != nil {
				t.Fatal(err)
			}
		}
		if err := c.AfterRow([]byte(`{"id":42}`), ast.TriggerInsert, emit); err != nil || calls != 1 {
			t.Fatalf("count=%d error=%v", calls, err)
		}
	}
	for _, body := range []string{"BEGIN INSERT INTO audit(id) VALUES(NEW.id); RETURN NULL; END;", "BEGIN INSERT INTO audit(id) VALUES(OLD.id); RETURN NULL; END;", "BEGIN INSERT INTO audit(id) VALUES(1); RETURN NEW; END;"} {
		fn, err := sqlfunc.CompileTrigger(body)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := BindRowTrigger(&ast.CreateTriggerStmt{Statement: true, After: true, Events: ast.TriggerInsert}, fn, "/id", nil, false); err == nil {
			t.Fatalf("accepted %s", body)
		}
	}
}

func BenchmarkTriggerStatementDispatch(b *testing.B) {
	c := &ClusterTableConstraints{meta: &tableMeta{Triggers: []TriggerInfo{testStatementTrigger(b, true)}}}
	count := 0
	emit := func(_ *ast.Statement, _ string, _ []any) error { count++; return nil }
	b.ReportAllocs()
	for b.Loop() {
		if err := c.FireStatementTriggers(ast.TriggerUpdate, true, emit, nil); err != nil {
			b.Fatal(err)
		}
	}
	if count != b.N {
		b.Fatal(count, b.N)
	}
}

func TestTriggerStatementReplicatedDDL(t *testing.T) {
	tr := testStatementTrigger(t, true)
	name, check, err := ReplicatedTriggerCheck(tr)
	if err != nil {
		t.Fatal(err)
	}
	constraint := `CONSTRAINT "` + name + `" CHECK (` + check + ")"
	c, err := CompileClusterTableConstraints(strings.TrimSuffix(replicatedEmployeesDDL, ")") + ", " + constraint + ")")
	if err != nil || !c.HasStatementTriggers(ast.TriggerInsert) || c.HasStatementTriggers(ast.TriggerDelete) {
		t.Fatalf("compile: %v", err)
	}
	v, _, _ := employeeValidator(t)
	m := &tableMeta{Schema: schemaMetaFrom(v.schema)}
	initial := m.replicatedDigest()
	target := catalogFile{Tables: testNameTable(map[string]*tableMeta{"employees": m})}
	rs := &ReplicatedShardStoreIdentity{UserTable: "employees"}
	target.setReplicatedApply(&replicatedApplyMeta{})
	apply := func(sql string) {
		q, err := query.PrepareDML(sql)
		if err != nil {
			t.Fatal(err)
		}
		defer q.Release()
		if _, _, err = target.lowerReplicatedSchemaDDLForIdentity(q, rs); err != nil {
			t.Fatal(err)
		}
	}
	apply("ALTER TABLE employees ADD " + constraint)
	if len(m.Triggers) != 1 || m.Triggers[0] != tr {
		t.Fatalf("binding lost: %+v", m.Triggers)
	}
	digest := m.replicatedDigest()
	m.Triggers[0].Statement = false
	if digest == m.replicatedDigest() {
		t.Fatal("statement and row bindings share a digest")
	}
	m.Triggers[0].Statement = true
	apply(`ALTER TABLE employees DROP CONSTRAINT "` + name + `"`)
	if m.replicatedDigest() != initial {
		t.Fatal("DROP left trigger metadata")
	}
}
