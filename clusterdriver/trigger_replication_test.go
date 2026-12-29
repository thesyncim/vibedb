package clusterdriver

import (
	"bytes"
	"errors"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/query"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

func TestReplicatedBindingRejectsTriggerWithoutDeclaredSchema(t *testing.T) {
	_, db, binding, _ := prepareReplicatedTestRoot(t, "trigger", false)
	defer db.Close()
	core := db.connector.db
	core.mu.Lock()
	meta := core.tables.get("docs").meta
	meta.Triggers = []triggerMeta{{Name: "guard", Function: "guard_doc", Predicate: "id IS NULL", Message: "missing id"}}
	core.mu.Unlock()
	if _, err := db.BindReplicatedShardStore(binding, "docs"); !errors.Is(err, ErrReplicatedShardStoreProfile) {
		t.Fatalf("bind with trigger: %v", err)
	}
	core.mu.Lock()
	meta.Triggers = nil
	core.mu.Unlock()
	requireReplicatedShardStoreBind(t, db, binding, "docs")
}

func TestReplicatedTriggerLifecycle(t *testing.T) {
	tr := sqldriver.TriggerInfo{Name: "guard", Function: "check_score", Predicate: `"score" < 0`, Message: "bad score: 不足"}
	name, chk, err := ReplicatedTriggerCheck(tr)
	if err != nil {
		t.Fatal(err)
	}
	if got, ok, err := ParseReplicatedTriggerCheck(name, chk); err != nil || !ok || got != tr {
		t.Fatalf("round trip: %+v %v %v", got, ok, err)
	}
	if _, ok, err := ParseReplicatedTriggerCheck(name, "TRUE"); !ok || err == nil {
		t.Fatal("mismatched predicate accepted")
	}
	ddl := strings.TrimSuffix(replicatedEmployeesDDL, ")") + `, CONSTRAINT "` + name + `" CHECK (` + chk + "))"
	c, err := CompileClusterTableConstraints(ddl)
	if err != nil {
		t.Fatal(err)
	}
	v, key, value := employeeValidator(t)
	invalid := bytes.Replace(value, []byte(`"score":92`), []byte(`"score":-1`), 1)
	if err := c.ValidateCheck(invalid, query.Clock{}); err == nil || err.Error() != tr.Message {
		t.Fatalf("gateway: %v", err)
	}
	m := &tableMeta{Schema: schemaMetaFrom(v.schema)}
	v.meta = m
	initial := m.replicatedDigest()
	target := catalogFile{Tables: testNameTable(map[string]*tableMeta{"employees": m})}
	rs := &ReplicatedShardStoreIdentity{UserTable: "employees"}
	target.setReplicatedApply(&replicatedApplyMeta{})
	apply := func(sql string) error {
		q, err := query.PrepareDML(sql)
		if err != nil {
			return err
		}
		defer q.Release()
		_, _, err = target.lowerReplicatedSchemaDDLForIdentity(q, rs)
		return err
	}
	if err := apply(`ALTER TABLE employees ADD CONSTRAINT "` + name + `" CHECK (` + chk + ")"); err != nil {
		t.Fatal(err)
	}
	if len(m.Triggers) != 1 || m.Triggers[0] != tr || m.replicatedDigest() == initial {
		t.Fatal("trigger not bound into schema identity")
	}
	expected := &ReplicatedShardRelationIdentity{SchemaDigest: m.replicatedDigest()}
	initialID, err := initialReplicatedSchemaIdentity(testReplicatedBinding(41), testReplicatedApplyOptions().Placement, InitialReplicatedRelationSchema{Table: "employees", PrimaryKeys: []string{"/id"}, Schema: v.schema, Triggers: []sqldriver.TriggerInfo{tr}})
	if err != nil || initialID.Relations[0].SchemaDigest != expected.SchemaDigest {
		t.Fatalf("initial schema digest disagrees: %v", err)
	}
	if err := validateReplicatedChildSchemaDefinition("employees", []string{"/id"}, ddl, nil, nil, expected); err != nil {
		t.Fatal(err)
	}
	if err := validateReplicatedChildSchemaDefinition("employees", []string{"/id"}, replicatedEmployeesDDL, nil, nil, expected); err == nil {
		t.Fatal("child omitted trigger")
	}
	owned := testReplicatedApplyOptions().Placement.Range
	if v.ValidatePut(key, invalid) == replicatedstate.MutationValidationAccept {
		t.Fatal("shard admitted forbidden row")
	}
	if v.ValidatePut(key, value) != replicatedstate.MutationValidationAccept || v.ValidateImageRow(key, invalid) != replicatedstate.MutationValidationAccept {
		t.Fatal("valid write or pre-trigger row rejected")
	}
	if v.ValidateDelete(key, invalid, true) != replicatedstate.MutationValidationAccept || v.ValidateDeleteOwnership(key, invalid, true, owned) != replicatedstate.MutationValidationAccept {
		t.Fatal("DELETE incorrectly fired INSERT OR UPDATE trigger")
	}
	if err := apply("ALTER TABLE employees DROP COLUMN score"); err == nil {
		t.Fatal("dropped trigger column")
	}
	if err := apply(`ALTER TABLE employees DROP CONSTRAINT "` + name + `"`); err != nil {
		t.Fatal(err)
	}
	if m.replicatedDigest() != initial || v.ValidatePut(key, invalid) != replicatedstate.MutationValidationAccept {
		t.Fatal("drop left trigger installed")
	}
}

func BenchmarkReplicatedTriggerWriteValidation(b *testing.B) {
	for _, mode := range []string{"none", "trigger"} {
		b.Run(mode, func(b *testing.B) {
			v, key, value := employeeValidator(b)
			v.meta = &tableMeta{Schema: schemaMetaFrom(v.schema)}
			if mode == "trigger" {
				v.meta.Triggers = []sqldriver.TriggerInfo{{Name: "guard", Function: "check_score", Predicate: `"score" < 0`, Message: "negative score"}}
			}
			if v.ValidatePut(key, value) != replicatedstate.MutationValidationAccept {
				b.Fatal("warmup")
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if v.ValidatePut(key, value) != replicatedstate.MutationValidationAccept {
					b.Fatal("validation")
				}
			}
		})
	}
}
