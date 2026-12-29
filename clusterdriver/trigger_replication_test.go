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
	core, _ := db.StoreOps()
	core.Lock()
	th, _ := core.LookupTableHost("docs")
	meta := th.Meta()
	meta.Triggers = []sqldriver.TriggerInfo{{Name: "guard", Function: "guard_doc", Predicate: "id IS NULL", Message: "missing id"}}
	core.Unlock()
	if _, err := db.BindReplicatedShardStore(binding, "docs"); !errors.Is(err, ErrReplicatedShardStoreProfile) {
		t.Fatalf("bind with trigger: %v", err)
	}
	core.Lock()
	meta.Triggers = nil
	core.Unlock()
	requireReplicatedShardStoreBind(t, db, binding, "docs")
}

func TestReplicatedTriggerLifecycle(t *testing.T) {
	tr := sqldriver.TriggerInfo{Name: "guard", Function: "check_score", Predicate: `"score" < 0`, Message: "bad score: 不足"}
	name, chk, err := sqldriver.ReplicatedTriggerCheck(tr)
	if err != nil {
		t.Fatal(err)
	}
	if got, ok, err := sqldriver.ParseReplicatedTriggerCheck(name, chk); err != nil || !ok || got != tr {
		t.Fatalf("round trip: %+v %v %v", got, ok, err)
	}
	if _, ok, err := sqldriver.ParseReplicatedTriggerCheck(name, "TRUE"); !ok || err == nil {
		t.Fatal("mismatched predicate accepted")
	}
	ddl := strings.TrimSuffix(replicatedEmployeesDDL, ")") + `, CONSTRAINT "` + name + `" CHECK (` + chk + "))"
	c, err := sqldriver.CompileClusterTableConstraints(ddl)
	if err != nil {
		t.Fatal(err)
	}
	v, key, value := employeeValidator(t)
	invalid := bytes.Replace(value, []byte(`"score":92`), []byte(`"score":-1`), 1)
	if err := c.ValidateCheck(invalid, query.Clock{}); err == nil || err.Error() != tr.Message {
		t.Fatalf("gateway: %v", err)
	}
	m := &tableMeta{Schema: sqldriver.SchemaMetaFrom(v.schema)}
	v.metaOps = sqldriver.AsTableMetaOps(m)
	initial := m.ReplicatedDigest()
	target := catalogFile{Tables: testNameTable(map[string]*tableMeta{"employees": m})}
	rs := &ReplicatedShardStoreIdentity{UserTable: "employees"}
	setReplicatedApply(&target, &replicatedApplyMeta{})
	apply := func(sql string) error {
		q, err := query.PrepareDML(sql)
		if err != nil {
			return err
		}
		defer q.Release()
		_, _, err = lowerReplicatedSchemaDDLForIdentity(&target, q, rs)
		return err
	}
	if err := apply(`ALTER TABLE employees ADD CONSTRAINT "` + name + `" CHECK (` + chk + ")"); err != nil {
		t.Fatal(err)
	}
	if len(m.Triggers) != 1 || m.Triggers[0] != tr || m.ReplicatedDigest() == initial {
		t.Fatal("trigger not bound into schema identity")
	}
	expected := &ReplicatedShardRelationIdentity{SchemaDigest: m.ReplicatedDigest()}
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
	if m.ReplicatedDigest() != initial || v.ValidatePut(key, invalid) != replicatedstate.MutationValidationAccept {
		t.Fatal("drop left trigger installed")
	}
}

func BenchmarkReplicatedTriggerWriteValidation(b *testing.B) {
	for _, mode := range []string{"none", "trigger"} {
		b.Run(mode, func(b *testing.B) {
			v, key, value := employeeValidator(b)
			m := &tableMeta{Schema: sqldriver.SchemaMetaFrom(v.schema)}
			if mode == "trigger" {
				m.Triggers = []sqldriver.TriggerInfo{{Name: "guard", Function: "check_score", Predicate: `"score" < 0`, Message: "negative score"}}
			}
			v.metaOps = sqldriver.AsTableMetaOps(m)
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
