package gateway

import (
	"errors"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/clusterdriver"
	sqlast "github.com/thesyncim/vibedb/sql"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

func TestDistributedSchemaDDLRejectsUnsupportedUniqueIndexAtEveryAdmissionBoundary(t *testing.T) {
	snapshot := testSnapshot(t, 7)
	operation := [32]byte{1}

	unsupportedCases := []struct {
		name string
		sql  string
	}{
		{"partial-where", `CREATE UNIQUE INDEX by_email_active ON messages (email) WHERE active = true`},
		{"expression", `CREATE UNIQUE INDEX by_email_lower ON messages (lower(email))`},
		{"include", `CREATE UNIQUE INDEX by_email_inc ON messages (email) INCLUDE (kind)`},
		{"access-method", `CREATE UNIQUE INDEX by_email_tin ON messages USING tin (email)`},
	}
	for _, tc := range unsupportedCases {
		t.Run(tc.name, func(t *testing.T) {
			checks := []struct {
				name string
				call func() error
			}{
				{"resolve", func() error {
					_, err := ResolveReplicatedSchemaDDLTable(snapshot, tc.sql)
					return err
				}},
				{"plan", func() error {
					_, _, err := BuildReplicatedSchemaDDLPlan(snapshot, operation, "messages", tc.sql, nil)
					return err
				}},
				{"reconcile", func() error {
					_, _, err := ReconcileAppliedReplicatedSchemaDDLCatalog(snapshot, operation, "messages", tc.sql, nil)
					return err
				}},
				{"index plan", func() error {
					_, _, err := snapshot.schemaDDLPlanIndexes("messages", tc.sql)
					return err
				}},
			}
			for _, check := range checks {
				t.Run(check.name, func(t *testing.T) {
					var unsupported *sqlast.FeatureNotSupportedError
					if err := check.call(); !errors.As(err, &unsupported) {
						t.Fatalf("error = %T %v, want *sql.FeatureNotSupportedError", err, err)
					}
				})
			}
		})
	}

	// Single- and multi-column (1..4) exact scalar CREATE UNIQUE INDEX are
	// admitted and planned as colocated global unique indexes starting in
	// IndexBuilding lifecycle.
	const singleCol = `CREATE UNIQUE INDEX by_email ON messages (email)`
	resolved, err := ResolveReplicatedSchemaDDLTable(snapshot, singleCol)
	if err != nil || resolved != "messages" {
		t.Fatalf("ResolveReplicatedSchemaDDLTable(single-column unique) = %q, %v; want messages, nil", resolved, err)
	}
	const multiCol = `CREATE UNIQUE INDEX by_email_kind ON messages (email, kind)`
	resolvedMulti, err := ResolveReplicatedSchemaDDLTable(snapshot, multiCol)
	if err != nil || resolvedMulti != "messages" {
		t.Fatalf("ResolveReplicatedSchemaDDLTable(multi-column unique) = %q, %v; want messages, nil", resolvedMulti, err)
	}
	config, endpoints, descriptor, profile := testReplicatedTableInput(t)
	rf3Snap, err := NewSnapshotWithReplicatedTableMetadata(
		config, endpoints, 7, nil, nil,
		[]ReplicatedShardDescriptor{descriptor}, []ReplicatedTableProfile{profile},
		[]ReplicatedTableDeclaration{{Table: "messages", CreateTable: `CREATE TABLE messages (id TEXT PRIMARY KEY, email TEXT, kind TEXT)`}},
	)
	if err != nil {
		t.Fatal(err)
	}
	planned, noOp, err := rf3Snap.schemaDDLPlanIndexes("messages", singleCol)
	if err != nil || noOp || len(planned) != 1 {
		t.Fatalf("schemaDDLPlanIndexes(single-column unique) = %+v noOp=%t err=%v", planned, noOp, err)
	}
	idx := planned[0]
	if idx.Name != "by_email" || idx.Relation != "messages__by_email" ||
		idx.Flags != (IndexGlobal|IndexUnique|IndexOrdered) || idx.Lifecycle != IndexBuilding {
		t.Fatalf("planned unique index = %+v, want global unique ordered IndexBuilding", idx)
	}
	plannedMulti, noOp, err := rf3Snap.schemaDDLPlanIndexes("messages", multiCol)
	if err != nil || noOp || len(plannedMulti) != 1 {
		t.Fatalf("schemaDDLPlanIndexes(multi-column unique) = %+v noOp=%t err=%v", plannedMulti, noOp, err)
	}
	idxMulti := plannedMulti[0]
	if idxMulti.Name != "by_email_kind" || idxMulti.Relation != "messages__by_email_kind" ||
		len(idxMulti.Paths) != 2 || idxMulti.Paths[0] != "/email" || idxMulti.Paths[1] != "/kind" ||
		idxMulti.Flags != (IndexGlobal|IndexUnique|IndexOrdered) || idxMulti.Lifecycle != IndexBuilding {
		t.Fatalf("planned multi-column unique index = %+v, want 2-path global unique ordered IndexBuilding", idxMulti)
	}
}

func TestReplicatedChildSchemaRejectsLocalUniqueIndexButKeepsGlobalUniqueDescriptor(t *testing.T) {
	const createTable = `CREATE TABLE messages (PRIMARY KEY (tenant_id))`
	if err := clusterdriver.ValidateReplicatedChildSchemaDefinition(
		"messages", []string{"/tenant_id"}, createTable,
		[]string{`CREATE UNIQUE INDEX by_email ON messages (email)`}, nil,
	); !errors.Is(err, sqldriver.ErrReplicatedShardStoreProfile) {
		t.Fatalf("local unique child index error = %v, want ErrReplicatedShardStoreProfile", err)
	}
	if err := clusterdriver.ValidateReplicatedChildSchemaDefinition(
		"messages", []string{"/tenant_id"}, createTable,
		[]string{`CREATE INDEX by_email ON messages (email)`}, nil,
	); err != nil {
		t.Fatalf("ordinary local child index rejected: %v", err)
	}

	config, endpoints := globalIndexCatalog(t)
	snapshot, err := NewSnapshotWithIndexes(
		config, endpoints, 8, []IndexDescriptor{testGlobalIndexDescriptor()},
	)
	if err != nil {
		t.Fatal(err)
	}
	tables := snapshot.replicatedTableInfos([]ReplicatedTableProfile{{
		Table: "messages", PrimaryKeys: []string{"/tenant_id"},
	}})
	if len(tables) != 1 || len(tables[0].Indexes) != 1 ||
		tables[0].Indexes[0].Name != "by_email" || !tables[0].Indexes[0].Unique {
		t.Fatalf("global unique introspection = %+v", tables)
	}
}

// CREATE INDEX ... INCLUDE plans a non-unique global index from the same shard
// receipts as CREATE UNIQUE INDEX. Its locator is the primary key followed by
// the INCLUDE columns, and its relation is colocated with the table.
func TestCoveringIndexDDLPlanAndDrop(t *testing.T) {
	current, build := schemaDDLReplicas(t, `CREATE TABLE messages (id TEXT PRIMARY KEY, sender TEXT NOT NULL, recipient TEXT NOT NULL, weight INTEGER)`)
	for _, refused := range []struct{ sql, want string }{
		{`CREATE INDEX by_sender ON messages (sender) INCLUDE (nope)`, "undefined column"},
		{`CREATE INDEX by_sender ON messages (sender) INCLUDE (recipient) WHERE weight > 1`, "WHERE"},
	} {
		if _, _, err := FormatReplicatedSchemaDDLSQL(current, "messages", refused.sql); err == nil || !strings.Contains(err.Error(), refused.want) {
			t.Fatalf("%s: %v, want %q", refused.sql, err, refused.want)
		}
	}
	create := `CREATE INDEX by_sender ON messages (sender) INCLUDE (recipient, weight)`
	formatted, name, err := FormatReplicatedSchemaDDLSQL(current, "messages", create)
	if err != nil || name != "by_sender" || !strings.HasPrefix(formatted, "/* vibedb:global_index ") {
		t.Fatalf("format = %q %q err=%v", formatted, name, err)
	}
	op := [32]byte{0x21}
	building, plans, err := BuildReplicatedSchemaDDLPlan(current, op, "messages", formatted, build(op, formatted))
	if err != nil || len(plans) != ServingReplicaCount {
		t.Fatalf("plan: plans=%d err=%v", len(plans), err)
	}
	meta, ok := building.Indexes("messages").Lookup("by_sender")
	if !ok || meta.Lifecycle != IndexBuilding || meta.Flags != IndexGlobal|IndexOrdered || meta.Relation != "messages__by_sender" ||
		meta.PathCount != 1 || meta.Paths[0] != "/sender" || meta.LocatorCount != 3 ||
		meta.LocatorPaths[0] != "/id" || meta.LocatorPaths[1] != "/recipient" || meta.LocatorPaths[2] != "/weight" {
		t.Fatalf("index metadata = %+v ok=%t", meta, ok)
	}
	placement, ok := building.Placement("messages__by_sender")
	if !ok || !placement.Colocated || len(placement.Columns) != 1 || placement.Columns[0] != "/sender" || placement.Distribution != "data" {
		t.Fatalf("placement = %+v ok=%t", placement, ok)
	}
	if noOp, err := ValidateReplicatedSchemaDDL(building, "messages", `CREATE INDEX IF NOT EXISTS by_sender ON messages (sender) INCLUDE (recipient)`); err != nil || !noOp {
		t.Fatalf("IF NOT EXISTS: noOp=%t err=%v", noOp, err)
	}
	ready, err := BuildGlobalIndexLifecycleTransition(building, "messages", "by_sender", IndexReady)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ready.CompileGlobalIndex("messages", "by_sender"); err != nil {
		t.Fatalf("compile ready index: %v", err)
	}
	// DROP INDEX names the relation for the shards and removes its placement.
	drop, name, err := FormatReplicatedSchemaDDLSQL(ready, "messages", `DROP INDEX by_sender`)
	if err != nil || name != "" || !strings.Contains(drop, "relation=messages__by_sender") {
		t.Fatalf("format drop = %q %q err=%v", drop, name, err)
	}
	indexes, noOp, err := ready.schemaDDLPlanIndexes("messages", drop)
	if err != nil || noOp || len(indexes) != 0 {
		t.Fatalf("plan drop = %+v noOp=%t err=%v", indexes, noOp, err)
	}
	// A recreated index gets a new identity, so a stale walk fence fails.
	if next, ok := ready.NextIndexID(); !ok || next <= meta.IndexID {
		t.Fatalf("next index ID %d after %d", next, meta.IndexID)
	}
}
