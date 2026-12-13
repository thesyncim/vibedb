package gateway

import (
	"errors"
	"testing"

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
					_, _, err := schemaDDLPlanIndexes(snapshot, "messages", tc.sql)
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
	planned, noOp, err := schemaDDLPlanIndexes(rf3Snap, "messages", singleCol)
	if err != nil || noOp || len(planned) != 1 {
		t.Fatalf("schemaDDLPlanIndexes(single-column unique) = %+v noOp=%t err=%v", planned, noOp, err)
	}
	idx := planned[0]
	if idx.Name != "by_email" || idx.Relation != "messages__by_email" ||
		idx.Flags != (IndexGlobal|IndexUnique|IndexOrdered) || idx.Lifecycle != IndexBuilding {
		t.Fatalf("planned unique index = %+v, want global unique ordered IndexBuilding", idx)
	}
	plannedMulti, noOp, err := schemaDDLPlanIndexes(rf3Snap, "messages", multiCol)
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
	if err := sqldriver.ValidateReplicatedChildSchemaDefinition(
		"messages", []string{"/tenant_id"}, createTable,
		[]string{`CREATE UNIQUE INDEX by_email ON messages (email)`}, nil,
	); !errors.Is(err, sqldriver.ErrReplicatedShardStoreProfile) {
		t.Fatalf("local unique child index error = %v, want ErrReplicatedShardStoreProfile", err)
	}
	if err := sqldriver.ValidateReplicatedChildSchemaDefinition(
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
	tables := replicatedTableInfos(snapshot, []ReplicatedTableProfile{{
		Table: "messages", PrimaryKeys: []string{"/tenant_id"},
	}})
	if len(tables) != 1 || len(tables[0].Indexes) != 1 ||
		tables[0].Indexes[0].Name != "by_email" || !tables[0].Indexes[0].Unique {
		t.Fatalf("global unique introspection = %+v", tables)
	}
}
