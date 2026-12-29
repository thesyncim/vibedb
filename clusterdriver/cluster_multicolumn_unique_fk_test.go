package clusterdriver

import (
	"errors"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"slices"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/query"
	vibesql "github.com/thesyncim/vibedb/sql"
)

func TestValidateClusterSchemaMultiColumnUniqueAndFK(t *testing.T) {
	accepted := []string{
		`CREATE TABLE t (id TEXT PRIMARY KEY, a TEXT, b TEXT, UNIQUE (a, b))`,
		`CREATE TABLE t (id TEXT PRIMARY KEY, a TEXT, b TEXT, c TEXT, UNIQUE (a, b, c))`,
		`CREATE TABLE t (id TEXT PRIMARY KEY, a TEXT, b TEXT, c TEXT, d TEXT, UNIQUE (a, b, c, d))`,
		`CREATE UNIQUE INDEX idx_ab ON t (a, b)`,
		`CREATE UNIQUE INDEX idx_abc ON t (a, b, c)`,
		`CREATE UNIQUE INDEX idx_abcd ON t (a, b, c, d)`,
		`CREATE TABLE c (id TEXT PRIMARY KEY, a TEXT, b TEXT, FOREIGN KEY (a, b) REFERENCES p (x, y) ON DELETE CASCADE ON UPDATE CASCADE)`,
		`CREATE TABLE c (id TEXT PRIMARY KEY, a TEXT, b TEXT, FOREIGN KEY (a, b) REFERENCES p (x, y) ON DELETE SET NULL ON UPDATE SET NULL)`,
		`CREATE TABLE c (id TEXT PRIMARY KEY, a TEXT, b TEXT, c TEXT, FOREIGN KEY (a, b, c) REFERENCES p (x, y, z) ON DELETE RESTRICT)`,
		`CREATE TABLE c (id TEXT PRIMARY KEY, a TEXT, b TEXT, FOREIGN KEY (a, b) REFERENCES p)`,
		`CREATE TABLE t (a TEXT, b TEXT, PRIMARY KEY (a, b))`,
		`CREATE TABLE t (a TEXT, b INTEGER, c BIGINT, d TEXT, PRIMARY KEY (a, b, c, d))`,
		`CREATE TABLE t (id TEXT PRIMARY KEY, v DOUBLE PRECISION) USING columnar`,
		`CREATE TABLE t (id TEXT PRIMARY KEY, v DOUBLE PRECISION) USING row`,
	}
	for _, sqlText := range accepted {
		stmt, err := vibesql.ParseStatement(sqlText)
		if err != nil {
			t.Fatalf("parse %q: %v", sqlText, err)
		}
		for _, path := range []sqldriver.ClusterSchemaPath{ClusterSchemaOnline, ClusterSchemaProvisioning} {
			if err := ValidateClusterSchemaStatement(sqlText, stmt, path); err != nil {
				t.Fatalf("ValidateClusterSchemaStatement(%q, path=%d) = %v, want nil", sqlText, path, err)
			}
		}
	}

	// Refused with 0A000 (FeatureNotSupportedError): >4-col PK/UNIQUE/FK, BOOLEAN PK, unknown USING, partial/INCLUDE/method unique, SET DEFAULT.
	pathOf := func(col string) *vibesql.PathExpr {
		return &vibesql.PathExpr{Segments: []vibesql.Segment{{Key: col}}}
	}
	fivePaths := []*vibesql.PathExpr{pathOf("a"), pathOf("b"), pathOf("c"), pathOf("d"), pathOf("e")}
	fiveRefPaths := []*vibesql.PathExpr{pathOf("v"), pathOf("w"), pathOf("x"), pathOf("y"), pathOf("z")}

	refused0A000 := []struct {
		name string
		sql  string
		stmt *vibesql.Statement
	}{
		{
			name: "five-col-pk",
			sql:  `CREATE TABLE t (a TEXT, b TEXT, c TEXT, d TEXT, e TEXT, PRIMARY KEY (a, b, c, d, e))`,
			stmt: &vibesql.Statement{
				Kind: vibesql.KindCreateTable,
				CreateTable: &vibesql.CreateTableStmt{
					Table:      "t",
					PrimaryKey: fivePaths,
				},
			},
		},
		{
			name: "boolean-pk",
			sql:  `CREATE TABLE t (a TEXT, flag BOOLEAN, PRIMARY KEY (a, flag))`,
		},
		{
			name: "unknown-using",
			sql:  `CREATE TABLE t (id TEXT PRIMARY KEY) USING unknown_engine`,
		},
		{
			name: "five-col-unique-constraint",
			sql:  `CREATE TABLE t (id TEXT PRIMARY KEY, a TEXT, b TEXT, c TEXT, d TEXT, e TEXT, UNIQUE (a, b, c, d, e))`,
			stmt: &vibesql.Statement{
				Kind: vibesql.KindCreateTable,
				CreateTable: &vibesql.CreateTableStmt{
					Table:             "t",
					PrimaryKey:        []*vibesql.PathExpr{pathOf("id")},
					UniqueConstraints: [][]*vibesql.PathExpr{fivePaths},
				},
			},
		},
		{
			name: "five-col-unique-index",
			sql:  `CREATE UNIQUE INDEX idx_5 ON t (a, b, c, d, e)`,
			stmt: &vibesql.Statement{
				Kind: vibesql.KindCreateIndex,
				CreateIndex: &vibesql.CreateIndexStmt{
					Name:   "idx_5",
					Table:  "t",
					Unique: true,
					Paths:  fivePaths,
				},
			},
		},
		{
			name: "five-col-fk",
			sql:  `CREATE TABLE c (id TEXT PRIMARY KEY, FOREIGN KEY (a, b, c, d, e) REFERENCES p (v, w, x, y, z))`,
			stmt: &vibesql.Statement{
				Kind: vibesql.KindCreateTable,
				CreateTable: &vibesql.CreateTableStmt{
					Table:      "c",
					PrimaryKey: []*vibesql.PathExpr{pathOf("id")},
					ForeignKeys: []vibesql.ForeignKeyDef{{
						Columns:    fivePaths,
						RefTable:   "p",
						RefColumns: fiveRefPaths,
					}},
				},
			},
		},
		{
			name: "unique-where",
			sql:  `CREATE UNIQUE INDEX idx_ab ON t (a, b) WHERE a IS NOT NULL`,
		},
	}
	for _, tc := range refused0A000 {
		t.Run(tc.name, func(t *testing.T) {
			stmt := tc.stmt
			if stmt == nil {
				var err error
				stmt, err = vibesql.ParseStatement(tc.sql)
				if err != nil {
					t.Fatalf("parse %q: %v", tc.sql, err)
				}
			}
			var unsupported *vibesql.FeatureNotSupportedError
			if err := ValidateClusterSchemaStatement(tc.sql, stmt, ClusterSchemaOnline); !errors.As(err, &unsupported) {
				t.Fatalf("error = %T %v, want *sql.FeatureNotSupportedError (0A000)", err, err)
			}
		})
	}

	// Invalid composite FK definitions fail with ErrInvalidForeignKey (42830).
	invalidFKs := []string{
		`CREATE TABLE c (id TEXT PRIMARY KEY, a TEXT, b TEXT, FOREIGN KEY (a, b) REFERENCES p (x))`,
		`CREATE TABLE c (id TEXT PRIMARY KEY, a TEXT, b TEXT, FOREIGN KEY (a, a) REFERENCES p (x, y))`,
		`CREATE TABLE c (id TEXT PRIMARY KEY, a TEXT, b TEXT, FOREIGN KEY (a, b) REFERENCES p (x, x))`,
	}
	for _, sqlText := range invalidFKs {
		stmt, err := vibesql.ParseStatement(sqlText)
		if err != nil {
			t.Fatalf("parse %q: %v", sqlText, err)
		}
		if err := ValidateClusterSchemaStatement(sqlText, stmt, ClusterSchemaOnline); !errors.Is(err, sqldriver.ErrInvalidForeignKey) {
			t.Fatalf("ValidateClusterSchemaStatement(%q) = %v, want ErrInvalidForeignKey", sqlText, err)
		}
	}
}

func TestCompileClusterTableConstraintsMultiColumnFK(t *testing.T) {
	ddl := `CREATE TABLE orders (
		id TEXT PRIMARY KEY,
		tenant_id TEXT NOT NULL,
		user_code TEXT NOT NULL,
		region TEXT,
		CONSTRAINT fk_user FOREIGN KEY (tenant_id, user_code) REFERENCES users (tenant_id, code) ON DELETE CASCADE ON UPDATE SET NULL,
		FOREIGN KEY (tenant_id, region) REFERENCES regions (tenant_id, name) ON DELETE RESTRICT
	)`
	cc, err := sqldriver.CompileClusterTableConstraints(ddl)
	if err != nil {
		t.Fatalf("CompileClusterTableConstraints: %v", err)
	}
	fks := cc.ForeignKeys()
	if len(fks) != 2 {
		t.Fatalf("ForeignKeys() len = %d, want 2: %+v", len(fks), fks)
	}
	if fks[0].Name != "fk_user" ||
		!slices.Equal(fks[0].Columns, []string{"tenant_id", "user_code"}) ||
		!slices.Equal(fks[0].Pointers, []string{"/tenant_id", "/user_code"}) ||
		fks[0].RefTable != "users" ||
		!slices.Equal(fks[0].RefColumns, []string{"tenant_id", "code"}) ||
		fks[0].OnDelete != vibesql.ReferentialCascade ||
		fks[0].OnUpdate != vibesql.ReferentialSetNull {
		t.Fatalf("fks[0] = %+v", fks[0])
	}
	if fks[1].Name != "orders_tenant_id_region_fkey" ||
		!slices.Equal(fks[1].Columns, []string{"tenant_id", "region"}) ||
		!slices.Equal(fks[1].Pointers, []string{"/tenant_id", "/region"}) ||
		fks[1].RefTable != "regions" ||
		!slices.Equal(fks[1].RefColumns, []string{"tenant_id", "name"}) ||
		fks[1].OnDelete != vibesql.ReferentialRestrict {
		t.Fatalf("fks[1] = %+v", fks[1])
	}
}

func TestLowerReplicatedSchemaDDLMultiColumnUniqueIndexKeyArity(t *testing.T) {
	for _, tc := range []struct {
		name      string
		sql       string
		wantArity uint8
	}{
		{"two-col", `CREATE UNIQUE INDEX idx_ab ON items (a, b)`, 2},
		{"three-col", `CREATE UNIQUE INDEX idx_abc ON items (a, b, c)`, 3},
		{"four-col", `CREATE UNIQUE INDEX idx_abcd ON items (a, b, c, d)`, 4},
	} {
		t.Run(tc.name, func(t *testing.T) {
			target := &catalogFile{
				Tables: testNameTable(map[string]*tableMeta{
					"items": {
						PrimaryKey:   "/id",
						Materialized: true,
					},
				}),
			}
			rs := &ReplicatedShardStoreIdentity{
				Format: ReplicatedShardStoreFormat,
				Binding: ReplicatedShardStoreBinding{
					ClusterID: [16]byte{1}, ClusterIncarnation: [16]byte{2},
					TopologyRecoveryEpoch: 1, Distribution: "d", Shard: "s",
					AllocationGeneration: 1, ShardIncarnation: [16]byte{3},
					GroupID: [16]byte{4}, MemberID: 1, StoreID: [16]byte{5},
					Authority: ReplicatedAuthorityProfile{
						ActivePolicyGeneration: 1, ProtectionEpoch: 1,
						OwnershipEpoch: 1, SchemaGeneration: 1,
						RoutingVersion: 1, RouteGeneration: 1,
					},
				},
				LogID:           [16]byte{6},
				UserTable:       "items",
				UserStorage:     strings.Repeat("a", storageIdentityBytes*2),
				UserPrimaryKeys: []string{"/id"},
				UserLimits:      ReplicatedShardStoreLimits{MaxKeyBytes: 1024, MaxDocumentBytes: 1024, MaxBatchDocuments: 1, MaxBatchBytes: 2048},
				Sidecars:        ReplicatedShardStoreSidecarProfile{UserRecoveryJournalBytes: ReplicatedUserRecoveryJournalBytes, TransactionMarkerBytes: 1 << 20},
				RelationCount:   1,
				Relations: []ReplicatedShardRelationIdentity{{
					Relation: 1,
					Kind:     ReplicatedShardRelationJSON,
					Table:    "items",
					Storage:  strings.Repeat("a", storageIdentityBytes*2),
					Limits:   ReplicatedShardStoreLimits{MaxKeyBytes: 1024, MaxDocumentBytes: 1024, MaxBatchDocuments: 1, MaxBatchBytes: 2048},
				}},
			}
			catalogSetReplicatedShardStore(target.CatalogHost(), rs)
			setReplicatedApply(target, &replicatedApplyMeta{Format: ReplicatedApplyFormat})
			dirSQL := FormatReplicatedGlobalIndexDDLSQL(tc.sql, ReplicatedGlobalIndexDDLDirective{
				IndexID:    42,
				Relation:   "items__" + tc.name,
				BucketBits: distribution.DefaultVirtualBucketBits,
			})
			stmt, err := query.PrepareDML(dirSQL)
			if err != nil {
				t.Fatalf("PrepareDML: %v", err)
			}
			defer stmt.Release()
			_, noOp, err := lowerReplicatedSchemaDDLForIdentity(target, stmt, rs)
			if err != nil || noOp {
				t.Fatalf("lowerReplicatedSchemaDDL: noOp=%t err=%v", noOp, err)
			}
			if len(rs.Relations) != 2 {
				t.Fatalf("relations len = %d, want 2", len(rs.Relations))
			}
			rel := rs.Relations[1]
			if rel.Kind != ReplicatedShardRelationGlobalIndex || !rel.Unique || rel.KeyArity != tc.wantArity {
				t.Fatalf("relation = %+v, want unique global index KeyArity=%d", rel, tc.wantArity)
			}
		})
	}
}
