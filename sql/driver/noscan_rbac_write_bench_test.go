package driver

import (
	"context"
	stdsql "database/sql"
	"fmt"
	"path/filepath"
	"testing"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/store"
)

func makeBenchRBACCatalog() (*nameTable[*roleMeta], *nameTable[*nameTable[uint8]]) {
	const (
		numRoles  = 16
		numTables = 24
	)
	roles := newNameTable[*roleMeta](numRoles)
	grants := newNameTable[*nameTable[uint8]](numRoles + 1)

	pub := newNameTable[uint8](4)
	for t := range 4 {
		pub.set(fmt.Sprintf("tbl_%02d", t), uint8(sqlast.PrivSelect))
	}
	grants.set(sqlast.PublicRole, pub)

	for r := range numRoles {
		name := fmt.Sprintf("role_%02d", r)
		meta := &roleMeta{Login: true}
		if r == 0 {
			meta.Superuser = true
		} else if r >= 4 {
			meta.InRoles = []string{fmt.Sprintf("role_%02d", r/2)}
			if r >= 8 {
				meta.InRoles = append(meta.InRoles, fmt.Sprintf("role_%02d", r/4))
			}
		}
		roles.set(name, meta)
		tp := newNameTable[uint8](6)
		for k := range 6 {
			tbl := fmt.Sprintf("tbl_%02d", (r*3+k)%numTables)
			tp.set(tbl, uint8(sqlast.PrivSelect|sqlast.PrivInsert|sqlast.PrivUpdate))
		}
		grants.set(name, tp)
	}
	return roles, grants
}

func BenchmarkRBACSnapshotBuild(b *testing.B) {
	roles, grants := makeBenchRBACCatalog()
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		sink := buildRBACSnapshot(roles, grants)
		if sink == nil {
			b.Fatal("nil snapshot")
		}
	}
}

func BenchmarkRBACRoleHasAncestor(b *testing.B) {
	roles, _ := makeBenchRBACCatalog()
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		if !roleHasAncestor(roles, "role_15", "role_03") {
			b.Fatal("expected ancestor")
		}
	}
}

func BenchmarkRBACCheckRolePrivilege(b *testing.B) {
	roles, grants := makeBenchRBACCatalog()
	var d database
	d.rbac.Store(buildRBACSnapshot(roles, grants))
	need := uint8(sqlast.PrivSelect | sqlast.PrivInsert)

	b.Run("allowed_direct", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			if err := d.checkRolePrivilege("role_15", "tbl_21", need); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("allowed_inherited", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			if err := d.checkRolePrivilege("role_15", "tbl_00", uint8(sqlast.PrivSelect)); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("superuser", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			if err := d.checkRolePrivilege("role_00", "tbl_23", need); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("member_check", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		var c conn
		c.db = &d
		set := &sqlast.SetRoleStmt{Role: "role_03"}
		for b.Loop() {
			c.activeRole = "role_15"
			if err := c.execSetRole(set); err != nil {
				b.Fatal(err)
			}
		}
	})
}

func BenchmarkPGCatalogClusterSnapshot(b *testing.B) {
	const numTables = 16
	tables := make([]TableInfo, numTables)
	for i := range numTables {
		cols := make([]ColumnInfo, 8)
		for j := range cols {
			cols[j] = ColumnInfo{
				Path:       fmt.Sprintf("/col_%02d", j),
				Types:      sqlast.JSONType(store.SchemaInteger),
				Required:   j == 0,
				Serial:     j == 0,
				SQLType:    "BIGINT",
				DefaultSQL: "",
			}
		}
		tables[i] = TableInfo{
			Name:       fmt.Sprintf("tbl_%02d", i),
			PrimaryKey: "/col_00",
			Columns:    cols,
			Indexes: []IndexInfo{
				{Name: fmt.Sprintf("tbl_%02d_idx1", i), Paths: []string{"/col_01"}},
				{Name: fmt.Sprintf("tbl_%02d_idx2", i), Paths: []string{"/col_02", "/col_03"}, Unique: true},
			},
		}
	}
	views := []ViewInfo{
		{Name: "v_one", Query: "SELECT col_00 FROM tbl_00", Outputs: []string{"col_00"}},
		{Name: "v_two", Query: "SELECT col_01 FROM tbl_01", Outputs: []string{"col_01"}},
	}
	seqs := []SequenceInfo{
		{Name: "tbl_00_col_00_seq", DataType: "BIGINT", Start: 1, Increment: 1, MinValue: 1, MaxValue: 1 << 62},
	}

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		snap := snapshotPGCatalogFromInfoWithSequences(tables, views, seqs)
		if len(snap.tables) != numTables {
			b.Fatalf("got %d tables", len(snap.tables))
		}
	}
}

func BenchmarkPGCatalogRolesBuild(b *testing.B) {
	roles := make([]RoleInfo, 16)
	for i := range roles {
		roles[i] = RoleInfo{
			Name:     fmt.Sprintf("role_%02d", i),
			Inherit:  true,
			CanLogin: true,
		}
		if i > 0 {
			roles[i].MemberOf = []string{fmt.Sprintf("role_%02d", i/2)}
		}
	}
	deps := []string{"pg_catalog.pg_roles", "pg_catalog.pg_auth_members", "pg_catalog.pg_class"}
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		db, err := BuildVirtualPGCatalogDBWithCatalog(nil, nil, nil, roles, deps)
		if err != nil {
			b.Fatal(err)
		}
		if db == nil {
			b.Fatal("nil db")
		}
	}
}

func BenchmarkDDLCreateDropTable(b *testing.B) {
	dir := filepath.Join(b.TempDir(), "bench.db")
	ctx := context.Background()
	raw, err := stdsql.Open("vibedb", dir)
	if err != nil {
		b.Fatal(err)
	}
	defer raw.Close()
	c, err := raw.Conn(ctx)
	if err != nil {
		b.Fatal(err)
	}
	defer c.Close()

	createSQL := `CREATE TABLE bench_ddl (
		id BIGSERIAL PRIMARY KEY,
		a TEXT NOT NULL DEFAULT 'x',
		b INTEGER DEFAULT 42,
		c NUMERIC(10, 2) DEFAULT 1.50,
		d TEXT GENERATED ALWAYS AS (a) STORED
	)`
	dropSQL := `DROP TABLE bench_ddl`

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		if _, err := c.ExecContext(ctx, createSQL); err != nil {
			b.Fatal(err)
		}
		if _, err := c.ExecContext(ctx, dropSQL); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkCatalogDecodeJSON(b *testing.B) {
	cat := catalogFile{
		Version: catalogVersion,
		Tables: testNameTable(map[string]*tableMeta{
			"users": {
				PrimaryKey: "/id",
				Schema: &schemaMeta{
					Root: uint16(store.SchemaObject),
					Fields: []schemaFieldMeta{
						{Path: "/id", Types: uint16(store.SchemaInteger), Required: true, SQLType: "BIGINT"},
						{Path: "/name", Types: uint16(store.SchemaString), SQLType: "TEXT"},
					},
				},
				Indexes: []indexMeta{{Name: "users_name_idx", Paths: []string{"/name"}}},
			},
		}),
		Views: testNameTable(map[string]*viewMeta{
			"v_users": {Query: "SELECT id, name FROM users", Outputs: []string{"id", "name"}},
		}),
		Sequences: testNameTable(map[string]*sequenceMeta{
			"users_id_seq": {DataType: "BIGINT", Increment: 1, MinValue: 1, MaxValue: 1 << 62, Start: 1, Cache: 1},
		}),
		Roles: testNameTable(map[string]*roleMeta{
			"app": {Login: true, ConnLimit: -1, HasConnLimit: true},
		}),
		Grants: testGrants(map[string]map[string]uint8{
			"app": {"users": uint8(sqlast.PrivSelect | sqlast.PrivInsert)},
		}),
	}
	encoded, err := appendCatalogJSON(nil, cat)
	if err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		var out catalogFileVibe
		if err := decodeCatalogJSON(encoded, &out); err != nil {
			b.Fatal(err)
		}
	}
}

func TestRBACRoleHasAncestorOverflow(t *testing.T) {
	roles := newNameTable[*roleMeta](14)
	for i := range 14 {
		name := fmt.Sprintf("r%02d", i)
		meta := &roleMeta{}
		if i > 0 {
			meta.InRoles = []string{fmt.Sprintf("r%02d", i-1)}
		}
		roles.set(name, meta)
	}
	if !roleHasAncestor(roles, "r13", "r00") {
		t.Fatal("expected r13 to inherit from r00 across overflow boundary")
	}
	if roleHasAncestor(roles, "r13", "missing") {
		t.Fatal("unexpected ancestor match")
	}
	// Introduce a cycle across the overflow boundary.
	roles.get("r00").InRoles = []string{"r13"}
	if !roleHasAncestor(roles, "r13", "r13") {
		t.Fatal("expected cycle detection across overflow boundary")
	}
	// Disconnected cycle must terminate cleanly without false positive.
	if roleHasAncestor(roles, "r13", "other") {
		t.Fatal("unexpected ancestor in cycle")
	}
}

func TestRBACSnapshotLookupAndMembership(t *testing.T) {
	roles, grants := makeBenchRBACCatalog()
	snap := buildRBACSnapshot(roles, grants)

	if entry, ok := snap.lookupRole("nonexistent"); ok || entry != nil {
		t.Fatal("expected nonexistent role lookup to miss")
	}
	entry, ok := snap.lookupRole("role_15")
	if !ok {
		t.Fatal("expected role_15")
	}
	if !entry.isMemberOf("role_03") || !entry.isMemberOf("role_07") {
		t.Fatal("expected transitive membership in role_03 and role_07")
	}
	if entry.isMemberOf("role_14") {
		t.Fatal("unexpected membership in role_14")
	}
	if !entry.hasPrivilege("tbl_00", uint8(sqlast.PrivSelect)) {
		t.Fatal("expected PUBLIC SELECT on tbl_00")
	}
	if entry.hasPrivilege("tbl_00", uint8(sqlast.PrivDelete)) {
		t.Fatal("unexpected DELETE on tbl_00")
	}
}

func TestPGCatalogAuthMembersUnsortedFallback(t *testing.T) {
	var db store.Database
	col, err := db.CreateTable("pg_catalog.pg_auth_members", store.Options{})
	if err != nil {
		t.Fatal(err)
	}
	snap := &pgCatalogSnapshot{
		oids: newPGCatalogOIDAllocator(),
		roles: []RoleInfo{
			{Name: "z_child", Inherit: true, MemberOf: []string{"a_parent"}},
			{Name: "a_parent", Inherit: true},
		},
	}
	if err := populatePGAuthMembers(col, snap); err != nil {
		t.Fatal(err)
	}
	if got := col.Stats().Keys; got != 1 {
		t.Fatalf("got %d auth member rows, want 1", got)
	}
}
