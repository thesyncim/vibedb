package driver

import (
	"fmt"
	"testing"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
)

func buildBenchRBACSnapshot(numRoles, tablesPerRole int) RBACCatalogSnapshot {
	roles := make([]RBACRole, numRoles)
	var grants []RBACGrant
	for i := range numRoles {
		name := fmt.Sprintf("role_%02d", i)
		r := RBACRole{
			Name:     name,
			CanLogin: true,
			Inherit:  true,
		}
		if i > 0 {
			r.MemberOf = []string{fmt.Sprintf("role_%02d", (i-1)/2)}
		}
		roles[i] = r
		for t := range tablesPerRole {
			tbl := fmt.Sprintf("table_%03d", (i*3+t)%64)
			grants = append(grants, RBACGrant{
				Grantee:    name,
				ObjectKind: RBACObjectTable,
				ObjectName: tbl,
				Privileges: uint8(sqlast.PrivSelect | sqlast.PrivInsert),
			})
		}
		grants = append(grants, RBACGrant{
			Grantee:    name,
			ObjectKind: RBACObjectSequence,
			ObjectName: fmt.Sprintf("seq_%02d", i),
			Privileges: uint8(sqlast.PrivUsage),
		})
	}
	grants = append(grants, RBACGrant{
		Grantee:    sqlast.PublicRole,
		ObjectKind: RBACObjectTable,
		ObjectName: "public_health",
		Privileges: uint8(sqlast.PrivSelect),
	})
	return RBACCatalogSnapshot{
		Generation: 1,
		Roles:      roles,
		Grants:     grants,
	}
}

func BenchmarkRBACCompile(b *testing.B) {
	snap := buildBenchRBACSnapshot(32, 8)
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		_ = CompileRBAC(snap)
	}
}

func BenchmarkRBACCheckTablePrivilegeHit(b *testing.B) {
	compiled := CompileRBAC(buildBenchRBACSnapshot(32, 8))
	need := uint8(sqlast.PrivSelect)
	b.ReportAllocs()
	b.ResetTimer()
	for i := range b.N {
		role := fmt.Sprintf("role_%02d", i&31)
		if err := compiled.CheckTablePrivilege(role, "public_health", need); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkRBACCheckTablePrivilegeFixed(b *testing.B) {
	compiled := CompileRBAC(buildBenchRBACSnapshot(32, 8))
	need := uint8(sqlast.PrivSelect)
	roles := make([]string, 32)
	tables := make([]string, 32)
	for i := range 32 {
		roles[i] = fmt.Sprintf("role_%02d", i)
		tables[i] = fmt.Sprintf("table_%03d", (i*3)%64)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := range b.N {
		idx := i & 31
		if err := compiled.CheckTablePrivilege(roles[idx], tables[idx], need); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkRBACCheckObjectPrivilegeFixed(b *testing.B) {
	compiled := CompileRBAC(buildBenchRBACSnapshot(32, 8))
	need := uint8(sqlast.PrivUsage)
	roles := make([]string, 32)
	seqs := make([]string, 32)
	for i := range 32 {
		roles[i] = fmt.Sprintf("role_%02d", i)
		seqs[i] = fmt.Sprintf("seq_%02d", i)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := range b.N {
		idx := i & 31
		if err := compiled.CheckObjectPrivilege(roles[idx], RBACObjectSequence, seqs[idx], need); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkRBACCanSetRoleFixed(b *testing.B) {
	compiled := CompileRBAC(buildBenchRBACSnapshot(32, 8))
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		if err := compiled.CanSetRole("role_31", "role_31", "role_00"); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkRBACValidate(b *testing.B) {
	snap := buildBenchRBACSnapshot(32, 8)
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		if err := snap.Validate(); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkClusterConstraintsHasAutoValueFor(b *testing.B) {
	c, err := CompileClusterTableConstraints(`
		CREATE TABLE orders (
			id BIGSERIAL PRIMARY KEY,
			tenant_id BIGINT NOT NULL DEFAULT 1,
			created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
			status TEXT NOT NULL DEFAULT 'open',
			payload JSONB
		)
	`)
	if err != nil {
		b.Fatal(err)
	}
	ptrs := []string{"/id", "/tenant_id", "/created_at", "/status", "/payload", "/missing"}
	b.ReportAllocs()
	b.ResetTimer()
	var hits int
	for i := range b.N {
		if c.HasAutoValueFor(ptrs[i%len(ptrs)]) {
			hits++
		}
	}
	if hits == 0 {
		b.Fatal("expected hits")
	}
}

type benchSeqProvider struct{ n int64 }

func (p *benchSeqProvider) NextVal(string) (int64, error) {
	p.n++
	return p.n, nil
}
func (p *benchSeqProvider) CurrVal(string) (int64, error)             { return p.n, nil }
func (p *benchSeqProvider) SetVal(string, int64, bool) (int64, error) { return p.n, nil }
func (p *benchSeqProvider) LastVal() (int64, error)                   { return p.n, nil }

func BenchmarkClusterSeqDispatchNextVal(b *testing.B) {
	c, err := CompileClusterTableConstraints(`
		CREATE TABLE items (
			id BIGSERIAL PRIMARY KEY,
			seq_no BIGINT NOT NULL DEFAULT nextval('custom_seq')
		)
	`)
	if err != nil {
		b.Fatal(err)
	}
	idGen := &benchSeqProvider{}
	seqProv := &benchSeqProvider{}
	p := &clusterSeqDispatchProvider{
		identitySeqs: &c.identitySeqs,
		idGen:        idGen,
		sequences:    seqProv,
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := range b.N {
		name := "items_id_seq"
		if i&1 == 1 {
			name = "custom_seq"
		}
		if _, err := p.NextVal(name); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkClusterConstraintsCompile(b *testing.B) {
	const ddl = `
		CREATE TABLE orders (
			id BIGSERIAL PRIMARY KEY,
			user_id BIGINT NOT NULL REFERENCES users(id),
			org_id BIGINT NOT NULL REFERENCES orgs(id),
			created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
			status TEXT NOT NULL DEFAULT 'open'
		)
	`
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		if _, err := CompileClusterTableConstraints(ddl); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkTxDDLStateInit(b *testing.B) {
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		st := newTxDDLState()
		if st == nil {
			b.Fatal("nil")
		}
	}
}

func BenchmarkDependentViews(b *testing.B) {
	views := newNameTable[*viewMeta](32)
	views.set("v_00", &viewMeta{TableDependencies: []string{"base"}})
	for i := 1; i < 32; i++ {
		views.set(fmt.Sprintf("v_%02d", i), &viewMeta{
			ViewDependencies: []string{fmt.Sprintf("v_%02d", i-1)},
		})
	}
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		out := dependentViews(views, "base", false)
		if len(out) != 32 {
			b.Fatalf("len = %d, want 32", len(out))
		}
	}
}

func BenchmarkSnapshotPGCatalogLocked(b *testing.B) {
	d := &database{
		tables: newNameTable[*table](16),
	}
	for i := range 16 {
		name := fmt.Sprintf("tbl_%02d", i)
		fields := make([]schemaFieldMeta, 12)
		for j := range fields {
			fields[j] = schemaFieldMeta{
				Path:     fmt.Sprintf("/col_%02d", j),
				SQLType:  "TEXT",
				Required: j == 0,
			}
		}
		d.tables.set(name, &table{
			meta: &tableMeta{
				PrimaryKey: "/col_00",
				Schema:     &schemaMeta{Fields: fields},
			},
		})
	}
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		snap := d.snapshotPGCatalogLocked()
		if len(snap.tables) != 16 {
			b.Fatalf("len = %d, want 16", len(snap.tables))
		}
	}
}
