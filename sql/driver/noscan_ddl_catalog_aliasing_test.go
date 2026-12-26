package driver

import (
	"bytes"
	"slices"
	"testing"

	"github.com/thesyncim/vibedb/internal/bytemap"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibejson/x/byteview"
)

func TestNoscanRBACObjKeyNoAliasing(t *testing.T) {
	var tbl bytemap.Table[uint8]
	var keyBuf [64]byte

	kinds := []RBACObjectKind{
		RBACObjectTable,
		RBACObjectSchema,
		RBACObjectSequence,
		RBACObjectDatabase,
	}
	for i, kind := range kinds {
		k := encodeRBACObjKey(keyBuf[:], kind, "shared_name")
		tbl.Put(k, uint8(1<<i))
		// Immediately overwrite the caller stack buffer.
		for j := range keyBuf {
			keyBuf[j] = 'X'
		}
	}
	for i, kind := range kinds {
		k := encodeRBACObjKey(keyBuf[:], kind, "shared_name")
		got, ok := tbl.Get(k)
		if !ok || got != uint8(1<<i) {
			t.Fatalf("kind %s: got (%d, %v), want (%d, true)", kind, got, ok, 1<<i)
		}
	}

	// Verify overflow (>63B name) heap fallback also copies cleanly.
	longName := string(bytes.Repeat([]byte("a"), 80))
	k := encodeRBACObjKey(keyBuf[:], RBACObjectSequence, longName)
	tbl.Put(k, 0x7f)
	for j := range k {
		k[j] = 'Z'
	}
	got, ok := tbl.Get(encodeRBACObjKey(keyBuf[:], RBACObjectSequence, longName))
	if !ok || got != 0x7f {
		t.Fatalf("long name: got (%d, %v), want (127, true)", got, ok)
	}
}

func TestNoscanRBACCompiledAndValidateIsolation(t *testing.T) {
	snap := RBACCatalogSnapshot{
		Generation: 3,
		Roles: []RBACRole{
			{Name: "base", CanLogin: true, Inherit: true},
			{Name: "mid", CanLogin: true, Inherit: true, MemberOf: []string{"base"}},
			{Name: "leaf", CanLogin: true, Inherit: true, MemberOf: []string{"mid"}},
			{Name: "other", CanLogin: true, Inherit: true},
		},
		Grants: []RBACGrant{
			{Grantee: "base", ObjectKind: RBACObjectTable, ObjectName: "orders", Privileges: uint8(sqlast.PrivSelect)},
			{Grantee: "base", ObjectKind: RBACObjectSequence, ObjectName: "orders_id_seq", Privileges: uint8(sqlast.PrivUsage)},
			{Grantee: "mid", ObjectKind: RBACObjectSchema, ObjectName: "analytics", Privileges: uint8(sqlast.PrivUsage)},
			{Grantee: sqlast.PublicRole, ObjectKind: RBACObjectTable, ObjectName: "health", Privileges: uint8(sqlast.PrivSelect)},
		},
	}
	if err := snap.Validate(); err != nil {
		t.Fatalf("Validate: %v", err)
	}
	compiled := CompileRBAC(snap)

	// Mutate caller snapshot slices after compile.
	snap.Roles[1].MemberOf[0] = "other"
	snap.Grants[0].ObjectName = "corrupted"

	if err := compiled.CheckTablePrivilege("leaf", "orders", uint8(sqlast.PrivSelect)); err != nil {
		t.Fatalf("inherited table priv lost: %v", err)
	}
	if err := compiled.CheckTablePrivilege("leaf", "health", uint8(sqlast.PrivSelect)); err != nil {
		t.Fatalf("public table priv lost: %v", err)
	}
	if err := compiled.CheckObjectPrivilege("leaf", RBACObjectSequence, "orders_id_seq", uint8(sqlast.PrivUsage)); err != nil {
		t.Fatalf("inherited sequence priv lost: %v", err)
	}
	if err := compiled.CheckObjectPrivilege("leaf", RBACObjectSchema, "analytics", uint8(sqlast.PrivUsage)); err != nil {
		t.Fatalf("inherited schema priv lost: %v", err)
	}
	if err := compiled.CanSetRole("leaf", "leaf", "base"); err != nil {
		t.Fatalf("transitive SET ROLE failed: %v", err)
	}
	if err := compiled.CanSetRole("leaf", "leaf", "other"); err == nil {
		t.Fatal("expected unauthorized SET ROLE to fail")
	}

	// Verify reused visited/stackBuf in Validate catches a cycle on a later snapshot.
	cyclic := RBACCatalogSnapshot{
		Roles: []RBACRole{
			{Name: "a", MemberOf: []string{"b"}},
			{Name: "b", MemberOf: []string{"c"}},
			{Name: "c", MemberOf: []string{"a"}},
		},
	}
	if err := cyclic.Validate(); err == nil {
		t.Fatal("expected cycle validation error")
	}
}

func TestNoscanClusterConstraintsNoAliasing(t *testing.T) {
	c, err := CompileClusterTableConstraints(`
		CREATE TABLE orders (
			id BIGSERIAL PRIMARY KEY,
			tenant_id BIGINT NOT NULL DEFAULT 1,
			user_id BIGINT NOT NULL REFERENCES users(id),
			org_id BIGINT NOT NULL REFERENCES orgs(id)
		)
	`)
	if err != nil {
		t.Fatalf("CompileClusterTableConstraints: %v", err)
	}
	if len(c.ForeignKeys()) != 2 {
		t.Fatalf("fk len = %d, want 2", len(c.ForeignKeys()))
	}

	// Mutate reusable lookup buffer immediately after each query.
	buf := make([]byte, 32)
	idGen := &benchSeqProvider{}
	seqProv := &benchSeqProvider{}
	p := &clusterSeqDispatchProvider{
		identitySeqs: &c.identitySeqs,
		idGen:        idGen,
		sequences:    seqProv,
	}
	copy(buf, "orders_id_seq")
	if _, err := p.NextVal(byteview.String(buf[:13])); err != nil {
		t.Fatalf("NextVal identity: %v", err)
	}
	for i := range buf {
		buf[i] = '#'
	}
	if idGen.n != 1 || seqProv.n != 0 {
		t.Fatalf("dispatch counts = (%d, %d), want (1, 0)", idGen.n, seqProv.n)
	}
	if _, err := p.NextVal("orders_id_seq"); err != nil {
		t.Fatalf("NextVal identity replay: %v", err)
	}
	if idGen.n != 2 {
		t.Fatalf("idGen.n = %d, want 2", idGen.n)
	}
}

func TestNoscanTxDDLNameSetNoAliasingAndClone(t *testing.T) {
	var src *bytemap.Set
	buf := make([]byte, 32)

	names := []string{"alpha", "beta", "gamma_tbl"}
	for _, n := range names {
		copy(buf, n)
		addDDLNameSet(&src, byteview.String(buf[:len(n)]))
		for i := range buf {
			buf[i] = 'Q'
		}
	}
	for _, n := range names {
		if !hasDDLNameSet(src, n) {
			t.Fatalf("missing %q after buffer overwrite", n)
		}
	}
	cloned := cloneDDLNameSet(src)
	deleteDDLNameSet(src, "beta")
	if hasDDLNameSet(src, "beta") {
		t.Fatal("expected beta deleted from src")
	}
	if !hasDDLNameSet(cloned, "beta") {
		t.Fatal("expected cloned set to retain beta independently")
	}
	if lenDDLNameSet(src) != 2 || lenDDLNameSet(cloned) != 3 {
		t.Fatalf("lens = (%d, %d), want (2, 3)", lenDDLNameSet(src), lenDDLNameSet(cloned))
	}

	// Nil set safety.
	var empty *bytemap.Set
	deleteDDLNameSet(empty, "x")
	if hasDDLNameSet(empty, "x") || lenDDLNameSet(empty) != 0 || cloneDDLNameSet(empty) != nil {
		t.Fatal("unexpected non-empty behavior for nil set")
	}
}

func TestNoscanDependentViewsDiamond(t *testing.T) {
	views := map[string]*viewMeta{
		"v_left":  {TableDependencies: []string{"base"}},
		"v_right": {TableDependencies: []string{"base"}},
		"v_top":   {ViewDependencies: []string{"v_left", "v_right"}},
		"v_other": {TableDependencies: []string{"unrelated"}},
	}
	got := dependentViews(views, "base", false)
	want := []string{"v_left", "v_right", "v_top"}
	if !slices.Equal(got, want) {
		t.Fatalf("dependentViews = %v, want %v", got, want)
	}
}
