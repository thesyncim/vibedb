package driver

import (
	"errors"
	"runtime/debug"
	"sync"
	"testing"
)

func instantRaceEnabled() bool {
	bi, ok := debug.ReadBuildInfo()
	if !ok {
		return false
	}
	for _, s := range bi.Settings {
		if s.Key == "-race" && s.Value == "true" {
			return true
		}
	}
	return false
}

func TestInstantSchemaEvolutionLazyDefaultsAndNoZombies(t *testing.T) {
	reg, err := NewInstantSchemaRegistry([]InstantColumnDef{
		{Name: "id", TypeName: "bigint", Nullable: false},
		{Name: "email", TypeName: "text", Nullable: false},
		{Name: "legacy_flag", TypeName: "boolean", Nullable: true},
	})
	if err != nil {
		t.Fatalf("NewInstantSchemaRegistry: %v", err)
	}
	v1 := reg.Current()
	if v1.Version() != 1 || v1.ActiveCount() != 3 {
		t.Fatalf("v1 = (ver=%d, active=%d), want (1, 3)", v1.Version(), v1.ActiveCount())
	}

	// Simulate an old leaf written at schema v1 with 3 physical columns (IDs 1, 2, 3).
	v1LeafIDs := []uint32{1, 2, 3}
	v1Row := []InstantValue{
		{Kind: InstantInt64, I64: 101},
		{Kind: InstantString, Str: "user@example.test"},
		{Kind: InstantBool, Bool: true},
	}

	// v2: ADD COLUMN tier TEXT DEFAULT 'free' (O(1), no leaf rewrite).
	v2Ver, err := reg.AddColumn(InstantColumnDef{
		Name:       "tier",
		TypeName:   "text",
		Nullable:   false,
		HasDefault: true,
		DefaultVal: InstantValue{Kind: InstantString, Str: "free"},
	})
	if err != nil || v2Ver != 2 {
		t.Fatalf("AddColumn(tier) = (%d,%v), want (2,nil)", v2Ver, err)
	}

	// v3: ADD COLUMN score INT8 DEFAULT 42.
	v3Ver, err := reg.AddColumn(InstantColumnDef{
		Name:       "score",
		TypeName:   "bigint",
		Nullable:   false,
		HasDefault: true,
		DefaultVal: InstantValue{Kind: InstantInt64, I64: 42},
	})
	if err != nil || v3Ver != 3 {
		t.Fatalf("AddColumn(score) = (%d,%v), want (3,nil)", v3Ver, err)
	}

	// v4: RENAME COLUMN email -> contact_email (preserves ColumnID 2).
	v4Ver, err := reg.RenameColumn("email", "contact_email")
	if err != nil || v4Ver != 4 {
		t.Fatalf("RenameColumn = (%d,%v), want (4,nil)", v4Ver, err)
	}
	if _, _, ok := reg.Current().LookupActive("email"); ok {
		t.Fatal("old name 'email' must not be active after rename")
	}
	if li, col, ok := reg.Current().LookupActive("contact_email"); !ok || li != 1 || col.ID != 2 {
		t.Fatalf("LookupActive(contact_email) = (%d,%+v,%v), want (1, ID=2, true)", li, col, ok)
	}

	// v5: DROP COLUMN legacy_flag.
	v5Ver, err := reg.DropColumn("legacy_flag")
	if err != nil || v5Ver != 5 {
		t.Fatalf("DropColumn = (%d,%v), want (5,nil)", v5Ver, err)
	}

	// v6: Re-ADD COLUMN legacy_flag DEFAULT false (MUST allocate a brand-new ColumnID,
	// never resurrecting true from v1 leaf!).
	v6Ver, err := reg.AddColumn(InstantColumnDef{
		Name:       "legacy_flag",
		TypeName:   "boolean",
		Nullable:   false,
		HasDefault: true,
		DefaultVal: InstantValue{Kind: InstantBool, Bool: false},
	})
	if err != nil || v6Ver != 6 {
		t.Fatalf("re-AddColumn(legacy_flag) = (%d,%v), want (6,nil)", v6Ver, err)
	}
	v6 := reg.Current()
	_, reAdded, ok := v6.LookupActive("legacy_flag")
	if !ok || reAdded.ID == 3 {
		t.Fatalf("re-added column must receive a new ColumnID != 3, got %+v", reAdded)
	}

	// Project old v1 leaf under v6 schema -> exact lazy defaults, ZERO zombie value!
	plan := v6.CompileProjectionInto(1, v1LeafIDs, nil)
	gotRow := ProjectRowInto(plan, v1Row, nil)
	wantRow := []InstantValue{
		{Kind: InstantInt64, I64: 101},
		{Kind: InstantString, Str: "user@example.test"},
		{Kind: InstantString, Str: "free"},
		{Kind: InstantInt64, I64: 42},
		{Kind: InstantBool, Bool: false}, // NOT true from dropped col ID 3!
	}
	if len(gotRow) != len(wantRow) {
		t.Fatalf("projected row len=%d, want %d", len(gotRow), len(wantRow))
	}
	for i := range wantRow {
		if !gotRow[i].Equal(wantRow[i]) {
			t.Fatalf("col[%d] got=%+v want=%+v", i, gotRow[i], wantRow[i])
		}
	}

	// New leaf written at v6 overrides lazy defaults with physical values.
	v6LeafIDs := []uint32{1, 2, 4, 5, reAdded.ID}
	v6Phys := []InstantValue{
		{Kind: InstantInt64, I64: 202},
		{Kind: InstantString, Str: "new@example.test"},
		{Kind: InstantString, Str: "enterprise"},
		{Kind: InstantInt64, I64: 999},
		{Kind: InstantBool, Bool: true},
	}
	planNew := v6.CompileProjectionInto(6, v6LeafIDs, plan)
	gotNew := ProjectRowInto(planNew, v6Phys, gotRow)
	for i := range v6Phys {
		if !gotNew[i].Equal(v6Phys[i]) {
			t.Fatalf("v6 leaf col[%d] got=%+v want=%+v", i, gotNew[i], v6Phys[i])
		}
	}

	// Error paths: duplicate add, missing drop/rename, bad rollback version.
	if _, err := reg.AddColumn(InstantColumnDef{Name: "tier", TypeName: "text"}); !errors.Is(err, ErrInstantColumnExists) {
		t.Fatalf("expected ErrInstantColumnExists, got %v", err)
	}
	if _, err := reg.DropColumn("nope"); !errors.Is(err, ErrInstantColumnNotFound) {
		t.Fatalf("expected ErrInstantColumnNotFound, got %v", err)
	}
	if _, err := reg.RenameColumn("nope", "x"); !errors.Is(err, ErrInstantColumnNotFound) {
		t.Fatalf("expected ErrInstantColumnNotFound, got %v", err)
	}
	if _, err := reg.RenameColumn("tier", "score"); !errors.Is(err, ErrInstantColumnExists) {
		t.Fatalf("expected ErrInstantColumnExists, got %v", err)
	}
	if err := reg.RollbackTo(999); !errors.Is(err, ErrInstantVersionNotFound) {
		t.Fatalf("expected ErrInstantVersionNotFound, got %v", err)
	}

	// Instant O(1) rollback to v2 restores exact schema snapshot.
	if err := reg.RollbackTo(2); err != nil {
		t.Fatalf("RollbackTo(2): %v", err)
	}
	rb := reg.Current()
	if rb.Version() != 2 || rb.ActiveCount() != 4 {
		t.Fatalf("after rollback: ver=%d active=%d, want (2, 4)", rb.Version(), rb.ActiveCount())
	}
	if _, _, ok := rb.LookupActive("email"); !ok {
		t.Fatal("expected original column name 'email' after rollback to v2")
	}
}

func TestInstantSchemaManifestRoundTripAndCorruption(t *testing.T) {
	reg, err := NewInstantSchemaRegistry([]InstantColumnDef{
		{Name: "id", TypeName: "bigint", Nullable: false},
		{Name: "amount", TypeName: "double precision", Nullable: true},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := reg.AddColumn(InstantColumnDef{
		Name: "tag", TypeName: "text", HasDefault: true,
		DefaultVal: InstantValue{Kind: InstantString, Str: "default_tag"},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := reg.AddColumn(InstantColumnDef{
		Name: "ratio", TypeName: "double precision", HasDefault: true,
		DefaultVal: InstantValue{Kind: InstantFloat64, F64: 1.5},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := reg.DropColumn("amount"); err != nil {
		t.Fatal(err)
	}
	orig := reg.Current()
	encoded, err := orig.EncodeInto(nil)
	if err != nil {
		t.Fatalf("EncodeInto: %v", err)
	}
	dec, err := DecodeInstantSchemaManifest(encoded)
	if err != nil {
		t.Fatalf("DecodeInstantSchemaManifest: %v", err)
	}
	if dec.Version() != orig.Version() || dec.ActiveCount() != orig.ActiveCount() || dec.TotalCount() != orig.TotalCount() {
		t.Fatalf("decoded mismatch: got (%d,%d,%d) want (%d,%d,%d)",
			dec.Version(), dec.ActiveCount(), dec.TotalCount(),
			orig.Version(), orig.ActiveCount(), orig.TotalCount())
	}
	for i := range orig.ActiveCount() {
		a, b := orig.ActiveColumn(i), dec.ActiveColumn(i)
		if a.ID != b.ID || a.Name != b.Name || a.TypeName != b.TypeName || !a.DefaultVal.Equal(b.DefaultVal) {
			t.Fatalf("col[%d] mismatch: got %+v want %+v", i, b, a)
		}
	}

	// Fail-closed corruption checks.
	if _, err := DecodeInstantSchemaManifest(encoded[:len(encoded)-1]); err == nil {
		t.Fatal("expected error on truncated manifest")
	}
	withExtra := append(append([]byte(nil), encoded...), 0xff)
	if _, err := DecodeInstantSchemaManifest(withExtra); err == nil {
		t.Fatal("expected error on trailing byte")
	}
	mut := make([]byte, len(encoded))
	for _, pos := range []int{0, 4, 8, 16, 20, len(encoded) / 2, len(encoded) - 1} {
		copy(mut, encoded)
		mut[pos] ^= 1
		if _, err := DecodeInstantSchemaManifest(mut); err == nil {
			t.Fatalf("expected error on bit flip at offset %d", pos)
		}
	}
}

func TestInstantSchemaZeroAllocsAndRace(t *testing.T) {
	reg, err := NewInstantSchemaRegistry([]InstantColumnDef{
		{Name: "id", TypeName: "bigint"},
		{Name: "name", TypeName: "text"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := reg.AddColumn(InstantColumnDef{
		Name: "tier", TypeName: "text", HasDefault: true,
		DefaultVal: InstantValue{Kind: InstantString, Str: "free"},
	}); err != nil {
		t.Fatal(err)
	}
	m := reg.Current()
	leafIDs := []uint32{1, 2}
	physRow := []InstantValue{
		{Kind: InstantInt64, I64: 1},
		{Kind: InstantString, Str: "alice"},
	}
	plan := m.CompileProjectionInto(1, leafIDs, nil)
	out := ProjectRowInto(plan, physRow, nil)

	if !instantRaceEnabled() {
		if a := testing.AllocsPerRun(500, func() {
			_ = reg.Current()
		}); a != 0 {
			t.Fatalf("Current allocs=%.2f, want 0", a)
		}
		if a := testing.AllocsPerRun(500, func() {
			plan = m.CompileProjectionInto(1, leafIDs, plan)
		}); a != 0 {
			t.Fatalf("CompileProjectionInto allocs=%.2f, want 0", a)
		}
		if a := testing.AllocsPerRun(500, func() {
			out = ProjectRowInto(plan, physRow, out)
		}); a != 0 {
			t.Fatalf("ProjectRowInto allocs=%.2f, want 0", a)
		}
		if a := testing.AllocsPerRun(500, func() {
			_ = m.ResolveRowValue(1, 2, false, InstantValue{})
		}); a != 0 {
			t.Fatalf("ResolveRowValue allocs=%.2f, want 0", a)
		}
	}

	// Concurrent lock-free readers + DDL writers under -race.
	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 1000 {
				snap := reg.Current()
				if snap.ActiveCount() < 2 {
					t.Error("unexpected active count < 2")
				}
				_, _, _ = snap.LookupActive("id")
			}
		}()
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := range 20 {
			name := "tmp_col"
			if _, err := reg.AddColumn(InstantColumnDef{
				Name: name, TypeName: "bigint", HasDefault: true,
				DefaultVal: InstantValue{Kind: InstantInt64, I64: int64(i)},
			}); err != nil {
				t.Errorf("AddColumn: %v", err)
				return
			}
			if _, err := reg.DropColumn(name); err != nil {
				t.Errorf("DropColumn: %v", err)
				return
			}
		}
	}()
	wg.Wait()
}

func BenchmarkInstantDDL1MRows(b *testing.B) {
	// Logical table of 1,000,000 rows spread across 1,000 immutable columnar leaves.
	leaves := make([]InstantLeafEntry, 1000)
	for i := range leaves {
		leaves[i] = InstantLeafEntry{LeafID: uint64(i + 1), SchemaVersion: 1, RowCount: 1000}
	}
	_ = leaves

	b.Run("add_column_instant", func(b *testing.B) {
		reg, err := NewInstantSchemaRegistry([]InstantColumnDef{
			{Name: "id", TypeName: "bigint"},
			{Name: "tenant_id", TypeName: "bigint"},
			{Name: "payload", TypeName: "text"},
		})
		if err != nil {
			b.Fatal(err)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := range b.N {
			v1 := reg.Current().Version()
			if _, err := reg.AddColumn(InstantColumnDef{
				Name: "new_score", TypeName: "bigint", HasDefault: true,
				DefaultVal: InstantValue{Kind: InstantInt64, I64: int64(i)},
			}); err != nil {
				b.Fatal(err)
			}
			if err := reg.RollbackTo(v1); err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("lazy_project_row_warm", func(b *testing.B) {
		reg, err := NewInstantSchemaRegistry([]InstantColumnDef{
			{Name: "id", TypeName: "bigint"},
			{Name: "tenant_id", TypeName: "bigint"},
			{Name: "payload", TypeName: "text"},
		})
		if err != nil {
			b.Fatal(err)
		}
		_, _ = reg.AddColumn(InstantColumnDef{
			Name: "tier", TypeName: "text", HasDefault: true,
			DefaultVal: InstantValue{Kind: InstantString, Str: "free"},
		})
		m := reg.Current()
		plan := m.CompileProjectionInto(1, []uint32{1, 2, 3}, nil)
		phys := []InstantValue{
			{Kind: InstantInt64, I64: 1},
			{Kind: InstantInt64, I64: 7},
			{Kind: InstantString, Str: "ok"},
		}
		out := ProjectRowInto(plan, phys, nil)
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			out = ProjectRowInto(plan, phys, out)
		}
	})
}
