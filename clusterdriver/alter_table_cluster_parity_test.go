package clusterdriver

import (
	"bytes"
	"encoding/json"
	"errors"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"slices"
	"testing"

	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store"
)

func TestReplicatedSchemaDDLShadowRenameTableEndToEnd(t *testing.T) {
	path, db, base, claim, epoch := openSeededReplicatedShardForDDL(
		t,
		`CREATE TABLE docs (id TEXT PRIMARY KEY, score INTEGER NOT NULL DEFAULT 10 CONSTRAINT chk_score CHECK (score > 0), note TEXT)`,
		[]string{
			`{"id":"r1","score":10,"note":"alpha"}`,
			`{"id":"r2","score":20,"note":"beta"}`,
			`{"id":"r3","score":30,"note":"gamma"}`,
		},
	)

	// Add a local index first so we verify local indexes survive RENAME TO.
	idxTarget, err := claim.BuildReplicatedSchemaDDLTarget(t.Context(), claim.Applied(), `CREATE INDEX idx_note ON docs (note)`)
	if err != nil {
		t.Fatalf("BuildReplicatedSchemaDDLTarget(CREATE INDEX): %v", err)
	}
	db, base, claim = activateAndReopenReplicatedSchemaTarget(t, path, db, base, claim, idxTarget, 0x31)

	// Guard checks on invalid RENAME TO targets.
	if _, err := claim.BuildReplicatedSchemaDDLTarget(t.Context(), claim.Applied(), `ALTER TABLE docs RENAME TO docs`); !errors.Is(err, sqldriver.ErrTableExists) {
		t.Fatalf("RENAME TO self err = %v, want ErrTableExists", err)
	}
	if _, err := claim.BuildReplicatedSchemaDDLTarget(t.Context(), claim.Applied(), `ALTER TABLE docs RENAME TO `+replicatedstate.SystemTableName); !errors.Is(err, sqldriver.ErrInvalidTableDefinition) {
		t.Fatalf("RENAME TO reserved system table err = %v, want ErrInvalidTableDefinition", err)
	}

	// Start online shadow build for ALTER TABLE docs RENAME TO products.
	op := [32]byte{0x32}
	const renameSQL = `ALTER TABLE docs RENAME TO products`
	shadow, err := claim.BuildReplicatedSchemaDDLShadow(t.Context(), op, renameSQL, 128, 1<<20)
	if err != nil {
		t.Fatalf("BuildReplicatedSchemaDDLShadow(RENAME TO): %v", err)
	}
	if shadow.NoOp {
		t.Fatal("unexpected NoOp on RENAME TO")
	}

	// Apply concurrent foreground writes DURING shadow build: UPDATE r2, DELETE r3, INSERT r4.
	k2 := testReplicatedApplyKey(t, db, []byte(`{"id":"r2"}`))
	k3 := testReplicatedApplyKey(t, db, []byte(`{"id":"r3"}`))
	k4 := testReplicatedApplyKey(t, db, []byte(`{"id":"r4"}`))
	concurrent := []replication.Mutation{
		{Kind: replication.MutationPut, Key: k2, Value: []byte(`{"id":"r2","score":25,"note":"beta2"}`)},
		{Kind: replication.MutationDelete, Key: k3},
		{Kind: replication.MutationPut, Key: k4, Value: []byte(`{"id":"r4","score":40,"note":"delta"}`)},
	}
	cmd, err := replication.AppendCommand(nil, testReplicatedApplyCommandValue(base, epoch, 3, concurrent))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := claim.ApplyNormal(testReplicatedApplyMeta(claim.Applied()+1), cmd); err != nil {
		t.Fatal(err)
	}
	if code := completionResultCode(t, claim, cmd); code != replicatedstate.ResultApplied {
		t.Fatalf("concurrent write result=%d, want applied", code)
	}

	if _, err := claim.ReplayReplicatedSchemaDDLShadow(t.Context(), op, 64); err != nil {
		t.Fatalf("ReplayReplicatedSchemaDDLShadow: %v", err)
	}
	target, err := claim.FinalizeReplicatedSchemaDDLShadow(t.Context(), op, claim.Applied())
	if err != nil {
		t.Fatalf("FinalizeReplicatedSchemaDDLShadow: %v", err)
	}

	// Verify target catalog description names "products" with preserved index & CHECK.
	desc, err := DescribeReplicatedSchemaCatalogImage(target.Catalog)
	if err != nil {
		t.Fatalf("DescribeReplicatedSchemaCatalogImage: %v", err)
	}
	if desc.Store.UserTable != "products" || desc.Table.Name != "products" {
		t.Fatalf("renamed target table = %q / %q, want products", desc.Store.UserTable, desc.Table.Name)
	}
	if len(desc.Table.Indexes) != 1 || desc.Table.Indexes[0].Name != "idx_note" {
		t.Fatalf("renamed target indexes = %+v, want [idx_note]", desc.Table.Indexes)
	}
	if !slices.Equal(desc.Table.Checks, []string{"score > 0"}) {
		t.Fatalf("renamed target checks = %q, want [score > 0]", desc.Table.Checks)
	}

	// Activate, close, and reopen from disk!
	db, identity, claim := activateAndReopenReplicatedSchemaTarget(t, path, db, base, claim, target, 0x32)
	defer func() { _ = errors.Join(claim.Close(), db.Close()) }()

	if identity.UserTable != "products" {
		t.Fatalf("reopened identity.UserTable = %q, want products", identity.UserTable)
	}

	// Verify all pre-existing + concurrent rows exist and post-rename write commits.
	wantScores := map[string]int{"r1": 10, "r2": 25, "r4": 40}
	var cut replicatedstate.DataReadCut
	if err := claim.DataReadCutInto(nil, claim.Applied(), &cut); err != nil {
		t.Fatal(err)
	}
	rel1, ok := cut.Relation(1)
	if !ok {
		t.Fatal("missing relation 1 after rename+reopen")
	}
	gotScores := make(map[string]int)
	if err := rel1.RangeRaw(func(_, val []byte) error {
		var obj map[string]any
		if err := json.Unmarshal(val, &obj); err != nil {
			return err
		}
		gotScores[obj["id"].(string)] = int(obj["score"].(float64))
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := cut.Close(); err != nil {
		t.Fatal(err)
	}
	if len(gotScores) != len(wantScores) {
		t.Fatalf("rows after rename+reopen = %v, want %v", gotScores, wantScores)
	}
	for id, want := range wantScores {
		if gotScores[id] != want {
			t.Fatalf("row %q score = %d, want %d", id, gotScores[id], want)
		}
	}

	// Post-rename write uses the renamed table identity cleanly.
	k5 := testReplicatedApplyKeyForTable(t, db, "products", []byte(`{"id":"r5"}`))
	postCmd, err := replication.AppendCommand(nil, testReplicatedApplyCommandValue(identity, epoch, 4, []replication.Mutation{
		{Kind: replication.MutationPut, Key: k5, Value: []byte(`{"id":"r5","score":55,"note":"epsilon"}`)},
	}))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := claim.ApplyNormal(testReplicatedApplyMeta(claim.Applied()+1), postCmd); err != nil {
		t.Fatal(err)
	}
	if code := completionResultCode(t, claim, postCmd); code != replicatedstate.ResultApplied {
		t.Fatalf("post-rename write code=%d, want applied", code)
	}
}

func TestReplicatedSchemaDDLShadowDropColumnEndToEnd(t *testing.T) {
	path, db, base, claim, epoch := openSeededReplicatedShardForDDL(
		t,
		`CREATE TABLE docs (id TEXT PRIMARY KEY, tag TEXT, legacy TEXT CONSTRAINT chk_leg CHECK (legacy <> ''), a INTEGER, b INTEGER, doubled INTEGER GENERATED ALWAYS AS (a * 2) STORED, CONSTRAINT chk_ab CHECK (a < b), CONSTRAINT chk_tag CHECK (tag <> 'bad'))`,
		[]string{
			`{"id":"r1","tag":"ok","legacy":"old1","a":1,"b":5,"doubled":2}`,
			`{"id":"r2","tag":"ok","legacy":"old2","a":2,"b":6,"doubled":4}`,
			`{"id":"r3","tag":"ok","legacy":"old3","a":3,"b":7,"doubled":6}`,
		},
	)

	idxTarget, err := claim.BuildReplicatedSchemaDDLTarget(t.Context(), claim.Applied(), `CREATE INDEX idx_tag ON docs (tag)`)
	if err != nil {
		t.Fatalf("CREATE INDEX idx_tag: %v", err)
	}
	db, base, claim = activateAndReopenReplicatedSchemaTarget(t, path, db, base, claim, idxTarget, 0x41)

	// Guard checks on invalid DROP COLUMN targets.
	if _, err := claim.BuildReplicatedSchemaDDLTarget(t.Context(), claim.Applied(), `ALTER TABLE docs DROP COLUMN id`); !errors.Is(err, sqldriver.ErrDependentObjects) {
		t.Fatalf("DROP COLUMN pk err = %v, want ErrDependentObjects", err)
	}
	if _, err := claim.BuildReplicatedSchemaDDLTarget(t.Context(), claim.Applied(), `ALTER TABLE docs DROP COLUMN tag`); !errors.Is(err, sqldriver.ErrDependentObjects) {
		t.Fatalf("DROP COLUMN indexed err = %v, want ErrDependentObjects", err)
	}
	if _, err := claim.BuildReplicatedSchemaDDLTarget(t.Context(), claim.Applied(), `ALTER TABLE docs DROP COLUMN a`); !errors.Is(err, sqldriver.ErrDependentObjects) {
		t.Fatalf("DROP COLUMN generated dep err = %v, want ErrDependentObjects", err)
	}
	if _, err := claim.BuildReplicatedSchemaDDLTarget(t.Context(), claim.Applied(), `ALTER TABLE docs DROP COLUMN b`); !errors.Is(err, sqldriver.ErrDependentObjects) {
		t.Fatalf("DROP COLUMN multi-col CHECK dep err = %v, want ErrDependentObjects", err)
	}
	if _, err := claim.BuildReplicatedSchemaDDLTarget(t.Context(), claim.Applied(), `ALTER TABLE docs DROP COLUMN nope`); !errors.Is(err, query.ErrUndefinedColumn) {
		t.Fatalf("DROP COLUMN missing err = %v, want ErrUndefinedColumn", err)
	}
	noOpTarget, err := claim.BuildReplicatedSchemaDDLTarget(t.Context(), claim.Applied(), `ALTER TABLE docs DROP COLUMN IF EXISTS nope`)
	if err != nil || !noOpTarget.NoOp {
		t.Fatalf("DROP COLUMN IF EXISTS missing = noOp=%t err=%v, want true, nil", noOpTarget.NoOp, err)
	}

	// Online shadow build for DROP COLUMN legacy (drops single-col CHECK chk_leg & strips key).
	op := [32]byte{0x42}
	const dropSQL = `ALTER TABLE docs DROP COLUMN legacy`
	shadow, err := claim.BuildReplicatedSchemaDDLShadow(t.Context(), op, dropSQL, 128, 1<<20)
	if err != nil || shadow.NoOp {
		t.Fatalf("BuildReplicatedSchemaDDLShadow(DROP COLUMN): noOp=%t err=%v", shadow.NoOp, err)
	}

	// Concurrent writes DURING shadow build still supply "legacy".
	k2 := testReplicatedApplyKey(t, db, []byte(`{"id":"r2"}`))
	k3 := testReplicatedApplyKey(t, db, []byte(`{"id":"r3"}`))
	k4 := testReplicatedApplyKey(t, db, []byte(`{"id":"r4"}`))
	cmd, err := replication.AppendCommand(nil, testReplicatedApplyCommandValue(base, epoch, 3, []replication.Mutation{
		{Kind: replication.MutationPut, Key: k2, Value: []byte(`{"id":"r2","tag":"ok2","legacy":"updated","a":2,"b":9,"doubled":4}`)},
		{Kind: replication.MutationDelete, Key: k3},
		{Kind: replication.MutationPut, Key: k4, Value: []byte(`{"id":"r4","tag":"ok4","legacy":"inserted","a":4,"b":10,"doubled":8}`)},
	}))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := claim.ApplyNormal(testReplicatedApplyMeta(claim.Applied()+1), cmd); err != nil {
		t.Fatal(err)
	}
	if code := completionResultCode(t, claim, cmd); code != replicatedstate.ResultApplied {
		t.Fatalf("concurrent write code=%d, want applied", code)
	}

	if _, err := claim.ReplayReplicatedSchemaDDLShadow(t.Context(), op, 64); err != nil {
		t.Fatalf("ReplayReplicatedSchemaDDLShadow: %v", err)
	}
	target, err := claim.FinalizeReplicatedSchemaDDLShadow(t.Context(), op, claim.Applied())
	if err != nil {
		t.Fatalf("FinalizeReplicatedSchemaDDLShadow: %v", err)
	}

	// Activate, close, and reopen; verify "legacy" key is absent from every row & single-col CHECK dropped.
	db, identity, claim := activateAndReopenReplicatedSchemaTarget(t, path, db, base, claim, target, 0x42)

	desc, err := DescribeReplicatedSchemaCatalogImage(target.Catalog)
	if err != nil {
		t.Fatal(err)
	}
	for _, col := range desc.Table.Columns {
		if col.Path == "/legacy" {
			t.Fatal("dropped column /legacy still present in schema")
		}
	}
	if slices.Contains(desc.Table.Checks, "legacy <> ''") {
		t.Fatalf("single-column CHECK on legacy was not dropped: %q", desc.Table.Checks)
	}
	if !slices.Contains(desc.Table.Checks, "a < b") || !slices.Contains(desc.Table.Checks, "tag <> 'bad'") {
		t.Fatalf("unrelated CHECK constraints lost: %q", desc.Table.Checks)
	}

	var cut replicatedstate.DataReadCut
	if err := claim.DataReadCutInto(nil, claim.Applied(), &cut); err != nil {
		t.Fatal(err)
	}
	rel1, _ := cut.Relation(1)
	rowCount := 0
	if err := rel1.RangeRaw(func(_, val []byte) error {
		rowCount++
		var obj map[string]any
		if err := json.Unmarshal(val, &obj); err != nil {
			return err
		}
		if _, hasLegacy := obj["legacy"]; hasLegacy {
			t.Fatalf("row still contains dropped key 'legacy': %s", string(val))
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	_ = cut.Close()
	if rowCount != 3 {
		t.Fatalf("rowCount = %d, want 3 (r1, r2, r4)", rowCount)
	}

	// Re-adding `legacy` with a DIFFERENT type (INTEGER) must succeed cleanly
	// because old TEXT values were stripped from all documents!
	readdTarget, err := claim.BuildReplicatedSchemaDDLTarget(t.Context(), claim.Applied(), `ALTER TABLE docs ADD COLUMN legacy INTEGER`)
	if err != nil {
		t.Fatalf("re-ADD COLUMN legacy INTEGER after DROP COLUMN: %v", err)
	}
	db, _, claim = activateAndReopenReplicatedSchemaTarget(t, path, db, identity, claim, readdTarget, 0x43)
	_ = errors.Join(claim.Close(), db.Close())
}

func TestReplicatedSchemaDDLTargetDefaultAndNotNullParity(t *testing.T) {
	path, db, base, claim, epoch := openSeededReplicatedShardForDDL(
		t,
		`CREATE TABLE docs (id TEXT PRIMARY KEY, count INTEGER, label TEXT NOT NULL, doubled INTEGER GENERATED ALWAYS AS (count * 2) STORED)`,
		[]string{
			`{"id":"r1","count":10,"label":"one","doubled":20}`,
			`{"id":"r2","count":null,"label":"two","doubled":null}`,
		},
	)

	// DEFAULT guards.
	if _, err := claim.BuildReplicatedSchemaDDLTarget(t.Context(), claim.Applied(), `ALTER TABLE docs ALTER COLUMN missing SET DEFAULT 1`); !errors.Is(err, query.ErrUndefinedColumn) {
		t.Fatalf("SET DEFAULT missing err = %v, want ErrUndefinedColumn", err)
	}
	if _, err := claim.BuildReplicatedSchemaDDLTarget(t.Context(), claim.Applied(), `ALTER TABLE docs ALTER COLUMN doubled SET DEFAULT 1`); !errors.Is(err, sqldriver.ErrInvalidTableDefinition) {
		t.Fatalf("SET DEFAULT generated err = %v, want ErrInvalidTableDefinition", err)
	}
	if _, err := claim.BuildReplicatedSchemaDDLTarget(t.Context(), claim.Applied(), `ALTER TABLE docs ALTER COLUMN doubled DROP DEFAULT`); !errors.Is(err, sqldriver.ErrInvalidTableDefinition) {
		t.Fatalf("DROP DEFAULT generated err = %v, want ErrInvalidTableDefinition", err)
	}
	if _, err := claim.BuildReplicatedSchemaDDLTarget(t.Context(), claim.Applied(), `ALTER TABLE docs ALTER COLUMN count SET DEFAULT 'bad'`); !errors.Is(err, query.ErrScalarType) {
		t.Fatalf("SET DEFAULT incompatible err = %v, want ErrScalarType (42804)", err)
	}

	// SET DEFAULT 42 succeeds & persists.
	tDef, err := claim.BuildReplicatedSchemaDDLTarget(t.Context(), claim.Applied(), `ALTER TABLE docs ALTER COLUMN count SET DEFAULT 42`)
	if err != nil || tDef.NoOp {
		t.Fatalf("SET DEFAULT 42: noOp=%t err=%v", tDef.NoOp, err)
	}
	db, base, claim = activateAndReopenReplicatedSchemaTarget(t, path, db, base, claim, tDef, 0x51)
	desc, err := DescribeReplicatedSchemaCatalogImage(tDef.Catalog)
	if err != nil {
		t.Fatal(err)
	}
	foundDef := ""
	for _, col := range desc.Table.Columns {
		if col.Path == "/count" {
			foundDef = col.DefaultSQL
		}
	}
	if foundDef != "42" {
		t.Fatalf("count DefaultSQL = %q, want 42", foundDef)
	}

	// DROP DEFAULT clears DefaultSQL.
	tDropDef, err := claim.BuildReplicatedSchemaDDLTarget(t.Context(), claim.Applied(), `ALTER TABLE docs ALTER COLUMN count DROP DEFAULT`)
	if err != nil || tDropDef.NoOp {
		t.Fatalf("DROP DEFAULT: noOp=%t err=%v", tDropDef.NoOp, err)
	}
	db, base, claim = activateAndReopenReplicatedSchemaTarget(t, path, db, base, claim, tDropDef, 0x52)

	// NOT NULL guards & idempotent no-ops.
	if noOp, err := claim.BuildReplicatedSchemaDDLTarget(t.Context(), claim.Applied(), `ALTER TABLE docs ALTER COLUMN label SET NOT NULL`); err != nil || !noOp.NoOp {
		t.Fatalf("SET NOT NULL on already NOT NULL = noOp=%t err=%v, want true, nil", noOp.NoOp, err)
	}
	if noOp, err := claim.BuildReplicatedSchemaDDLTarget(t.Context(), claim.Applied(), `ALTER TABLE docs ALTER COLUMN count DROP NOT NULL`); err != nil || !noOp.NoOp {
		t.Fatalf("DROP NOT NULL on already nullable = noOp=%t err=%v, want true, nil", noOp.NoOp, err)
	}
	if _, err := claim.BuildReplicatedSchemaDDLTarget(t.Context(), claim.Applied(), `ALTER TABLE docs ALTER COLUMN id DROP NOT NULL`); !errors.Is(err, sqldriver.ErrInvalidTableDefinition) {
		t.Fatalf("DROP NOT NULL on PK err = %v, want ErrInvalidTableDefinition (42P16)", err)
	}
	if _, err := claim.BuildReplicatedSchemaDDLTarget(t.Context(), claim.Applied(), `ALTER TABLE docs ALTER COLUMN count SET NOT NULL`); !store.IsNotNullViolation(err) {
		t.Fatalf("SET NOT NULL with existing NULL err = %v, want IsNotNullViolation (23502)", err)
	}

	// Fix r2's NULL count, then SET NOT NULL succeeds.
	k2 := testReplicatedApplyKey(t, db, []byte(`{"id":"r2"}`))
	fixCmd, err := replication.AppendCommand(nil, testReplicatedApplyCommandValue(base, epoch, 3, []replication.Mutation{
		{Kind: replication.MutationPut, Key: k2, Value: []byte(`{"id":"r2","count":20,"label":"two","doubled":40}`)},
	}))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := claim.ApplyNormal(testReplicatedApplyMeta(claim.Applied()+1), fixCmd); err != nil {
		t.Fatal(err)
	}
	tNN, err := claim.BuildReplicatedSchemaDDLTarget(t.Context(), claim.Applied(), `ALTER TABLE docs ALTER COLUMN count SET NOT NULL`)
	if err != nil || tNN.NoOp {
		t.Fatalf("SET NOT NULL after fixing NULLs: noOp=%t err=%v", tNN.NoOp, err)
	}
	db, base, claim = activateAndReopenReplicatedSchemaTarget(t, path, db, base, claim, tNN, 0x53)

	// DROP NOT NULL on label succeeds and allows NULL label writes afterward.
	tDropNN, err := claim.BuildReplicatedSchemaDDLTarget(t.Context(), claim.Applied(), `ALTER TABLE docs ALTER COLUMN label DROP NOT NULL`)
	if err != nil || tDropNN.NoOp {
		t.Fatalf("DROP NOT NULL on label: noOp=%t err=%v", tDropNN.NoOp, err)
	}
	db, base, claim = activateAndReopenReplicatedSchemaTarget(t, path, db, base, claim, tDropNN, 0x54)
	defer func() { _ = errors.Join(claim.Close(), db.Close()) }()

	k3 := testReplicatedApplyKey(t, db, []byte(`{"id":"r3"}`))
	nullLabelCmd, err := replication.AppendCommand(nil, testReplicatedApplyCommandValue(base, epoch, 4, []replication.Mutation{
		{Kind: replication.MutationPut, Key: k3, Value: []byte(`{"id":"r3","count":30,"label":null,"doubled":60}`)},
	}))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := claim.ApplyNormal(testReplicatedApplyMeta(claim.Applied()+1), nullLabelCmd); err != nil {
		t.Fatal(err)
	}
	if code := completionResultCode(t, claim, nullLabelCmd); code != replicatedstate.ResultApplied {
		t.Fatalf("NULL label write after DROP NOT NULL code=%d, want applied", code)
	}
}

func TestReplicatedSchemaDDLShadowAlterColumnTypeEndToEnd(t *testing.T) {
	path, db, base, claim, epoch := openSeededReplicatedShardForDDL(
		t,
		`CREATE TABLE docs (id TEXT PRIMARY KEY, raw_qty TEXT, price DOUBLE PRECISION, active TEXT, raw_num TEXT NOT NULL, flag BOOLEAN)`,
		[]string{
			`{"id":"r1","raw_qty":"10","price":12.6,"active":"true","raw_num":"5","flag":true}`,
			`{"id":"r2","raw_qty":"-7","price":3.5,"active":"false","raw_num":"8","flag":false}`,
			`{"id":"r3","raw_qty":null,"price":null,"active":null,"raw_num":"12","flag":null}`,
		},
	)

	// Guard checks.
	if _, err := claim.BuildReplicatedSchemaDDLTarget(t.Context(), claim.Applied(), `ALTER TABLE docs ALTER COLUMN missing TYPE TEXT`); !errors.Is(err, query.ErrUndefinedColumn) {
		t.Fatalf("missing col TYPE err = %v, want ErrUndefinedColumn", err)
	}
	var unsupported *sqlast.FeatureNotSupportedError
	if _, err := claim.BuildReplicatedSchemaDDLTarget(t.Context(), claim.Applied(), `ALTER TABLE docs ALTER COLUMN id TYPE INTEGER`); !errors.As(err, &unsupported) {
		t.Fatalf("PK TYPE err = %v, want FeatureNotSupportedError (0A000)", err)
	}
	if _, err := claim.BuildReplicatedSchemaDDLTarget(t.Context(), claim.Applied(), `ALTER TABLE docs ALTER COLUMN flag TYPE INTEGER`); !errors.Is(err, query.ErrScalarType) {
		t.Fatalf("BOOLEAN -> INTEGER without USING err = %v, want ErrScalarType (42804)", err)
	}

	// Online shadow-rewrite: TEXT -> INTEGER with concurrent write during shadow build.
	op1 := [32]byte{0x61}
	shadow, err := claim.BuildReplicatedSchemaDDLShadow(t.Context(), op1, `ALTER TABLE docs ALTER COLUMN raw_qty TYPE INTEGER`, 128, 1<<20)
	if err != nil || shadow.NoOp {
		t.Fatalf("BuildReplicatedSchemaDDLShadow(raw_qty -> INTEGER): noOp=%t err=%v", shadow.NoOp, err)
	}
	k4 := testReplicatedApplyKey(t, db, []byte(`{"id":"r4"}`))
	cmd, err := replication.AppendCommand(nil, testReplicatedApplyCommandValue(base, epoch, 3, []replication.Mutation{
		{Kind: replication.MutationPut, Key: k4, Value: []byte(`{"id":"r4","raw_qty":"99","price":1.4,"active":"yes","raw_num":"3","flag":true}`)},
	}))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := claim.ApplyNormal(testReplicatedApplyMeta(claim.Applied()+1), cmd); err != nil {
		t.Fatal(err)
	}
	if _, err := claim.ReplayReplicatedSchemaDDLShadow(t.Context(), op1, 64); err != nil {
		t.Fatalf("ReplayReplicatedSchemaDDLShadow: %v", err)
	}
	t1, err := claim.FinalizeReplicatedSchemaDDLShadow(t.Context(), op1, claim.Applied())
	if err != nil {
		t.Fatalf("FinalizeReplicatedSchemaDDLShadow: %v", err)
	}
	db, base, claim = activateAndReopenReplicatedSchemaTarget(t, path, db, base, claim, t1, 0x61)

	// DOUBLE PRECISION -> INTEGER (half-away-from-zero rounding: 12.6->13, 3.5->4, 1.4->1).
	t2, err := claim.BuildReplicatedSchemaDDLTarget(t.Context(), claim.Applied(), `ALTER TABLE docs ALTER COLUMN price SET DATA TYPE INTEGER`)
	if err != nil {
		t.Fatalf("ALTER COLUMN price SET DATA TYPE INTEGER: %v", err)
	}
	db, base, claim = activateAndReopenReplicatedSchemaTarget(t, path, db, base, claim, t2, 0x62)

	// TEXT -> BOOLEAN ("true"->true, "false"->false, "yes"->true, null->null).
	t3, err := claim.BuildReplicatedSchemaDDLTarget(t.Context(), claim.Applied(), `ALTER TABLE docs ALTER COLUMN active TYPE BOOLEAN`)
	if err != nil {
		t.Fatalf("ALTER COLUMN active TYPE BOOLEAN: %v", err)
	}
	db, base, claim = activateAndReopenReplicatedSchemaTarget(t, path, db, base, claim, t3, 0x63)

	// TEXT -> INTEGER USING CAST(raw_num AS INTEGER) * 10.
	t4, err := claim.BuildReplicatedSchemaDDLTarget(t.Context(), claim.Applied(), `ALTER TABLE docs ALTER COLUMN raw_num TYPE INTEGER USING CAST(raw_num AS INTEGER) * 10`)
	if err != nil {
		t.Fatalf("ALTER COLUMN raw_num TYPE INTEGER USING: %v", err)
	}
	db, base, claim = activateAndReopenReplicatedSchemaTarget(t, path, db, base, claim, t4, 0x64)

	// Verify converted JSON values across all rows after reopen!
	var cut replicatedstate.DataReadCut
	if err := claim.DataReadCutInto(nil, claim.Applied(), &cut); err != nil {
		t.Fatal(err)
	}
	rel1, _ := cut.Relation(1)
	rows := make(map[string]map[string]any)
	if err := rel1.RangeRaw(func(_, val []byte) error {
		var obj map[string]any
		if err := json.Unmarshal(val, &obj); err != nil {
			return err
		}
		rows[obj["id"].(string)] = obj
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	_ = cut.Close()

	if len(rows) != 4 {
		t.Fatalf("row count = %d, want 4", len(rows))
	}
	if rows["r1"]["raw_qty"] != float64(10) || rows["r1"]["price"] != float64(13) || rows["r1"]["active"] != true || rows["r1"]["raw_num"] != float64(50) {
		t.Fatalf("r1 = %v", rows["r1"])
	}
	if rows["r2"]["raw_qty"] != float64(-7) || rows["r2"]["price"] != float64(4) || rows["r2"]["active"] != false || rows["r2"]["raw_num"] != float64(80) {
		t.Fatalf("r2 = %v", rows["r2"])
	}
	if rows["r3"]["raw_qty"] != nil || rows["r3"]["price"] != nil || rows["r3"]["active"] != nil || rows["r3"]["raw_num"] != float64(120) {
		t.Fatalf("r3 = %v", rows["r3"])
	}
	if rows["r4"]["raw_qty"] != float64(99) || rows["r4"]["price"] != float64(1) || rows["r4"]["active"] != true || rows["r4"]["raw_num"] != float64(30) {
		t.Fatalf("r4 = %v", rows["r4"])
	}

	// INTEGER -> TEXT conversion & then invalid cast TEXT -> INTEGER returns 22P02.
	t5, err := claim.BuildReplicatedSchemaDDLTarget(t.Context(), claim.Applied(), `ALTER TABLE docs ALTER COLUMN raw_qty TYPE TEXT`)
	if err != nil {
		t.Fatalf("ALTER COLUMN raw_qty TYPE TEXT: %v", err)
	}
	db, base, claim = activateAndReopenReplicatedSchemaTarget(t, path, db, base, claim, t5, 0x65)
	defer func() { _ = errors.Join(claim.Close(), db.Close()) }()

	// Verify r1.raw_qty is now JSON string "10".
	k1 := testReplicatedApplyKey(t, db, []byte(`{"id":"r1"}`))
	r1Read, err := claim.PointReadInto(1, k1, claim.Applied(), base.UserLimits.MaxDocumentBytes, nil)
	if err != nil || !r1Read.Found || !bytes.Contains(r1Read.Value, []byte(`"raw_qty":"10"`)) {
		t.Fatalf("r1 after INTEGER->TEXT = %s err=%v", string(r1Read.Value), err)
	}

	// Write an unparseable string "not-an-int" and confirm TEXT -> INTEGER fails with 22P02.
	k5 := testReplicatedApplyKey(t, db, []byte(`{"id":"r5"}`))
	badCmd, err := replication.AppendCommand(nil, testReplicatedApplyCommandValue(base, epoch, 4, []replication.Mutation{
		{Kind: replication.MutationPut, Key: k5, Value: []byte(`{"id":"r5","raw_qty":"not-an-int","price":1,"active":true,"raw_num":1,"flag":true}`)},
	}))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := claim.ApplyNormal(testReplicatedApplyMeta(claim.Applied()+1), badCmd); err != nil {
		t.Fatal(err)
	}
	if _, err := claim.BuildReplicatedSchemaDDLTarget(t.Context(), claim.Applied(), `ALTER TABLE docs ALTER COLUMN raw_qty TYPE INTEGER`); !errors.Is(err, query.ErrScalarInvalidText) {
		t.Fatalf("unparseable TEXT -> INTEGER err = %v, want ErrScalarInvalidText (22P02)", err)
	}
}

func testReplicatedApplyKeyForTable(t *testing.T, database *Database, tableName string, document []byte) []byte {
	t.Helper()
	core, ok := database.StoreOps()
	if !ok {
		t.Fatalf("database store ops unavailable")
	}
	core.RLock()
	defer core.RUnlock()
	table, ok := core.LookupTableHost(tableName)
	if !ok || table == nil {
		t.Fatalf("table %q not found in database", tableName)
	}
	key, err := documentKey(document, table.Meta().PrimaryKey, table.Primary(), table.Durable().MaxKeyBytes())
	if err != nil {
		t.Fatalf("documentKey(%s, %s): %v", tableName, document, err)
	}
	return []byte(key)
}
