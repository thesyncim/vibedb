package schemaddl

import (
	"context"
	"crypto/sha256"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/schemachange"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store/durable"
)

func testValidateRelName(name string) error {
	if name == "" || len(name) > replication.MaxIdentityBytes || strings.ContainsAny(name, " \t\n/;") {
		return errors.New("invalid relation name")
	}
	return nil
}

func TestGlobalIndexDDLDirectivesAndUniqueName(t *testing.T) {
	if HasInternalReplicatedDDLDirective("CREATE INDEX idx ON docs (city)") {
		t.Fatal("plain SQL falsely flagged as directive")
	}
	dir := GlobalIndexDDLDirective{
		IndexID:    42,
		Relation:   "docs__idx_city",
		BucketBits: distribution.DefaultVirtualBucketBits,
	}
	formatted := FormatReplicatedGlobalIndexDDLSQL("CREATE UNIQUE INDEX idx_city ON docs (city)", dir)
	if !HasInternalReplicatedDDLDirective(formatted) {
		t.Fatal("formatted directive not detected")
	}
	got, ok, err := ParseReplicatedGlobalIndexDDLDirective(formatted, testValidateRelName, errors.New("bad image"))
	if err != nil || !ok || got != dir {
		t.Fatalf("parse got=(%#v, %v, %v), want=(%#v, true, nil)", got, ok, err, dir)
	}
	if _, ok, err := ParseReplicatedGlobalIndexDDLDirective("CREATE INDEX idx ON docs (city)", testValidateRelName, errors.New("bad")); err != nil || ok {
		t.Fatalf("plain SQL parse got=(%v, %v), want=(false, nil)", ok, err)
	}
	badErr := errors.New("bad image")
	for _, tc := range []string{
		"/* vibedb:global_index id=1 relation=a bucket_bits=4",
		"/* vibedb:global_index id=0 relation=a bucket_bits=4 */ CREATE INDEX x ON a (b)",
		"/* vibedb:global_index id=1 relation=a bucket_bits=99 */ CREATE INDEX x ON a (b)",
		"/* vibedb:global_index id=1 extra=2 relation=a bucket_bits=4 */ CREATE INDEX x ON a (b)",
		"/* vibedb:global_index id=1 relation=a */ CREATE INDEX x ON a (b)",
	} {
		if _, ok, err := ParseReplicatedGlobalIndexDDLDirective(tc, testValidateRelName, badErr); !ok || !errors.Is(err, badErr) {
			t.Fatalf("case %q: got=(%v, %v), want=(true, %v)", tc, ok, err, badErr)
		}
	}

	if got := UniqueGlobalIndexRelationName("docs", "by_city", testValidateRelName); got != "docs__by_city" {
		t.Fatalf("short unique name = %q, want docs__by_city", got)
	}
	longTable := strings.Repeat("t", 50)
	longIndex := strings.Repeat("i", 50)
	n1 := UniqueGlobalIndexRelationName(longTable, longIndex, testValidateRelName)
	n2 := UniqueGlobalIndexRelationName(longTable, longIndex, testValidateRelName)
	if n1 != n2 || len(n1) > 63 {
		t.Fatalf("long unique name invalid or nondeterministic: %q (len %d)", n1, len(n1))
	}
	if n3 := UniqueGlobalIndexRelationName("", strings.Repeat("i", 70), testValidateRelName); len(n3) > 63 || !strings.HasPrefix(n3, "idx__") {
		t.Fatalf("empty table prefix = %q", n3)
	}
}

func TestRewriteCheckColumnNameAndGeneratedRef(t *testing.T) {
	cases := []struct {
		expr, oldCol, newCol, want string
	}{
		{"score > 0", "score", "points", "points > 0"},
		{"SCORE > 0 AND score('x') = 1", "score", "points", "points > 0 AND score('x') = 1"},
		{`"score" > 0 AND 'score' = 'score'`, "score", "points", `"points" > 0 AND 'score' = 'score'`},
		{`a.score > 0 /* score */ -- score` + "\nAND score < 10", "score", "total score", `a.score > 0 /* score */ -- score` + "\nAND \"total score\" < 10"},
		{"score > 0", "score", "score", "score > 0"},
		{"", "score", "points", ""},
	}
	for _, tc := range cases {
		if got := RewriteCheckColumnName(tc.expr, tc.oldCol, tc.newCol); got != tc.want {
			t.Fatalf("RewriteCheckColumnName(%q, %q, %q) = %q, want %q", tc.expr, tc.oldCol, tc.newCol, got, tc.want)
		}
	}

	cols := []sqlast.ColumnDef{
		{Path: &sqlast.PathExpr{Segments: []sqlast.Segment{{Key: "price"}}}},
		{
			Path:         &sqlast.PathExpr{Segments: []sqlast.Segment{{Key: "total"}}},
			HasGenerated: true,
			GeneratedSQL: "price * 2",
		},
		{
			Path:         &sqlast.PathExpr{Segments: []sqlast.Segment{{Key: "bad"}}},
			HasGenerated: true,
			GeneratedSQL: "(((",
		},
	}
	if got := ColumnReferencedByGeneratedSQL(cols, "/price"); got != "total" {
		t.Fatalf("ColumnReferencedByGeneratedSQL(/price) = %q, want total", got)
	}
	if got := ColumnReferencedByGeneratedSQL(cols, "/total"); got != "" {
		t.Fatalf("self-reference returned %q", got)
	}
	if got := ColumnReferencedByGeneratedSQL(cols, "/missing"); got != "" {
		t.Fatalf("missing col returned %q", got)
	}
}

func TestShadowRecordRoundTripAndValidation(t *testing.T) {
	dir := t.TempDir()
	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	openReg := func(r *os.Root, name string, flags int) (*os.File, error) {
		return r.OpenFile(name, flags, 0600)
	}
	syncDir := func(r *os.Root, name string) error {
		f, err := r.Open(name)
		if err != nil {
			return err
		}
		err = errors.Join(f.Sync(), f.Close())
		return err
	}
	conflictErr := errors.New("conflict")
	sourceDigest := sha256.Sum256([]byte(`{"src":1}`))
	sqlText := "CREATE INDEX by_city ON docs (city)"
	op := [32]byte{11}
	cursor := schemachange.Cursor{
		Publication: schemachange.Publication{
			Applied:     3,
			Term:        1,
			EntryDigest: [32]byte{1},
			DataDigest:  [32]byte{2},
			Ownership:   1,
			Route:       1,
			Routing:     1,
		},
		Digest: [32]byte{3},
	}
	rec := ShadowRecord{
		Version:          1,
		SQL:              sqlText,
		SourceDigest:     sourceDigest,
		SourceGeneration: 5,
		Capture: schemachange.CaptureConfig{
			Operation:        op,
			PlanDigest:       ShadowPlan(sqlText, sourceDigest),
			BindingDigest:    [32]byte{4},
			ManifestDigest:   [32]byte{5},
			SchemaGeneration: 5,
			MaxRecords:       100,
			MaxBytes:         1 << 20,
		},
		Ready: true,
		Shadow: Shadow{
			Operation: op,
			Catalog:   []byte(`{}`),
			Snapshot:  cursor,
			Cursor:    cursor,
		},
	}
	validateCat := func([]byte) (uint64, error) { return 6, nil }
	validate := func(r ShadowRecord) error { return ValidateShadowRecord(r, validateCat, conflictErr) }
	if err := WriteRecord(root, ShadowFileName, ShadowDomain, rec, openReg, syncDir, validate, conflictErr); err != nil {
		t.Fatalf("WriteRecord: %v", err)
	}
	got, found, err := ReadRecord(root, ShadowFileName, ShadowDomain, openReg, syncDir, validate, conflictErr)
	if err != nil || !found || got.SQL != sqlText || got.SourceGeneration != 5 {
		t.Fatalf("ReadRecord got=(%#v, %v, %v)", got, found, err)
	}

	// Reject tampered digest.
	path := filepath.Join(dir, ShadowFileName)
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	raw[0] ^= 0xff
	if err := os.WriteFile(path, raw, 0600); err != nil {
		t.Fatal(err)
	}
	if _, _, err := ReadRecord(root, ShadowFileName, ShadowDomain, openReg, syncDir, validate, conflictErr); !errors.Is(err, conflictErr) {
		t.Fatalf("tampered record err = %v, want %v", err, conflictErr)
	}

	// Reject bad schema generation and cursor regression.
	badGen := rec
	if err := ValidateShadowRecord(badGen, func([]byte) (uint64, error) { return 5, nil }, conflictErr); !errors.Is(err, conflictErr) {
		t.Fatalf("bad gen err = %v, want %v", err, conflictErr)
	}
	badCursor := rec
	badCursor.Shadow.Cursor.Publication.Applied = 2
	if err := ValidateShadowRecord(badCursor, validateCat, conflictErr); !errors.Is(err, conflictErr) {
		t.Fatalf("cursor regression err = %v, want %v", err, conflictErr)
	}
	badTrunc := rec
	badTrunc.Truncate = true
	if err := ValidateShadowRecord(badTrunc, validateCat, conflictErr); !errors.Is(err, conflictErr) {
		t.Fatalf("truncate mismatch err = %v, want %v", err, conflictErr)
	}
}

func TestReplayShadowRelationIdempotentAndConflict(t *testing.T) {
	dir := t.TempDir()
	f, err := os.OpenFile(filepath.Join(dir, "rel.vjc"), os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	tbl, err := durable.Create(f, durable.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer tbl.Close()
	conflictErr := errors.New("conflict")
	key := []byte("k1")
	doc1 := []byte(`{"id":"1"}`)
	doc2 := []byte(`{"id":"2"}`)

	m := schemachange.Mutation{
		Relation:      1,
		Key:           key,
		BeforePresent: false,
		AfterPresent:  true,
		After:         doc1,
	}
	if err := ReplayShadowRelation(context.Background(), tbl, []schemachange.Mutation{m}, nil, nil, 0, conflictErr); err != nil {
		t.Fatalf("first replay: %v", err)
	}
	// Idempotent retry skips when after-value already matches.
	if err := ReplayShadowRelation(context.Background(), tbl, []schemachange.Mutation{m}, nil, nil, 0, conflictErr); err != nil {
		t.Fatalf("idempotent replay: %v", err)
	}
	// Conflicting before-witness fails without overwriting.
	bad := schemachange.Mutation{
		Relation:      1,
		Key:           key,
		BeforePresent: false,
		AfterPresent:  true,
		After:         doc2,
	}
	if err := ReplayShadowRelation(context.Background(), tbl, []schemachange.Mutation{bad}, nil, nil, 0, conflictErr); !errors.Is(err, conflictErr) {
		t.Fatalf("conflicting replay err = %v, want %v", err, conflictErr)
	}
}
