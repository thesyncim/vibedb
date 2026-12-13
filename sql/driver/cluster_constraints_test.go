package driver

import (
	"errors"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibejson"
)

func TestClusterTableConstraintsApplyDefaultsAndValidateCheck(t *testing.T) {
	ddl := `CREATE TABLE accounts (id TEXT PRIMARY KEY, status TEXT DEFAULT 'active', balance INTEGER NOT NULL DEFAULT 100 CHECK (balance >= 0), note TEXT, CHECK (balance <= 10000))`
	c, err := CompileClusterTableConstraints(ddl)
	if err != nil {
		t.Fatalf("CompileClusterTableConstraints: %v", err)
	}
	if !c.HasDefaults() || !c.HasChecks() {
		t.Fatalf("HasDefaults=%v HasChecks=%v, want both true", c.HasDefaults(), c.HasChecks())
	}

	// Missing defaulted columns receive their declared defaults.
	doc, err := c.ApplyDefaults([]byte(`{"id":"a1"}`), 64<<10)
	if err != nil {
		t.Fatalf("ApplyDefaults: %v", err)
	}
	got := string(doc)
	if !strings.Contains(got, `"status":"active"`) || !strings.Contains(got, `"balance":100`) {
		t.Fatalf("defaulted doc = %s, want status=active and balance=100", got)
	}
	if err := c.ValidateCheck(doc); err != nil {
		t.Fatalf("ValidateCheck(defaulted) = %v, want nil", err)
	}

	// Explicit NULL is preserved and NOT overwritten by DEFAULT.
	explicitNull, err := c.ApplyDefaults([]byte(`{"id":"a2","status":null,"balance":50}`), 64<<10)
	if err != nil {
		t.Fatalf("ApplyDefaults(explicit null): %v", err)
	}
	if !strings.Contains(string(explicitNull), `"status":null`) {
		t.Fatalf("explicit null overwritten: %s", explicitNull)
	}

	// Column-level CHECK violation fails with ErrCheckViolation.
	if err := c.ValidateCheck([]byte(`{"id":"a3","status":"active","balance":-5}`)); !errors.Is(err, ErrCheckViolation) {
		t.Fatalf("ValidateCheck(balance=-5) = %v, want ErrCheckViolation", err)
	}
	// Table-level CHECK violation fails with ErrCheckViolation.
	if err := c.ValidateCheck([]byte(`{"id":"a4","status":"active","balance":20000}`)); !errors.Is(err, ErrCheckViolation) {
		t.Fatalf("ValidateCheck(balance=20000) = %v, want ErrCheckViolation", err)
	}
}

func TestReplicatedSQLMutationValidatorEnforcesCheckConstraints(t *testing.T) {
	primary, err := vibejson.CompilePointer("/id")
	if err != nil {
		t.Fatal(err)
	}
	schema, err := store.CompileSchema(store.SchemaDefinition{
		Root: store.SchemaObject,
		Fields: []store.SchemaField{
			{Path: "/id", Types: store.SchemaString, Required: true},
			{Path: "/balance", Types: store.SchemaInteger, Required: true},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	identity := ReplicatedShardStoreIdentity{
		UserTable:      "accounts",
		UserPrimaryKeys: []string{"/id"},
		UserLimits:     ReplicatedShardStoreLimits{MaxKeyBytes: 1024, MaxDocumentBytes: 64 << 10},
	}
	tbl := &table{
		primary: primary,
		schema:  schema,
		meta: &tableMeta{
			PrimaryKey: "/id",
			Schema:     schemaMetaFrom(schema),
			Checks:     []string{"balance >= 0", "balance <= 1000"},
		},
	}
	profile := testReplicatedApplyOptions().Placement
	validator := newReplicatedSQLMutationValidator(identity, tbl, profile)

	goodDoc := []byte(`{"balance":50,"id":"acc-1"}`)
	goodKey, _, err := appendDocumentKey(nil, goodDoc, "/id", primary, 1024)
	if err != nil {
		t.Fatal(err)
	}
	if got := validator.ValidatePut(goodKey, goodDoc); got != replicatedstate.MutationValidationAccept {
		t.Fatalf("ValidatePut(good) = %v, want Accept", got)
	}
	if got := validator.ValidatePutOwnership(goodKey, goodDoc, profile.Range); got != replicatedstate.MutationValidationAccept {
		t.Fatalf("ValidatePutOwnership(good) = %v, want Accept", got)
	}

	badLow := []byte(`{"balance":-1,"id":"acc-1"}`)
	if got := validator.ValidatePut(goodKey, badLow); got != replicatedstate.MutationValidationType {
		t.Fatalf("ValidatePut(balance=-1) = %v, want MutationValidationType", got)
	}
	if got := validator.ValidatePutOwnership(goodKey, badLow, profile.Range); got != replicatedstate.MutationValidationType {
		t.Fatalf("ValidatePutOwnership(balance=-1) = %v, want MutationValidationType", got)
	}

	badHigh := []byte(`{"balance":5000,"id":"acc-1"}`)
	if got := validator.ValidatePut(goodKey, badHigh); got != replicatedstate.MutationValidationType {
		t.Fatalf("ValidatePut(balance=5000) = %v, want MutationValidationType", got)
	}
}

func TestClusterTableConstraintsGeneratedStoredColumns(t *testing.T) {
	ddl := `CREATE TABLE line_items (id TEXT PRIMARY KEY, price INTEGER NOT NULL, qty INTEGER NOT NULL DEFAULT 1, total INTEGER GENERATED ALWAYS AS (price * qty) STORED CHECK (total >= 0))`
	c, err := CompileClusterTableConstraints(ddl)
	if err != nil {
		t.Fatalf("CompileClusterTableConstraints: %v", err)
	}
	if !c.HasDefaults() || !c.HasGenerated() || !c.HasChecks() {
		t.Fatalf("flags = (def=%v gen=%v chk=%v), want all true", c.HasDefaults(), c.HasGenerated(), c.HasChecks())
	}
	doc, err := c.ApplyDefaults([]byte(`{"id":"li-1","price":25}`), 64<<10)
	if err != nil {
		t.Fatalf("ApplyDefaults: %v", err)
	}
	if !strings.Contains(string(doc), `"qty":1`) || !strings.Contains(string(doc), `"total":25`) {
		t.Fatalf("generated insert doc = %s, want qty=1 and total=25", doc)
	}
	// Explicit write to generated column must be rejected with ErrGeneratedColumnWrite.
	if _, err := c.ApplyDefaults([]byte(`{"id":"li-2","price":25,"qty":2,"total":999}`), 64<<10); !errors.Is(err, ErrGeneratedColumnWrite) {
		t.Fatalf("explicit generated insert err = %v, want ErrGeneratedColumnWrite", err)
	}
	// UPDATE recomputes generated column cleanly.
	updated, err := c.ApplyGenerated([]byte(`{"id":"li-1","price":25,"qty":4,"total":25}`), 64<<10)
	if err != nil {
		t.Fatalf("ApplyGenerated: %v", err)
	}
	if !strings.Contains(string(updated), `"total":100`) {
		t.Fatalf("recomputed generated doc = %s, want total=100", updated)
	}
}
