package clusterdriver

import (
	"errors"
	"github.com/thesyncim/vibedb/query"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibejson"
)

func TestClusterTableConstraintsApplyDefaultsAndValidateCheck(t *testing.T) {
	ddl := `CREATE TABLE accounts (id TEXT PRIMARY KEY, status TEXT DEFAULT 'active', balance INTEGER NOT NULL DEFAULT 100 CHECK (balance >= 0), note TEXT, CHECK (balance <= 10000))`
	c, err := sqldriver.CompileClusterTableConstraints(ddl)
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
	if err := c.ValidateCheck(doc, query.Clock{}); err != nil {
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
	if err := c.ValidateCheck([]byte(`{"id":"a3","status":"active","balance":-5}`), query.Clock{}); !errors.Is(err, sqldriver.ErrCheckViolation) {
		t.Fatalf("ValidateCheck(balance=-5) = %v, want ErrCheckViolation", err)
	}
	// Table-level CHECK violation fails with ErrCheckViolation.
	if err := c.ValidateCheck([]byte(`{"id":"a4","status":"active","balance":20000}`), query.Clock{}); !errors.Is(err, sqldriver.ErrCheckViolation) {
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
		UserTable:       "accounts",
		UserPrimaryKeys: []string{"/id"},
		UserLimits:      ReplicatedShardStoreLimits{MaxKeyBytes: 1024, MaxDocumentBytes: 64 << 10},
	}
	meta := &tableMeta{
		PrimaryKey: "/id",
		Schema:     sqldriver.SchemaMetaFrom(schema),
		Checks:     []string{"balance >= 0", "balance <= 1000"},
	}
	tbl := sqldriver.AsTableHost(sqldriver.NewStagingTable(meta, schema, nil, nil))
	// TODO(test-seam): NewStagingTable does not accept compiled primary pointer; validator compiles from identity.UserPrimaryKeys
	profile := testReplicatedApplyOptions().Placement
	validator := newReplicatedSQLMutationValidator(identity, tbl, profile)

	goodDoc := []byte(`{"balance":50,"id":"acc-1"}`)
	goodKey, _, err := sqldriver.AppendDocumentKey(nil, goodDoc, "/id", primary, 1024)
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

	badHigh := []byte(`{"balance":5000,"id":"acc-1"}`)
	if got := validator.ValidatePut(goodKey, badHigh); got != replicatedstate.MutationValidationType {
		t.Fatalf("ValidatePut(balance=5000) = %v, want MutationValidationType", got)
	}
}

func TestClusterTableConstraintsGeneratedStoredColumns(t *testing.T) {
	ddl := `CREATE TABLE line_items (id TEXT PRIMARY KEY, price INTEGER NOT NULL, qty INTEGER NOT NULL DEFAULT 1, total INTEGER GENERATED ALWAYS AS (price * qty) STORED CHECK (total >= 0))`
	c, err := sqldriver.CompileClusterTableConstraints(ddl)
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
	if _, err := c.ApplyDefaults([]byte(`{"id":"li-2","price":25,"qty":2,"total":999}`), 64<<10); !errors.Is(err, sqldriver.ErrGeneratedColumnWrite) {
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

func TestClusterTableConstraintsTimestampDefaultsGeneratedAndValidation(t *testing.T) {
	ddl := `CREATE TABLE cluster_ts_items (
		id TEXT PRIMARY KEY,
		raw_ts TEXT NOT NULL,
		created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
		local_ts TIMESTAMP(3) NOT NULL DEFAULT '2024-05-01 14:30:00+02:00',
		gen_ts TIMESTAMPTZ GENERATED ALWAYS AS (raw_ts) STORED
	)`
	c, err := sqldriver.CompileClusterTableConstraints(ddl)
	if err != nil {
		t.Fatalf("CompileClusterTableConstraints: %v", err)
	}
	if !c.HasDefaults() || !c.HasGenerated() || !c.HasTypedColumns() {
		t.Fatalf("flags = (def=%v gen=%v ts=%v), want all true", c.HasDefaults(), c.HasGenerated(), c.HasTypedColumns())
	}

	// 1. ApplyDefaultsWithIdentity injects NOW(), coerces precision TIMESTAMP(3)
	//    default by stripping offset, and coerces generated TIMESTAMPTZ by shifting to UTC.
	doc, err := c.ApplyDefaultsWithIdentity([]byte(`{"id":"c1","raw_ts":"2024-06-01 16:00:00+02:00"}`), 64<<10, 0, sqldriver.ExprEnv{})
	if err != nil {
		t.Fatalf("ApplyDefaultsWithIdentity: %v", err)
	}
	if !strings.Contains(string(doc), `"local_ts":"2024-05-01T14:30:00.000000Z"`) {
		t.Fatalf("local_ts default not offset-stripped canonical: %s", doc)
	}
	if !strings.Contains(string(doc), `"gen_ts":"2024-06-01T14:00:00.000000Z"`) {
		t.Fatalf("gen_ts not UTC-shifted canonical: %s", doc)
	}
	if !strings.Contains(string(doc), `"created_at":"`) {
		t.Fatalf("created_at default missing: %s", doc)
	}

	// 2. Explicit non-canonical TIMESTAMPTZ value on defaulted column is still coerced.
	doc2, err := c.ApplyDefaultsWithIdentity([]byte(`{"id":"c2","raw_ts":"2024-06-01 10:00:00+00","created_at":"2024-06-01 12:00:00+02:00","local_ts":"2024-06-01 12:00:00+02:00"}`), 64<<10, 0, sqldriver.ExprEnv{})
	if err != nil {
		t.Fatalf("ApplyDefaultsWithIdentity explicit ts: %v", err)
	}
	if !strings.Contains(string(doc2), `"created_at":"2024-06-01T10:00:00.000000Z"`) {
		t.Fatalf("explicit created_at not UTC-shifted: %s", doc2)
	}
	if !strings.Contains(string(doc2), `"local_ts":"2024-06-01T12:00:00.000000Z"`) {
		t.Fatalf("explicit local_ts not offset-stripped: %s", doc2)
	}

	// 3. ApplyGenerated on UPDATE recomputes generated TIMESTAMPTZ and coerces explicit columns.
	updated, err := c.ApplyGenerated([]byte(`{"id":"c1","raw_ts":"2024-07-01 09:00:00-03:00","created_at":"2024-06-01 10:00:00+00","local_ts":"2024-07-01 09:00:00-03:00","gen_ts":"2024-06-01T14:00:00.000000Z"}`), 64<<10)
	if err != nil {
		t.Fatalf("ApplyGenerated: %v", err)
	}
	if !strings.Contains(string(updated), `"gen_ts":"2024-07-01T12:00:00.000000Z"`) {
		t.Fatalf("recomputed gen_ts not UTC-shifted: %s", updated)
	}
	if !strings.Contains(string(updated), `"local_ts":"2024-07-01T09:00:00.000000Z"`) {
		t.Fatalf("updated local_ts not offset-stripped: %s", updated)
	}

	// 4. Unparseable timestamp values MUST error through both ApplyDefaultsWithIdentity and ApplyGenerated.
	if _, err := c.ApplyDefaultsWithIdentity([]byte(`{"id":"bad1","raw_ts":"2024-06-01 10:00:00+00","created_at":"garbage"}`), 64<<10, 0, sqldriver.ExprEnv{}); err == nil {
		t.Fatalf("ApplyDefaultsWithIdentity accepted 'garbage' on TIMESTAMPTZ column")
	}
	if _, err := c.ApplyDefaultsWithIdentity([]byte(`{"id":"bad2","raw_ts":"garbage"}`), 64<<10, 0, sqldriver.ExprEnv{}); err == nil {
		t.Fatalf("ApplyDefaultsWithIdentity accepted 'garbage' on generated TIMESTAMPTZ column")
	}
	if _, err := c.ApplyGenerated([]byte(`{"id":"bad3","raw_ts":"2024-06-01 10:00:00+00","created_at":12345,"local_ts":"2024-06-01 10:00:00"}`), 64<<10); err == nil {
		t.Fatalf("ApplyGenerated accepted bare number 12345 on TIMESTAMPTZ column")
	}

	// 5. A timestamp-only table (no DEFAULT, no IDENTITY, no GENERATED) MUST still
	//    report HasDefaults() == true so gateway INSERT paths coerce timestamps.
	tsOnly, err := sqldriver.CompileClusterTableConstraints(`CREATE TABLE ts_only_cluster (id TEXT PRIMARY KEY, occurred_at TIMESTAMPTZ NOT NULL)`)
	if err != nil {
		t.Fatalf("CompileClusterTableConstraints(ts_only): %v", err)
	}
	if !tsOnly.HasDefaults() || !tsOnly.HasTypedColumns() {
		t.Fatalf("ts_only flags = (HasDefaults=%v, HasTypedColumns=%v), want both true", tsOnly.HasDefaults(), tsOnly.HasTypedColumns())
	}
	coercedOnly, err := tsOnly.ApplyDefaultsWithIdentity([]byte(`{"id":"o1","occurred_at":"2024-06-01 12:00:00+02:00"}`), 64<<10, 0, sqldriver.ExprEnv{})
	if err != nil {
		t.Fatalf("ts_only ApplyDefaultsWithIdentity: %v", err)
	}
	if !strings.Contains(string(coercedOnly), `"occurred_at":"2024-06-01T10:00:00.000000Z"`) {
		t.Fatalf("ts_only coerced doc = %s, want UTC canonical", coercedOnly)
	}
}
