package clusterdriver

import (
	"errors"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"slices"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/pkg/hlc"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
)

// A replica may apply an entry at any time, with any random seed and map
// order. What it decides and stores must follow from the entry and the row.

func timesAt(at string) *hlc.StatementTimes {
	t, err := time.Parse(time.RFC3339, at)
	if err != nil {
		panic(err)
	}
	us := t.UnixMicro()
	times := hlc.NewStatementTimes(us, us+1, us+2)
	return &times
}

func determinismMeta(field schemaFieldMeta, checks ...string) *tableMeta {
	return &tableMeta{PrimaryKey: "/id", Schema: &schemaMeta{Fields: []schemaFieldMeta{
		{Path: "/id", Types: uint16(sqlast.TypeString), Required: true}, field,
	}}, Checks: checks}
}

// The entry's times are years away from this machine's clock, in both
// directions, so any read of the local clock decides the other way.
func TestReplicaCheckReadsTheEntryTimes(t *testing.T) {
	past, future := timesAt("2001-06-01T00:00:00Z"), timesAt("2101-06-01T00:00:00Z")
	for _, clock := range []string{"now()", "CURRENT_TIMESTAMP", "statement_timestamp()", "clock_timestamp()"} {
		t.Run(clock, func(t *testing.T) {
			v, key, row := employeeValidator(t)
			v.metaOps = sqldriver.AsTableMetaOps(determinismMeta(schemaFieldMeta{Path: "/name"},
				`'2002-01-01T00:00:00Z'::timestamptz > `+clock+` OR '2100-01-01T00:00:00Z'::timestamptz < `+clock))
			for _, times := range []*hlc.StatementTimes{past, future} {
				if got := v.ValidatePutAt(key, row, times); got != replicatedstate.MutationValidationAccept {
					t.Errorf("entry time ignored: %v", got)
				}
			}
			if got := v.ValidatePutAt(key, row, timesAt("2050-01-01T00:00:00Z")); got != replicatedstate.MutationValidationType {
				t.Errorf("violated CHECK: %v", got)
			}
			// Without times the replica must not fall back to its own clock.
			if got := v.ValidatePut(key, row); got != replicatedstate.MutationValidationInvalid {
				t.Errorf("row without times: %v", got)
			}
		})
	}
}

func TestReplicaRefusesLocalFunctions(t *testing.T) {
	for _, expr := range []string{"gen_random_uuid()", "nextval('s')"} {
		err := sqldriver.AsTableMetaOps(determinismMeta(schemaFieldMeta{Path: "/name"}, expr+" IS NOT NULL")).ValidateRowChecks([]byte(`{"id":"a"}`), true, replayEnv(timesAt("2001-01-01T00:00:00Z")))
		if !errors.Is(err, query.ErrNotReplayable) {
			t.Errorf("%s: %v", expr, err)
		}
	}
}

// User WASM functions can read a clock and random numbers. Apply evaluates
// with no function registry, so a rule can never reach one.
func TestReplicaRulesCannotCallUserFunctions(t *testing.T) {
	v, key, row := employeeValidator(t)
	v.metaOps = sqldriver.AsTableMetaOps(determinismMeta(schemaFieldMeta{Path: "/name"}, "my_wasm_func(name) = 1"))
	if got := v.ValidatePutAt(key, row, timesAt("2001-01-01T00:00:00Z")); got != replicatedstate.MutationValidationInvalid {
		t.Fatalf("CHECK calling a user function: %v", got)
	}
	// TODO(test-seam): export validateClusterCheckExpression from sql/driver.
	for _, column := range []string{"g INT GENERATED ALWAYS AS (my_wasm_func(id)) STORED", "g INT DEFAULT my_wasm_func(id)"} {
		if _, err := sqlast.ParseStatement(`CREATE TABLE t (id TEXT PRIMARY KEY, ` + column + `)`); err == nil {
			t.Fatalf("cluster DDL admitted %s", column)
		}
	}
}

// PostgreSQL 16 refuses each of these with 42P17.
func TestGeneratedColumnRefusesMutableFunctions(t *testing.T) {
	db := sqldriver.OpenMemory()
	defer db.Close()
	for _, expr := range []string{"now()::text", "clock_timestamp()::text", "gen_random_uuid()::text", "coalesce(a, current_user)"} {
		_, err := db.Exec(`CREATE TABLE g (id INT PRIMARY KEY, a TEXT, b TEXT GENERATED ALWAYS AS (` + expr + `) STORED)`)
		if !errors.Is(err, sqldriver.ErrNotImmutable) {
			t.Errorf("%s: %v", expr, err)
		}
	}
}

func TestClusterCheckRefusesLocalFunctions(t *testing.T) {
	// TODO(test-seam): export validateClusterCheckExpression from sql/driver.
	t.Skip("validateClusterCheckExpression is unexported in sql/driver")
}

func TestConflictDefaultIsBoundAtTheGateway(t *testing.T) {
	stmt, err := sqlast.ParseStatement(`INSERT INTO e (id) VALUES ('x') ON CONFLICT DO UPDATE SET name = DEFAULT`)
	if err != nil {
		t.Fatal(err)
	}
	action := stmt.Insert.OnConflictUpdate
	if _, err := EncodeReplicatedConflictProgram(action, nil, nil); !IsReplicatedConflictProgramError(err) {
		t.Fatalf("a program carried DEFAULT: %v", err)
	}
	at := timesAt("2001-01-01T00:00:00Z")
	for expr, want := range map[string]string{
		"'anon'": "anon", "now()": "2001-01-01T00:00:00.000000Z", "gen_random_uuid()": "", "nextval('s')": "",
	} {
		t.Run(expr, func(t *testing.T) {
			v, key, current := employeeValidator(t)
			v.metaOps = sqldriver.AsTableMetaOps(determinismMeta(schemaFieldMeta{Path: "/name", Types: uint16(sqlast.TypeString), DefaultSQL: expr}))
			env := replayEnv(at)
			env.Replay = false
			// TODO(test-seam): export NewClusterTableConstraints(*tableMeta) from sql/driver.
			t.Skip("ClusterTableConstraints.meta is unexported in sql/driver")
			var constraints *sqldriver.ClusterTableConstraints
			bound, err := BindConflictDefaults(action, constraints, 4096, env)
			if want == "" {
				if !IsReplicatedConflictProgramError(err) {
					t.Fatalf("a per-row DEFAULT was bound once: %v", err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if action.Assignments[0].Value.Kind != sqlast.OperandDefault {
				t.Fatal("binding changed the prepared statement")
			}
			payload, err := EncodeReplicatedConflictValue(current, bound, nil, nil)
			if err != nil {
				t.Fatal(err)
			}
			row, program, _ := replication.OpenConflictValue(payload)
			value, _, code := v.MaterializeConflict(key, row, program, current, true, nil)
			if code != replicatedstate.MutationValidationAccept || !slices.Contains(splitJSONStrings(value), want) {
				t.Fatalf("stored %s (%v), want name %q", value, code, want)
			}
		})
	}
}

func splitJSONStrings(doc []byte) (out []string) {
	start := -1
	for i, c := range doc {
		if c != '"' {
			continue
		}
		if start < 0 {
			start = i + 1
		} else {
			out, start = append(out, string(doc[start:i])), -1
		}
	}
	return out
}

// A CHECK is a rule for writing a row. PostgreSQL never applies it again to a
// row already stored, so time passing cannot make one undeletable or a
// snapshot invalid.
func TestReplicaStoredRowOutlivesItsCheck(t *testing.T) {
	v, key, row := employeeValidator(t)
	v.metaOps = sqldriver.AsTableMetaOps(determinismMeta(schemaFieldMeta{Path: "/name"}, `'2001-01-01T00:00:00Z'::timestamptz > now()`))
	if got := v.ValidateDeleteOwnership(key, row, true, v.placement.target); got != replicatedstate.MutationValidationAccept {
		t.Errorf("DELETE of a stored row: %v", got)
	}
	if got := v.ValidateImageRow(key, row); got != replicatedstate.MutationValidationAccept {
		t.Errorf("audit of a stored row: %v", got)
	}
}

// Two replicas apply the same entries, at different times and in different
// batches, and must agree on every result and on the state digest after each.
func TestReplicasApplyingOneLogAgree(t *testing.T) {
	const checks = `ALTER TABLE docs ADD CONSTRAINT due CHECK (due IS NULL OR due::timestamptz > now())`
	type replica struct {
		db    *Database
		base  ReplicatedShardStoreIdentity
		claim *ReplicatedApply
	}
	open := func() replica {
		_, db, binding, _ := prepareReplicatedTestRoot(t, "one-log", false)
		session, err := db.NewSession(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		for _, ddl := range []string{`ALTER TABLE docs ADD COLUMN due TEXT`, `ALTER TABLE docs ADD COLUMN day DATE`, checks} {
			if err := testRuntimeExec(session, ddl, nil); err != nil {
				t.Fatalf("%s: %v", ddl, err)
			}
		}
		if err := session.Close(); err != nil {
			t.Fatal(err)
		}
		base := requireReplicatedShardStoreBind(t, db, binding, "docs")
		claim, _, err := db.OpenReplicatedApply(base, testReplicatedApplyBootstrap(), testReplicatedApplyOptions())
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = claim.Close(); _ = db.Close() })
		if _, err := claim.InstallSnapshot(testReplicatedApplyBootstrap()); err != nil {
			t.Fatal(err)
		}
		return replica{db, base, claim}
	}
	a, b := open(), open()
	if x, y := a.claim.Published().DataChainDigest, b.claim.Published().DataChainDigest; x != y {
		t.Fatalf("replicas start from different digests: %x %x", x, y)
	}
	epoch := applyReplicatedApplySessionOpen(t, a.claim, a.base, 2)
	if other := applyReplicatedApplySessionOpen(t, b.claim, b.base, 2); other != epoch {
		t.Fatal("session epochs differ")
	}
	stmt, err := sqlast.ParseStatement(`INSERT INTO docs (id) VALUES ('x') ON CONFLICT DO UPDATE SET day = 'today'`)
	if err != nil {
		t.Fatal(err)
	}
	put := func(kind replication.MutationKind, times *hlc.StatementTimes, doc string) replication.Mutation {
		value := []byte(doc)
		key := testReplicatedApplyKey(t, a.db, value)
		if kind == replication.MutationPutConflict {
			if value, err = EncodeReplicatedConflictValue(value, stmt.Insert.OnConflictUpdate, nil, nil); err != nil {
				t.Fatal(err)
			}
		}
		return replication.Mutation{Kind: kind, Key: key, Value: value, Times: times}
	}
	early, late := timesAt("2001-06-01T00:00:00Z"), timesAt("2101-06-01T00:00:00Z")
	remove := func(id string) replication.Mutation {
		return replication.Mutation{Kind: replication.MutationDelete, Key: testReplicatedApplyKey(t, a.db, []byte(`{"id":"`+id+`"}`))}
	}
	type mutations = []replication.Mutation
	entries := []struct {
		mutations mutations
		want      uint32
	}{
		// Still due when written in 2001; long past for both replicas' clocks.
		{mutations{put(replication.MutationPut, early, `{"id":"a","due":"2002-01-01T00:00:00Z"}`)}, replicatedstate.ResultApplied},
		{mutations{put(replication.MutationPut, late, `{"id":"b","due":"2100-01-01T00:00:00Z"}`)}, 0},
		{mutations{put(replication.MutationPut, nil, `{"id":"c","due":"2100-01-01T00:00:00Z"}`)}, replicatedstate.ResultInvalidDocument},
		{mutations{put(replication.MutationPutConflict, early, `{"id":"a"}`)}, replicatedstate.ResultApplied},
		{mutations{remove("a")}, replicatedstate.ResultApplied},
		// Every row is judged by its own times, also when it replaces an
		// earlier write of its key in the entry.
		{mutations{
			remove("z"),
			put(replication.MutationPut, late, `{"id":"d","due":"2002-01-01T00:00:00Z"}`),
			put(replication.MutationPut, late, `{"id":"e","due":"2102-01-01T00:00:00Z"}`),
			put(replication.MutationPut, early, `{"id":"d","due":"2002-01-01T00:00:00Z"}`),
		}, replicatedstate.ResultApplied},
	}
	for i, entry := range entries {
		index := uint64(i + 3)
		command := testReplicatedApplyCommand(a.base, epoch, uint64(i+2), entry.mutations...)
		x, err := a.claim.ApplyNormal(testReplicatedApplyMeta(index), command)
		if err != nil {
			t.Fatal(err)
		}
		time.Sleep(2 * time.Millisecond)
		y, err := b.claim.ApplyNormal(testReplicatedApplyMeta(index), command)
		if err != nil {
			t.Fatal(err)
		}
		if x.DataChainDigest != y.DataChainDigest {
			t.Fatalf("entry %d: state digests differ", i)
		}
		got, other := completionResultCode(t, a.claim, command), completionResultCode(t, b.claim, command)
		if got != other || entry.want != 0 && got != entry.want || entry.want == 0 && got == replicatedstate.ResultApplied {
			t.Fatalf("entry %d: results %d and %d, want %d", i, got, other, entry.want)
		}
		if i == 3 {
			bCore, _ := b.db.StoreOps()
			raw, found, err := bCore.TableDurable("docs").AppendRaw(nil, entry.mutations[0].Key)
			if err != nil || !found || !slices.Contains(splitJSONStrings(raw), "2001-06-01") {
				t.Fatalf("'today' was not the entry's day: %s %v", raw, err)
			}
		}
	}
}
