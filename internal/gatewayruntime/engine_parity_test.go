//go:build darwin || linux

package gatewayruntime

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/loopbackport"
	"github.com/thesyncim/vibedb/internal/rf3testfixture"
	"github.com/thesyncim/vibedb/pgwire"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

// TestEngineParityMemoryFileCluster runs one SQL script per scenario through
// the PostgreSQL wire protocol against the three engines vibedb ships: an
// isolated memory session, an embedded durable file database, and the RF3
// development cluster (`vibedb cluster dev`, three shard processes and a
// gateway). Each statement's observable result must be identical on all
// three: SQLSTATE, column names, column type OIDs, command tag and rows.
//
// Divergences that exist today are listed in each scenario's known map with
// what differs. The harness ratchets: a listed statement that stops
// diverging fails the test until its entry is removed, so the list only
// shrinks. A new divergence fails with all three results side by side.
//
// It is the safety net for unifying the engines: each step that moves a
// feature onto shared code must keep this test green and should shrink a
// known map.
func TestEngineParityMemoryFileCluster(t *testing.T) {
	if testing.Short() {
		t.Skip("starts a development RF3 cluster")
	}
	root, err := os.MkdirTemp("/tmp", "vdb-parity-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(root) })
	vibedbBinary, _ := buildDevClusterBinaries(t, root)
	startCtx, startCancel := context.WithTimeout(t.Context(), 5*time.Minute)
	defer startCancel()
	address, err := loopbackport.Reserve()
	if err != nil {
		t.Fatal(err)
	}
	process := &rf3testfixture.ExternalProcess{
		Binary: vibedbBinary,
		Args:   []string{"cluster", "dev", "--root", filepath.Join(root, "state"), "--pg-listen", address, "--diagnostics-on-exit"},
	}
	if err := process.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		stopCtx, stopCancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer stopCancel()
		if err := process.Stop(stopCtx); err != nil {
			t.Errorf("cluster cleanup: %v", err)
		}
		if t.Failed() {
			t.Log(process.Diagnostics())
		}
	})
	if err := process.WaitReady(startCtx, "VibeDB development RF3 physical cluster ready:"); err != nil {
		t.Fatalf("startup: %v\n%s", err, process.Diagnostics())
	}

	for _, scenario := range engineParityScenarios {
		t.Run(scenario.name, func(t *testing.T) {
			// Each scenario has its own deadline: one that only the time the
			// others took can exhaust would report their cost as its failure.
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Minute)
			defer cancel()
			clusterConn, err := (&net.Dialer{}).DialContext(ctx, "tcp", address)
			if err != nil {
				t.Fatal(err)
			}
			engineParityRunScenario(t, ctx, scenario, clusterConn)
		})
	}
}

// engineParityScenario is a schema and the script run over it. Object names
// carry the {p} placeholder, replaced by the scenario's name, so scenarios
// share one cluster without sharing tables; the embedded engines start fresh
// for every scenario.
type engineParityScenario struct {
	name   string
	schema []string
	script []engineParityStatement
	// known lists statements whose results differ between engines today,
	// keyed by statement name, with what differs.
	known map[string]string
	// postgres pins what PostgreSQL 16 answers, keyed by statement name: a
	// SQLSTATE, or the rows with cells joined by "," and rows by ";". Every
	// engine must match it unless the statement is in known, so three
	// engines sharing a mistake still fail.
	postgres map[string]string
	// params lists the text parameters of statements run through the extended
	// protocol with undeclared parameter types, keyed by statement name.
	params map[string][]string
	// varies lists statements whose values differ on every run, such as
	// gen_random_uuid(). Engines need only agree on their columns, and the rows must
	// be those of the engine's own earlier statement named here, if any.
	varies map[string]string
}

type engineParityStatement struct {
	name string
	sql  string
}

// engineParityJSONBScript stores objects and arrays in a JSONB column: every
// engine keeps the last duplicate key and numeric's spelling, and rejects
// malformed text with PostgreSQL's SQLSTATE.
var engineParityJSONBScript = []engineParityStatement{
	{"insert", `INSERT INTO {p}docs (id, b) VALUES (1, '{"bb": 1.0, "a": 1, "a": [1e2, -0, 1.50]}'), (2, '{"b": 1, "aa": {"k": 1, "k": 2}}')`},
	{"select", `SELECT id, b FROM {p}docs ORDER BY id`},
	{"update other column", `UPDATE {p}docs SET n = 1 WHERE id = 1`},
	{"update", `UPDATE {p}docs SET b = '{"x": 1e2, "x": 2e2}' WHERE id = 2`},
	{"upsert", `INSERT INTO {p}docs (id, b) VALUES (1, '[1E-2, {"d": 1, "d": 2}]') ON CONFLICT (id) DO UPDATE SET b = excluded.b`},
	{"select after", `SELECT id, b, n FROM {p}docs ORDER BY id`},
	{"path", `SELECT b ->> 'x' FROM {p}docs WHERE id = 2`},
	{"malformed object", `INSERT INTO {p}docs (id, b) VALUES (3, '{"a":')`},
	{"malformed array", `INSERT INTO {p}docs (id, b) VALUES (3, '[1,')`},
	{"number range", `INSERT INTO {p}docs (id, b) VALUES (3, '{"a": 1e200000}')`},
	{"count", `SELECT COUNT(*) FROM {p}docs`},
}

// engineParityComputedWriteScript runs writes whose WHERE computes over a
// column, in autocommit and in a transaction, and reads the rows left.
var engineParityComputedWriteScript = []engineParityStatement{
	{"seed", `INSERT INTO {p}docs (id, c0, n) VALUES (1, '{"a": "in"}', 5), (2, '{"b": 5, "k": [7, 8]}', -1), (3, '{}', NULL), (4, '6', 42), (5, NULL, 7), (6, '{"b": {"d": 1}}', 8)`},
	{"update by member", `UPDATE {p}docs SET n = 1 WHERE c0 ->> 'b' = '5'`},
	{"after update by member", `SELECT id, n FROM {p}docs ORDER BY id`},
	{"delete by nested member", `DELETE FROM {p}docs WHERE c0 -> 'b' ->> 'd' = '1'`},
	{"after delete by nested member", `SELECT id, n FROM {p}docs ORDER BY id`},
	{"delete key and computed", `DELETE FROM {p}docs WHERE id = 4 AND n % 2 = 1`},
	{"update computed", `UPDATE {p}docs SET n = n + 1 WHERE n % 2 = 1 AND n > 1`},
	{"after update computed", `SELECT id, n FROM {p}docs ORDER BY id`},
	{"tx begin", `BEGIN`},
	{"tx delete", `DELETE FROM {p}docs WHERE n % 7 = 0`},
	{"tx update", `UPDATE {p}docs SET n = 0 WHERE abs(n) = 1`},
	{"tx rows", `SELECT id, n FROM {p}docs ORDER BY id`},
	{"tx commit", `COMMIT`},
	{"delete none", `DELETE FROM {p}docs WHERE n + 1 = 99`},
	{"delete computed", `DELETE FROM {p}docs WHERE n + 1 = 1`},
	{"rows left", `SELECT id, n FROM {p}docs ORDER BY id`},
}

var engineParityScenarios = []engineParityScenario{
	engineParityTypedLiterals(),
	engineParityIntervalJSONB(),
	engineParityJSONBNull(),
	engineParityTriggerOrder(),
	engineParityTriggerCascade(),
	engineParityTriggerNesting(),
	engineParitySubqueryWrites(),
	engineParityJoinedDeletes(),
	engineParityWriteInWith(),
	{
		name: "computed_writes",
		schema: []string{
			`CREATE TABLE {p}docs (id INTEGER PRIMARY KEY, c0 JSONB, n INTEGER)`,
		},
		script: engineParityComputedWriteScript,
		postgres: map[string]string{
			"after update by member":        "1,5;2,1;3,NULL;4,42;5,7;6,8",
			"after delete by nested member": "1,5;2,1;3,NULL;4,42;5,7",
			"after update computed":         "1,6;2,1;3,NULL;4,42;5,8",
			"tx rows":                       "1,6;2,0;3,NULL;5,8",
			"rows left":                     "1,6;3,NULL;5,8",
		},
	},
	{
		name: "jsonb",
		schema: []string{
			`CREATE TABLE {p}docs (id INTEGER PRIMARY KEY, b JSONB, n INTEGER)`,
		},
		script: engineParityJSONBScript,
	},
	{
		name: "core",
		schema: []string{
			`CREATE TABLE {p}items (id TEXT PRIMARY KEY, grp TEXT, qty INTEGER, price NUMERIC, note TEXT)`,
			`CREATE TABLE {p}orders (id TEXT PRIMARY KEY, item_id TEXT, amount INTEGER)`,
		},
		script: engineParityCoreScript,
	},
	{
		name: "constraints",
		schema: []string{
			`CREATE TABLE {p}items (id TEXT PRIMARY KEY, grp TEXT NOT NULL DEFAULT 'none', qty INTEGER DEFAULT 1 CONSTRAINT qty_positive CHECK (qty > 0), doubled INTEGER GENERATED ALWAYS AS (qty * 2) STORED, note TEXT)`,
			`CREATE TABLE {p}orders (id TEXT PRIMARY KEY, item_id TEXT REFERENCES {p}items (id), amount INTEGER NOT NULL)`,
		},
		script: engineParityConstraintScript,
	},
	{
		name: "unique",
		schema: []string{
			`CREATE TABLE {p}items (id TEXT PRIMARY KEY, grp TEXT, qty INTEGER, email TEXT)`,
		},
		script: engineParityUniqueScript,
	},
	{
		name: "sequences",
		schema: []string{
			`CREATE TABLE {p}orders (id TEXT PRIMARY KEY, item_id TEXT, amount INTEGER)`,
		},
		script: engineParitySequenceScript,
		postgres: map[string]string{
			"sequence-next":        "100,101",
			"sequence-currval":     "103",
			"serial-state":         "2,2",
			"alter-in-tx-next":     "106,107",
			"alter-committed-next": "108",
			"rollback-next":        "500",
			"rolled-back-next":     "109",
			"create-in-tx-next":    "-5,-10",
			"cycle":                "-15,-20,-1",
			"setval":               "200",
			"currval-after-setval": "200",
			"lastval-after-setval": "-1",
			"insert-100-range":     "201,300,100",
			"currval-after-insert": "300,300",
			"err-setval-range":     "22003",
			"err-drop-used":        "2BP01",
			"owned-next":           "1",
			"owned-restarted":      "1",
			"err-owned-gone":       "42P01",
			"exhaust-next":         "1,2",
			"err-exhausted":        "2200H",
		},
	},
	{
		name: "triggers",
		schema: []string{
			`CREATE TABLE {p}items (id TEXT PRIMARY KEY, grp TEXT, qty INTEGER)`,
			`CREATE TABLE {p}orders (id TEXT PRIMARY KEY, item_id TEXT, amount INTEGER)`,
			`CREATE TABLE {p}audit (id TEXT PRIMARY KEY, item_id TEXT, amount INTEGER)`,
			`CREATE SEQUENCE {p}log_ids`,
			`CREATE TABLE {p}statement_log (id BIGINT PRIMARY KEY DEFAULT nextval('{p}log_ids'), op TEXT)`,
		},
		script: engineParityTriggerScript,
	},
	{
		name: "savepoints",
		schema: []string{
			`CREATE TABLE {p}items (id TEXT PRIMARY KEY, grp TEXT, qty INTEGER)`,
		},
		script: engineParitySavepointScript,
	},
	{
		name: "keys",
		schema: []string{
			`CREATE TABLE {p}nums (id NUMERIC PRIMARY KEY, v TEXT)`,
			`CREATE TABLE {p}pairs (tenant TEXT, id INTEGER, v TEXT, PRIMARY KEY (tenant, id))`,
		},
		script: engineParityKeyScript,
		known: map[string]string{
			"err-numeric-in-batch": "cluster autocommit reports a repeated key in one statement as XX000",
		},
		postgres: map[string]string{
			"err-numeric-spelling":  "23505",
			"err-negative-zero":     "23505",
			"err-numeric-in-batch":  "23505",
			"err-null-key":          "23502",
			"err-missing-key":       "23502",
			"numeric-point":         "a",
			"numeric-order":         "z;a",
			"err-pair-duplicate":    "23505",
			"err-pair-null":         "23502",
			"pair-point":            "y",
			"pair-order":            "x;w;y;z",
			"pair-escaped-point":    "esc",
			"err-pair-escaped-dup":  "23505",
			"err-pair-batch-atomic": "23505",
			"pair-count":            "5",

			"err-no-column-list-long":   "42601",
			"err-no-column-list-uneven": "42601",
			"err-key-expression":        "23505",
			"key-expression-state":      "2,two;3,three",
			"no-column-list-upsert":     "new",
			"no-column-list-state":      "one;new;null",
		},
	},
	{
		name: "update_order",
		schema: []string{
			`CREATE TABLE {p}slots (id TEXT PRIMARY KEY, v INTEGER UNIQUE, n INTEGER CHECK (n < 100))`,
		},
		script: engineParityUpdateOrderScript,
		known: map[string]string{
			"err-duplicate-then-check":    "file and memory check every row's rules before the first unique value",
			"err-tx-duplicate-then-check": "file and memory check every row's rules before the first unique value",
		},
		postgres: map[string]string{
			"err-swap":                    "23505",
			"err-shift-up":                "23505",
			"shift-down":                  `"a",0;"b",1;"c",2;"d",3;"e",4;"f",5`,
			"err-upsert-swap":             "23505",
			"err-same-value":              "23505",
			"err-duplicate-then-check":    "23505",
			"err-check-then-duplicate":    "23514",
			"state":                       `"a",0,1;"b",1,2;"c",2,3;"d",3,4;"e",4,5;"f",5,6`,
			"tx-shift-down":               `"a",-1;"b",0;"c",1;"d",2;"e",3;"f",4`,
			"err-tx-shift-up":             "23505",
			"err-tx-duplicate-then-check": "23505",
			"tx-hand-down":                `"ax",-2;"bx",-1;"cx",0;"dx",1;"ex",2;"fx",3`,
			"moved-state":                 `"ax",-2,1;"bx",-1,2;"cx",0,3;"dx",1,4;"ex",2,5;"fx",3,6`,
			"delete-order":                `"cx";"dx";"ex";"fx"`,
		},
	},
	{
		name: "rowrules",
		schema: []string{
			`CREATE TABLE {p}rules (id INTEGER PRIMARY KEY, qty INTEGER CHECK (qty > 0), n INTEGER NOT NULL DEFAULT 1)`,
			`CREATE TABLE {p}gen (id INTEGER PRIMARY KEY, qty INTEGER, doubled INTEGER GENERATED ALWAYS AS (qty * 2) STORED)`,
			`CREATE FUNCTION {p}bump() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN NEW.qty := NEW.qty + 1; RETURN NEW; END; $$`,
			`CREATE TABLE {p}bumped (id INTEGER PRIMARY KEY, qty INTEGER CHECK (qty > 5))`,
			`CREATE TRIGGER {p}bump BEFORE INSERT ON {p}bumped FOR EACH ROW EXECUTE FUNCTION {p}bump()`,
		},
		script: engineParityRowRuleScript,
		varies: map[string]string{
			"random-returned": "", "random-stored": "random-returned",
			"random-values-returned": "", "random-values-stored": "random-values-returned",
		},
		postgres: map[string]string{
			"err-duplicate-then-check": "23505",
			"err-check-then-duplicate": "23514",
			"err-null-before-check":    "23502",
			"err-check-before-key":     "23514",
			"err-duplicate-then-null":  "23505",
			"err-null-then-check":      "23502",
			"err-check-then-null":      "23514",
			"err-check-mid-batch":      "23514",
			"rules-state":              "1",
			"err-drawn-duplicate":      "23505",
			"drawn-state":              "2,kept",
			"err-check-on-drawn":       "23514",
			"even-stored-twice":        "0",
			"generated-state":          "1,5,10;2,7,14",
			"err-generated-explicit":   "428C9",
			"err-check-after-trigger":  "23514",
			"trigger-state":            "1,6;2,8",
		},
	},
}

// engineParityUpdateOrderScript changes rows whose order decides the result:
// each row gives up its unique values and takes its new ones in turn, in
// primary-key order on every engine.
var engineParityUpdateOrderScript = []engineParityStatement{
	{"seed", `INSERT INTO {p}slots (id, v, n) VALUES ('c', 3, 3), ('a', 1, 1), ('b', 2, 2), ('d', 4, 4), ('e', 5, 5), ('f', 6, 6)`},
	{"err-swap", `UPDATE {p}slots SET v = CASE id WHEN 'a' THEN 2 ELSE 1 END WHERE id IN ('a', 'b')`},
	{"err-shift-up", `UPDATE {p}slots SET v = v + 1`},
	{"shift-down", `UPDATE {p}slots SET v = v - 1 RETURNING id, v`},
	{"err-same-value", `UPDATE {p}slots SET v = 50 WHERE id IN ('a', 'f')`},
	{"err-duplicate-then-check", `UPDATE {p}slots SET v = CASE id WHEN 'a' THEN 5 ELSE v END, n = CASE id WHEN 'e' THEN 200 ELSE n END`},
	{"err-check-then-duplicate", `UPDATE {p}slots SET v = CASE id WHEN 'e' THEN 0 ELSE v END, n = CASE id WHEN 'a' THEN 200 ELSE n END`},
	{"state", `SELECT id, v, n FROM {p}slots ORDER BY id`},
	{"tx-begin", `BEGIN`},
	{"tx-shift-down", `UPDATE {p}slots SET v = v - 1 RETURNING id, v`},
	{"tx-savepoint", `SAVEPOINT s`},
	{"err-tx-shift-up", `UPDATE {p}slots SET v = v + 1`},
	{"tx-rollback-to", `ROLLBACK TO SAVEPOINT s`},
	{"err-tx-duplicate-then-check", `UPDATE {p}slots SET v = CASE id WHEN 'a' THEN 4 ELSE v END, n = CASE id WHEN 'e' THEN 200 ELSE n END`},
	{"tx-rollback-again", `ROLLBACK TO SAVEPOINT s`},
	{"tx-hand-down", `UPDATE {p}slots SET id = id || 'x', v = v - 1 RETURNING id, v`},
	{"tx-commit", `COMMIT`},
	{"moved-state", `SELECT id, v, n FROM {p}slots ORDER BY id`},
	{"delete-order", `DELETE FROM {p}slots WHERE n > 2 RETURNING id`},
	// Last, because an engine that accepts it leaves other rows behind.
	{"err-upsert-swap", `INSERT INTO {p}slots (id, v) VALUES ('ax', -1), ('bx', -2) ON CONFLICT (id) DO UPDATE SET v = excluded.v`},
}

// engineParityRowRuleScript checks the order an INSERT applies its row
// rules in: triggers, generated columns, NOT NULL, CHECK, then the key, one
// row at a time.
var engineParityRowRuleScript = []engineParityStatement{
	{"rules-seed", `INSERT INTO {p}rules (id, qty, n) VALUES (1, 1, 1)`},
	{"err-duplicate-then-check", `INSERT INTO {p}rules (id, qty) VALUES (1, 1), (2, -1)`},
	{"err-check-then-duplicate", `INSERT INTO {p}rules (id, qty) VALUES (2, -1), (1, 1)`},
	{"err-null-before-check", `INSERT INTO {p}rules (id, qty, n) VALUES (3, -1, NULL)`},
	{"err-check-before-key", `INSERT INTO {p}rules (id, qty) VALUES (1, -1)`},
	{"err-duplicate-then-null", `INSERT INTO {p}rules (id, qty, n) VALUES (1, 1, 1), (3, 1, NULL)`},
	{"err-null-then-check", `INSERT INTO {p}rules (id, qty, n) VALUES (3, 1, NULL), (4, -1, 1)`},
	{"err-check-then-null", `INSERT INTO {p}rules (id, qty, n) VALUES (5, -1, 1), (4, 1, NULL)`},
	{"err-check-mid-batch", `INSERT INTO {p}rules (id, qty) VALUES (4, 2), (5, -1), (6, 3)`},
	{"rules-state", `SELECT id FROM {p}rules ORDER BY id`},
	{"drawn-sequence", `CREATE SEQUENCE {p}drawn_ids`},
	{"drawn-table", `CREATE TABLE {p}drawn (id BIGINT PRIMARY KEY DEFAULT nextval('{p}drawn_ids'), note TEXT)`},
	{"drawn-seed", `INSERT INTO {p}drawn (id, note) VALUES (2, 'kept')`},
	{"err-drawn-duplicate", `INSERT INTO {p}drawn (note) VALUES ('a'), ('b')`},
	{"drawn-state", `SELECT id, note::text FROM {p}drawn ORDER BY id`},
	{"even-sequence", `CREATE SEQUENCE {p}even_ids`},
	{"even-table", `CREATE TABLE {p}even (id BIGINT PRIMARY KEY DEFAULT nextval('{p}even_ids') CHECK (id % 2 = 0), note TEXT)`},
	{"err-check-on-drawn", `INSERT INTO {p}even (note) VALUES ('a')`},
	// A cluster that reran the INSERT stores its one row once.
	{"even-stored-twice", `SELECT count(*) / 2 FROM {p}even`},
	{"random-table", `CREATE TABLE {p}random (id INTEGER PRIMARY KEY, u UUID DEFAULT gen_random_uuid(), at TIMESTAMPTZ DEFAULT clock_timestamp(), x UUID)`},
	{"random-returned", `INSERT INTO {p}random (id, x) SELECT g, gen_random_uuid() FROM generate_series(1, 5) AS g RETURNING id, u, at, x`},
	{"random-stored", `SELECT id, u, at, x FROM {p}random`},
	{"random-values-returned", `INSERT INTO {p}random (id, x) VALUES (6, gen_random_uuid()), (7, gen_random_uuid()) RETURNING id, u, at, x`},
	{"random-values-stored", `SELECT id, u, at, x FROM {p}random WHERE id > 5`},
	{"generated-insert", `INSERT INTO {p}gen (id, qty) VALUES (1, 5)`},
	{"generated-merge", `MERGE INTO {p}gen t USING (VALUES (2, 7)) AS s(id, qty) ON t.id = s.id WHEN NOT MATCHED THEN INSERT (id, qty) VALUES (s.id, s.qty)`},
	{"generated-state", `SELECT id, qty, doubled FROM {p}gen ORDER BY id`},
	{"err-generated-explicit", `INSERT INTO {p}gen (id, qty, doubled) VALUES (3, 1, 9)`},
	{"trigger-insert", `INSERT INTO {p}bumped (id, qty) VALUES (1, 5)`},
	{"trigger-merge", `MERGE INTO {p}bumped t USING (VALUES (2, 7)) AS s(id, qty) ON t.id = s.id WHEN NOT MATCHED THEN INSERT (id, qty) VALUES (s.id, s.qty)`},
	{"err-check-after-trigger", `INSERT INTO {p}bumped (id, qty) VALUES (3, 4)`},
	{"trigger-state", `SELECT id, qty FROM {p}bumped ORDER BY id`},
}

// engineParityKeyScript checks primary-key identity and order: numbers by
// value, not spelling, and composite keys column by column.
var engineParityKeyScript = []engineParityStatement{
	{"numeric-seed", `INSERT INTO {p}nums (id, v) VALUES (1.0, 'a'), (0, 'z')`},
	{"err-numeric-spelling", `INSERT INTO {p}nums (id, v) VALUES (1.00, 'b')`},
	{"err-negative-zero", `INSERT INTO {p}nums (id, v) VALUES (-0, 'c')`},
	{"err-numeric-in-batch", `INSERT INTO {p}nums (id, v) VALUES (2, 'd'), (2.0, 'e')`},
	{"err-null-key", `INSERT INTO {p}nums (id, v) VALUES (NULL, 'f')`},
	{"err-missing-key", `INSERT INTO {p}nums (v) VALUES ('g')`},
	{"numeric-point", `SELECT v::text FROM {p}nums WHERE id = 1`},
	{"numeric-order", `SELECT v::text FROM {p}nums ORDER BY id`},
	{"pair-seed", `INSERT INTO {p}pairs (tenant, id, v) VALUES ('a', 1, 'x'), ('a', 10, 'y'), ('a', 2, 'w'), ('b', 1, 'z')`},
	{"err-pair-duplicate", `INSERT INTO {p}pairs (tenant, id, v) VALUES ('b', 1, 'dup')`},
	{"err-pair-null", `INSERT INTO {p}pairs (tenant, id, v) VALUES ('b', NULL, 'null')`},
	{"pair-point", `SELECT v::text FROM {p}pairs WHERE tenant = 'a' AND id = 10`},
	{"pair-order", `SELECT v::text FROM {p}pairs ORDER BY tenant, id`},
	{"pair-escaped", `INSERT INTO {p}pairs (tenant, id, v) VALUES ('q"\é', 7, 'esc')`},
	{"pair-escaped-point", `SELECT v::text FROM {p}pairs WHERE tenant = 'q"\é' AND id = 7`},
	{"err-pair-escaped-dup", `INSERT INTO {p}pairs (tenant, id, v) VALUES ('q"\é', 7, 'again')`},
	{"err-pair-batch-atomic", `INSERT INTO {p}pairs (tenant, id, v) VALUES ('c', 1, 'new'), ('a', 1, 'dup')`},
	{"pair-count", `SELECT COUNT(*) FROM {p}pairs`},
	{"no-column-list", `INSERT INTO {p}pairs VALUES ('d', 1, 'one'), ('d', 2, 'two')`},
	{"no-column-list-short", `INSERT INTO {p}pairs VALUES ('d', 3)`},
	{"err-no-column-list-long", `INSERT INTO {p}pairs VALUES ('d', 4, 'four', 5)`},
	{"err-no-column-list-uneven", `INSERT INTO {p}pairs VALUES ('d', 5, 'five'), ('d', 6)`},
	{"err-key-expression", `INSERT INTO {p}pairs (tenant, id, v) VALUES ('d', 1, 'one'), ('d', 0 + 1, 'again')`},
	{"key-expression", `INSERT INTO {p}pairs (tenant, id, v) VALUES ('e', 1 + 1, 'two'), (lower('E'), 3, 'three')`},
	{"key-expression-state", `SELECT id, v::text FROM {p}pairs WHERE tenant = 'e' ORDER BY id`},
	{"no-column-list-upsert", `INSERT INTO {p}pairs VALUES ('d', 2, 'new') ON CONFLICT (tenant, id) DO UPDATE SET v = EXCLUDED.v RETURNING v::text`},
	{"no-column-list-state", `SELECT coalesce(v::text, 'null') FROM {p}pairs WHERE tenant = 'd' ORDER BY id`},
}

var engineParityCoreScript = []engineParityStatement{
	{"seed-items", `INSERT INTO {p}items (id, grp, qty, price, note) VALUES ('{K0}', 'a', 1, 1.50, 'x'), ('{K1}', 'a', 2, 2.25, NULL), ('{K2}', 'b', 3, 10, 'y'), ('{K4}', 'b', 4, 0.75, 'x'), ('{K5}', 'c', NULL, 3, 'z'), ('{K6}', 'a', 6, NULL, NULL)`},
	{"seed-orders", `INSERT INTO {p}orders (id, item_id, amount) VALUES ('o1', '{K0}', 10), ('o2', '{K0}', 5), ('o3', '{K4}', 7), ('o4', 'missing', 1)`},

	// Reads: scans, filters, projections.
	{"select-star-ordered", `SELECT * FROM {p}items ORDER BY id`},
	{"select-filter", `SELECT id, qty FROM {p}items WHERE qty > 2 ORDER BY id`},
	{"select-null-filter", `SELECT id FROM {p}items WHERE note IS NULL ORDER BY id`},
	{"select-in-list", `SELECT id FROM {p}items WHERE grp IN ('a', 'c') ORDER BY id`},
	{"select-like", `SELECT id, note FROM {p}items WHERE note LIKE 'x%' ORDER BY id`},
	{"select-case", `SELECT id, CASE WHEN qty IS NULL THEN 'none' WHEN qty > 3 THEN 'big' ELSE 'small' END AS size FROM {p}items ORDER BY id`},
	{"select-expr-types", `SELECT id, qty * 2, price * qty, qty::text, COALESCE(note, '-') FROM {p}items ORDER BY id`},
	{"select-limit-offset", `SELECT id FROM {p}items ORDER BY id LIMIT 2 OFFSET 1`},
	{"select-distinct", `SELECT DISTINCT grp FROM {p}items ORDER BY grp`},
	{"select-point", `SELECT id, grp FROM {p}items WHERE id = '{K5}'`},

	// Aggregates: result types and NULL handling.
	{"agg-count", `SELECT COUNT(*), COUNT(qty), COUNT(note) FROM {p}items`},
	{"agg-sum-avg", `SELECT SUM(qty), AVG(qty), SUM(price), AVG(price) FROM {p}items`},
	{"agg-min-max", `SELECT MIN(qty), MAX(qty), MIN(price), MAX(price), MIN(note), MAX(note) FROM {p}items`},
	{"agg-group", `SELECT grp, COUNT(*), SUM(qty), MAX(price) FROM {p}items GROUP BY grp ORDER BY grp`},
	{"agg-having", `SELECT grp, COUNT(*) FROM {p}items GROUP BY grp HAVING COUNT(*) > 1 ORDER BY grp`},
	{"agg-empty", `SELECT COUNT(*), SUM(qty), MAX(note) FROM {p}items WHERE qty > 100`},
	{"agg-count-distinct", `SELECT COUNT(DISTINCT grp) FROM {p}items`},

	// Joins and subqueries.
	{"join-inner", `SELECT o.id, i.grp, o.amount FROM {p}orders o JOIN {p}items i ON i.id = o.item_id ORDER BY o.id`},
	{"join-left", `SELECT o.id, i.id FROM {p}orders o LEFT JOIN {p}items i ON i.id = o.item_id ORDER BY o.id`},
	{"join-agg", `SELECT i.grp, SUM(o.amount) FROM {p}items i JOIN {p}orders o ON o.item_id = i.id GROUP BY i.grp ORDER BY i.grp`},
	{"subquery-in", `SELECT id FROM {p}items WHERE id IN (SELECT item_id FROM {p}orders) ORDER BY id`},
	{"subquery-exists", `SELECT id FROM {p}items i WHERE EXISTS (SELECT 1 FROM {p}orders o WHERE o.item_id = i.id AND o.amount > 6) ORDER BY id`},
	{"subquery-scalar", `SELECT id, (SELECT COUNT(*) FROM {p}orders o WHERE o.item_id = i.id) FROM {p}items i ORDER BY id`},
	{"cte", `WITH big AS (SELECT id, qty FROM {p}items WHERE qty >= 3) SELECT COUNT(*), SUM(qty) FROM big`},
	{"window-row-number", `SELECT id, grp, row_number() OVER (PARTITION BY grp ORDER BY id) FROM {p}items ORDER BY id`},
	{"union", `SELECT id FROM {p}items WHERE grp = 'a' UNION SELECT item_id FROM {p}orders ORDER BY 1`},

	// Errors: SQLSTATE must match.
	{"err-unknown-column", `SELECT nope FROM {p}items`},
	{"err-unknown-table", `SELECT * FROM nope`},
	{"err-division-by-zero", `SELECT qty / 0 FROM {p}items WHERE id = '{K0}'`},
	{"err-duplicate-key", `INSERT INTO {p}items (id, grp) VALUES ('{K0}', 'dup')`},
	{"err-bad-cast", `SELECT 'abc'::integer`},

	// Writes: command tags, RETURNING and the state they leave behind.
	{"update-cross-group", `UPDATE {p}items SET qty = qty + 10 WHERE grp = 'a'`},
	{"update-returning", `UPDATE {p}items SET note = 'u' WHERE id IN ('{K1}', '{K5}') RETURNING id, note, qty`},
	{"upsert-do-update", `INSERT INTO {p}items (id, grp, qty) VALUES ('{K2}', 'b', 99), ('{K7}', 'd', 1) ON CONFLICT (id) DO UPDATE SET qty = {p}items.qty + EXCLUDED.qty RETURNING id, grp, qty`},
	{"upsert-do-nothing", `INSERT INTO {p}items (id, grp) VALUES ('{K0}', 'zzz'), ('{K3}', 'e') ON CONFLICT (id) DO NOTHING RETURNING id, grp`},
	{"delete-returning", `DELETE FROM {p}orders WHERE amount < 6 RETURNING id, amount`},
	{"delete-cross-group", `DELETE FROM {p}items WHERE grp = 'c'`},
	{"merge", `MERGE INTO {p}items t USING {p}orders s ON t.id = s.item_id WHEN MATCHED THEN UPDATE SET qty = s.amount`},
	{"state-after-writes", `SELECT * FROM {p}items ORDER BY id`},
	{"orders-after-writes", `SELECT * FROM {p}orders ORDER BY id`},
}

var engineParityUniqueScript = []engineParityStatement{
	{"seed", `INSERT INTO {p}items (id, grp, qty, email) VALUES ('{K0}', 'a', 1, 'l0@x'), ('{K4}', 'b', 2, 'r0@x'), ('{K1}', 'a', 3, NULL)`},
	{"unique-index-create", `CREATE UNIQUE INDEX {p}items_email ON {p}items (email)`},
	{"err-unique-same-group", `INSERT INTO {p}items (id, grp, email) VALUES ('{K2}', 'c', 'l0@x')`},
	{"err-unique-cross-group", `INSERT INTO {p}items (id, grp, email) VALUES ('{K5}', 'c', 'l0@x')`},
	{"unique-null-allowed", `INSERT INTO {p}items (id, grp, email) VALUES ('{K6}', 'c', NULL)`},
	{"upsert-on-unique", `INSERT INTO {p}items (id, grp, qty, email) VALUES ('{K3}', 'd', 9, 'r0@x') ON CONFLICT (email) DO UPDATE SET qty = {p}items.qty + EXCLUDED.qty RETURNING id, grp, qty`},
	{"err-update-into-duplicate", `UPDATE {p}items SET email = 'l0@x' WHERE id = '{K4}'`},
	{"state", `SELECT id, grp, qty, email FROM {p}items ORDER BY id`},
}

var engineParitySequenceScript = []engineParityStatement{
	{"sequence-create", `CREATE SEQUENCE {p}order_ids START 100`},
	{"sequence-next", `SELECT nextval('{p}order_ids'), nextval('{p}order_ids')`},
	{"sequence-insert-values", `INSERT INTO {p}orders (id, item_id, amount) VALUES ('s' || nextval('{p}order_ids')::text, 'x', 1) RETURNING id`},
	{"sequence-insert-amount", `INSERT INTO {p}orders (id, item_id, amount) VALUES ('s1', 'x', nextval('{p}order_ids')) RETURNING id, amount`},
	{"sequence-currval", `SELECT currval('{p}order_ids')`},
	{"sequence-default-table", `CREATE TABLE {p}tickets (id BIGINT PRIMARY KEY DEFAULT nextval('{p}order_ids'), note TEXT)`},
	{"sequence-default-insert", `INSERT INTO {p}tickets (note) VALUES ('a'), ('b') RETURNING id, note`},
	{"sequence-state", `SELECT id, item_id, amount FROM {p}orders ORDER BY id`},
	{"serial-table", `CREATE TABLE {p}serials (id SERIAL PRIMARY KEY, note TEXT)`},
	{"serial-begin", `BEGIN`},
	{"serial-insert-in-tx", `INSERT INTO {p}serials (note) VALUES ('x') RETURNING note`},
	{"serial-merge-in-tx", `MERGE INTO {p}serials t USING (SELECT 'y' AS note) s ON t.note = s.note WHEN NOT MATCHED THEN INSERT (note) VALUES (s.note)`},
	{"serial-commit", `COMMIT`},
	{"serial-state", `SELECT count(DISTINCT id), count(*) FROM {p}serials`},
	{"alter-begin", `BEGIN`},
	{"alter-in-tx", `ALTER SEQUENCE {p}order_ids MAXVALUE 1000`},
	{"alter-in-tx-next", `SELECT nextval('{p}order_ids'), nextval('{p}order_ids')`},
	{"alter-commit", `COMMIT`},
	{"alter-committed-next", `SELECT nextval('{p}order_ids')`},
	{"rollback-begin", `BEGIN`},
	{"rollback-restart", `ALTER SEQUENCE {p}order_ids RESTART WITH 500`},
	{"rollback-next", `SELECT nextval('{p}order_ids')`},
	{"rollback", `ROLLBACK`},
	{"rolled-back-next", `SELECT nextval('{p}order_ids')`},
	{"create-begin", `BEGIN`},
	{"create-in-tx", `CREATE SEQUENCE {p}other_ids START -5 INCREMENT BY -5 MINVALUE -20 CYCLE`},
	{"create-in-tx-next", `SELECT nextval('{p}other_ids'), nextval('{p}other_ids')`},
	{"create-commit", `COMMIT`},
	{"cycle", `SELECT nextval('{p}other_ids'), nextval('{p}other_ids'), nextval('{p}other_ids')`},
	{"setval", `SELECT setval('{p}order_ids', 200)`},
	{"currval-after-setval", `SELECT currval('{p}order_ids')`},
	{"lastval-after-setval", `SELECT lastval()`},
	{"insert-100-rows", `INSERT INTO {p}tickets (note) SELECT 'n' FROM generate_series(1, 100)`},
	{"insert-100-range", `SELECT min(id), max(id), count(*) FROM {p}tickets WHERE note = 'n'`},
	{"currval-after-insert", `SELECT currval('{p}order_ids'), lastval()`},
	{"err-setval-range", `SELECT setval('{p}order_ids', 1001)`},
	{"err-drop-used", `DROP SEQUENCE {p}order_ids`},
	{"owned-table", `CREATE TABLE {p}owned (id BIGINT PRIMARY KEY, n BIGINT)`},
	{"owned-sequence", `CREATE SEQUENCE {p}owned_ids OWNED BY {p}owned.n`},
	{"owned-next", `SELECT nextval('{p}owned_ids')`},
	{"owned-truncate", `TRUNCATE {p}owned RESTART IDENTITY`},
	{"owned-restarted", `SELECT nextval('{p}owned_ids')`},
	{"owned-drop", `DROP TABLE {p}owned`},
	{"err-owned-gone", `SELECT nextval('{p}owned_ids')`},
	{"exhaust-sequence", `CREATE SEQUENCE {p}few MAXVALUE 2`},
	{"exhaust-next", `SELECT nextval('{p}few'), nextval('{p}few')`},
	{"err-exhausted", `SELECT nextval('{p}few')`},
}

var engineParityTriggerScript = []engineParityStatement{
	{"seed", `INSERT INTO {p}items (id, grp, qty) VALUES ('{K0}', 'a', 1), ('{K4}', 'b', 2)`},
	{"cross-table-function", `CREATE FUNCTION {p}orders_audit() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN INSERT INTO {p}audit (id, item_id, amount) VALUES (NEW.id, NEW.item_id, NEW.amount); RETURN NEW; END $$`},
	{"clamp-function", `CREATE FUNCTION {p}orders_clamp() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN IF NEW.amount > 50 THEN NEW.amount := 50; END IF; RETURN NEW; END $$`},
	{"before-trigger-create", `CREATE TRIGGER {p}orders_before_insert BEFORE INSERT ON {p}orders FOR EACH ROW EXECUTE FUNCTION {p}orders_clamp()`},
	{"before-trigger-insert", `INSERT INTO {p}orders (id, item_id, amount) VALUES ('t1', '{K0}', 70), ('t2', '{K4}', 20) RETURNING id, amount`},
	{"before-trigger-insert-select", `INSERT INTO {p}orders (id, item_id, amount) SELECT 't3', id, 90 FROM {p}items WHERE id = '{K4}' RETURNING id, amount`},
	{"merge-insert-with-trigger", `MERGE INTO {p}orders t USING (SELECT 't4' AS id, '{K4}' AS item_id, 99 AS amount) s ON t.id = s.id WHEN NOT MATCHED THEN INSERT (id, item_id, amount) VALUES (s.id, s.item_id, s.amount)`},
	{"merge-update-with-trigger", `MERGE INTO {p}orders t USING {p}items s ON t.item_id = s.id WHEN MATCHED THEN UPDATE SET amount = t.amount + 1`},
	{"state", `SELECT id, item_id, amount FROM {p}orders ORDER BY id`},
	{"after-trigger-create", `CREATE TRIGGER {p}orders_after_write AFTER INSERT ON {p}orders FOR EACH ROW EXECUTE FUNCTION {p}orders_audit()`},
	{"statement-function", `CREATE FUNCTION {p}orders_count() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN INSERT INTO {p}statement_log (op) VALUES (TG_OP); RETURN NULL; END $$`},
	{"statement-trigger-create", `CREATE TRIGGER {p}orders_statements AFTER INSERT OR UPDATE OR DELETE ON {p}orders FOR EACH STATEMENT EXECUTE FUNCTION {p}orders_count()`},
	{"merge-upsert-with-triggers", `MERGE INTO {p}orders t USING (SELECT 't1' AS id, '{K0}' AS item_id, 5 AS amount UNION ALL SELECT 't5', '{K0}', 80) s ON t.id = s.id WHEN MATCHED THEN UPDATE SET amount = s.amount WHEN NOT MATCHED THEN INSERT (id, item_id, amount) VALUES (s.id, s.item_id, s.amount)`},
	{"merge-returning-with-triggers", `MERGE INTO {p}orders t USING (SELECT 't6' AS id, '{K4}' AS item_id, 7 AS amount) s ON t.id = s.id WHEN NOT MATCHED THEN INSERT (id, item_id, amount) VALUES (s.id, s.item_id, s.amount) RETURNING t.id, t.amount`},
	{"merge-delete-with-triggers", `MERGE INTO {p}orders t USING (SELECT 't2' AS id) s ON t.id = s.id WHEN MATCHED THEN DELETE`},
	{"merge-no-source-rows", `MERGE INTO {p}orders t USING (SELECT 'zz' AS id WHERE false) s ON t.id = s.id WHEN NOT MATCHED THEN INSERT (id, item_id, amount) VALUES (s.id, '{K0}', 1)`},
	{"orders-after-merges", `SELECT id, item_id, amount FROM {p}orders ORDER BY id`},
	{"audit-after-merges", `SELECT id, item_id, amount FROM {p}audit ORDER BY id`},
	{"statement-log-after-merges", `SELECT op, count(*) FROM {p}statement_log GROUP BY op ORDER BY op`},
}

var engineParitySavepointScript = []engineParityStatement{
	{"seed", `INSERT INTO {p}items (id, grp, qty) VALUES ('{K0}', 'a', 1), ('{K4}', 'b', 2)`},
	{"begin", `BEGIN`},
	{"write-1", `UPDATE {p}items SET grp = 'sp1' WHERE id = '{K0}'`},
	{"savepoint", `SAVEPOINT s1`},
	{"write-2", `UPDATE {p}items SET grp = 'sp2' WHERE id = '{K4}'`},
	{"insert-2", `INSERT INTO {p}items (id, grp) VALUES ('{K5}', 'sp2')`},
	{"read-inside", `SELECT id, grp FROM {p}items ORDER BY id`},
	{"rollback-to", `ROLLBACK TO SAVEPOINT s1`},
	{"read-after-rollback-to", `SELECT id, grp FROM {p}items ORDER BY id`},
	{"error-inside", `INSERT INTO {p}items (id, grp) VALUES ('{K0}', 'dup')`},
	{"rollback-to-after-error", `ROLLBACK TO SAVEPOINT s1`},
	{"commit", `COMMIT`},
	{"state", `SELECT id, grp FROM {p}items ORDER BY id`},
}

var engineParityConstraintScript = []engineParityStatement{
	{"seed-defaults", `INSERT INTO {p}items (id) VALUES ('{K0}'), ('{K4}') RETURNING id, grp, qty, doubled`},
	{"seed-explicit", `INSERT INTO {p}items (id, grp, qty, note) VALUES ('{K1}', 'a', 3, 'x'), ('{K5}', 'b', 5, NULL)`},
	{"generated-read", `SELECT id, qty, doubled FROM {p}items ORDER BY id`},
	{"err-check", `INSERT INTO {p}items (id, qty) VALUES ('{K2}', 0)`},
	{"err-not-null", `INSERT INTO {p}items (id, grp) VALUES ('{K2}', NULL)`},
	{"err-generated-write", `INSERT INTO {p}items (id, doubled) VALUES ('{K2}', 4)`},
	{"err-update-check", `UPDATE {p}items SET qty = -1 WHERE id = '{K5}'`},
	{"update-generated", `UPDATE {p}items SET qty = qty + 1 WHERE grp IN ('a', 'b') RETURNING id, qty, doubled`},
	{"fk-insert-ok", `INSERT INTO {p}orders (id, item_id, amount) VALUES ('o1', '{K1}', 1), ('o2', '{K5}', 2), ('o3', NULL, 3)`},
	{"err-fk-insert", `INSERT INTO {p}orders (id, item_id, amount) VALUES ('o9', 'missing', 1)`},
	{"err-fk-delete-parent", `DELETE FROM {p}items WHERE id = '{K5}'`},
	{"err-fk-update-parent-key", `UPDATE {p}items SET id = 'renamed' WHERE id = '{K1}'`},
	{"pk-move-seed", `INSERT INTO {p}items (id, grp, qty) VALUES ('free-1', 'z', 9)`},
	{"update-unreferenced-key", `UPDATE {p}items SET id = 'free-2' WHERE id = 'free-1'`},
	{"update-unreferenced-key-state", `SELECT id FROM {p}items WHERE grp = 'z'`},
	{"err-pk-move-duplicate", `UPDATE {p}items SET id = '{K1}' WHERE id = 'free-2'`},
	{"pk-move-swap-seed", `INSERT INTO {p}items (id, grp, qty) VALUES ('free-3', 'z', 9)`},
	{"err-pk-move-swap", `UPDATE {p}items SET id = CASE id WHEN 'free-2' THEN 'free-3' ELSE 'free-2' END WHERE grp = 'z'`},
	{"pk-move-shift", `UPDATE {p}items SET id = id || '-x' WHERE grp = 'z' RETURNING id`},
	{"pk-move-swap-state", `SELECT id, qty FROM {p}items WHERE grp = 'z'`},
	{"pk-move-cleanup", `DELETE FROM {p}items WHERE grp = 'z'`},
	{"cascade-parent", `CREATE TABLE {p}teams (id TEXT PRIMARY KEY, name TEXT)`},
	{"cascade-child", `CREATE TABLE {p}members (id TEXT PRIMARY KEY, team_id TEXT REFERENCES {p}teams (id) ON UPDATE CASCADE)`},
	{"cascade-seed-parent", `INSERT INTO {p}teams (id, name) VALUES ('red', 'Red'), ('blue', 'Blue')`},
	{"cascade-seed-child", `INSERT INTO {p}members (id, team_id) VALUES ('m1', 'red'), ('m2', 'red'), ('m3', 'blue')`},
	{"cascade-move-parent", `UPDATE {p}teams SET id = 'crimson' WHERE id = 'red'`},
	{"cascade-children", `SELECT id, team_id FROM {p}members ORDER BY id`},
	{"tx-move-begin", `BEGIN`},
	{"tx-move", `UPDATE {p}teams SET id = 'navy' WHERE id = 'blue' RETURNING id, name`},
	{"tx-move-visible", `SELECT id FROM {p}teams ORDER BY id`},
	{"tx-move-rollback", `ROLLBACK`},
	{"tx-move-state", `SELECT id FROM {p}teams ORDER BY id`},
	{"tx-move-children-state", `SELECT id, team_id FROM {p}members ORDER BY id`},
	{"pk-move-returning", `UPDATE {p}teams SET id = 'scarlet' WHERE id = 'crimson' RETURNING id, name`},
	{"pk-move-returning-children", `SELECT id, team_id FROM {p}members ORDER BY id`},
	{"delete-unreferenced-parent", `DELETE FROM {p}items WHERE id = '{K0}'`},
	{"err-not-null-order", `INSERT INTO {p}orders (id, item_id, amount) VALUES ('o8', '{K1}', NULL)`},
	{"state-items", `SELECT * FROM {p}items ORDER BY id`},
	{"state-orders", `SELECT * FROM {p}orders ORDER BY id`},
	{"view-create", `CREATE VIEW {p}item_orders AS SELECT i.id, i.grp, o.amount FROM {p}items i JOIN {p}orders o ON o.item_id = i.id`},
	{"view-read", `SELECT * FROM {p}item_orders ORDER BY id`},
	{"index-create", `CREATE INDEX {p}items_grp ON {p}items (grp)`},
	{"index-read", `SELECT id FROM {p}items WHERE grp = 'b' ORDER BY id`},
	{"tx-rollback-begin", `BEGIN`},
	{"tx-rollback-write", `UPDATE {p}items SET note = 'tx' WHERE grp = 'a'`},
	{"tx-rollback-read-own-write", `SELECT id, note FROM {p}items WHERE grp = 'a' ORDER BY id`},
	{"tx-rollback", `ROLLBACK`},
	{"tx-rollback-state", `SELECT id, note FROM {p}items ORDER BY id`},
	{"tx-error-begin", `BEGIN`},
	{"tx-error-fail", `INSERT INTO {p}orders (id, item_id, amount) VALUES ('o7', 'missing', 1)`},
	{"tx-error-aborted", `SELECT 1`},
	{"tx-error-end", `COMMIT`},
	{"tx-commit-begin", `BEGIN`},
	{"tx-commit-write", `INSERT INTO {p}items (id, grp, qty) VALUES ('{K3}', 'c', 2), ('{K7}', 'c', 4)`},
	{"tx-commit", `COMMIT`},
	{"tx-commit-state", `SELECT id, grp, qty, doubled FROM {p}items WHERE grp = 'c' ORDER BY id`},
}

type engineParityResult struct {
	sqlstate string
	message  string // diagnostic only; engines may word errors differently
	columns  []string
	oids     []uint32
	tag      string
	rows     [][]string
}

func (r engineParityResult) String() string {
	if r.sqlstate != "" {
		return fmt.Sprintf("ERROR %s: %s", r.sqlstate, r.message)
	}
	if len(r.columns) == 0 {
		return fmt.Sprintf("tag=%q", r.tag)
	}
	return fmt.Sprintf("tag=%q cols=%v oids=%v rows=%v", r.tag, r.columns, r.oids, r.rows)
}

// outcome renders a result the way a scenario's postgres map spells it.
func (r engineParityResult) outcome() string {
	if r.sqlstate != "" {
		return r.sqlstate
	}
	rows := make([]string, len(r.rows))
	for i, row := range r.rows {
		cells := make([]string, len(row))
		for j, cell := range row {
			// Cells are kept quoted to tell NULL from the text "NULL".
			if text, err := strconv.Unquote(cell); err == nil {
				cell = text
			}
			cells[j] = cell
		}
		rows[i] = strings.Join(cells, ",")
	}
	return strings.Join(rows, ";")
}

func (r engineParityResult) equal(o engineParityResult) bool {
	if r.sqlstate != o.sqlstate || r.tag != o.tag || len(r.rows) != len(o.rows) ||
		strings.Join(r.columns, "\x00") != strings.Join(o.columns, "\x00") ||
		fmt.Sprint(r.oids) != fmt.Sprint(o.oids) {
		return false
	}
	for i := range r.rows {
		if strings.Join(r.rows[i], "\x00") != strings.Join(o.rows[i], "\x00") {
			return false
		}
	}
	return true
}

type engineParityEngine struct {
	name string
	conn net.Conn
	read *bufio.Reader
}

func engineParityRunScenario(t *testing.T, ctx context.Context, scenario engineParityScenario, clusterConn net.Conn) {
	memoryServer, err := pgwire.NewServerWithBackend(
		pgwire.NewSessionBackend(func(context.Context, pgwire.SessionIdentity) (*sqldriver.Session, error) {
			return sqldriver.NewMemorySession(), nil
		}),
		pgwire.Options{Auth: pgwire.Trust()},
	)
	if err != nil {
		t.Fatal(err)
	}
	fileDB, err := sqldriver.Open(filepath.Join(t.TempDir(), "parity.vdb"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = fileDB.Close() })
	fileServer, err := pgwire.NewServer(fileDB, pgwire.Options{Auth: pgwire.Trust()})
	if err != nil {
		t.Fatal(err)
	}
	engines := []*engineParityEngine{
		engineParityConnect(t, ctx, "memory", engineParityPipe(t, memoryServer)),
		engineParityConnect(t, ctx, "file", engineParityPipe(t, fileServer)),
		engineParityConnect(t, ctx, "cluster", clusterConn),
	}
	expand := engineParityExpander(scenario.name)
	for _, ddl := range scenario.schema {
		for _, engine := range engines {
			if got := engine.run(t, expand.Replace(ddl)); got.sqlstate != "" {
				t.Fatalf("%s: %s: %s", engine.name, expand.Replace(ddl), got)
			}
		}
	}

	var diverged, converged []string
	varied := make(map[string][]string)
	for _, statement := range scenario.script {
		sqlText := expand.Replace(statement.sql)
		results := make([]engineParityResult, len(engines))
		for i, engine := range engines {
			if params, bound := scenario.params[statement.name]; bound {
				results[i] = engine.runBound(t, sqlText, params)
			} else {
				results[i] = engine.run(t, sqlText)
			}
		}
		if earlier, varies := scenario.varies[statement.name]; varies {
			for i, engine := range engines {
				rows := strings.Split(results[i].outcome(), ";")
				slices.Sort(rows)
				if want := varied[earlier]; earlier != "" && strings.Join(rows, ";") != want[i] {
					t.Errorf("%s: %s answers %q, but %s gave %q", statement.name, engine.name, rows, earlier, want[i])
				}
				varied[statement.name] = append(varied[statement.name], strings.Join(rows, ";"))
				results[i].rows = nil
			}
		}
		same := results[0].equal(results[1]) && results[0].equal(results[2])
		if testing.Verbose() {
			for i, engine := range engines {
				t.Logf("%s %-7s %s", statement.name, engine.name, results[i])
			}
		}
		_, known := scenario.known[statement.name]
		// Engines may agree on an answer that PostgreSQL does not give.
		fixed := same
		if want, pinned := scenario.postgres[statement.name]; pinned {
			fixed = same && results[0].outcome() == want
			for i, engine := range engines {
				if got := results[i].outcome(); got != want && !known {
					t.Errorf("%s: %s answers %q, PostgreSQL %q\n  sql: %s\n  %s", statement.name, engine.name, got, want, sqlText, results[i])
				}
			}
		}
		switch {
		case !same && !known:
			var b strings.Builder
			fmt.Fprintf(&b, "%s: engines disagree\n  sql: %s", statement.name, sqlText)
			for i, engine := range engines {
				fmt.Fprintf(&b, "\n  %-7s %s", engine.name, results[i])
			}
			diverged = append(diverged, b.String())
		case fixed && known:
			converged = append(converged, statement.name)
		}
	}
	for name := range scenario.postgres {
		if !engineParityHasStatement(scenario.script, name) {
			t.Errorf("PostgreSQL outcome for %q, which is not in the script", name)
		}
	}
	for name := range scenario.params {
		if !engineParityHasStatement(scenario.script, name) {
			t.Errorf("parameters for %q, which is not in the script", name)
		}
	}
	for name := range scenario.known {
		if !engineParityHasStatement(scenario.script, name) {
			t.Errorf("known list names %q, which is not in the script", name)
		}
	}
	for _, report := range diverged {
		t.Error(report)
	}
	for _, name := range converged {
		t.Errorf("%s: engines now agree; remove it from the scenario's known list (%s)", name, scenario.known[name])
	}
}

func engineParityHasStatement(script []engineParityStatement, name string) bool {
	for _, statement := range script {
		if statement.name == name {
			return true
		}
	}
	return false
}

// engineParityExpander replaces {p} with the scenario's object prefix and
// {K0}..{K7} with item keys.
func engineParityExpander(scenario string) *strings.Replacer {
	prefix := strings.ReplaceAll(scenario, "-", "_") + "_"
	pairs := []string{"{p}", prefix}
	for i := 0; i < 8; i++ {
		pairs = append(pairs, "{K"+strconv.Itoa(i)+"}", fmt.Sprintf("item-%03d", i))
	}
	return strings.NewReplacer(pairs...)
}

func engineParityPipe(t *testing.T, server *pgwire.Server) net.Conn {
	t.Helper()
	client, backend := net.Pipe()
	done := make(chan struct{})
	go func() {
		defer close(done)
		server.ServeConn(backend)
	}()
	t.Cleanup(func() {
		_ = client.Close()
		select {
		case <-done:
		case <-time.After(10 * time.Second):
			t.Error("embedded pgwire session did not close")
		}
	})
	return client
}

func engineParityConnect(t *testing.T, ctx context.Context, name string, conn net.Conn) *engineParityEngine {
	t.Helper()
	t.Cleanup(func() { _ = conn.Close() })
	if deadline, ok := ctx.Deadline(); ok {
		if err := conn.SetDeadline(deadline); err != nil {
			t.Fatal(err)
		}
	}
	packet := binary.BigEndian.AppendUint32(nil, 0)
	packet = binary.BigEndian.AppendUint32(packet, 196608)
	packet = append(packet, "user\x00local\x00database\x00vibedb\x00\x00"...)
	binary.BigEndian.PutUint32(packet[:4], uint32(len(packet)))
	if _, err := conn.Write(packet); err != nil {
		t.Fatalf("%s startup: %v", name, err)
	}
	engine := &engineParityEngine{name: name, conn: conn, read: bufio.NewReader(conn)}
	if result, err := engine.collect(); err != nil || result.sqlstate != "" {
		t.Fatalf("%s startup: %v %s", name, err, result)
	}
	return engine
}

// run executes one simple-protocol statement and reduces the reply to the
// fields every engine must agree on. A read without ORDER BY has no defined
// row order, so its rows are sorted before comparison.
func (e *engineParityEngine) run(t *testing.T, sqlText string) engineParityResult {
	t.Helper()
	body := append([]byte(sqlText), 0)
	frame := binary.BigEndian.AppendUint32([]byte{'Q'}, uint32(len(body)+4))
	if _, err := e.conn.Write(append(frame, body...)); err != nil {
		t.Fatalf("%s: %s: %v", e.name, sqlText, err)
	}
	result, err := e.collect()
	if err != nil {
		t.Fatalf("%s: %s: %v", e.name, sqlText, err)
	}
	if !strings.Contains(strings.ToUpper(sqlText), "ORDER BY") && len(result.rows) > 1 {
		sort.Slice(result.rows, func(i, j int) bool {
			return strings.Join(result.rows[i], "\x00") < strings.Join(result.rows[j], "\x00")
		})
	}
	return result
}

func (e *engineParityEngine) collect() (engineParityResult, error) {
	var result engineParityResult
	for {
		var header [5]byte
		if _, err := io.ReadFull(e.read, header[:]); err != nil {
			return result, err
		}
		size := int(binary.BigEndian.Uint32(header[1:])) - 4
		if size < 0 || size > 16<<20 {
			return result, fmt.Errorf("invalid frame length %d", size)
		}
		payload := make([]byte, size)
		if _, err := io.ReadFull(e.read, payload); err != nil {
			return result, err
		}
		switch header[0] {
		case 'Z':
			return result, nil
		case 'R':
			if size < 4 || binary.BigEndian.Uint32(payload) != 0 {
				return result, errors.New("unexpected authentication request")
			}
		case 'E':
			if result.sqlstate == "" {
				result.sqlstate = engineParityField(payload, 'C')
				result.message = engineParityField(payload, 'M')
			}
		case 'C':
			result.tag = string(bytes.TrimRight(payload, "\x00"))
		case 'T':
			columns, oids, err := engineParityDescribe(payload)
			if err != nil {
				return result, err
			}
			result.columns, result.oids = columns, oids
		case 'D':
			row, err := engineParityRow(payload)
			if err != nil {
				return result, err
			}
			result.rows = append(result.rows, row)
		}
	}
}

func engineParityField(body []byte, code byte) string {
	for len(body) > 0 && body[0] != 0 {
		end := bytes.IndexByte(body[1:], 0)
		if end < 0 {
			return ""
		}
		if body[0] == code {
			return string(body[1 : 1+end])
		}
		body = body[2+end:]
	}
	return ""
}

func engineParityDescribe(body []byte) ([]string, []uint32, error) {
	if len(body) < 2 {
		return nil, nil, errors.New("truncated RowDescription")
	}
	n := int(binary.BigEndian.Uint16(body))
	body = body[2:]
	names := make([]string, n)
	oids := make([]uint32, n)
	for i := range names {
		end := bytes.IndexByte(body, 0)
		if end < 0 || len(body) < end+1+18 {
			return nil, nil, fmt.Errorf("truncated RowDescription field %d", i)
		}
		names[i] = string(body[:end])
		body = body[end+1:]
		oids[i] = binary.BigEndian.Uint32(body[6:10])
		body = body[18:]
	}
	return names, oids, nil
}

func engineParityRow(body []byte) ([]string, error) {
	if len(body) < 2 {
		return nil, errors.New("truncated DataRow")
	}
	n := int(binary.BigEndian.Uint16(body))
	body = body[2:]
	row := make([]string, n)
	for i := range row {
		if len(body) < 4 {
			return nil, fmt.Errorf("truncated DataRow field %d", i)
		}
		size := int(int32(binary.BigEndian.Uint32(body)))
		body = body[4:]
		if size < 0 {
			row[i] = "NULL"
			continue
		}
		if size > len(body) {
			return nil, fmt.Errorf("truncated DataRow field %d", i)
		}
		row[i] = strconv.Quote(string(body[:size]))
		body = body[size:]
	}
	return row, nil
}
