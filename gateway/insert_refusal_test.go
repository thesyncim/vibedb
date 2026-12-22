package gateway

import (
	"errors"
	"fmt"
	"testing"

	"github.com/thesyncim/vibedb/internal/replicatedstate"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store/durable"
)

func TestInsertRefusedUnexplained(t *testing.T) {
	refused := func(code uint32) error {
		return fmt.Errorf("write: %w", &ReplicatedDataRefusalError{Code: code})
	}
	for _, c := range []struct {
		name   string
		kind   sqlast.Kind
		oneRow bool
		err    error
		want   bool
	}{
		{"one duplicate row", sqlast.KindInsert, true, refused(replicatedstate.ResultKeyExists), false},
		{"duplicate among rows", sqlast.KindInsert, false, refused(replicatedstate.ResultKeyExists), true},
		{"type or CHECK", sqlast.KindInsert, true, refused(replicatedstate.ResultTypeViolation), true},
		{"NOT NULL", sqlast.KindInsert, true, refused(replicatedstate.ResultNotNullViolation), true},
		{"UPDATE", sqlast.KindUpdate, false, refused(replicatedstate.ResultTypeViolation), false},
		{"refused, but the outcome is unknown", sqlast.KindInsert, false, errors.Join(durable.ErrCommitOutcomeUnknown, refused(replicatedstate.ResultTypeViolation)), false},
		{"other error", sqlast.KindInsert, false, errors.New("lost"), false},
		{"success", sqlast.KindInsert, false, nil, false},
	} {
		p := &postgresWriteStatement{kind: c.kind, insertOneRow: c.oneRow}
		if got := p.insertRefusedUnexplained(c.err); got != c.want {
			t.Errorf("%s: %v, want %v", c.name, got, c.want)
		}
	}
}

// TestLiveRF3RefusedInsertRunsOnce checks a refused INSERT end to end: the
// refusal stored nothing, and a rerun that succeeds reports the rows it
// stored, once each.
func TestLiveRF3RefusedInsertRunsOnce(t *testing.T) {
	h := newLiveRF3MultiShardHarness(t)
	c := openSQLDiagnosticWireSession(t, h.server)
	count := func(want string) {
		t.Helper()
		if rows := wireRows(t, c.query(t, `SELECT count(*) FROM even`)); len(rows) != 1 || rows[0][0] != want {
			t.Fatalf("stored rows = %v, want %s", rows, want)
		}
	}
	refuse := func(messages map[byte][][]byte, want string) {
		t.Helper()
		if got := wireErrorSQLState(t, messages); got != want {
			t.Fatalf("SQLSTATE %s, want %s", got, want)
		}
	}
	wireRequireOK(t, c.query(t, `CREATE SEQUENCE even_ids`), 'I')
	wireRequireOK(t, c.query(t, `CREATE TABLE even (id BIGINT PRIMARY KEY DEFAULT nextval('even_ids') CHECK (id % 2 = 0), qty INTEGER CHECK (qty > 0))`), 'I')

	// Every draw breaks the rule on qty, so the rerun fails as well.
	refuse(c.query(t, `INSERT INTO even (id, qty) VALUES (100, 1), (102, -1)`), "23514")
	count("0")

	// The first draw is 1, which a shard refuses. The rerun draws 2.
	wireRequireOK(t, c.query(t, `INSERT INTO even (qty) VALUES (5)`), 'I')
	if rows := wireRows(t, c.query(t, `SELECT id, qty FROM even`)); len(rows) != 1 || rows[0][0] != "2" || rows[0][1] != "5" {
		t.Fatalf("stored %v, want one row with id 2", rows)
	}

	// A duplicate stays the error although a rerun would draw a free key.
	wireRequireOK(t, c.query(t, `CREATE TABLE drawn (id BIGINT PRIMARY KEY DEFAULT nextval('even_ids'), note TEXT)`), 'I')
	wireRequireOK(t, c.query(t, `INSERT INTO drawn (id, note) VALUES (3, 'kept')`), 'I')
	refuse(c.query(t, `INSERT INTO drawn (note) VALUES ('a')`), "23505")
	if rows := wireRows(t, c.query(t, `SELECT id FROM drawn`)); len(rows) != 1 || rows[0][0] != "3" {
		t.Fatalf("stored %v, want only the kept row", rows)
	}
}
