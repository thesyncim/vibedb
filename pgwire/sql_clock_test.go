package pgwire

import (
	"testing"
	"time"
)

// TestSQLClockFollowsPostgreSQLMessages pins where PostgreSQL's two SQL
// timestamps come from on the wire: statement_timestamp() is the arrival of
// the Query or Execute message that runs the statement, and now() is the
// start of the transaction — the first message of an implicit transaction
// (the Parse of an extended batch, the Query of a simple one), kept by BEGIN
// for the whole block.
func TestSQLClockFollowsPostgreSQLMessages(t *testing.T) {
	c := connectSQLCatalog(t)
	values := func(msgs []backendMessage) [][2]string {
		t.Helper()
		var out [][2]string
		for _, m := range msgs {
			if m.tag == 'E' {
				t.Fatalf("error: %v", errorFields(m.body))
			}
		}
		for _, row := range rowsOf(t, msgs) {
			out = append(out, [2]string{string(row[0]), string(row[1])})
		}
		return out
	}
	const clockSQL = `SELECT now()::text, statement_timestamp()::text`

	// Autocommit: the statement is the transaction.
	got := values(c.query(clockSQL))
	if got[0][0] != got[0][1] {
		t.Fatalf("autocommit now() %s != statement_timestamp() %s", got[0][0], got[0][1])
	}

	// One Query message is one statement time and, outside a block, one
	// transaction, however long its statements take.
	got = values(c.query(clockSQL + `; SELECT count(*)::text, 'x' FROM generate_series(1, 20000); ` + clockSQL))
	if got[0] != got[2] {
		t.Fatalf("statements of one Query message: %v then %v, want identical", got[0], got[2])
	}

	// A transaction block keeps its start; each Query gets its own
	// statement time.
	// BEGIN keeps the start of the transaction its Query message began.
	first := values(c.query(`BEGIN; ` + clockSQL))[0]
	time.Sleep(3 * time.Millisecond)
	later := values(c.query(clockSQL))[0]
	if later[0] != first[0] {
		t.Fatalf("now() moved inside a block: %s then %s", first[0], later[0])
	}
	if first[0] != first[1] {
		t.Fatalf("BEGIN's Query message: now() %s != statement_timestamp() %s", first[0], first[1])
	}
	if later[1] <= first[1] {
		t.Fatalf("statement_timestamp() did not advance: %s then %s", first[1], later[1])
	}
	c.query(`CREATE TABLE stamped (id INT PRIMARY KEY, at TIMESTAMPTZ DEFAULT now())`)
	c.query(`INSERT INTO stamped (id) VALUES (1)`)
	if at := rowsOf(t, c.query(`SELECT at::text FROM stamped`)); len(at) != 1 || string(at[0][0]) != first[0] {
		t.Fatalf("DEFAULT now() in the block = %v, want %s", at, first[0])
	}
	c.query(`COMMIT`)

	// A BEGIN sent on its own starts the transaction at its own message.
	c.query(`BEGIN`)
	time.Sleep(3 * time.Millisecond)
	inBlock := values(c.query(clockSQL))[0]
	if inBlock[0] >= inBlock[1] {
		t.Fatalf("after a separate BEGIN: now() %s should precede statement_timestamp() %s", inBlock[0], inBlock[1])
	}
	c.query(`COMMIT`)
	after := values(c.query(clockSQL))[0]
	if after[0] <= first[0] {
		t.Fatalf("now() after COMMIT %s did not move past the block's %s", after[0], first[0])
	}

	// Extended protocol: the implicit transaction starts at Parse, the
	// statement at Execute.
	c.send(msgParse, parseMsg("", clockSQL))
	c.drainWrites()
	time.Sleep(3 * time.Millisecond)
	c.send(msgBind, bindMsg("", "", nil, nil, nil))
	c.send(msgExecute, executeMsg("", 0))
	c.send(msgSync, nil)
	got = values(c.until(msgReadyForQuery))
	if got[0][0] >= got[0][1] {
		t.Fatalf("extended: now() %s should be the Parse time, before statement_timestamp() %s", got[0][0], got[0][1])
	}
}
