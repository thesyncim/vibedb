package gateway

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/pgwire"
	sqlast "github.com/thesyncim/vibedb/sql"
	driver "github.com/thesyncim/vibedb/sql/driver"
)

// TestSQLSessionStringArgumentsTakeColumnTypes checks the rows cluster writes
// leave when a number column is compared with a quoted literal, or with a Go
// string argument, in autocommit and in a transaction.
func TestSQLSessionStringArgumentsTakeColumnTypes(t *testing.T) {
	h := newDistributedPGWireTestHarness(t)
	if err := h.executor.catalog.Current().attachReplicatedTableDeclarations([]ReplicatedTableDeclaration{
		{Table: "messages", CreateTable: `CREATE TABLE messages (id TEXT PRIMARY KEY, n INTEGER)`},
	}); err != nil {
		t.Fatal(err)
	}
	authority := serviceauthz.Authority{Generation: 1}
	authority.Node[0] = 1
	backend := &PostgreSQLBackend{
		Executor:       h.executor,
		Authorize:      func(pgwire.SessionIdentity) (serviceauthz.Authority, error) { return authority, nil },
		DistributedTxn: h.coord,
	}
	ctx := context.Background()
	session, err := backend.OpenSession(ctx, pgwire.SessionIdentity{})
	if err != nil {
		t.Fatal(err)
	}
	defer session.Close()
	keys := [4]string{h.leftKey, h.rightKey, "x1", "x2"}
	exec := func(text string, args ...any) error {
		_, err := session.Exec(ctx, text, args...)
		return err
	}
	rows := func() string {
		c, err := session.Query(ctx, `SELECT id, n FROM messages`)
		if err != nil {
			t.Fatal(err)
		}
		defer c.Close()
		found := map[string]string{}
		for c.Next() {
			id := strings.Trim(string(c.Cell(0).Payload()), `"`)
			value := "NULL"
			if cell := c.Cell(1); !cell.IsNull() {
				value = string(cell.Payload())
			}
			found[id] = value
		}
		var out []string
		for i, key := range keys {
			if value, ok := found[key]; ok {
				out = append(out, string(rune('a'+i))+"="+value)
			}
		}
		return strings.Join(out, " ")
	}
	const seeded = "a=5 b=-1 c=NULL d=42"
	for _, tc := range []struct{ sql, value, want, code string }{
		{`DELETE FROM messages WHERE n < %s`, "6", "c=NULL d=42", ""},
		{`DELETE FROM messages WHERE n < %s`, " +0x6 ", "c=NULL d=42", ""},
		{`DELETE FROM messages WHERE n <> %s`, "5", "a=5 c=NULL", ""},
		{`DELETE FROM messages WHERE n + 0 > %s`, "9", "a=5 b=-1 c=NULL", ""},
		{`DELETE FROM messages WHERE id = '{a}' AND n > %s`, "9", seeded, ""},
		{`DELETE FROM messages WHERE n IN (7, %s)`, "5", "b=-1 c=NULL d=42", ""},
		{`UPDATE messages SET n = 7 WHERE n < %s`, "0", "a=5 b=7 c=NULL d=42", ""},
		{`UPDATE messages SET n = CASE WHEN n > %s THEN 1 ELSE 0 END`, "9", "a=0 b=0 c=0 d=1", ""},
		{`INSERT INTO messages (id, n) VALUES ('{a}', 1) ON CONFLICT (id) DO UPDATE SET n = 9 WHERE messages.n > %s`, "9", seeded, ""},
		{`INSERT INTO messages (id, n) VALUES ('{a}', 1) ON CONFLICT (id) DO UPDATE SET n = 9 WHERE messages.n < %s`, "9", "a=9 b=-1 c=NULL d=42", ""},
		{`MERGE INTO messages t USING (SELECT '{a}' AS id UNION ALL SELECT '{d}') s ON t.id = s.id WHEN MATCHED AND t.n < %s THEN DELETE`, "6", "b=-1 c=NULL d=42", ""},
		{`DELETE FROM messages WHERE n <> %s`, "x", seeded, "22P02"},
		{`DELETE FROM messages WHERE n <> %s`, "99999999999999999999", seeded, "22003"},
		{`UPDATE messages SET n = 1 WHERE n <> %s`, "", seeded, "22P02"},
		{`MERGE INTO messages t USING (SELECT '{a}' AS id) s ON t.id = s.id WHEN MATCHED AND t.n <> %s THEN DELETE`, "x", seeded, "22P02"},
	} {
		text := strings.NewReplacer("{a}", keys[0], "{d}", keys[3]).Replace(tc.sql)
		for _, mode := range []string{"literal", "argument"} {
			for _, tx := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s/%s/%s/tx=%v", tc.sql, tc.value, mode, tx), func(t *testing.T) {
					if err := exec(`DELETE FROM messages`); err != nil {
						t.Fatal(err)
					}
					for i, v := range []string{"5", "-1", "NULL", "42"} {
						if err := exec(fmt.Sprintf(`INSERT INTO messages (id, n) VALUES ('%s', %s)`, keys[i], v)); err != nil {
							t.Fatal(err)
						}
					}
					if tx {
						if err := session.Begin(ctx, driver.TxOptions{}); err != nil {
							t.Fatal(err)
						}
					}
					var err error
					args := []any{tc.value}
					if mode == "literal" {
						err = exec(fmt.Sprintf(text, "'"+tc.value+"'"))
					} else {
						err = exec(fmt.Sprintf(text, "?"), args...)
					}
					if args[0] != any(tc.value) {
						t.Errorf("the caller's argument changed to %v", args[0])
					}
					var input *sqlast.InputError
					if tc.code != "" && (!errors.As(err, &input) || input.Code != tc.code) || tc.code == "" && err != nil {
						t.Errorf("error %v, PostgreSQL %q", err, tc.code)
					}
					if tx && err == nil {
						if got := rows(); got != tc.want {
							t.Errorf("rows in the transaction %q, PostgreSQL %q", got, tc.want)
						}
						if err := session.Commit(ctx); err != nil {
							t.Fatal(err)
						}
					} else if tx {
						_ = session.Rollback(ctx)
					}
					if got := rows(); got != tc.want {
						t.Errorf("rows %q, PostgreSQL %q", got, tc.want)
					}
				})
			}
		}
	}
}
