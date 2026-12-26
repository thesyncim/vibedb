package pgwire

import (
	"slices"
	"testing"
)

// TestColumnNamesOutliveOtherStatements describes a prepared statement for the
// first time after other statements used the parser that named its columns.
func TestColumnNamesOutliveOtherStatements(t *testing.T) {
	c := connect(t)
	want := []string{"id", "name", "full_name"}
	for range 20 {
		c.send(msgParse, parseMsg("", `SELECT id, name, name AS full_name FROM users`))
		for range 3 {
			c.send(msgParse, parseMsg("other", `SELECT zzzzzzzz.id AS zzzzzzzzzzzzzzzzzzzzzzzzzzz, zzzzzzzz.name FROM users AS zzzzzzzz`))
			c.send(msgClose, append([]byte{'S'}, "other\x00"...))
		}
		c.send(msgDescribe, []byte{'S', 0})
		c.send(msgSync, nil)
		var got []string
		for _, m := range c.until(msgReadyForQuery) {
			if m.tag == msgRowDescription {
				for _, col := range decodeRowDescription(t, m.body) {
					got = append(got, col.name)
				}
			}
		}
		if !slices.Equal(got, want) {
			t.Fatalf("columns are named %q, want %q", got, want)
		}
	}
}
