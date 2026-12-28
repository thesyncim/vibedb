package driver

import (
	"fmt"
	"math/rand/v2"
	"strconv"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/internal/orderedkey"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/x/byteview"
)

func textSession(t testing.TB) *Session {
	t.Helper()
	s := NewMemorySession()
	t.Cleanup(func() {
		if err := s.Close(); err != nil {
			t.Error(err)
		}
	})
	memoryViewExec(t, s, "CREATE TABLE facts(id TEXT PRIMARY KEY, n INTEGER NOT NULL, label TEXT NOT NULL)")
	return s
}

func TestMemoryTextKeysBoundaries(t *testing.T) {
	// Exactly fill the largest possible page with keys sharing no prefix with
	// its first entry. Include empty, escaped and non-ASCII keys on later pages.
	keys := []string{strings.Repeat("Z", maxPageKeyBytes)}
	for i := 1; i < textKeysPerPage; i++ {
		keys = append(keys, fmt.Sprintf("%0253d", i))
	}
	keys = append(keys, "", "a", "a\x00b", "a\x00", "é", "ê", "<x>", "\\\"\n", strings.Repeat("\x00", 126)+"a")
	rng := rand.New(rand.NewPCG(803, 7123))
	for _, i := range rng.Perm(9000) {
		keys = append(keys, "customer/2026/🌿/"+strconv.Itoa(i))
	}
	s, plain := textSession(t), textSession(t)
	columnExec(t, plain, "ALTER TABLE facts ADD CONSTRAINT present CHECK (n IS NOT NULL)")
	ins, ref := runtimePrepare(t, s, insertFact), runtimePrepare(t, plain, insertFact)
	lookup := runtimePrepare(t, s, "SELECT id,n,id,label FROM facts WHERE id=?")
	var cur Cursor
	ctx := t.Context()
	for i, key := range keys {
		b := []byte(key)
		args := []any{b, i, "blue"}
		if _, err := ins.Exec(ctx, args); err != nil {
			t.Fatal(i, err)
		}
		if _, err := ref.Exec(ctx, args); err != nil {
			t.Fatal(i, err)
		}
		clear(b)
	}
	rows := &s.conn.temps.tables.get("facts").rows
	if rows.columns == nil || rows.columns.keys == nil || len(rows.order) != 0 {
		t.Fatal("keys expanded to rows")
	}
	k := rows.columns.keys
	if size := textKeyPageStart(k.slabs[0], 1) - textSlabHeader; size != 65535 {
		t.Fatalf("largest page %d", size)
	}
	for _, i := range rng.Perm(len(keys)) {
		key := keys[i]
		raw, ok := orderedkey.AppendStringString(nil, key, orderedkey.Ascending)
		if !ok || !rows.contains(byteview.String(raw)) || k.orderedRow(byteview.String(raw)) != i {
			t.Fatalf("ordered key %q", key)
		}
		if err := lookup.QueryInto(ctx, []any{key}, &cur); err != nil || !cur.Next() {
			t.Fatalf("lookup %d %v", i, err)
		}
		id, ok := cur.Cell(0).Text()
		n, _ := cur.Cell(1).Int64()
		if !ok || id != key || n != int64(i) || string(cur.Cell(2).Payload()) != string(vibejson.AppendStringHTML(nil, key)) || cur.Next() {
			t.Fatalf("lookup %d %q %d", i, id, n)
		}
		cur.Close()
	}
	if lookup.statement.projection == nil {
		t.Fatal("expected prepared projection")
	}
	if _, err := ins.Exec(ctx, []any{strings.Repeat("\x00", 127), 0, "x"}); err == nil {
		t.Fatal("accepted oversized encoded key")
	}
	assertColumnDocs(t, s, plain)
	memoryViewInt(t, s, "SELECT count(*) FROM facts", int64(len(keys)))
	if rows.columns == nil {
		t.Fatal("scan expanded table")
	}
	for _, db := range []*Session{s, plain} {
		columnExec(t, db, "DELETE FROM facts WHERE id=?", "é")
	}
	assertColumnDocs(t, s, plain)
}

func TestMemoryTextKeysRewindSnapshot(t *testing.T) {
	s := textSession(t)
	ctx := t.Context()
	p := runtimePrepare(t, s, insertFact)
	key := func(i int) string { return "row-" + strconv.Itoa(i) }
	for i := range 255 {
		if _, err := p.Exec(ctx, []any{key(i), i, "base"}); err != nil {
			t.Fatal(err)
		}
	}
	m := &s.conn.temps.tables.get("facts").rows
	before := m.clone()
	if _, err := s.Exec(ctx, insertFact+",(?,?,?),(?,?,?)", key(255), 255, "a", key(256), 256, "b", key(5), 5, "oops"); err == nil {
		t.Fatal("duplicate accepted")
	}
	if m.count != 255 || m.columns == nil || m.columns.keys.lookup(key(256)) != -1 {
		t.Fatal("failed batch survived")
	}
	for i := range 255 {
		if m.columns.keys.lookup(key(i)) != i {
			t.Fatal("broken probe chain", i)
		}
	}
	columnExec(t, s, insertFact, key(255), 255, "c")
	columnExec(t, s, insertFact, key(256), 256, "d")
	if before.columns.keys.lookup(key(255)) != -1 || before.columns.keys.count != 255 {
		t.Fatal("snapshot saw new row")
	}
	if err := s.Begin(ctx, TxOptions{}); err != nil {
		t.Fatal(err)
	}
	columnExec(t, s, insertFact, key(257), 257, "tx")
	columnExec(t, s, "UPDATE facts SET n=? WHERE id=?", 99, key(6))
	if err := s.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	memoryViewInt(t, s, "SELECT n FROM facts WHERE id='row-6'", 6)
	memoryViewInt(t, s, "SELECT count(*) FROM facts", 257)
	columnExec(t, s, insertFact, key(257), 308, "fresh")
	memoryViewInt(t, s, "UPDATE facts SET n=n+1 WHERE id='row-257' RETURNING n", 309)
}

func TestMemoryTextKeysSlabRewind(t *testing.T) {
	// Rewind both at and on either side of page and slab boundaries.
	// Append different keys to the snapshot and the original index.
	for _, cut := range []int{0, 1, textKeysPerPage - 1, textKeysPerPage, textKeysPerPage + 1,
		textKeysPerSlab - 1, textKeysPerSlab, textKeysPerSlab + 1} {
		k := memoryTextKeys{maxBytes: 256}
		n := textKeysPerSlab + textKeysPerPage
		if !k.reserve(n) {
			t.Fatal("reserve")
		}
		for i := range n {
			if !k.insert(strconv.Itoa(i)) {
				t.Fatal("insert", i)
			}
		}
		k.rewind(cut)
		cp := k.clone()
		if !cp.reserve(n) || !k.reserve(n) {
			t.Fatal("reserve snapshot")
		}
		for i := cut; i < n; i++ {
			if !cp.insert("b"+strconv.Itoa(i)) || !k.insert("a"+strconv.Itoa(i)) {
				t.Fatal("append", cut, i)
			}
		}
		for i := range n {
			s := strconv.Itoa(i)
			if i < cut {
				if k.lookup(s) != i || cp.lookup(s) != i {
					t.Fatal("lost row", cut, i)
				}
			} else if k.lookup(s) != -1 || cp.lookup(s) != -1 || k.lookup("a"+s) != i || cp.lookup("b"+s) != i ||
				k.lookup("b"+s) != -1 || cp.lookup("a"+s) != -1 {
				t.Fatal("suffix", cut, i)
			}
		}
	}
}
