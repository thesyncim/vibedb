package driver

import (
	"bytes"
	"fmt"
	"math/rand/v2"
	"slices"
	"strconv"
	"testing"
	"unsafe"

	"github.com/thesyncim/vibedb/internal/orderedkey"
)

func memoryNumber(n int) string {
	key, _ := orderedkey.AppendNumberString(nil, strconv.Itoa(n), orderedkey.Ascending)
	return string(key)
}

func TestMemoryRowsDenseAndSparse(t *testing.T) {
	if unsafe.Sizeof(memoryRow{}) != 8 {
		t.Fatal("row directory grew")
	}
	var m memoryRows
	for i := -512; i <= 512; i++ {
		k := memoryNumber(i)
		m.insert(k, []byte(strconv.Itoa(i)))
		if v := string(m.get(k)); v != strconv.Itoa(i) {
			t.Fatalf("lost %d", i)
		}
	}
	if m.slots != nil {
		t.Fatal("dense table allocated an index")
	}
	if m.get(memoryNumber(-513)) != nil || m.get(memoryNumber(513)) != nil {
		t.Fatal("out of range key matched")
	}
	snap := m.clone()
	for i := -512; i < 300; i++ {
		if !m.remove(memoryNumber(i)) {
			t.Fatal(i)
		}
	}
	for _, k := range []string{memoryNumber(0), "noninteger", memoryNumber(100000)} {
		m.insert(k, []byte("tail"))
	}
	if len(m.slots) == 0 {
		t.Fatal("sparse keys need lookup slots")
	}
	n := 300
	for k, v := range m.all {
		if n <= 512 && (k != memoryNumber(n) || string(v) != strconv.Itoa(n)) {
			t.Fatalf("bad row %d", n)
		}
		n++
	}
	if n != 516 {
		t.Fatalf("missing rows, ended at %d", n)
	}
	for i := -512; i <= 512; i++ {
		if string(snap.get(memoryNumber(i))) != strconv.Itoa(i) {
			t.Fatal("snapshot changed", i)
		}
	}
	m.rewind(0)
	if len(m.pages) != 0 || len(m.order) != 0 || len(m.slots) != 0 {
		t.Fatal("empty table pinned row storage")
	}
}

func TestMemoryRowsChurn(t *testing.T) {
	var m memoryRows
	values := map[string]string{}
	var order []string
	check := func() {
		t.Helper()
		i := 0
		for k, doc := range m.all {
			if i >= len(order) || k != order[i] || string(doc) != values[k] || !bytes.Equal(doc, m.get(k)) || cap(doc) != len(doc) {
				t.Fatalf("bad record %d, key %q", i, k)
			}
			i++
		}
		if i != len(values) || i != m.count {
			t.Fatalf("%d rows, want %d", i, len(values))
		}
	}
	rng := rand.New(rand.NewPCG(705, 771))
	for i := range 12000 {
		key := fmt.Sprintf("k\x00%d", rng.IntN(430))
		old, ok := values[key]
		if got := m.get(key); (got != nil) != ok || string(got) != old {
			t.Fatalf("step %d, key %q", i, key)
		}
		if rng.IntN(3) == 0 {
			if m.remove(key) != ok {
				t.Fatal("wrong remove", i)
			}
			delete(values, key)
			if ok {
				j := slices.Index(order, key)
				order = slices.Delete(order, j, j+1)
			}
		} else {
			width := rng.IntN(160)
			if i%137 == 0 {
				width = 70000
			}
			doc := bytes.Repeat([]byte{byte(i)}, width)
			values[key] = string(doc)
			if !ok {
				order = append(order, key)
				m.insert(key, doc)
			} else {
				_, j := m.probe(key)
				m.replace(j, doc, i%2 == 0)
			}
			clear(doc)
		}
		if i%131 == 0 {
			check()
		}
	}
	check()
}

func TestMemoryRowsStatementRollback(t *testing.T) {
	s := memoryViewSession(t)
	ctx := t.Context()
	snap, ok := s.TempTableDocs("scores")
	if !ok || len(snap) != 2 {
		t.Fatal("snapshot")
	}
	if _, err := s.Exec(ctx, "INSERT INTO scores(id,score) VALUES (3,30),(4,40),(30,300),(2,99)"); err == nil {
		t.Fatal("duplicate key accepted")
	}
	memoryViewInt(t, s, "SELECT COUNT(*) FROM scores", 2)
	memoryViewExec(t, s, "UPDATE scores SET score=123 WHERE id=1")
	if !bytes.Contains(snap[0], []byte("10")) {
		t.Fatal("caller snapshot changed")
	}
	clear(snap[0])
	memoryViewInt(t, s, "SELECT score FROM scores WHERE id=1", 123)
	if err := s.Begin(ctx, TxOptions{}); err != nil {
		t.Fatal(err)
	}
	memoryViewExec(t, s, "INSERT INTO scores (id,score) VALUES (3,30),(4,40)")
	if err := s.Savepoint(ctx, "mark"); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		memoryViewExec(t, s, "UPDATE scores SET score=9 WHERE id=1", "DELETE FROM scores WHERE id=2", "INSERT INTO scores(id,score) VALUES (7,70),(2,60)")
		if err := s.RollbackTo(ctx, "mark"); err != nil {
			t.Fatal(err)
		}
		memoryViewInt(t, s, "SELECT score FROM scores WHERE id=1", 123)
		memoryViewInt(t, s, "SELECT score FROM scores WHERE id=2", 20)
	}
	if err := s.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	memoryViewInt(t, s, "SELECT COUNT(*) FROM scores", 2)
}
