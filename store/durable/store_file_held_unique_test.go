package durable

import (
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"os"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibedb/store"
)

// A unique index refuses a value that a held row owns, and accepts one that a
// held write gave up, as it does for durable rows.
func TestUniqueIndexSeesHeldWrites(t *testing.T) {
	rng := rand.New(rand.NewPCG(7, 21))
	options := primaryExactOverlayTestOptions("/u")
	options.Indexes[0].Unique = true
	options.Durability = DurabilitySync
	dir := t.TempDir()
	key := func(at int) string { return fmt.Sprintf("key-%06d", at) }
	doc := func(value, round int) string { return fmt.Sprintf(`{"u":%d,"round":%d}`, value, round) }
	owner := make(map[int]string)
	values := make(map[string]int)
	docs := make(map[string][]byte)
	for at := range 500 {
		owner[at], values[key(at)] = key(at), at
		docs[key(at)] = []byte(doc(at, 0))
	}
	table := buildIndexedPrimaryFile(t, dir, "unique-*", docs, options)

	var acks []WriteAck
	settle := func() {
		for _, ack := range acks {
			if err := ack.Wait(); err != nil {
				t.Fatal(err)
			}
		}
		acks = acks[:0]
	}
	defer func() { // Close waits for every acknowledgement
		for _, ack := range acks {
			_ = ack.Wait()
		}
	}()
	held, refused := 0, 0
	for round := range 12000 {
		hold := rng.IntN(8) != 0
		if hold {
			table.HoldAcks()
		}
		// Apply the statement to copies, and keep them if it must succeed.
		type change struct {
			key    string
			value  int
			remove bool
		}
		var changes []change
		switch at := rng.IntN(1500); rng.IntN(8) {
		case 0:
			changes = []change{{key: key(at), remove: true}}
		case 1: // two rows swap their values
			a, b := key(at), key(rng.IntN(1500))
			va, aok := values[a]
			vb, bok := values[b]
			if a != b && aok && bok {
				changes = []change{{key: a, value: vb}, {key: b, value: va}}
			}
		case 2:
			for i := range 1 + rng.IntN(4) {
				changes = append(changes, change{key: key(at + i), value: rng.IntN(20000)})
			}
		default:
			value := rng.IntN(20000)
			if rng.IntN(3) == 0 {
				value = rng.IntN(500)
			}
			changes = []change{{key: key(at), value: value}}
		}
		final := make(map[string]change)
		for _, c := range changes {
			final[c.key] = c
		}
		freed, taken := make(map[int]bool), make(map[int]bool)
		for name := range final {
			if value, ok := values[name]; ok {
				freed[value] = true
			}
		}
		conflict := false
		for _, c := range final {
			if c.remove {
				continue
			}
			if _, owned := owner[c.value]; owned && !freed[c.value] || taken[c.value] {
				conflict = true
			}
			taken[c.value] = true
		}
		var err error
		if len(changes) == 1 {
			if c := changes[0]; c.remove {
				_, err = table.Delete([]byte(c.key))
			} else {
				_, err = table.Put([]byte(c.key), []byte(doc(c.value, round)))
			}
		} else if len(changes) != 0 {
			err = table.Update(func(batch *WriteBatch) error {
				for _, c := range changes {
					if err := batch.Put([]byte(c.key), []byte(doc(c.value, round))); err != nil {
						return err
					}
				}
				return nil
			})
		}
		if conflict != errors.Is(err, store.ErrUniqueIndexViolation) || !conflict && err != nil {
			t.Fatalf("round %d: conflict %t, got %v", round, conflict, err)
		}
		if conflict {
			refused++
		} else {
			for name := range final {
				if value, ok := values[name]; ok {
					delete(owner, value)
					delete(values, name)
				}
			}
			for name, c := range final {
				if !c.remove {
					owner[c.value], values[name] = name, c.value
				}
			}
		}
		if hold {
			ack := table.TakeAck()
			if ack.Pending() {
				held++
			}
			acks = append(acks, ack)
		}
		if len(acks) == 16 {
			settle()
		}
	}
	settle()
	if held < 1000 || refused < 1000 {
		t.Fatalf("%d writes were held and %d refused", held, refused)
	}

	check := func(table *Table) {
		t.Helper()
		got := make(map[string]int)
		for name, raw := range readAll(t, table.RangeRawCurrent) {
			var row struct{ U int }
			if err := json.Unmarshal([]byte(raw), &row); err != nil {
				t.Fatal(raw, err)
			}
			got[name] = row.U
		}
		if !maps.Equal(got, values) {
			t.Fatalf("%d rows, want %d", len(got), len(values))
		}
		for value := range 500 {
			if _, taken := owner[value]; !taken {
				continue
			}
			if _, err := table.Put([]byte("other"), []byte(doc(value, 0))); !errors.Is(err, store.ErrUniqueIndexViolation) {
				t.Fatalf("value %d: %v", value, err)
			}
		}
	}
	check(table)
	if err := table.Close(); err != nil {
		t.Fatal(err)
	}
	paths, _ := filepath.Glob(filepath.Join(dir, "unique-*"))
	for _, path := range paths {
		if filepath.Ext(path) != "" {
			continue
		}
		file, err := os.OpenFile(path, os.O_RDWR, 0)
		if err != nil {
			t.Fatal(err)
		}
		defer file.Close()
		reopened, err := Open(file, options)
		if err != nil {
			t.Fatal(err)
		}
		defer reopened.Close()
		check(reopened)
		return
	}
	t.Fatal("table file not found")
}
