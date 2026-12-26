package durable

import (
	"fmt"
	"maps"
	"math/rand"
	"os"
	"path/filepath"
	"slices"
	"testing"
)

// TestWaitingRunMatchesModel appends and changes rows in batches that fill
// leaves many times over. The table must hold what a map holds at every
// check, in a copy of its files taken at that moment, and after a reopen.
func TestWaitingRunMatchesModel(t *testing.T) {
	for _, shape := range []struct {
		name          string
		text, scatter int // bytes of random text per row, and rows out of order
		keyBytes      int
		durability    DurabilityMode
	}{
		{"short rows", 0, 0, 8, DurabilitySync}, {"long rows", 900, 0, 8, DurabilitySync},
		{"some long rows", 60, 0, 8, DurabilitySync}, {"scattered", 30, 1, 8, DurabilitySync},
		{"long keys", 10, 0, 90, DurabilitySync},
		{"buffered", 60, 0, 8, DurabilityBufferedVisible}, {"buffered long keys", 10, 0, 90, DurabilityBufferedVisible},
	} {
		t.Run(shape.name, func(t *testing.T) {
			r := rand.New(rand.NewSource(int64(shape.text + shape.keyBytes)))
			key := func(i int) string { return fmt.Sprintf("%0*d", shape.keyBytes, i) }
			value := func(i int) string {
				text := make([]byte, r.Intn(shape.text+1))
				for at := range text {
					text[at] = byte('a' + r.Intn(26))
				}
				return fmt.Sprintf(`{"n":%d,"s":"user%d %s"}`, i%997, r.Intn(100), text)
			}
			path := filepath.Join(t.TempDir(), "x")
			f, err := os.Create(path)
			if err != nil {
				t.Fatal(err)
			}
			options := Options{Backend: BackendPortable, Durability: shape.durability, RecoveryJournal: true,
				MaxDocumentBytes: 64 << 10, MaxBatchDocuments: 700, MaxBatchBytes: 1 << 20, ResidentBytes: 128 << 20}
			c, err := Create(f, options)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { c.Close() }()
			model := make(map[string]string)
			check := func(c *Table, when string) {
				t.Helper()
				want := slices.Sorted(maps.Keys(model))
				at := 0
				visit := func(k, v []byte) error {
					if at == len(want) || string(k) != want[at] || string(v) != model[want[at]] {
						return fmt.Errorf("row %d is %s %s, want %v", at, k, v, want[min(at, len(want)-1)]+" "+model[want[min(at, len(want)-1)]])
					}
					at++
					return nil
				}
				if err := c.RangeRawCurrent(visit); err != nil || at != len(want) {
					t.Fatalf("%s: %d of %d rows: %v", when, at, len(want), err)
				}
				for range 20 {
					k := want[r.Intn(len(want))]
					if got, found, err := c.AppendRaw(nil, []byte(k)); err != nil || !found || string(got) != model[k] {
						t.Fatalf("%s: %s reads %s, %v, %v", when, k, got, found, err)
					}
				}
				if got := c.Len(); got != uint64(len(want)) {
					t.Fatalf("%s: %d rows, want %d", when, got, len(want))
				}
			}
			next, runs := 0, 0
			for step := range 110 {
				batch := make(map[string]string)
				switch step % 10 {
				case 7: // changes of rows anywhere, most of them waiting
					for range 60 {
						k := key(max(0, next-1-r.Intn(1+min(next, 3000))))
						if _, live := model[k]; live && r.Intn(3) == 0 {
							batch[k] = ""
						} else if live {
							batch[k] = value(r.Intn(1000))
						}
					}
				case 8:
					batch[key(next)] = value(next)
					next++
				case 9: // single rows
					for range 40 {
						k, v := key(r.Intn(1+min(next, 3000))), value(r.Intn(1000))
						if _, live := model[k]; live && r.Intn(4) == 0 {
							if _, err := c.Delete([]byte(k)); err != nil {
								t.Fatalf("step %d: %v", step, err)
							}
							delete(model, k)
							continue
						}
						if _, err := c.Put([]byte(k), []byte(v)); err != nil {
							t.Fatalf("step %d: %v", step, err)
						}
						model[k] = v
					}
				default:
					for range []int{40, 100, 300, 700}[r.Intn(4)] {
						i := next
						if shape.scatter != 0 {
							i = r.Intn(1 << 20)
						}
						batch[key(i)] = value(i)
						next++
					}
				}
				if err := c.Update(func(w *WriteBatch) error {
					for _, k := range slices.Sorted(maps.Keys(batch)) {
						if batch[k] == "" {
							if err := w.Delete([]byte(k)); err != nil {
								return err
							}
						} else if err := w.Put([]byte(k), []byte(batch[k])); err != nil {
							return err
						}
					}
					return nil
				}); err != nil {
					t.Fatalf("step %d: %v", step, err)
				}
				for k, v := range batch {
					if model[k] = v; v == "" {
						delete(model, k)
					}
				}
				if c.overlay().runs.count != 0 {
					runs++
				}
				if step%13 == 12 {
					copied := filepath.Join(t.TempDir(), "x")
					copyFileForCrash(t, path, copied)
					copyFileForCrash(t, path+".rjournal", copied+".rjournal")
					cf, err := os.OpenFile(copied, os.O_RDWR, 0)
					if err != nil {
						t.Fatal(err)
					}
					recovered, err := Open(cf, options)
					if err != nil {
						t.Fatalf("step %d: %v", step, err)
					}
					check(recovered, fmt.Sprint("crash at step ", step))
					if err := recovered.Close(); err != nil {
						t.Fatal(err)
					}
				}
				if step%17 == 16 {
					check(c, fmt.Sprint("step ", step))
				}
			}
			if shape.durability == DurabilitySync && shape.keyBytes <= runKeyBytes && runs == 0 {
				t.Error("no rows ever waited past their leaf")
			}
			if err := c.Close(); err != nil {
				t.Fatal(err)
			}
			if f, err = os.OpenFile(path, os.O_RDWR, 0); err != nil {
				t.Fatal(err)
			}
			if c, err = Open(f, options); err != nil {
				t.Fatal(err)
			}
			check(c, "reopened")
		})
	}
}
