package durable

import (
	"bytes"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// TestMergedLeavesKeepEveryRow writes batches that merge into stored columns
// and checkpoints that fold waiting rows, and compares every row with a model,
// before and after reopening the file.
func TestMergedLeavesKeepEveryRow(t *testing.T) {
	for _, lane := range []struct {
		name string
		opts Options
	}{
		{"sync", Options{Backend: BackendPortable, Durability: DurabilitySync}},
		{"buffered", Options{Backend: BackendPortable, Durability: DurabilityBufferedVisible}},
	} {
		t.Run(lane.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "x")
			f, err := os.Create(path)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = f.Close() }()
			r := rand.New(rand.NewSource(11))
			value := func(i int) string {
				switch r.Intn(12) {
				case 0:
					return fmt.Sprintf(`{"id":%d,"ok":true,"tags":["a",%d]}`, i, r.Intn(9))
				case 1:
					return fmt.Sprintf(`{"body":"%s","id":%d}`, strings.Repeat("large value ", 60+r.Intn(900)), i)
				default:
					return fmt.Sprintf(`{"id":%d,"n":%d,"s":"user%d"}`, i, r.Intn(1000), r.Intn(100000))
				}
			}
			key := func(i int) string { return fmt.Sprintf("%08d", i) }
			model := map[string]string{"!": `{"id":0}`}
			if _, err := CreateFromRecords([]PrimaryBulkRecord{{Key: "!", Value: []byte(`{"id":0}`)}}, f, lane.opts); err != nil {
				t.Fatal(err)
			}
			c, err := Open(f, lane.opts)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = c.Close() }()
			check := func(when string) {
				t.Helper()
				seen, last := 0, ""
				if err := c.RangeRawCurrent(func(k, v []byte) error {
					want, ok := model[string(k)]
					if !ok || want != string(v) {
						return fmt.Errorf("%s: key %s is %.80s, want %.80s", when, k, v, want)
					}
					if string(k) <= last {
						return fmt.Errorf("%s: key %s follows %s", when, k, last)
					}
					last = string(k)
					seen++
					return nil
				}); err != nil {
					t.Fatal(err)
				}
				if seen != len(model) {
					t.Fatalf("%s: %d rows, want %d", when, seen, len(model))
				}
			}
			merged := 0
			for step := range 240 {
				size := []int{1, 3, 20, 40, 64}[r.Intn(5)]
				kind := r.Intn(4)
				if err := c.Update(func(w *WriteBatch) error {
					for range size {
						k := key(r.Intn(4000))
						old, found := model[k]
						switch {
						case kind == 0 && found || kind == 3 && r.Intn(3) != 0:
							delete(model, k)
							if err := w.Delete([]byte(k)); err != nil {
								return err
							}
							continue
						case kind == 1 && found && strings.Contains(old, `"n":`):
							at := strings.Index(old, `"n":`) + 4
							end := at + strings.IndexByte(old[at:], ',')
							model[k] = old[:at] + fmt.Sprint(r.Intn(1000)) + old[end:]
						default:
							model[k] = value(r.Intn(100000))
						}
						if err := w.Put([]byte(k), []byte(model[k])); err != nil {
							return err
						}
					}
					return nil
				}); err != nil {
					t.Fatalf("step %d: %v", step, err)
				}
				merged = max(merged, cap(c.batchPrimaryChanges))
				if step%9 == 8 {
					if err := c.Flush(); err != nil {
						t.Fatal(err)
					}
				}
				if step%20 == 19 {
					check(fmt.Sprintf("step %d", step))
				}
				if step%40 == 39 {
					if err := c.Close(); err != nil {
						t.Fatal(err)
					}
					if c, err = Open(f, lane.opts); err != nil {
						t.Fatal(err)
					}
					check(fmt.Sprintf("reopened after step %d", step))
				}
			}
			if merged == 0 {
				t.Fatal("no leaf was merged by columns")
			}
			for k, want := range model {
				if got, ok, err := c.AppendRaw(nil, []byte(k)); err != nil || !ok || !bytes.Equal(got, []byte(want)) {
					t.Fatalf("read %s: %.80s %t %v", k, got, ok, err)
				}
			}
		})
	}
}
