package durable

import (
	"fmt"
	"maps"
	"math/rand"
	"os"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibedb/internal/storeio"
)

// TestInlineLimitCrashSweep crashes a journaled store at every write point of
// every device commit while values cross the default inline limit both ways,
// leaves split, and checkpoints run. Each image must reopen to the content
// before or after the operation the crash cut, and Verify clean.
func TestInlineLimitCrashSweep(t *testing.T) {
	options := syncPrimaryJournalTestOptions()
	options.InlineValueBytes = 0
	options.MaxDocumentBytes = 64 << 10

	const ops, checkpointEvery = 32, 6
	type write struct {
		key   []byte
		value []byte // nil deletes
	}
	script := make([][]write, ops)
	limit := 0
	{
		normalized, err := options.normalized()
		if err != nil {
			t.Fatal(err)
		}
		limit = normalized.InlineValueBytes
	}
	if limit <= ordinaryValueBytes {
		t.Fatalf("inline limit %d", limit)
	}
	r := rand.New(rand.NewSource(11))
	sizes := []int{60, ordinaryValueBytes + 1, 1500, limit - 1, limit, limit + 1, 3 * limit}
	held, crossed := map[string]int{}, [2]int{}
	for op := range script {
		seen := map[string]bool{}
		for range 1 + r.Intn(8) {
			key := fmt.Sprintf("k%03d", r.Intn(96))
			if seen[key] {
				continue
			}
			seen[key] = true
			if held[key] != 0 && r.Intn(6) == 0 {
				script[op] = append(script[op], write{key: []byte(key)})
				delete(held, key)
				continue
			}
			size := sizes[r.Intn(len(sizes))]
			if was := held[key]; was != 0 && was <= limit && size > limit {
				crossed[0]++
			} else if was > limit && size <= limit {
				crossed[1]++
			}
			held[key] = size
			script[op] = append(script[op], write{[]byte(key), inlineGeometryDocument(r, size)})
		}
	}
	if crossed[0] < 3 || crossed[1] < 3 {
		t.Fatalf("values crossed the limit %v times", crossed)
	}

	type pass struct {
		contents       []map[string]string
		first, commits int
		splits         uint64
		store, journal []byte
		faulted        bool
	}
	run := func(plan storeio.FaultPlan) pass {
		t.Helper()
		fc := &faultController{plan: plan}
		prev := storeCommitterFactory
		storeCommitterFactory = fc.factory()
		defer func() { storeCommitterFactory = prev }()
		path := filepath.Join(t.TempDir(), "store.vibe")
		file, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
		if err != nil {
			t.Fatal(err)
		}
		defer file.Close()
		c, err := Create(file, options)
		if err != nil {
			t.Fatal(err)
		}
		dev := fc.device
		content := map[string]string{}
		p := pass{contents: []map[string]string{maps.Clone(content)}, first: dev.Commits()}
		for op, writes := range script {
			err := c.Update(func(batch *WriteBatch) error {
				for _, w := range writes {
					var err error
					if w.value == nil {
						err = batch.Delete(w.key)
					} else {
						err = batch.Put(w.key, w.value)
					}
					if err != nil {
						return err
					}
				}
				return nil
			})
			if err != nil && !dev.Faulted() {
				t.Fatalf("op %d before any fault: %v", op, err)
			}
			// The operation the fault cut may or may not be in the image.
			for _, w := range writes {
				if w.value == nil {
					delete(content, string(w.key))
				} else {
					content[string(w.key)] = string(w.value)
				}
			}
			p.contents = append(p.contents, maps.Clone(content))
			if dev.Faulted() {
				break
			}
			if (op+1)%checkpointEvery == 0 {
				if err := c.Flush(); dev.Faulted() {
					break
				} else if err != nil {
					t.Fatalf("flush after op %d: %v", op, err)
				}
			}
		}
		p.faulted, p.commits, p.splits = dev.Faulted(), dev.Commits(), c.Stats().PrimaryLeafSplits
		if !p.faulted {
			if got := snapshotTableContent(t, c); !mapsEqual(got, content) {
				t.Fatal("content without a fault")
			}
		}
		p.store, _ = os.ReadFile(path)
		p.journal, _ = os.ReadFile(path + ".rjournal")
		_ = c.Close()
		return p
	}

	probe := run(storeio.FaultPlan{Phase: storeio.FaultNone})
	if probe.splits == 0 {
		t.Fatal("no leaf split")
	}
	tally := map[string]int{}
	for commit := probe.first; commit < probe.commits; commit++ {
		for _, phase := range []storeio.FaultPhase{
			storeio.FaultAfterDataWrite, storeio.FaultAfterBarrier,
			storeio.FaultAfterRootWrite, storeio.FaultAfterFinalSync,
			storeio.FaultTornRoot,
		} {
			p := run(storeio.FaultPlan{Commit: commit, Phase: phase})
			if !p.faulted {
				tally["unfired"]++
				continue
			}
			label := fmt.Sprintf("commit=%d phase=%d", commit, phase)
			path := filepath.Join(t.TempDir(), "crash.vibe")
			if err := os.WriteFile(path, p.store, 0o600); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(path+".rjournal", p.journal, 0o600); err != nil {
				t.Fatal(err)
			}
			file, err := os.OpenFile(path, os.O_RDWR, 0o600)
			if err != nil {
				t.Fatal(err)
			}
			c, err := Open(file, options)
			if err != nil {
				t.Fatalf("%s: crash image failed closed: %v", label, err)
			}
			got, last := snapshotTableContent(t, c), len(p.contents)-1
			switch {
			case mapsEqual(got, p.contents[last]):
				tally["after"]++
			case last > 0 && mapsEqual(got, p.contents[last-1]):
				tally["before"]++
			default:
				t.Fatalf("%s: op %d recovered %d rows, neither before nor after", label, last-1, len(got))
			}
			if err := c.Close(); err != nil {
				t.Fatalf("%s: close: %v", label, err)
			}
			report, err := Verify(file)
			_ = file.Close()
			if err != nil || !report.OK() {
				t.Fatalf("%s: Verify err %v findings %v", label, err, report.Findings)
			}
		}
	}
	t.Logf("%d device commits, %d splits, values crossed %v, images %v",
		probe.commits-probe.first, probe.splits, crossed, tally)
	if tally["after"]+tally["before"] == 0 {
		t.Fatal("no fault fired")
	}
}
