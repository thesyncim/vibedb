package durable

import (
	"fmt"
	"math/rand"
	"os"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/internal/storeio"
)

// TestPendingParentSplitWithOverflowRestagesChains verifies that splitting a
// single buffered pending parent carrying volatile overflow rows materializes
// and restages those overflow chains into durable pages instead of publishing
// dangling volatile offsets above FileEnd.
func TestPendingParentSplitWithOverflowRestagesChains(t *testing.T) {
	f, err := os.CreateTemp(t.TempDir(), "pending-overflow-split-*.vjc")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()

	opts := Options{
		ResidentBytes:     64 << 20,
		Backend:           BackendPortable,
		MaxBatchDocuments: 128,
	}
	table, err := Create(f, opts)
	if err != nil {
		t.Fatal(err)
	}

	regions := []string{"us-east", "us-west", "eu-west", "eu-central", "ap-south", "ap-east"}
	rng := rand.New(rand.NewSource(42))
	const nRows = 16384
	const batchSize = 128
	wantOverflow := 0
	for base := 0; base < nRows; base += batchSize {
		end := min(base+batchSize, nRows)
		if err := table.Update(func(batch *WriteBatch) error {
			for i := base; i < end; i++ {
				key := fmt.Sprintf("%08d", i)
				var doc []byte
				if i%997 == 3 {
					wantOverflow++
					doc = fmt.Appendf(nil, `{"id":%d,"ts":%d,"region":"eu-west","score":%d,"pad":"%s"}`,
						i, int64(i)*10, i%100, strings.Repeat("wide ", 4000))
				} else if i%17 == 0 {
					doc = fmt.Appendf(nil, `{"id":%d,"ts":%d,"region":"esc\"%d"}`, i, int64(i)*10, i%4)
				} else if i%23 == 0 {
					doc = fmt.Appendf(nil, `{"id":%d,"ts":null,"region":"%s","score":1.5}`, i, regions[i%len(regions)])
				} else if i%19 == 0 {
					doc = fmt.Appendf(nil, `{"id":%d,"ts":%d,"region":"%s","score":null}`, i, int64(i)*10, regions[i%len(regions)])
				} else {
					reg := regions[rng.Intn(len(regions))]
					doc = fmt.Appendf(nil, `{"id":%d,"ts":%d,"region":"%s","score":%d,"payload":"0123456789abcdef"}`,
						i, int64(i)*10, reg, (i*37)%1000)
				}
				if err := batch.Put([]byte(key), doc); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			table.Close()
			t.Fatalf("batch base=%d: %v", base, err)
		}
	}

	checkSnap := func(label string, tbl *Table) {
		t.Helper()
		snap, err := tbl.Snapshot()
		if err != nil {
			t.Fatalf("%s: Snapshot: %v", label, err)
		}
		defer snap.Close()

		var scanCount int
		if err := snap.RangeRaw(func(k, v []byte) error {
			scanCount++
			return nil
		}); err != nil {
			t.Fatalf("%s: RangeRaw failed after %d rows: %v", label, scanCount, err)
		}
		if scanCount != nRows {
			t.Fatalf("%s: RangeRaw count=%d, want %d", label, scanCount, nRows)
		}

		pf, err := NewProjectionFilter([]string{"/ts", "/region", "/score"})
		if err != nil {
			t.Fatalf("%s: NewProjectionFilter: %v", label, err)
		}
		var cbScratch ColumnBlockScratch
		var cbRows int
		res, err := snap.VisitColumnBlocks(pf, nil, nil, false, -1, 0, nil, &cbScratch,
			func(rows int, cols []storeio.ColumnBlock) error {
				cbRows += rows
				return nil
			},
			func(raw []byte) error {
				cbRows++
				return nil
			},
		)
		if err != nil {
			t.Fatalf("%s: VisitColumnBlocks failed: %v", label, err)
		}
		if cbRows != nRows || res.Rows != nRows {
			t.Fatalf("%s: VisitColumnBlocks cbRows=%d res=%+v, want %d", label, cbRows, res, nRows)
		}
		if res.Native != nRows-wantOverflow {
			t.Fatalf("%s: VisitColumnBlocks native=%d, want %d", label, res.Native, nRows-wantOverflow)
		}
	}

	checkSnap("live", table)

	if err := table.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	rep, err := Verify(f)
	if err != nil {
		t.Fatalf("Verify error: %v", err)
	}
	if len(rep.Findings) != 0 || rep.UnlistedFindings != 0 {
		t.Fatalf("Verify findings=%+v unlisted=%d", rep.Findings, rep.UnlistedFindings)
	}
	if rep.Documents != nRows {
		t.Fatalf("Verify documents=%d, want %d", rep.Documents, nRows)
	}
	if rep.PageCounts["overflow"] < wantOverflow {
		t.Fatalf("Verify overflow pages=%d, want >= %d", rep.PageCounts["overflow"], wantOverflow)
	}

	reopened, err := Open(f, opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer reopened.Close()
	checkSnap("reopened", reopened)
}
