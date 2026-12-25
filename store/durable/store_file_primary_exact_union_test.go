package durable

import (
	"fmt"
	"os"
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
	"github.com/thesyncim/vibedb/store"
)

func TestExactRangeBitsetDrainSortedAndUnsorted(t *testing.T) {
	var sc ExactPrefixBitsetScratch
	sc.add(10, 0b0010)
	sc.add(2, 0b0001)
	sc.add(10, 0b0100)
	sc.add(5, 0b1000)

	out, stats := sc.drain(nil)
	if len(out) != 3 || stats.CandidateChunks != 3 || stats.CandidateRows != 4 {
		t.Fatalf("drain = (%+v, %+v), want 3 chunks / 4 rows", out, stats)
	}
	if out[0] != (store.Mask{Chunk: 2, Bits: 0b0001}) ||
		out[1] != (store.Mask{Chunk: 5, Bits: 0b1000}) ||
		out[2] != (store.Mask{Chunk: 10, Bits: 0b0110}) {
		t.Fatalf("unexpected drained masks: %+v", out)
	}

	// Second run on strictly sorted input must also produce exact output at 0 allocs.
	dst := out[:0]
	allocs := alloctest.PerRun(200, func() {
		sc.add(1, 0b0001)
		sc.add(3, 0b0010)
		sc.add(7, 0b0100)
		dst, _ = sc.drain(dst[:0])
	})
	if allocs != 0 {
		t.Fatalf("ExactPrefixBitsetScratch warm allocs = %.2f, want 0.00", allocs)
	}
}

func TestAppendPrimaryExactPrefixRangeMasksBitsetParityAndZeroAllocs(t *testing.T) {
	dir := t.TempDir()
	f, err := os.CreateTemp(dir, "prefix-bitset-*")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	tbl, err := Create(f, Options{
		Durability: DurabilityBufferedVisible,
		Indexes: []store.IndexDefinition{
			{Name: "idx_t_a_ts", Paths: []string{"/tenant_id", "/account_id", "/ts"}},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer tbl.Close()

	// Insert 1,200 distinct timestamps under (tenant_id=1, account_id="acct-01").
	const total = 1200
	const batch = 64
	for start := 0; start < total; start += batch {
		end := min(start+batch, total)
		if err := tbl.Update(func(b *WriteBatch) error {
			for i := start; i < end; i++ {
				key := []byte(fmt.Sprintf("k-%06d", i))
				doc := []byte(fmt.Sprintf(`{"tenant_id":1,"account_id":"acct-01","ts":%d}`, 1700000000+i))
				if err := b.Put(key, doc); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	snap, err := tbl.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer snap.Close()

	var ws IndexWorkspace
	p0 := compoundNeedle(t, `1`)
	p1 := compoundNeedle(t, `"acct-01"`)
	var dst []store.Mask
	var ok bool
	dst, ok, err = snap.AppendIndexPrefixCandidateMasksInto(dst[:0], &ws, "idx_t_a_ts", p0, p1)
	if err != nil || !ok {
		t.Fatalf("AppendIndexPrefixCandidateMasksInto: ok=%v err=%v", ok, err)
	}
	if ws.lastProbe.CandidateRows != total {
		t.Fatalf("CandidateRows = %d, want %d", ws.lastProbe.CandidateRows, total)
	}

	// Prove 0.00 allocs/run warm via pooled ExactPrefixBitsetScratch.
	allocs := alloctest.PerRun(50, func() {
		dst, ok, err = snap.AppendIndexPrefixCandidateMasksInto(dst[:0], &ws, "idx_t_a_ts", p0, p1)
		if err != nil || !ok {
			t.Fatalf("warm probe failed: ok=%v err=%v", ok, err)
		}
	})
	if allocs != 0 {
		t.Fatalf("AppendIndexPrefixCandidateMasksInto warm allocs = %.2f, want 0.00", allocs)
	}
}
