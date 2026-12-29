package durable

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibedb-ext/alloctest"
)

func openBatchProbeTestTable(tb testing.TB, name string, n int) (*Table, [][]byte, [][]byte) {
	tb.Helper()
	file, err := os.OpenFile(filepath.Join(tb.TempDir(), name), os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() { _ = file.Close() })
	tbl, err := Create(file, Options{Durability: DurabilitySync})
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() { _ = tbl.Close() })

	keys := make([][]byte, n)
	docs := make([][]byte, n)
	for i := 0; i < n; i++ {
		keys[i] = fmt.Appendf(nil, "k%06d", i)
		del := "null"
		if i%17 == 0 {
			del = fmt.Sprintf("%d", 1700000000+i)
		}
		docs[i] = fmt.Appendf(nil,
			`{"account_id":"acct-%04d","deleted_at":%s,"entity_id":"ent-%06d","last_event_at":%d,"pad":"payload-padding-data-%06d","tenant_id":1}`,
			i%50, del, i, 1700000000+i*10, i,
		)
	}
	for first := 0; first < n; first += tbl.MaxBatchDocuments() {
		last := min(first+tbl.MaxBatchDocuments(), n)
		if err := tbl.Update(func(batch *WriteBatch) error {
			for i := first; i < last; i++ {
				if err := batch.Put(keys[i], docs[i]); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			tb.Fatal(err)
		}
	}
	if err := tbl.Flush(); err != nil {
		tb.Fatalf("Flush: %v", err)
	}
	return tbl, keys, docs
}

func TestBatchProbeSortedLeafReuseAndParity(t *testing.T) {
	const n = 2000
	tbl, keys, docs := openBatchProbeTestTable(t, "batch_probe.vdb", n)

	snap, err := tbl.Snapshot()
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	defer snap.Close()

	var sc BatchProbeScratch
	projKeys := []string{"deleted_at", "entity_id", "last_event_at"}
	var vals [3]PointFieldValue
	var rawBuf []byte

	bs := snap.BeginBatchProbe(&sc)
	for i := 0; i < n; i++ {
		found, projected, err := bs.ProbeProjected(keys[i], projKeys, vals[:])
		if err != nil {
			bs.End()
			t.Fatalf("ProbeProjected(%d): %v", i, err)
		}
		if !found || !projected {
			bs.End()
			t.Fatalf("ProbeProjected(%d): found=%v projected=%v, want true/true", i, found, projected)
		}
		if i%17 == 0 {
			if vals[0].Kind != PointFieldInt64 || vals[0].IntVal != int64(1700000000+i) {
				bs.End()
				t.Fatalf("row %d deleted_at=%+v, want int64 %d", i, vals[0], 1700000000+i)
			}
		} else if vals[0].Kind != PointFieldNull {
			bs.End()
			t.Fatalf("row %d deleted_at=%+v, want null", i, vals[0])
		}
		wantEntity := fmt.Sprintf("ent-%06d", i)
		if vals[1].Kind != PointFieldString || string(vals[1].Text) != wantEntity {
			bs.End()
			t.Fatalf("row %d entity_id=%+v, want %q", i, vals[1], wantEntity)
		}
		if vals[2].Kind != PointFieldInt64 || vals[2].IntVal != int64(1700000000+i*10) {
			bs.End()
			t.Fatalf("row %d last_event_at=%+v, want %d", i, vals[2], 1700000000+i*10)
		}
	}
	acquires := bs.LeafAcquires
	hits := bs.LeafHits
	bs.End()
	if acquires == 0 || hits == 0 || hits <= acquires*10 {
		t.Fatalf("expected high sorted-leaf reuse: acquires=%d hits=%d", acquires, hits)
	}
	t.Logf("sorted %d probes: leaf_acquires=%d leaf_hits=%d (%.1fx reuse)", n, acquires, hits, float64(hits+acquires)/float64(acquires))

	// Verify ProbeRaw parity including misses and descending order.
	bs = snap.BeginBatchProbe(&sc)
	for i := n - 1; i >= 0; i -= 13 {
		var ok bool
		rawBuf, ok, err = bs.ProbeRaw(keys[i], rawBuf[:0])
		if err != nil || !ok {
			bs.End()
			t.Fatalf("ProbeRaw(%d): ok=%v err=%v", i, ok, err)
		}
		if !bytes.Equal(rawBuf, docs[i]) {
			bs.End()
			t.Fatalf("ProbeRaw(%d) mismatch:\ngot:  %s\nwant: %s", i, rawBuf, docs[i])
		}
	}
	if _, ok, err := bs.ProbeRaw([]byte("k999999"), rawBuf[:0]); err != nil || ok {
		bs.End()
		t.Fatalf("ProbeRaw(miss): ok=%v err=%v, want false/nil", ok, err)
	}
	bs.End()

	// Verify BatchProbeProjectedInto helper and missing keys.
	probeKeys := [][]byte{keys[10], []byte("k999999"), keys[17], keys[1999]}
	dst := make([]PointFieldValue, len(probeKeys)*len(projKeys))
	foundOut := make([]bool, len(probeKeys))
	projOut := make([]bool, len(probeKeys))
	if err := batchProbeProjectedIntoForTest(snap, probeKeys, projKeys, dst, foundOut, projOut, &sc); err != nil {
		t.Fatalf("BatchProbeProjectedInto: %v", err)
	}
	if !foundOut[0] || foundOut[1] || !foundOut[2] || !foundOut[3] {
		t.Fatalf("foundOut=%v, want [true false true true]", foundOut)
	}
	for i, k := range probeKeys {
		if !foundOut[i] {
			continue
		}
		if !projOut[i] {
			t.Fatalf("probeKeys[%d]=%q projected=false", i, k)
		}
		raw, ok, err := snap.AppendRaw(nil, k)
		if err != nil || !ok {
			t.Fatalf("AppendRaw(%q): ok=%v err=%v", k, ok, err)
		}
		var m map[string]any
		if err := json.Unmarshal(raw, &m); err != nil {
			t.Fatalf("Unmarshal: %v", err)
		}
		if string(dst[i*3+1].Text) != m["entity_id"] {
			t.Fatalf("key %q entity_id=%q, want %v", k, dst[i*3+1].Text, m["entity_id"])
		}
	}
}

func TestBatchProbeWarmZeroAllocs(t *testing.T) {
	const n = 500
	tbl, keys, _ := openBatchProbeTestTable(t, "batch_probe_allocs.vdb", n)
	snap, err := tbl.Snapshot()
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	defer snap.Close()

	var sc BatchProbeScratch
	projKeys := []string{"entity_id", "last_event_at"}
	probeKeys := keys[:128]
	dst := make([]PointFieldValue, len(probeKeys)*len(projKeys))
	foundOut := make([]bool, len(probeKeys))
	projOut := make([]bool, len(probeKeys))

	if err := batchProbeProjectedIntoForTest(snap, probeKeys, projKeys, dst, foundOut, projOut, &sc); err != nil {
		t.Fatalf("warmup: %v", err)
	}

	allocs := alloctest.PerRun(20, func() {
		if err := batchProbeProjectedIntoForTest(snap, probeKeys, projKeys, dst, foundOut, projOut, &sc); err != nil {
			t.Fatalf("BatchProbeProjectedInto: %v", err)
		}
	})
	if allocs != 0 {
		t.Fatalf("BatchProbeProjectedInto allocated %.2f allocs/run, want 0", allocs)
	}

	var joined []byte
	var ends []int
	for _, key := range probeKeys {
		joined = append(joined, key...)
		ends = append(ends, len(joined))
	}
	probeMany := func() {
		s := snap.BeginBatchProbe(&sc)
		defer s.End()
		if ok, err := s.ProbeProjectedMany(joined, ends, projKeys, dst, foundOut); err != nil || !ok {
			t.Fatalf("ProbeProjectedMany: ok=%v err=%v", ok, err)
		}
	}
	probeMany()
	if allocs := alloctest.PerRun(20, probeMany); allocs != 0 {
		t.Fatalf("ProbeProjectedMany allocated %.2f allocs/run, want 0", allocs)
	}

	var rawBuf []byte
	bs := snap.BeginBatchProbe(&sc)
	rawBuf, _, _ = bs.ProbeRaw(keys[0], rawBuf[:0])
	bs.End()

	rawAllocs := alloctest.PerRun(20, func() {
		s := snap.BeginBatchProbe(&sc)
		for _, k := range probeKeys {
			var ok bool
			rawBuf, ok, err = s.ProbeRaw(k, rawBuf[:0])
			if err != nil || !ok {
				s.End()
				t.Fatalf("ProbeRaw: ok=%v err=%v", ok, err)
			}
		}
		s.End()
	})
	if rawAllocs != 0 {
		t.Fatalf("BatchProbeSession.ProbeRaw allocated %.2f allocs/run, want 0", rawAllocs)
	}
}

func BenchmarkBatchProbeVsAppendRaw(b *testing.B) {
	const n = 4000
	tbl, keys, _ := openBatchProbeTestTable(b, "batch_probe_bench.vdb", n)
	snap, err := tbl.Snapshot()
	if err != nil {
		b.Fatal(err)
	}
	defer snap.Close()

	projKeys := []string{"deleted_at", "entity_id", "last_event_at"}
	var sc BatchProbeScratch
	var vals [3]PointFieldValue
	var rawBuf []byte

	b.Run("AppendRaw_Sorted", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			for j := 0; j < n; j++ {
				var ok bool
				rawBuf, ok, err = snap.AppendRaw(rawBuf[:0], keys[j])
				if err != nil || !ok {
					b.Fatalf("AppendRaw: ok=%v err=%v", ok, err)
				}
			}
		}
	})
	b.Run("BatchProbeRaw_Sorted", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			bs := snap.BeginBatchProbe(&sc)
			for j := 0; j < n; j++ {
				var ok bool
				rawBuf, ok, err = bs.ProbeRaw(keys[j], rawBuf[:0])
				if err != nil || !ok {
					bs.End()
					b.Fatalf("ProbeRaw: ok=%v err=%v", ok, err)
				}
			}
			bs.End()
		}
	})
	b.Run("BatchProbeProjected_Sorted", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			bs := snap.BeginBatchProbe(&sc)
			for j := 0; j < n; j++ {
				ok, proj, err := bs.ProbeProjected(keys[j], projKeys, vals[:])
				if err != nil || !ok || !proj {
					bs.End()
					b.Fatalf("ProbeProjected: ok=%v proj=%v err=%v", ok, proj, err)
				}
			}
			bs.End()
		}
	})
}

// TestBatchProbeReportsRowWithoutProjectedField finds a row whose projected
// column was never set, as a join on its key does.
func TestBatchProbeReportsRowWithoutProjectedField(t *testing.T) {
	const n = 300
	tbl, keys, _ := openBatchProbeTestTable(t, "batch_probe_absent.vdb", n)
	snap, err := tbl.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer snap.Close()
	projKeys := []string{"note", "entity_id"}
	var (
		sc        BatchProbeScratch
		vals      = make([]PointFieldValue, n*len(projKeys))
		found     = make([]bool, n)
		projected = make([]bool, n)
	)
	if err := batchProbeProjectedIntoForTest(snap, keys, projKeys, vals, found, projected, &sc); err != nil {
		t.Fatal(err)
	}
	for i := range n {
		if row := vals[i*2:]; !found[i] || !projected[i] || row[0].Kind != PointFieldMissing ||
			string(row[1].Text) != fmt.Sprintf("ent-%06d", i) {
			t.Fatalf("row %d = %+v found %v projected %v", i, row[:2], found[i], projected[i])
		}
	}
}

func batchProbeProjectedIntoForTest(
	s *Snapshot,
	keys [][]byte,
	projKeys []string,
	dst []PointFieldValue,
	foundOut []bool,
	projectedOut []bool,
	sc *BatchProbeScratch,
) error {
	stride := len(projKeys)
	if len(foundOut) < len(keys) || len(projectedOut) < len(keys) || len(dst) < len(keys)*stride {
		return fmt.Errorf("durable: BatchProbeProjectedInto destination buffers too small")
	}
	sc.batchText = sc.batchText[:0]
	bs := s.BeginBatchProbe(sc)
	defer bs.End()
	for i, k := range keys {
		rowDst := dst[i*stride : (i+1)*stride]
		found, ok, err := bs.ProbeProjected(k, projKeys, rowDst)
		if err != nil {
			return err
		}
		foundOut[i] = found
		projectedOut[i] = ok
		if found && ok {
			for j := range rowDst {
				if len(rowDst[j].Raw) > 0 {
					start := len(sc.batchText)
					sc.batchText = append(sc.batchText, rowDst[j].Raw...)
					rowDst[j].Raw = sc.batchText[start:len(sc.batchText):len(sc.batchText)]
					if rowDst[j].Kind == PointFieldString {
						rowDst[j].Text = rowDst[j].Raw[1 : len(rowDst[j].Raw)-1]
					}
				} else if len(rowDst[j].Text) > 0 {
					start := len(sc.batchText)
					sc.batchText = append(sc.batchText, rowDst[j].Text...)
					rowDst[j].Text = sc.batchText[start:len(sc.batchText):len(sc.batchText)]
				}
			}
		}
	}
	return nil
}
