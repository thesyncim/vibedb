package durable

import (
	"fmt"
	"os"
	"slices"
	"testing"

	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibejson"
)

func mustIndexVal(t *testing.T, raw string) vibejson.Index {
	t.Helper()
	idx, err := vibejson.BuildIndex([]byte(raw), make([]vibejson.IndexEntry, 8))
	if err != nil {
		t.Fatalf("BuildIndex(%q): %v", raw, err)
	}
	return idx
}

func TestVisitIndexPrefixOrderedTopKParityAndEarlyStop(t *testing.T) {
	f, err := os.CreateTemp(t.TempDir(), "revtopk-*")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()

	tbl, err := Create(f, Options{
		Durability: DurabilityBufferedVisible,
		Indexes: []store.IndexDefinition{
			{Name: "idx_tece", Paths: []string{"/tenant_id", "/entity_id", "/created_at", "/event_id"}},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer tbl.Close()

	const n = 200
	batchSize := min(tbl.MaxBatchDocuments(), 50)
	if batchSize <= 0 {
		batchSize = 50
	}
	for start := 0; start < n; start += batchSize {
		end := min(start+batchSize, n)
		if err := tbl.Update(func(b *WriteBatch) error {
			for i := start; i < end; i++ {
				ent := "ent-hot"
				if i%5 == 0 {
					ent = "ent-cold"
				}
				deleted := "null"
				if i%4 == 0 {
					deleted = "999"
				}
				doc := fmt.Sprintf(
					`{"tenant_id":1,"entity_id":%q,"created_at":%d,"event_id":"evt-%04d","deleted_at":%s,"body":"wide payload %d"}`,
					ent, 1000+int64(i)*10, i, deleted, i,
				)
				if err := b.Put([]byte(fmt.Sprintf("k-%04d", i)), []byte(doc)); err != nil {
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

	prefix := []vibejson.Index{mustIndexVal(t, "1"), mustIndexVal(t, `"ent-hot"`)}
	projKeys := []string{"event_id", "created_at", "deleted_at"}
	var sc OrderedTopKScratch

	// Collect expected non-deleted ent-hot rows in DESC order.
	var wantDesc []string
	for i := n - 1; i >= 0; i-- {
		if i%5 == 0 || i%4 == 0 {
			continue
		}
		wantDesc = append(wantDesc, fmt.Sprintf("evt-%04d", i))
	}

	// Test DESC early stop at K=15.
	var gotDesc []string
	res, err := snap.VisitIndexPrefixOrderedTopK(
		"idx_tece", prefix, store.IndexRange{}, 2, true, false, projKeys, 15,
		nil, nil, false, &sc,
		func(_ []byte, vals []storeio.CompactPointValue) (bool, error) {
			if vals[2].Kind != storeio.CompactPointNull {
				return false, nil
			}
			gotDesc = append(gotDesc, string(vals[0].Text))
			return true, nil
		},
	)
	if err != nil || !res.Supported {
		t.Fatalf("DESC topk failed: res=%+v err=%v", res, err)
	}
	if !slices.Equal(gotDesc, wantDesc[:15]) {
		t.Fatalf("DESC mismatch:\n got: %v\nwant: %v", gotDesc, wantDesc[:15])
	}
	if res.Scanned >= len(wantDesc) {
		t.Fatalf("expected early stop (< %d scanned), got %+v", len(wantDesc), res)
	}

	// Test ASC early stop at K=10.
	var wantAsc []string
	for i := range n {
		if i%5 == 0 || i%4 == 0 {
			continue
		}
		wantAsc = append(wantAsc, fmt.Sprintf("evt-%04d", i))
	}
	var gotAsc []string
	resAsc, err := snap.VisitIndexPrefixOrderedTopK(
		"idx_tece", prefix, store.IndexRange{}, 2, false, false, projKeys, 10,
		nil, nil, false, &sc,
		func(_ []byte, vals []storeio.CompactPointValue) (bool, error) {
			if vals[2].Kind != storeio.CompactPointNull {
				return false, nil
			}
			gotAsc = append(gotAsc, string(vals[0].Text))
			return true, nil
		},
	)
	if err != nil || !resAsc.Supported {
		t.Fatalf("ASC topk failed: res=%+v err=%v", resAsc, err)
	}
	if !slices.Equal(gotAsc, wantAsc[:10]) {
		t.Fatalf("ASC mismatch:\n got: %v\nwant: %v", gotAsc, wantAsc[:10])
	}

	// Test trailing upper range bound (keyset cursor).
	span := store.IndexRange{Upper: mustIndexVal(t, "1500"), HasUpper: true, UpperInclusive: true}
	var gotBound []string
	resBound, err := snap.VisitIndexPrefixOrderedTopK(
		"idx_tece", prefix, span, 2, true, true, projKeys, 5,
		nil, nil, false, &sc,
		func(_ []byte, vals []storeio.CompactPointValue) (bool, error) {
			if vals[2].Kind != storeio.CompactPointNull {
				return false, nil
			}
			if vals[1].IntVal > 1500 {
				t.Fatalf("row exceeded upper bound: %d", vals[1].IntVal)
			}
			gotBound = append(gotBound, string(vals[0].Text))
			return true, nil
		},
	)
	if err != nil || !resBound.Supported || len(gotBound) != 5 {
		t.Fatalf("bounded DESC failed: res=%+v got=%v err=%v", resBound, gotBound, err)
	}

	// Test NULL order key cleanly declines under DESC NULLS FIRST.
	if err := tbl.Update(func(b *WriteBatch) error {
		return b.Put([]byte("k-null"), []byte(`{"tenant_id":1,"entity_id":"ent-hot","created_at":null,"event_id":"evt-null","deleted_at":null}`))
	}); err != nil {
		t.Fatal(err)
	}
	snap2, err := tbl.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer snap2.Close()
	resNull, err := snap2.VisitIndexPrefixOrderedTopK(
		"idx_tece", prefix, store.IndexRange{}, 2, true, true, projKeys, 5,
		nil, nil, false, &sc,
		func(_ []byte, _ []storeio.CompactPointValue) (bool, error) {
			return true, nil
		},
	)
	if err != nil {
		t.Fatalf("unexpected err: %v", err)
	}
	if resNull.Supported {
		t.Fatalf("expected Supported=false when NULL exists in order column or overlay is active, got %+v", resNull)
	}
}

func TestVisitIndexPrefixOrderedTopKHotEntityEarlyStop(t *testing.T) {
	f, err := os.CreateTemp(t.TempDir(), "revtopk-hot-*")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()

	tbl, err := Create(f, Options{
		Durability: DurabilityBufferedVisible,
		Indexes: []store.IndexDefinition{
			{Name: "idx_tece", Paths: []string{"/tenant_id", "/entity_id", "/created_at", "/event_id"}},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer tbl.Close()

	// Seed 1,200 rows all in one hot entity (mirroring hot entity density at
	// 132k+ table scale) and prove LIMIT 50 scans exactly 50 rows.
	const total = 1200
	batchSize := min(tbl.MaxBatchDocuments(), 50)
	if batchSize <= 0 {
		batchSize = 50
	}
	for start := 0; start < total; start += batchSize {
		end := min(start+batchSize, total)
		if err := tbl.Update(func(b *WriteBatch) error {
			for i := start; i < end; i++ {
				doc := fmt.Sprintf(
					`{"tenant_id":1,"entity_id":"ent-hot","created_at":%d,"event_id":"evt-%06d","deleted_at":null,"body":"wide payload %d repeating bytes for realistic stripe size"}`,
					1700000000000+int64(i)*10, i, i,
				)
				if err := b.Put([]byte(fmt.Sprintf("k-%06d", i)), []byte(doc)); err != nil {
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

	prefix := []vibejson.Index{mustIndexVal(t, "1"), mustIndexVal(t, `"ent-hot"`)}
	projKeys := []string{"event_id", "created_at", "deleted_at"}
	var sc OrderedTopKScratch
	var got []string
	res, err := snap.VisitIndexPrefixOrderedTopK(
		"idx_tece", prefix, store.IndexRange{}, 2, true, true, projKeys, 50,
		nil, nil, false, &sc,
		func(_ []byte, vals []storeio.CompactPointValue) (bool, error) {
			if vals[2].Kind != storeio.CompactPointNull {
				return false, nil
			}
			got = append(got, string(vals[0].Text))
			return true, nil
		},
	)
	if err != nil || !res.Supported {
		t.Fatalf("hot entity topk failed: res=%+v err=%v", res, err)
	}
	if len(got) != 50 || res.Scanned != 50 {
		t.Fatalf("expected exactly 50 rows scanned & matched out of %d, got res=%+v len=%d", total, res, len(got))
	}
	if got[0] != fmt.Sprintf("evt-%06d", total-1) || got[49] != fmt.Sprintf("evt-%06d", total-50) {
		t.Fatalf("unexpected DESC range: first=%s last=%s", got[0], got[49])
	}
	t.Logf("hot entity (1,200 rows, LIMIT 50): scanned=%d (%d buckets, %d index leaves — %.1f%% skipped!)",
		res.Scanned, res.PrimaryBuckets, res.IndexLeaves, 100.0*float64(total-res.Scanned)/float64(total))
}

func TestVisitIndexPrefixOrderedTopKWithOptionsCoveredAndChunkStop(t *testing.T) {
	f, err := os.CreateTemp(t.TempDir(), "revtopk-opt-*")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()

	tbl, err := Create(f, Options{
		Durability: DurabilityBufferedVisible,
		Indexes: []store.IndexDefinition{
			{Name: "idx_tece", Paths: []string{"/tenant_id", "/entity_id", "/created_at", "/event_id"}},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer tbl.Close()

	const total = 300
	for start := 0; start < total; start += 50 {
		end := min(start+50, total)
		if err := tbl.Update(func(b *WriteBatch) error {
			for i := start; i < end; i++ {
				doc := fmt.Sprintf(
					`{"tenant_id":1,"entity_id":"ent-hot","created_at":%d,"event_id":"evt-%06d","deleted_at":null,"kind":"note"}`,
					1700000000000+int64(i)*10, i,
				)
				if err := b.Put([]byte(fmt.Sprintf("k-%06d", i)), []byte(doc)); err != nil {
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

	prefix := []vibejson.Index{mustIndexVal(t, "1"), mustIndexVal(t, `"ent-hot"`)}
	projKeys := []string{"event_id", "kind", "created_at", "deleted_at"}
	opts := OrderedTopKOptions{
		SkipPrimaryKeys: true,
		OrderKeyCols:    []int{1, -1, -1, -1}, // event_id from index key
	}
	var sc OrderedTopKScratch
	var got []string
	res, err := snap.VisitIndexPrefixOrderedTopKWithOptions(
		"idx_tece", prefix, store.IndexRange{}, 2, true, true, projKeys, 20,
		[]byte("k-000000"), []byte("k-999999"), false, opts, &sc,
		func(key []byte, vals []storeio.CompactPointValue) (bool, error) {
			if key != nil {
				t.Fatalf("expected skipped key to be nil, got %q", key)
			}
			if vals[1].Kind != storeio.CompactPointString || string(vals[1].Text) != "kind" && string(vals[1].Text) != "note" {
				t.Fatalf("unexpected kind: %+v", vals[1])
			}
			if vals[3].Kind != storeio.CompactPointNull {
				return false, nil
			}
			got = append(got, string(vals[0].Text))
			return true, nil
		},
	)
	if err != nil || !res.Supported || len(got) != 20 {
		t.Fatalf("covered topk failed: res=%+v len=%d err=%v", res, len(got), err)
	}
	if got[0] != "evt-000299" || got[19] != "evt-000280" {
		t.Fatalf("unexpected DESC covered output: first=%s last=%s", got[0], got[19])
	}
	if res.PrimaryBuckets > 2 {
		t.Fatalf("expected chunk-boundary stop to avoid extra primary buckets, got PrimaryBuckets=%d", res.PrimaryBuckets)
	}

	// Non-ASCII string in covered order column must decline cleanly.
	if err := tbl.Update(func(b *WriteBatch) error {
		return b.Put([]byte("k-999000"), []byte(`{"tenant_id":1,"entity_id":"ent-hot","created_at":1700099999999,"event_id":"evt-caf\u00e9","deleted_at":null,"kind":"note"}`))
	}); err != nil {
		t.Fatal(err)
	}
	snap2, err := tbl.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer snap2.Close()
	resNonASCII, err := snap2.VisitIndexPrefixOrderedTopKWithOptions(
		"idx_tece", prefix, store.IndexRange{}, 2, true, true, projKeys, 5,
		nil, nil, false, opts, &sc,
		func(_ []byte, _ []storeio.CompactPointValue) (bool, error) { return true, nil },
	)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if resNonASCII.Supported {
		t.Fatalf("expected non-ASCII covered order key to decline cleanly, got %+v", resNonASCII)
	}
}

func TestOrderedTopKSubfieldsAndMultiLeafDesc(t *testing.T) {
	f, err := os.CreateTemp(t.TempDir(), "revtopk-sub-*")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()

	tbl, err := Create(f, Options{
		Durability: DurabilityBufferedVisible,
		Indexes: []store.IndexDefinition{
			{Name: "idx_tece", Paths: []string{"/tenant_id", "/entity_id", "/created_at", "/event_id"}},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer tbl.Close()

	const n = 220
	for start := 0; start < n; start += 55 {
		end := min(start+55, n)
		if err := tbl.Update(func(b *WriteBatch) error {
			for i := start; i < end; i++ {
				prio := "normal"
				if i%5 == 0 {
					prio = "high"
				}
				pinned := i%7 == 0
				doc := fmt.Sprintf(
					`{"tenant_id":1,"entity_id":"ent-hot","created_at":%d,"event_id":"evt-%06d","pinned":%t,"deleted_at":null,"attrs":{"priority":%q,"seq":%d,"padding":"xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"}}`,
					1700000000000+int64(i)*1000, i, pinned, prio, i,
				)
				if err := b.Put([]byte(fmt.Sprintf("k-%06d", i)), []byte(doc)); err != nil {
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

	prefix := []vibejson.Index{mustIndexVal(t, "1"), mustIndexVal(t, `"ent-hot"`)}
	projKeys := []string{"event_id", "pinned", "created_at", "deleted_at", "attrs"}
	opts := OrderedTopKOptions{
		SkipPrimaryKeys: true,
		Subfields:       []storeio.MaskSubfieldSpec{{ColIdx: 4, SubKey: "priority"}},
	}
	var sc OrderedTopKScratch
	var got []string
	res, err := snap.VisitIndexPrefixOrderedTopKWithOptions(
		"idx_tece", prefix, store.IndexRange{}, 2, true, true, projKeys, 20,
		nil, nil, false, opts, &sc,
		func(_ []byte, vals []storeio.CompactPointValue) (bool, error) {
			if vals[3].Kind != storeio.CompactPointNull {
				return false, nil
			}
			isHigh := vals[4].Kind == storeio.CompactPointString && string(vals[4].Text) == "high"
			if !vals[1].BoolVal && !isHigh {
				return false, nil
			}
			got = append(got, string(vals[0].Text))
			return true, nil
		},
	)
	if err != nil || !res.Supported {
		t.Fatalf("subfields topk failed: res=%+v err=%v", res, err)
	}
	var want []string
	for i := n - 1; i >= 0 && len(want) < 20; i-- {
		if i%7 == 0 || i%5 == 0 {
			want = append(want, fmt.Sprintf("evt-%06d", i))
		}
	}
	if !slices.Equal(got, want) {
		t.Fatalf("subfields DESC mismatch:\n got: %v\nwant: %v", got, want)
	}
}

func TestOrderedTopKJoinFilterPushdown(t *testing.T) {
	f, err := os.CreateTemp(t.TempDir(), "revtopk-jf-*")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()

	tbl, err := Create(f, Options{
		Durability: DurabilityBufferedVisible,
		Indexes: []store.IndexDefinition{
			{Name: "idx_tece", Paths: []string{"/tenant_id", "/entity_id", "/event_id", "/created_at"}},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer tbl.Close()

	const n = 200
	for start := 0; start < n; start += 50 {
		end := min(start+50, n)
		if err := tbl.Update(func(b *WriteBatch) error {
			for i := start; i < end; i++ {
				doc := fmt.Sprintf(
					`{"tenant_id":1,"entity_id":"ent-hot","event_id":"evt-%04d","created_at":%d,"deleted_at":null}`,
					i, 1000+int64(i)*10,
				)
				if err := b.Put([]byte(fmt.Sprintf("k-%04d", i)), []byte(doc)); err != nil {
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

	allow := []string{"evt-0190", "evt-0150", "evt-0100", "evt-0042"}
	var jf storeio.JoinKeyFilter
	jf.BuildJSONStrings(allow)

	prefix := []vibejson.Index{mustIndexVal(t, "1"), mustIndexVal(t, `"ent-hot"`)}
	projKeys := []string{"event_id", "created_at"}
	opts := OrderedTopKOptions{
		SkipPrimaryKeys: true,
		OrderKeyCols:    []int{0, -1},
		JoinFilter:      &jf,
		FilterOrderCol:  0,
	}
	var sc OrderedTopKScratch
	var got []string
	res, err := snap.VisitIndexPrefixOrderedTopKWithOptions(
		"idx_tece", prefix, store.IndexRange{}, 2, true, true, projKeys, 10,
		nil, nil, false, opts, &sc,
		func(_ []byte, vals []storeio.CompactPointValue) (bool, error) {
			got = append(got, string(vals[0].Text))
			return true, nil
		},
	)
	if err != nil || !res.Supported {
		t.Fatalf("JoinFilter pushdown topk failed: res=%+v err=%v", res, err)
	}
	if !slices.Equal(got, allow) {
		t.Fatalf("got=%v want=%v (scanned=%d buckets=%d)", got, allow, res.Scanned, res.PrimaryBuckets)
	}
	if res.Scanned > len(allow)+2 {
		t.Fatalf("expected bloom pushdown to prune non-matching terms before decoding, scanned=%d", res.Scanned)
	}
}

func BenchmarkPrimaryExactReverseTopK(b *testing.B) {
	f, err := os.CreateTemp(b.TempDir(), "revtopk-bench-*")
	if err != nil {
		b.Fatal(err)
	}
	defer f.Close()

	tbl, err := Create(f, Options{
		Durability: DurabilityBufferedVisible,
		Indexes: []store.IndexDefinition{
			{Name: "idx_tece", Paths: []string{"/tenant_id", "/entity_id", "/created_at", "/event_id"}},
		},
	})
	if err != nil {
		b.Fatal(err)
	}
	defer tbl.Close()

	const total = 1200
	batchSize := min(tbl.MaxBatchDocuments(), 50)
	if batchSize <= 0 {
		batchSize = 50
	}
	for start := 0; start < total; start += batchSize {
		end := min(start+batchSize, total)
		if err := tbl.Update(func(wb *WriteBatch) error {
			for i := start; i < end; i++ {
				doc := fmt.Sprintf(
					`{"tenant_id":1,"entity_id":"ent-hot","created_at":%d,"event_id":"evt-%06d","deleted_at":null,"body":"wide payload %d"}`,
					1700000000000+int64(i)*10, i, i,
				)
				if err := wb.Put([]byte(fmt.Sprintf("k-%06d", i)), []byte(doc)); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			b.Fatal(err)
		}
	}
	snap, err := tbl.Snapshot()
	if err != nil {
		b.Fatal(err)
	}
	defer snap.Close()

	tHelper := &testing.T{}
	prefix := []vibejson.Index{mustIndexVal(tHelper, "1"), mustIndexVal(tHelper, `"ent-hot"`)}
	projKeys := []string{"event_id", "created_at", "deleted_at"}
	optsCovered := OrderedTopKOptions{SkipPrimaryKeys: true, OrderKeyCols: []int{1, -1, -1}}
	var sc OrderedTopKScratch
	var jf storeio.JoinKeyFilter
	jf.BuildJSONStrings([]string{"evt-001190", "evt-001150", "evt-001100", "evt-001050", "evt-001000"})
	optsFilter := OrderedTopKOptions{
		SkipPrimaryKeys: true,
		OrderKeyCols:    []int{1, -1, -1},
		JoinFilter:      &jf,
		FilterOrderCol:  1,
	}

	b.Run("DESC_Limit50", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			_, err := snap.VisitIndexPrefixOrderedTopKWithOptions(
				"idx_tece", prefix, store.IndexRange{}, 2, true, true, projKeys, 50,
				nil, nil, false, optsCovered, &sc,
				func(_ []byte, vals []storeio.CompactPointValue) (bool, error) {
					return vals[2].Kind == storeio.CompactPointNull, nil
				},
			)
			if err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("DESC_JoinFilterPushdown", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			_, err := snap.VisitIndexPrefixOrderedTopKWithOptions(
				"idx_tece", prefix, store.IndexRange{}, 2, true, true, projKeys, 5,
				nil, nil, false, optsFilter, &sc,
				func(_ []byte, vals []storeio.CompactPointValue) (bool, error) {
					return vals[2].Kind == storeio.CompactPointNull, nil
				},
			)
			if err != nil {
				b.Fatal(err)
			}
		}
	})
}
