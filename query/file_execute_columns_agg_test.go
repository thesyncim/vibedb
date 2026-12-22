package query

import (
	"fmt"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
)

func TestColumnFastAggsParityAndZeroAllocs(t *testing.T) {
	// 1. Mixed nullable/missing/int/overflow SUM and filtered SUM parity.
	snapMixed, heapMixed := filePackedIntegerExtremaSnapshot(t, 2000,
		durable.Options{Table: store.Options{ChunkDocuments: 64}},
		func(row int) []byte {
			switch {
			case row%17 == 0:
				return fmt.Appendf(nil, `{"id":%d,"k":%d}`, row, row%5)
			case row%19 == 0:
				return fmt.Appendf(nil, `{"id":%d,"k":%d,"v":null}`, row, row%5)
			default:
				return fmt.Appendf(nil, `{"id":%d,"k":%d,"v":%d}`, row, row%5, (row-1000)*3)
			}
		},
	)
	snapOverflow, heapOverflow := filePackedIntegerExtremaSnapshot(t, 4,
		durable.Options{Table: store.Options{ChunkDocuments: 64}},
		func(row int) []byte {
			return []byte(`{"k":1,"a":10,"v":9223372036854775807}`)
		},
	)
	snapDense, heapDense := filePackedIntegerExtremaSnapshot(t, 8192,
		durable.Options{Table: store.Options{ChunkDocuments: 64}},
		func(row int) []byte {
			return fmt.Appendf(nil, `{"id":%d,"bucket":%d,"score":%d}`, row, row%16, row)
		},
	)

	cases := []struct {
		name      string
		snap      *durable.Snapshot
		heap      store.Snapshot
		q         *Query
		zeroAlloc bool
		viaRun    bool
	}{
		{"sum_dense_via_run", snapDense, heapDense, Select(Sum("score")), true, true},
		{"sum_count_via_run", snapDense, heapDense, Select(Count(), Sum("score")), true, true},
		{"sum_nullable", snapMixed, heapMixed, Select(Count(), Sum("v")), false, true},
		{"sum_filtered_lt", snapDense, heapDense, Select(Count(), Sum("score")).Where(Cmp("bucket", Lt, 7)), true, true},
		{"sum_filtered_eq", snapDense, heapDense, Select(Count(), Sum("score")).Where(Cmp("bucket", Eq, 3)), true, true},
		{"sum_filtered_ge", snapDense, heapDense, Select(Count(), Sum("score")).Where(Cmp("bucket", Ge, 12)), true, true},
		{"sum_filtered_ne", snapDense, heapDense, Select(Count(), Sum("score")).Where(Cmp("bucket", Ne, 0)), true, true},
		{"sum_overflow", snapOverflow, heapOverflow, Select(Count(), Sum("v")), false, true},
		{"sum_multi_overflow", snapOverflow, heapOverflow, Select(Sum("a"), Sum("v")), false, true},
		{"group_overflow", snapOverflow, heapOverflow, Select(Path("k"), Count(), Sum("v")).GroupBy("k"), false, true},
		{"group_asc", snapDense, heapDense, Select(Path("bucket"), Count(), Sum("score")).GroupBy("bucket").OrderBy("bucket", Asc), true, true},
		{"group_desc_limit", snapDense, heapDense, Select(Path("bucket"), Count(), Sum("score")).GroupBy("bucket").OrderBy("bucket", Desc).Limit(5), true, true},
		{"group_count_only", snapDense, heapDense, Select(Path("bucket"), Count()).GroupBy("bucket").OrderBy("bucket", Asc), true, true},
		{"group_nullable_fallback", snapMixed, heapMixed, Select(Path("k"), Count(), Sum("v")).GroupBy("k").OrderBy("k", Asc), false, true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var want Exec
			if err := tc.q.RunInto(&want, FromSnapshot(tc.heap)); err != nil {
				t.Fatal(err)
			}
			defer want.Release()
			var got Exec
			got.Options.Workers = 1
			defer got.Release()
			var run func()
			if tc.viaRun {
				run = func() {
					if err := tc.q.RunInto(&got, FromFile(tc.snap)); err != nil {
						t.Fatal(err)
					}
				}
			} else {
				p, err := tc.q.compiled()
				if err != nil {
					t.Fatal(err)
				}
				n, _ := normalizeFileOptions(got.Options)
				rr, rb, _ := normalizeResultBudget(got.Options)
				ab, _ := normalizeAggregateBytes(got.Options)
				run = func() {
					got.Result.RowCount = 0
					got.Result.fileData.reset()
					got.Result.beginResultBudget(rr, rb)
					got.Workspace.aggregateBudget.begin(ab)
					got.Workspace.heapWorkBudget.disable()
					got.Stats = ExecStats{}
					st := ExecStats{Workers: n.workers, RowsTotal: tc.snap.Len()}
					res, st2, err := p.runFileSnapshotBatched(&got, tc.snap, nil, nil, n, st)
					if err != nil {
						t.Fatal(err)
					}
					got.Result, got.Stats = res, st2
				}
			}
			run()
			run()
			if gotKey, wantKey := resultKey(got.Result), resultKey(want.Result); gotKey != wantKey {
				t.Fatalf("mismatch:\n got=%s\nwant=%s", gotKey, wantKey)
			}
			if tc.name == "sum_dense_via_run" && got.Stats.BufferedBytes >= 4096 {
				t.Fatalf("expected tiny BufferedBytes after retiring runFileIntegerSum, got %d", got.Stats.BufferedBytes)
			}
			if tc.zeroAlloc {
				allocs := testing.AllocsPerRun(50, run)
				if allocs != 0 {
					t.Fatalf("%s expected 0 warm allocs, got %.2f", tc.name, allocs)
				}
			}
		})
	}
}

func TestColumnFastAggsMultiWorkerSum(t *testing.T) {
	snap, heap := filePackedIntegerExtremaSnapshot(t, 16384,
		durable.Options{Table: store.Options{ChunkDocuments: 64}},
		func(row int) []byte {
			return fmt.Appendf(nil, `{"id":%d,"n":%d}`, row, row%1024)
		},
	)
	q := Select(Count(), Sum("n"))
	var want Exec
	if err := q.RunInto(&want, FromSnapshot(heap)); err != nil {
		t.Fatal(err)
	}
	defer want.Release()
	var got Exec
	got.Options.Workers = 4
	defer got.Release()
	if err := q.RunInto(&got, FromFile(snap)); err != nil {
		t.Fatal(err)
	}
	if resultKey(got.Result) != resultKey(want.Result) {
		t.Fatalf("multi-worker sum mismatch: got=%s want=%s", resultKey(got.Result), resultKey(want.Result))
	}
}

func TestColumnFastAggsGroupsZeroAllocsViaRun(t *testing.T) {
	widePayload := strings.Repeat("p", 256)
	snapWide8k, _ := filePackedIntegerExtremaSnapshot(t, 8192, durable.Options{Table: store.Options{ChunkDocuments: 64}}, func(row int) []byte {
		return fmt.Appendf(nil, `{"id":%d,"bucket":%d,"score":%d,"payload":%q}`, row, row%16, row, widePayload)
	})
	defer snapWide8k.Close()
	snapGrp512, _ := filePackedIntegerExtremaSnapshot(t, 8192, durable.Options{Table: store.Options{ChunkDocuments: 64}}, func(row int) []byte {
		return fmt.Appendf(nil, `{"id":%d,"bucket":%d,"score":%d,"payload":%q}`, row, row%512, row, strings.Repeat("p", 64))
	})
	defer snapGrp512.Close()
	snapGrp10k, _ := filePackedIntegerExtremaSnapshot(t, 16384, durable.Options{Table: store.Options{ChunkDocuments: 64}}, func(row int) []byte {
		return fmt.Appendf(nil, `{"id":%d,"bucket":%d,"score":%d}`, row, row%10000, row)
	})
	defer snapGrp10k.Close()

	for _, tc := range []struct {
		name string
		snap *durable.Snapshot
		q    *Query
		want uint64
	}{
		{"grp16_8k", snapWide8k, Select(Path("bucket"), Count(), Sum("score")).GroupBy("bucket").OrderBy("bucket", Asc), 8192},
		{"grp512_8k", snapGrp512, Select(Path("bucket"), Count(), Sum("score")).GroupBy("bucket").OrderBy("bucket", Asc), 8192},
		{"grp10k_16k", snapGrp10k, Select(Path("bucket"), Count(), Sum("score")).GroupBy("bucket").OrderBy("bucket", Asc), 16384},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := Exec{Options: ExecOptions{Workers: 1}}
			defer e.Release()
			run := func() {
				if err := tc.q.RunInto(&e, FromFile(tc.snap)); err != nil {
					t.Fatal(err)
				}
			}
			run()
			run()
			if e.Stats.GroupedIntegerRows != tc.want {
				t.Fatalf("GroupedIntegerRows=%d, want %d", e.Stats.GroupedIntegerRows, tc.want)
			}
			if allocs := testing.AllocsPerRun(20, run); allocs != 0 {
				t.Fatalf("%s expected 0 warm allocs, got %.2f", tc.name, allocs)
			}
		})
	}
}
