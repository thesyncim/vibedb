package query

import (
	"fmt"
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/thesyncim/vibedb/store"
)

func TestLane30IVecVMFilterTopKDuplicatesAndMin(t *testing.T) {
	const totalRows = 4096
	const topK = 16
	rng := rand.New(rand.NewPCG(30, 99))
	fcol := make([]int64, totalRows)
	vcol := make([]int64, totalRows)
	for i := range totalRows {
		fcol[i] = int64(rng.IntN(10))
		// Heavy duplicates force frequent tie-breaking against cutVal.
		vcol[i] = int64(rng.IntN(5))
	}
	in := &VecVMInput{I64: [][]int64{fcol, vcol}}
	vm := NewVecVM()

	for _, op := range []VecCmpOp{VecCmpGT, VecCmpGE, VecCmpLT, VecCmpLE, VecCmpEQ, VecCmpNE} {
		for _, isMin := range []bool{false, true} {
			var flags uint8 = VecFlagDirectCol
			if isMin {
				flags |= VecFlagTopKMin
			}
			prog := []VecInstr{
				{Op: VecOpFilterAndTopKI64, SrcA: 0, SrcB: 1, Cmp: op, Flags: flags, Aux: topK, Imm: 5},
			}
			vm.Reset()
			if err := vm.Run(prog, in, totalRows); err != nil {
				t.Fatalf("op=%d isMin=%v run err: %v", op, isMin, err)
			}
			got := vm.TopKResults(nil)

			var want []VecTopKEntry
			for i := range totalRows {
				if vecCmpI64(op, fcol[i], 5) {
					want = append(want, VecTopKEntry{Val: vcol[i], RowID: int64(i)})
				}
			}
			slices.SortFunc(want, func(a, b VecTopKEntry) int {
				if a.Val != b.Val {
					if isMin {
						if a.Val < b.Val {
							return -1
						}
						return 1
					}
					if a.Val > b.Val {
						return -1
					}
					return 1
				}
				if a.RowID < b.RowID {
					return -1
				}
				if a.RowID > b.RowID {
					return 1
				}
				return 0
			})
			if len(want) > topK {
				want = want[:topK]
			}
			if !slices.Equal(got, want) {
				t.Fatalf("op=%d isMin=%v mismatch: got %v want %v", op, isMin, got, want)
			}
		}
	}
}

func TestLane30ITopNFuncParity(t *testing.T) {
	rng := rand.New(rand.NewPCG(77, 88))
	const n = 500
	items := make([]int, n)
	for i := range n {
		items[i] = rng.IntN(100)
	}
	for _, k := range []int{0, 1, 5, 16, 64, 125, 250, 500, 600} {
		got := append([]int(nil), items...)
		res := topNFunc(got, k, func(a, b int) int {
			if a < b {
				return -1
			}
			if a > b {
				return 1
			}
			return 0
		})
		want := append([]int(nil), items...)
		slices.Sort(want)
		if k < len(want) {
			want = want[:k]
		}
		if !slices.Equal(res, want) {
			t.Fatalf("k=%d mismatch: got len=%d want len=%d", k, len(res), len(want))
		}
	}
}

func TestLane30IRadixSort11BitConstantAndFull64Parity(t *testing.T) {
	rng := rand.New(rand.NewPCG(11, 64))
	const n = 4096
	rows := make([][]string, n)
	for i := range n {
		// Mix full 64-bit order keys with constant high bits in partition column.
		part := int64((i % 16) * (1 << 22))
		ord := int64(rng.Uint64())
		rows[i] = []string{
			fmt.Sprintf("%d", part),
			fmt.Sprintf("%d", ord),
		}
	}
	spool := buildSetTestSpool(t, rows)
	plan := windowPlan{
		partition: []int{0},
		order:     []windowOrderKey{{column: 1, descending: false, nulls: windowNullsFirst}},
	}
	shape, err := measureWindowExecution(&spool, &plan, nil)
	if err != nil {
		t.Fatal(err)
	}
	var exec windowExecutor
	if err := exec.prepare(shape, nil); err != nil {
		t.Fatal(err)
	}
	for i := range n {
		exec.order[i] = i
	}
	handled, err := exec.tryRadixSortRows(&spool, &plan, nil)
	if err != nil || !handled {
		t.Fatalf("handled=%v err=%v", handled, err)
	}
	for i := 1; i < n; i++ {
		c, err := compareWindowRows(&spool, &plan, exec.order[i-1], exec.order[i], nil)
		if err != nil {
			t.Fatal(err)
		}
		if c > 0 || (c == 0 && exec.order[i-1] > exec.order[i]) {
			t.Fatalf("row %d out of order", i)
		}
	}
}

func BenchmarkLane30IGroupHash(b *testing.B) {
	const n = 4096
	intDocs := make([]string, n)
	strDocs := make([]string, n)
	multiDocs := make([]string, n)
	for i := range n {
		intDocs[i] = fmt.Sprintf(`{"g":%d,"v":%d}`, i%128, i)
		strDocs[i] = fmt.Sprintf(`{"g":"grp-%03d","v":%d}`, i%128, i)
		multiDocs[i] = fmt.Sprintf(`{"g1":%d,"g2":%d,"v":%d}`, i%16, i%32, i)
	}
	cases := []struct {
		name string
		sql  string
		docs []string
	}{
		{"single_int64", `SELECT g, COUNT(*), SUM(v) FROM docs GROUP BY g`, intDocs},
		{"single_string", `SELECT g, COUNT(*), SUM(v) FROM docs GROUP BY g`, strDocs},
		{"multi_int64", `SELECT g1, g2, COUNT(*), SUM(v) FROM docs GROUP BY g1, g2`, multiDocs},
	}
	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			var seg store.Segment
			for _, d := range tc.docs {
				if _, err := seg.Append([]byte(d)); err != nil {
					b.Fatal(err)
				}
			}
			src := FromSegment(&seg)
			stmt, err := PrepareStatement(tc.sql)
			if err != nil {
				b.Fatal(err)
			}
			defer stmt.Release()
			var exec Exec
			defer exec.Release()
			if _, err := stmt.RunInto(&exec, src, nil); err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				res, err := stmt.RunInto(&exec, src, nil)
				if err != nil {
					b.Fatal(err)
				}
				rows := int64(0)
				for res.Next() {
					rows++
				}
				vecBenchSink += rows
			}
		})
	}
}

func BenchmarkLane30ITopNFunc(b *testing.B) {
	rng := rand.New(rand.NewPCG(42, 42))
	const n = 65536
	base := make([]int64, n)
	for i := range n {
		base[i] = rng.Int64()
	}
	work := make([]int64, n)
	for _, k := range []int{16, 128} {
		b.Run(fmt.Sprintf("k=%d", k), func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				copy(work, base)
				top := topNFunc(work, k, func(a, b int64) int {
					if a < b {
						return -1
					}
					if a > b {
						return 1
					}
					return 0
				})
				vecBenchSink += top[0]
			}
		})
	}
}
