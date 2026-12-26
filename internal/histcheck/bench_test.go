package histcheck

import (
	"fmt"
	"testing"

	"github.com/thesyncim/vibedb/internal/hlc"
)

func BenchmarkCheckHistory(b *testing.B) {
	ops := make([]Op, 0, 120)
	var id uint64 = 1
	var t int64 = 1
	for i := range 40 {
		k1 := fmt.Sprintf("k%d", i%8)
		k2 := fmt.Sprintf("k%d", (i+1)%8)
		v1 := fmt.Sprintf("v%d_a", i)
		v2 := fmt.Sprintf("v%d_b", i)
		sess := fmt.Sprintf("s%d", i%4)
		ops = append(ops, Op{
			ID:       id,
			Session:  sess,
			Kind:     KindWrite,
			Invoke:   t,
			Complete: t + 10,
			Outcome:  OK,
			TS:       hlc.Timestamp{WallTime: t + 5},
			HasTS:    true,
			Gateway:  "gw1",
			Groups:   []string{"g1"},
			Writes: []Mutation{
				{Key: k1, Value: v1},
				{Key: k2, Value: v2},
			},
		})
		id++
		ops = append(ops, Op{
			ID:       id,
			Session:  sess,
			Kind:     KindSnapshotRead,
			Invoke:   t + 12,
			Complete: t + 20,
			Outcome:  OK,
			TS:       hlc.Timestamp{WallTime: t + 15},
			HasTS:    true,
			Reads: []Observation{
				{Key: k1, Value: v1},
				{Key: k2, Value: v2},
			},
		})
		id++
		ops = append(ops, Op{
			ID:       id,
			Kind:     KindLeaderRead,
			Invoke:   t + 13,
			Complete: t + 22,
			Outcome:  OK,
			Reads:    []Observation{{Key: k1, Value: v1}},
		})
		id++
		t += 30
	}
	h := &History{Ops: ops}
	opts := Options{MaxSkew: 5}

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		r, err := CheckHistory(h, opts)
		if err != nil {
			b.Fatal(err)
		}
		if len(r.Violations) != 0 {
			b.Fatalf("unexpected violations: %v", r.Violations)
		}
	}
}

func BenchmarkCheckSerializable(b *testing.B) {
	txns := make([]TxnOp, 0, 40)
	for i := range 40 {
		k := fmt.Sprintf("p/%02d", i)
		v := fmt.Sprintf("val_%02d", i)
		var reads []Observation
		if i > 0 {
			reads = []Observation{{Key: fmt.Sprintf("p/%02d", i-1), Value: fmt.Sprintf("val_%02d", i-1)}}
		}
		txns = append(txns, TxnOp{
			ID:      uint64(i + 1),
			Outcome: OK,
			TS:      hlc.Timestamp{WallTime: int64(i + 10)},
			ReadTS:  hlc.Timestamp{WallTime: int64(i + 9)},
			Reads:   reads,
			Scans: []Scan{
				{Prefix: fmt.Sprintf("q/%02d", i%5)},
			},
			Writes: []Mutation{{Key: k, Value: v}},
		})
	}
	h := &TxnHistory{Txns: txns}

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		r, err := CheckSerializable(h)
		if err != nil {
			b.Fatal(err)
		}
		if len(r.Violations) != 0 {
			b.Fatalf("unexpected violations: %v", r.Violations)
		}
	}
}

func BenchmarkLinearizeKeyOverlap(b *testing.B) {
	// 12 overlapping operations on one key to exercise Lowe's memo cache heavily.
	ops := make([]linOp, 0, 12)
	for i := range 6 {
		v := fmt.Sprintf("v%d", i)
		ops = append(ops, linOp{
			id: uint64(i*2 + 1), invoke: int64(i * 2), complete: int64(i*2 + 20),
			write: true, present: true, value: v,
		})
		ops = append(ops, linOp{
			id: uint64(i*2 + 2), invoke: int64(i*2 + 1), complete: int64(i*2 + 21),
			write: false, present: true, value: v,
		})
	}
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		ok, _, _ := linearizeKey(ops, DefaultSearchBudget)
		if !ok {
			b.Fatal("expected linearizable")
		}
	}
}
