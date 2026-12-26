package gateway

import (
	"fmt"
	"strconv"
	"testing"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/sequence"
	sqlast "github.com/thesyncim/vibedb/sql"
)

func BenchmarkAnalyzeObserveRawValue(b *testing.B) {
	vals := make([][]byte, 256)
	for i := range vals {
		vals[i] = fmt.Appendf(nil, `"customer_%04d"`, i)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		ca := newShardColumnAnalysis("customer_id")
		var scratch []byte
		for r := range 2048 {
			scratch = ca.observeRawValue(vals[r&255], '"', scratch)
		}
		if ca.scannedNonNull != 2048 {
			b.Fatalf("scannedNonNull=%d", ca.scannedNonNull)
		}
	}
}

func BenchmarkAnalyzeMergeColumnAcrossShards(b *testing.B) {
	shards := make([]*shardTableAnalysis, 4)
	vals := make([][]byte, 256)
	for i := range vals {
		vals[i] = fmt.Appendf(nil, `"val_%04d"`, i)
	}
	for s := range shards {
		ca := newShardColumnAnalysis("status")
		ca.hasExactAgg = true
		ca.exactNonNull = 1024
		var scratch []byte
		for r := range 1024 {
			scratch = ca.observeRawValue(vals[(r+s*37)&255], '"', scratch)
		}
		shards[s] = &shardTableAnalysis{
			partition:   fmt.Sprintf("shard-%d", s),
			exactRows:   1024,
			scannedRows: 1024,
			census:      true,
			columns:     map[string]*shardColumnAnalysis{"status": ca},
		}
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		cs, gs := mergeColumnAcrossShards("status", "/status", 4096, true, shards)
		if cs.Path != "/status" || len(gs.Paths) != 1 {
			b.Fatalf("unexpected result: %+v %+v", cs, gs)
		}
	}
}

func BenchmarkCoordinatorEquivContradictory(b *testing.B) {
	sel, err := sqlast.Parse("SELECT a.id FROM a JOIN b ON a.k = b.k JOIN c ON b.k = c.k WHERE a.k = 'x' AND c.k = 'y'")
	if err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if !coordinatorEquivContradictory(sel, nil) {
			b.Fatal("expected contradiction")
		}
	}
}

func BenchmarkCoordinatorLocalSourceFilters(b *testing.B) {
	sel, err := sqlast.Parse("SELECT a.id, b.id FROM a JOIN b ON a.k = b.k WHERE a.tenant = 'acme' AND a.region = 'us' AND a.age >= 21 AND b.status = 'active'")
	if err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		f, _ := coordinatorLocalSourceFiltersWithStatus(sel, nil)
		if len(f) == 0 {
			b.Fatal("expected filters")
		}
	}
}

func BenchmarkValidateClusterCreateTableForeignKeys(b *testing.B) {
	stmt, err := sqlast.ParseStatement("CREATE TABLE child (id INT PRIMARY KEY, c1 INT, c2 INT, c3 INT, c4 INT, c5 INT, c6 INT, c7 INT, c8 INT, FOREIGN KEY (c1, c2) REFERENCES child (id, c1))")
	if err != nil {
		b.Fatal(err)
	}
	ct := stmt.CreateTable
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = ValidateClusterCreateTableForeignKeys(nil, ct)
	}
}

func BenchmarkDistinctScalarTuples(b *testing.B) {
	for _, n := range []int{8, 32, 128} {
		tuples := make([][]distribution.Scalar, n)
		for i := range n {
			num, err := distribution.NewNumber(strconv.Itoa(i % (n / 4)))
			if err != nil {
				b.Fatal(err)
			}
			tuples[i] = []distribution.Scalar{
				distribution.NewString(fmt.Sprintf("tenant_%03d", i%(n/2))),
				num,
			}
		}
		b.Run(fmt.Sprintf("n=%d", n), func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				out := distinctScalarTuples(tuples)
				if len(out) == 0 {
					b.Fatal("empty")
				}
			}
		})
	}
}

func BenchmarkClusterSequencesLiveLookup(b *testing.B) {
	cs := newClusterSequences(nil)
	for i := range 32 {
		name := fmt.Sprintf("seq_%02d", i)
		st := sequence.State{
			ID:        uint64(i + 1),
			DataType:  "BIGINT",
			Increment: 1,
			MinValue:  1,
			MaxValue:  1 << 60,
			Start:     1,
			Cache:     1,
		}
		cs.adopt(name, st)
	}
	names := make([]string, 32)
	for i := range names {
		names[i] = fmt.Sprintf("seq_%02d", i)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		seq, err := cs.find(b.Context(), names[i&31])
		if err != nil || seq == nil {
			b.Fatalf("seq=%v err=%v", seq, err)
		}
	}
}
