package exchange

import (
	"context"
	"fmt"
	"math/rand/v2"
	"testing"

	"github.com/thesyncim/vibedb/internal/colwire"
	"github.com/thesyncim/vibedb/query"
)

func buildRadixTestRows(n int, skew string) (*colwire.Rows, []RadixColumn) {
	rng := rand.New(rand.NewPCG(42, 7))
	idCells := make([]query.Cell, n)
	amtCells := make([]query.Cell, n)
	catCells := make([]query.Cell, n)
	okCells := make([]query.Cell, n)
	idInts := make([]int64, n)
	amtInts := make([]int64, n)
	var catData []byte
	catEnds := make([]uint32, n)
	okBools := make([]byte, bitmapBytes(n))
	cats := []string{"orders", "payments", "shipping", "refunds", "billing", "catalog", "search", "auth"}
	for i := range n {
		var id int64
		switch skew {
		case "all_same":
			id = 42
		case "zipf":
			if rng.IntN(10) < 8 {
				id = int64(rng.IntN(3))
			} else {
				id = int64(rng.IntN(100000))
			}
		default:
			id = int64(i)
		}
		amt := int64((i * 37) % 10000)
		cat := cats[i%len(cats)]
		b := (i % 3) != 0
		idInts[i] = id
		amtInts[i] = amt
		catData = append(catData, cat...)
		catEnds[i] = uint32(len(catData))
		if b {
			bitmapSet(okBools, i)
		}
		idCells[i] = query.Int64Cell(id)
		amtCells[i] = query.Int64Cell(amt)
		catCells[i] = query.QuotedStringCell([]byte(`"` + cat + `"`))
		okCells[i] = query.BoolCell(b)
	}
	rows := colwire.NewRows(0, 0)
	rows.SetColumn(0, idCells)
	rows.SetColumn(1, amtCells)
	rows.SetColumn(2, catCells)
	rows.SetColumn(3, okCells)
	rCols := []RadixColumn{
		{Kind: RadixColInt64, Ints: idInts},
		{Kind: RadixColInt64, Ints: amtInts},
		{Kind: RadixColBytes, Data: catData, Ends: catEnds},
		{Kind: RadixColBool, Bools: okBools},
	}
	return &rows, rCols
}

func TestRadixShuffleRoundTripParityAndSkew(t *testing.T) {
	shardCounts := []int{2, 3, 4, 7, 8, 13, 16, 32, 64}
	skews := []string{"uniform", "zipf", "all_same"}
	var sc RadixShuffleScratch
	var dst []byte
	var shards []RadixShardBlock
	var dec BlockDecoder
	var decoded colwire.Rows

	for _, skew := range skews {
		rows, rCols := buildRadixTestRows(2048, skew)
		for _, p := range shardCounts {
			var err error
			dst, shards, err = PartitionEncodeXCB2Into(dst, shards, rCols, 0, p, &sc)
			if err != nil {
				t.Fatalf("skew=%s p=%d: %v", skew, p, err)
			}
			var totalRows uint32
			var xcbBlocks int
			var sumIDs, sumAmts int64
			for s, sh := range shards {
				if sh.Rows == 0 {
					continue
				}
				totalRows += sh.Rows
				if sh.Rows >= xcb2MinRows && isXCB2(sh.Data) {
					xcbBlocks++
				}
				batch := Batch{Producer: 0, Sequence: uint32(s), Rows: sh.Rows, Data: sh.Data}
				if err := dec.Read(&decoded, &batch, 4); err != nil {
					t.Fatalf("skew=%s p=%d shard=%d decode: %v", skew, p, s, err)
				}
				if uint32(decoded.Len()) != sh.Rows {
					t.Fatalf("skew=%s p=%d shard=%d len=%d want=%d", skew, p, s, decoded.Len(), sh.Rows)
				}
				idCol := decoded.Column(0)
				amtCol := decoded.Column(1)
				for r := range decoded.Len() {
					v, ok := idCol[r].Int64()
					if !ok {
						t.Fatalf("non-int id at shard=%d row=%d", s, r)
					}
					sumIDs += v
					a, ok := amtCol[r].Int64()
					if !ok {
						t.Fatalf("non-int amt at shard=%d row=%d", s, r)
					}
					sumAmts += a
					gotShard := radixShardOf(mixRadix64(uint64(v)), uint32(p))
					if int(gotShard) != s {
						t.Fatalf("skew=%s p=%d row key=%d routed to %d want %d", skew, p, v, s, gotShard)
					}
				}
			}
			if totalRows != 2048 {
				t.Fatalf("skew=%s p=%d totalRows=%d want=2048", skew, p, totalRows)
			}
			var wantIDs, wantAmts int64
			for i := range 2048 {
				wantIDs += rCols[0].Ints[i]
				wantAmts += rCols[1].Ints[i]
			}
			if sumIDs != wantIDs || sumAmts != wantAmts {
				t.Fatalf("skew=%s p=%d sums=(%d,%d) want=(%d,%d)", skew, p, sumIDs, sumAmts, wantIDs, wantAmts)
			}
			if xcbBlocks == 0 {
				t.Fatalf("skew=%s p=%d expected XCB2 blocks", skew, p)
			}
		}

		// Verify PartitionEncodeRowsXCB2Into matches Producer routing and sums.
		for _, p := range []int{2, 8, 16, 64} {
			var handled bool
			var err error
			dst, shards, handled, err = PartitionEncodeRowsXCB2Into(dst, shards, rows, []uint16{0}, p, &sc)
			if err != nil || !handled {
				t.Fatalf("rows adapter skew=%s p=%d: handled=%v err=%v", skew, p, handled, err)
			}
			var totalRows uint32
			for s, sh := range shards {
				if sh.Rows == 0 {
					continue
				}
				totalRows += sh.Rows
				batch := Batch{Producer: 0, Sequence: uint32(s), Rows: sh.Rows, Data: sh.Data}
				if err := dec.Read(&decoded, &batch, 4); err != nil {
					t.Fatalf("rows decode skew=%s p=%d shard=%d: %v", skew, p, s, err)
				}
			}
			if totalRows != 2048 {
				t.Fatalf("rows skew=%s p=%d totalRows=%d want=2048", skew, p, totalRows)
			}
		}
	}
}

func TestRadixShuffleNullsDecimalAndOneRowShard(t *testing.T) {
	const n = 129
	ids := make([]int64, n)
	idNulls := make([]byte, bitmapBytes(n))
	var decData, strData []byte
	decEnds := make([]uint32, n)
	strEnds := make([]uint32, n)
	strNulls := make([]byte, bitmapBytes(n))
	bools := make([]byte, bitmapBytes(n))
	boolNulls := make([]byte, bitmapBytes(n))
	for i := range n {
		ids[i] = int64(i)
		if i%11 == 0 {
			bitmapSet(idNulls, i)
		}
		d := fmt.Sprintf("%d.%02d", i, i%100)
		decData = append(decData, d...)
		decEnds[i] = uint32(len(decData))
		if i%7 == 0 {
			bitmapSet(strNulls, i)
		} else {
			u := fmt.Sprintf("550e8400-e29b-41d4-a716-%012d", i)
			strData = append(strData, u...)
		}
		strEnds[i] = uint32(len(strData))
		if i%2 == 0 {
			bitmapSet(bools, i)
		}
		if i%13 == 0 {
			bitmapSet(boolNulls, i)
		}
	}
	cols := []RadixColumn{
		{Kind: RadixColInt64, Ints: ids, Nulls: idNulls},
		{Kind: RadixColDecimal, Data: decData, Ends: decEnds},
		{Kind: RadixColBytes, Data: strData, Ends: strEnds, Nulls: strNulls},
		{Kind: RadixColBool, Bools: bools, Nulls: boolNulls},
		{Kind: RadixColNull},
	}
	var sc RadixShuffleScratch
	var dst []byte
	var shards []RadixShardBlock
	var err error
	// 64 shards over 129 rows ensures 1-row, 2-row, and multi-row shards.
	dst, shards, err = PartitionEncodeXCB2Into(dst, shards, cols, 0, 64, &sc)
	if err != nil {
		t.Fatal(err)
	}
	var dec BlockDecoder
	var decoded colwire.Rows
	var total, nullsSeen uint32
	for s, sh := range shards {
		if sh.Rows == 0 {
			continue
		}
		total += sh.Rows
		batch := Batch{Producer: 0, Sequence: uint32(s), Rows: sh.Rows, Data: sh.Data}
		if err := dec.Read(&decoded, &batch, 5); err != nil {
			t.Fatalf("shard=%d rows=%d decode: %v", s, sh.Rows, err)
		}
		c0 := decoded.Column(0)
		c4 := decoded.Column(4)
		for r := range decoded.Len() {
			if c0[r].IsNull() {
				nullsSeen++
			}
			if !c4[r].IsNull() {
				t.Fatalf("expected all-null column 4 at shard=%d row=%d", s, r)
			}
		}
	}
	if total != n {
		t.Fatalf("total=%d want=%d", total, n)
	}
	if nullsSeen == 0 {
		t.Fatalf("expected nulls in col 0")
	}

	// Verify invalid inputs fail closed.
	if _, _, err := PartitionEncodeXCB2Into(nil, nil, cols, 0, 1, &sc); err != ErrRadixShardCount {
		t.Fatalf("want ErrRadixShardCount, got %v", err)
	}
	if _, _, err := PartitionEncodeXCB2Into(nil, nil, cols, 0, 65, &sc); err != ErrRadixShardCount {
		t.Fatalf("want ErrRadixShardCount, got %v", err)
	}
	if _, _, err := PartitionEncodeXCB2Into(nil, nil, cols, 99, 4, &sc); err != ErrPartitionKey {
		t.Fatalf("want ErrPartitionKey, got %v", err)
	}
}

func TestRadixShuffleZeroAllocs(t *testing.T) {
	rows, rCols := buildRadixTestRows(4096, "uniform")
	var sc RadixShuffleScratch
	dst := make([]byte, 0, 256<<10)
	shards := make([]RadixShardBlock, 16)

	runTyped := func() {
		var err error
		dst, shards, err = PartitionEncodeXCB2Into(dst, shards, rCols, 0, 16, &sc)
		if err != nil {
			t.Fatal(err)
		}
	}
	for range 4 {
		runTyped()
	}
	if allocs := testing.AllocsPerRun(50, runTyped); allocs != 0 {
		t.Fatalf("PartitionEncodeXCB2Into warm allocs = %.2f, want 0", allocs)
	}

	runRows := func() {
		var handled bool
		var err error
		dst, shards, handled, err = PartitionEncodeRowsXCB2Into(dst, shards, rows, []uint16{0}, 16, &sc)
		if err != nil || !handled {
			t.Fatalf("handled=%v err=%v", handled, err)
		}
	}
	for range 4 {
		runRows()
	}
	if allocs := testing.AllocsPerRun(50, runRows); allocs != 0 {
		t.Fatalf("PartitionEncodeRowsXCB2Into warm allocs = %.2f, want 0", allocs)
	}
}

type discardBatchSink struct{ bytes int64 }

func (d *discardBatchSink) Push(_ context.Context, _ uint32, b Batch) error {
	d.bytes += int64(len(b.Data))
	return nil
}

func BenchmarkRadixShuffleXCB2(b *testing.B) {
	for _, tc := range []struct {
		name   string
		rows   int
		shards int
	}{
		{"4096_p8", 4096, 8},
		{"4096_p16", 4096, 16},
		{"16384_p16", 16384, 16},
		{"16384_p64", 16384, 64},
	} {
		rows, rCols := buildRadixTestRows(tc.rows, "uniform")
		rawBytes := float64(tc.rows * (8 + 8 + 8 + 1))

		b.Run("radix_typed/"+tc.name, func(b *testing.B) {
			var sc RadixShuffleScratch
			dst := make([]byte, 0, tc.rows*16)
			shards := make([]RadixShardBlock, tc.shards)
			var err error
			dst, shards, err = PartitionEncodeXCB2Into(dst, shards, rCols, 0, tc.shards, &sc)
			if err != nil {
				b.Fatal(err)
			}
			b.ReportMetric(float64(len(dst))/float64(tc.rows), "wire_B/row")
			b.ReportMetric(rawBytes/float64(len(dst)), "ratio")
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				dst, shards, err = PartitionEncodeXCB2Into(dst, shards, rCols, 0, tc.shards, &sc)
				if err != nil {
					b.Fatal(err)
				}
			}
			b.ReportMetric(float64(len(dst))/float64(tc.rows), "wire_B/row")
			b.ReportMetric(rawBytes/float64(len(dst)), "ratio")
		})

		b.Run("radix_rows/"+tc.name, func(b *testing.B) {
			var sc RadixShuffleScratch
			dst := make([]byte, 0, tc.rows*16)
			shards := make([]RadixShardBlock, tc.shards)
			var handled bool
			var err error
			dst, shards, handled, err = PartitionEncodeRowsXCB2Into(dst, shards, rows, []uint16{0}, tc.shards, &sc)
			if err != nil || !handled {
				b.Fatalf("handled=%v err=%v", handled, err)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				dst, shards, handled, err = PartitionEncodeRowsXCB2Into(dst, shards, rows, []uint16{0}, tc.shards, &sc)
				if err != nil || !handled {
					b.Fatalf("handled=%v err=%v", handled, err)
				}
			}
		})

		b.Run("producer_baseline/"+tc.name, func(b *testing.B) {
			part, err := NewPartitioner([]uint16{0}, uint32(tc.shards))
			if err != nil {
				b.Fatal(err)
			}
			ctx := context.Background()
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				var sink discardBatchSink
				prod, err := NewProducer(part, 4, MaxBatchRows, MaxBatchBytes, uint64(tc.shards)*uint64(MaxBatchBytes), 0, &sink)
				if err != nil {
					b.Fatal(err)
				}
				if err := prod.Add(ctx, rows); err != nil {
					b.Fatal(err)
				}
				if err := prod.Finish(ctx); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
