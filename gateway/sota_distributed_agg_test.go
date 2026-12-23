package gateway

import (
	"bytes"
	"math"
	"math/rand/v2"
	"testing"

	"github.com/thesyncim/vibedb/internal/colwire"
	"github.com/thesyncim/vibedb/internal/exchange"
	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/query"
)

func makeAggTestShards(shards, rowsPerShard, numGroups int, seed uint64, withNulls bool) []colwire.Rows {
	rng := rand.New(rand.NewPCG(seed, seed^0x9e3779b97f4a7c15))
	out := make([]colwire.Rows, shards)
	for s := range shards {
		g := make([]query.Cell, rowsPerShard)
		v := make([]query.Cell, rowsPerShard)
		w := make([]query.Cell, rowsPerShard)
		for r := range rowsPerShard {
			if withNulls && rng.IntN(17) == 0 {
				g[r] = query.NullCell()
			} else {
				g[r] = query.Int64Cell(int64(rng.IntN(numGroups)))
			}
			if withNulls && rng.IntN(11) == 0 {
				v[r] = query.NullCell()
			} else {
				v[r] = query.Int64Cell(int64(rng.IntN(1000) - 250))
			}
			w[r] = query.Int64Cell(int64(s*10 + rng.IntN(50)))
		}
		var rows colwire.Rows
		rows.SetColumn(0, g)
		rows.SetColumn(1, v)
		rows.SetColumn(2, w)
		out[s] = rows
	}
	return out
}

func concatAllShardRows(shards []colwire.Rows) colwire.Rows {
	var all colwire.Rows
	width := 0
	for i := range shards {
		if shards[i].Len() > 0 {
			width = shards[i].Columns()
			break
		}
	}
	if width == 0 {
		return all
	}
	cols := make([][]query.Cell, width)
	for i := range shards {
		for c := range width {
			cols[c] = append(cols[c], shards[i].Column(c)...)
		}
	}
	for c := range width {
		all.SetColumn(c, cols[c])
	}
	return all
}

func cellKeyStr(c query.Cell) string {
	var buf [64]byte
	return string(c.AppendJSON(buf[:0]))
}

func rowsToGroupMap(rows *colwire.Rows, numKeys int) map[string][]query.Cell {
	m := make(map[string][]query.Cell, rows.Len())
	width := rows.Columns()
	for r := range rows.Len() {
		var key bytes.Buffer
		for k := range numKeys {
			if k > 0 {
				key.WriteByte('|')
			}
			key.WriteString(cellKeyStr(rows.Column(k)[r]))
		}
		vals := make([]query.Cell, width-numKeys)
		for c := numKeys; c < width; c++ {
			vals[c-numKeys] = rows.Column(c)[r]
		}
		m[key.String()] = vals
	}
	return m
}

func assertCellsApproxEqual(t *testing.T, label string, got, want query.Cell) {
	t.Helper()
	if got.IsNull() != want.IsNull() {
		t.Fatalf("%s null mismatch: got=%s want=%s", label, cellKeyStr(got), cellKeyStr(want))
	}
	if got.IsNull() {
		return
	}
	if gi, gok := got.Int64(); gok {
		if wi, wok := want.Int64(); wok {
			if gi != wi {
				t.Fatalf("%s int64 mismatch: got=%d want=%d", label, gi, wi)
			}
			return
		}
	}
	gf, gok := cellAsFloat64(&got)
	wf, wok := cellAsFloat64(&want)
	if gok && wok {
		diff := math.Abs(gf - wf)
		tol := 1e-9 * max(1.0, math.Abs(wf))
		if diff > tol {
			t.Fatalf("%s float64 mismatch: got=%g want=%g (diff=%g)", label, gf, wf, diff)
		}
		return
	}
	if cellKeyStr(got) != cellKeyStr(want) {
		t.Fatalf("%s mismatch: got=%s want=%s", label, cellKeyStr(got), cellKeyStr(want))
	}
}

func TestDistributedPartialAggParityMatrix(t *testing.T) {
	spec := PartialAggSpec{
		GroupKeyCols: []int{0},
		Aggs: []PartialAggField{
			{Op: PartialAggCount, InputCol: -1},
			{Op: PartialAggCount, InputCol: 1},
			{Op: PartialAggSum, InputCol: 1},
			{Op: PartialAggMin, InputCol: 1},
			{Op: PartialAggMax, InputCol: 1},
			{Op: PartialAggAvg, InputCol: 1},
		},
	}

	for _, nShards := range []int{1, 2, 3, 4, 8, 16} {
		shards := makeAggTestShards(nShards, 256, 24, uint64(nShards*97+13), true)
		if nShards >= 3 {
			shards[nShards/2].Reset(0) // exercise empty shard handling
		}

		// Ground truth: gather all raw rows and aggregate in one shot.
		rawAll := concatAllShardRows(shards)
		var gtTable PartialAggTable
		if err := gtTable.Reset(spec, false); err != nil {
			t.Fatal(err)
		}
		if err := gtTable.AddRawRows(&rawAll); err != nil {
			t.Fatal(err)
		}
		var gtRows colwire.Rows
		if err := gtTable.FinishInto(&gtRows); err != nil {
			t.Fatal(err)
		}

		// Stage 1: shard-local partial aggregate + XCB2/CSB2 block encode.
		batches := make([]exchange.Batch, nShards)
		var shardSc PartialAggScratch
		var partialRows colwire.Rows
		sawXCB2 := false
		for s := range nShards {
			if err := ShardPartialAggregate(&partialRows, &shards[s], spec, &shardSc); err != nil {
				t.Fatalf("shards=%d s=%d ShardPartialAggregate: %v", nShards, s, err)
			}
			b, err := EncodePartialAggBlock(nil, &partialRows, uint16(s), exchange.MaxBatchBytes)
			if err != nil {
				t.Fatalf("shards=%d s=%d EncodePartialAggBlock: %v", nShards, s, err)
			}
			if partialRows.Len() >= 2 && len(b.Data) >= 4 && string(b.Data[:4]) == "XCB2" {
				sawXCB2 = true
			}
			batches[s] = b
		}
		if !sawXCB2 {
			t.Fatalf("shards=%d expected at least one XCB2-encoded partial block", nShards)
		}

		// Stage 2: coordinator XCB2 decode + flat noscan combiner.
		var comb PartialAggCombiner
		var dec exchange.BlockDecoder
		var gotRows colwire.Rows
		var decTmp colwire.Rows
		if _, err := ExecuteDistributedPartialAgg(&gotRows, batches, spec, &comb, &dec, &decTmp); err != nil {
			t.Fatalf("shards=%d ExecuteDistributedPartialAgg: %v", nShards, err)
		}

		gotMap := rowsToGroupMap(&gotRows, 1)
		wantMap := rowsToGroupMap(&gtRows, 1)
		if len(gotMap) != len(wantMap) {
			t.Fatalf("shards=%d group count got=%d want=%d", nShards, len(gotMap), len(wantMap))
		}
		for k, wantVals := range wantMap {
			gotVals, ok := gotMap[k]
			if !ok {
				t.Fatalf("shards=%d missing group %q", nShards, k)
			}
			for i := range wantVals {
				assertCellsApproxEqual(t, k, gotVals[i], wantVals[i])
			}
		}
	}
}

func TestDistributedPartialAggCompositeStringKeysAndOverflow(t *testing.T) {
	// Composite (string, int64) key with int64 MIN/MAX/SUM/COUNT/AVG and NULLs.
	s0 := func() colwire.Rows {
		var r colwire.Rows
		r.SetColumn(0, []query.Cell{
			query.QuotedStringCell([]byte(`"us"`)),
			query.QuotedStringCell([]byte(`"eu"`)),
			query.QuotedStringCell([]byte(`"us"`)),
			query.QuotedStringCell([]byte(`"ap"`)),
		})
		r.SetColumn(1, []query.Cell{query.Int64Cell(1), query.Int64Cell(2), query.Int64Cell(1), query.NullCell()})
		r.SetColumn(2, []query.Cell{query.Int64Cell(math.MaxInt64 - 5), query.Int64Cell(10), query.Int64Cell(10), query.NullCell()})
		return r
	}()
	s1 := func() colwire.Rows {
		var r colwire.Rows
		r.SetColumn(0, []query.Cell{
			query.QuotedStringCell([]byte(`"us"`)),
			query.QuotedStringCell([]byte(`"eu"`)),
			query.QuotedStringCell([]byte(`"ap"`)),
		})
		r.SetColumn(1, []query.Cell{query.Int64Cell(1), query.Int64Cell(2), query.NullCell()})
		r.SetColumn(2, []query.Cell{query.Int64Cell(100), query.Int64Cell(-5), query.Int64Cell(7)})
		return r
	}()

	spec := PartialAggSpec{
		GroupKeyCols: []int{0, 1},
		Aggs: []PartialAggField{
			{Op: PartialAggCount, InputCol: -1},
			{Op: PartialAggCount, InputCol: 2},
			{Op: PartialAggSum, InputCol: 2},
			{Op: PartialAggMin, InputCol: 2},
			{Op: PartialAggMax, InputCol: 2},
			{Op: PartialAggAvg, InputCol: 2},
		},
	}

	var sc PartialAggScratch
	var p0, p1 colwire.Rows
	if err := ShardPartialAggregate(&p0, &s0, spec, &sc); err != nil {
		t.Fatal(err)
	}
	b0, err := EncodePartialAggBlock(nil, &p0, 0, exchange.MaxBatchBytes)
	if err != nil {
		t.Fatal(err)
	}
	if err := ShardPartialAggregate(&p1, &s1, spec, &sc); err != nil {
		t.Fatal(err)
	}
	b1, err := EncodePartialAggBlock(nil, &p1, 1, exchange.MaxBatchBytes)
	if err != nil {
		t.Fatal(err)
	}

	var comb PartialAggCombiner
	var dec exchange.BlockDecoder
	var got colwire.Rows
	if _, err := ExecuteDistributedPartialAgg(&got, []exchange.Batch{b0, b1}, spec, &comb, &dec, nil); err != nil {
		t.Fatal(err)
	}
	m := rowsToGroupMap(&got, 2)
	us := m[`"us"|1`]
	if us == nil {
		t.Fatalf("missing group us|1 in %v", m)
	}
	// COUNT(*)=3, COUNT(col)=3, SUM=(MaxInt64-5)+10+100 = 9223372036854775912
	if got := cellKeyStr(us[0]); got != "3" {
		t.Fatalf("us COUNT(*)=%s want 3", got)
	}
	if got := cellKeyStr(us[2]); got != "9223372036854775912" {
		t.Fatalf("us SUM=%s want 9223372036854775912", got)
	}
	ap := m[`"ap"|null`]
	if ap == nil {
		t.Fatalf("missing group ap|null")
	}
	if got := cellKeyStr(ap[0]); got != "2" {
		t.Fatalf("ap COUNT(*)=%s want 2", got)
	}
	if got := cellKeyStr(ap[1]); got != "1" {
		t.Fatalf("ap COUNT(col)=%s want 1", got)
	}
	if got := cellKeyStr(ap[2]); got != "7" {
		t.Fatalf("ap SUM=%s want 7", got)
	}
}

func TestDistributedPartialAggUngroupedEmpty(t *testing.T) {
	spec := PartialAggSpec{
		Aggs: []PartialAggField{
			{Op: PartialAggCount, InputCol: -1},
			{Op: PartialAggSum, InputCol: 0},
			{Op: PartialAggAvg, InputCol: 0},
		},
	}
	var comb PartialAggCombiner
	var dec exchange.BlockDecoder
	var got colwire.Rows
	if _, err := ExecuteDistributedPartialAgg(&got, nil, spec, &comb, &dec, nil); err != nil {
		t.Fatal(err)
	}
	if got.Len() != 1 {
		t.Fatalf("empty ungrouped len=%d want 1", got.Len())
	}
	if v, ok := got.Column(0)[0].Int64(); !ok || v != 0 {
		t.Fatalf("COUNT(*)=%v want 0", got.Column(0)[0])
	}
	if !got.Column(1)[0].IsNull() || !got.Column(2)[0].IsNull() {
		t.Fatalf("expected NULL for SUM/AVG over empty input")
	}
}

func TestDistributedPartialAggWarmZeroAllocs(t *testing.T) {
	spec := PartialAggSpec{
		GroupKeyCols: []int{0},
		Aggs: []PartialAggField{
			{Op: PartialAggCount, InputCol: -1},
			{Op: PartialAggSum, InputCol: 1},
			{Op: PartialAggMin, InputCol: 1},
			{Op: PartialAggMax, InputCol: 1},
			{Op: PartialAggAvg, InputCol: 1},
		},
	}
	shards := makeAggTestShards(16, 1024, 32, 7777, false)
	batches := make([]exchange.Batch, len(shards))
	var sc PartialAggScratch
	var pRows colwire.Rows
	var encBufs [16][]byte
	for i := range shards {
		if err := ShardPartialAggregate(&pRows, &shards[i], spec, &sc); err != nil {
			t.Fatal(err)
		}
		b, err := EncodePartialAggBlock(encBufs[i], &pRows, uint16(i), exchange.MaxBatchBytes)
		if err != nil {
			t.Fatal(err)
		}
		encBufs[i] = b.Data
		batches[i] = b
	}

	var comb PartialAggCombiner
	var dec exchange.BlockDecoder
	var out, tmp colwire.Rows
	// Warmup.
	if err := ShardPartialAggregate(&pRows, &shards[0], spec, &sc); err != nil {
		t.Fatal(err)
	}
	if _, err := EncodePartialAggBlock(encBufs[0], &pRows, 0, exchange.MaxBatchBytes); err != nil {
		t.Fatal(err)
	}
	if _, err := ExecuteDistributedPartialAgg(&out, batches, spec, &comb, &dec, &tmp); err != nil {
		t.Fatal(err)
	}

	s1Allocs := testing.AllocsPerRun(100, func() {
		if err := ShardPartialAggregate(&pRows, &shards[0], spec, &sc); err != nil {
			t.Fatal(err)
		}
	})
	if s1Allocs != 0 {
		t.Fatalf("ShardPartialAggregate warm allocs=%v, want 0", s1Allocs)
	}
	if !raceDetectorEnabled {
		encAllocs := testing.AllocsPerRun(100, func() {
			if _, err := EncodePartialAggBlock(encBufs[0], &pRows, 0, exchange.MaxBatchBytes); err != nil {
				t.Fatal(err)
			}
		})
		if encAllocs != 0 {
			t.Fatalf("EncodePartialAggBlock warm allocs=%v, want 0", encAllocs)
		}
		s2Allocs := testing.AllocsPerRun(100, func() {
			if _, err := ExecuteDistributedPartialAgg(&out, batches, spec, &comb, &dec, &tmp); err != nil {
				t.Fatal(err)
			}
		})
		if s2Allocs != 0 {
			t.Fatalf("ExecuteDistributedPartialAgg warm allocs=%v, want 0", s2Allocs)
		}
	}
}

func BenchmarkDistributedPartialAgg16Shards(b *testing.B) {
	const (
		nShards      = 16
		rowsPerShard = 4096
		numGroups    = 32
	)
	spec := PartialAggSpec{
		GroupKeyCols: []int{0},
		Aggs: []PartialAggField{
			{Op: PartialAggCount, InputCol: -1},
			{Op: PartialAggSum, InputCol: 1},
			{Op: PartialAggMin, InputCol: 1},
			{Op: PartialAggMax, InputCol: 1},
			{Op: PartialAggAvg, InputCol: 1},
		},
	}
	shards := makeAggTestShards(nShards, rowsPerShard, numGroups, 20261223, false)

	// Measure raw row gather wire bytes (encoded with XCB2 for apples-to-apples comparison).
	var rawWireBytes int64
	var rawBatches [nShards]exchange.Batch
	var rawEncBuf [nShards][]byte
	for i := range shards {
		bt, err := EncodePartialAggBlock(rawEncBuf[i], &shards[i], uint16(i), exchange.MaxBatchBytes)
		if err != nil {
			b.Fatal(err)
		}
		rawEncBuf[i] = bt.Data
		rawBatches[i] = bt
		rawWireBytes += int64(len(bt.Data))
	}

	// Stage 1: partial XCB2 blocks.
	var sc PartialAggScratch
	var pRows colwire.Rows
	var partialBatches [nShards]exchange.Batch
	var partialEncBuf [nShards][]byte
	var partialWireBytes int64
	for i := range shards {
		if err := ShardPartialAggregate(&pRows, &shards[i], spec, &sc); err != nil {
			b.Fatal(err)
		}
		bt, err := EncodePartialAggBlock(partialEncBuf[i], &pRows, uint16(i), exchange.MaxBatchBytes)
		if err != nil {
			b.Fatal(err)
		}
		partialEncBuf[i] = bt.Data
		partialBatches[i] = bt
		partialWireBytes += int64(len(bt.Data))
	}

	b.Run("raw_gather_XCB2_decode_and_agg", func(b *testing.B) {
		var dec exchange.BlockDecoder
		var tmp, out colwire.Rows
		var agg PartialAggTable
		agg.Reserve(numGroups)
		b.ReportAllocs()
		for b.Loop() {
			if err := agg.Reset(spec, false); err != nil {
				b.Fatal(err)
			}
			for i := range rawBatches {
				if err := dec.Read(&tmp, &rawBatches[i], 3); err != nil {
					b.Fatal(err)
				}
				if err := agg.AddRawRows(&tmp); err != nil {
					b.Fatal(err)
				}
			}
			if err := agg.FinishInto(&out); err != nil {
				b.Fatal(err)
			}
		}
		b.ReportMetric(float64(rawWireBytes), "wire_B")
	})

	b.Run("partial_final_XCB2_noscan_combiner", func(b *testing.B) {
		var dec exchange.BlockDecoder
		var tmp, out colwire.Rows
		var comb PartialAggCombiner
		comb.Reserve(numGroups)
		b.ReportAllocs()
		for b.Loop() {
			if _, err := ExecuteDistributedPartialAgg(&out, partialBatches[:], spec, &comb, &dec, &tmp); err != nil {
				b.Fatal(err)
			}
		}
		b.ReportMetric(float64(partialWireBytes), "wire_B")
		b.ReportMetric(float64(rawWireBytes)/float64(partialWireBytes), "wire_x")
	})

	// Stage 1: zero-transcode VZT1 partial frames (direct SoA -> wire -> SoA combiner).
	var vztBatches [nShards]exchange.Batch
	var vztEncBuf [nShards][]byte
	var vztWireBytes int64
	for i := range shards {
		bt, used, err := ShardPartialAggregateVZT1Into(vztEncBuf[i], &shards[i], spec, uint16(i), &sc, nil)
		if err != nil || !used {
			b.Fatalf("ShardPartialAggregateVZT1Into: used=%v err=%v", used, err)
		}
		vztEncBuf[i] = bt.Data
		vztBatches[i] = bt
		vztWireBytes += int64(len(bt.Data))
	}

	b.Run("partial_final_VZT1_zero_transcode", func(b *testing.B) {
		var dec exchange.BlockDecoder
		var tmp, out colwire.Rows
		var comb PartialAggCombiner
		comb.Reserve(numGroups)
		b.ReportAllocs()
		b.SetBytes(vztWireBytes)
		for b.Loop() {
			if _, err := ExecuteDistributedPartialAgg(&out, vztBatches[:], spec, &comb, &dec, &tmp); err != nil {
				b.Fatal(err)
			}
		}
		el := b.Elapsed().Seconds()
		totOps := float64(b.N)
		totRows := totOps * float64(nShards*rowsPerShard)
		b.ReportMetric(el*1e9/totRows, "ns/row")
		b.ReportMetric(float64(vztWireBytes)/float64(nShards*rowsPerShard), "wire_B/row")
		b.ReportMetric((totOps*float64(vztWireBytes))/el/(1<<30), "GB/s")
		b.ReportMetric(float64(vztWireBytes), "wire_B")
		b.ReportMetric(float64(rawWireBytes)/float64(vztWireBytes), "wire_x")
	})
}

func TestDistributedPartialAggVZT1ParityAndPushdown(t *testing.T) {
	spec := PartialAggSpec{
		GroupKeyCols: []int{0},
		Aggs: []PartialAggField{
			{Op: PartialAggCount, InputCol: -1},
			{Op: PartialAggCount, InputCol: 1},
			{Op: PartialAggSum, InputCol: 1},
			{Op: PartialAggMin, InputCol: 1},
			{Op: PartialAggMax, InputCol: 1},
			{Op: PartialAggAvg, InputCol: 1},
		},
	}
	const nShards = 8
	shards := makeAggTestShards(nShards, 512, 64, 20261224, true)
	shards[3].Reset(0) // empty shard

	// Ground truth via existing XCB2 path.
	var sc PartialAggScratch
	var pRows, gtRows, vztRows colwire.Rows
	xcbBatches := make([]exchange.Batch, nShards)
	vztBatches := make([]exchange.Batch, nShards)
	var encBufs [nShards][]byte

	for s := range nShards {
		if err := ShardPartialAggregate(&pRows, &shards[s], spec, &sc); err != nil {
			t.Fatal(err)
		}
		xb, err := EncodePartialAggBlock(nil, &pRows, uint16(s), exchange.MaxBatchBytes)
		if err != nil {
			t.Fatal(err)
		}
		xcbBatches[s] = xb

		// Attach DBL1 bloom & BWV1 pushdown metadata on shard 0 to verify end-to-end preservation.
		var opts *VZT1PushdownOpts
		if s == 0 && pRows.Len() > 0 {
			keys := make([]int64, sc.numGroups)
			copy(keys, sc.keyI64[:sc.numGroups])
			bwv1, err := storeio.EncodeBWV1Int64(nil, keys)
			if err != nil {
				t.Fatal(err)
			}
			opts = &VZT1PushdownOpts{
				Bloom:       bytes.Repeat([]byte{0xAA, 0x55}, 16),
				BloomK:      4,
				BloomBlocks: 1,
				BWV1:        bwv1,
				Final:       true,
			}
		}
		vb, used, err := ShardPartialAggregateVZT1Into(encBufs[s], &shards[s], spec, uint16(s), &sc, opts)
		if err != nil || !used {
			t.Fatalf("shard %d VZT1 encode: used=%v err=%v", s, used, err)
		}
		encBufs[s] = vb.Data
		vztBatches[s] = vb
	}

	var comb PartialAggCombiner
	var dec exchange.BlockDecoder
	if _, err := ExecuteDistributedPartialAgg(&gtRows, xcbBatches, spec, &comb, &dec, nil); err != nil {
		t.Fatal(err)
	}
	// Mix VZT1 + XCB2 in one call to prove backward compatibility.
	mixed := append([]exchange.Batch(nil), vztBatches...)
	mixed[2] = xcbBatches[2]
	if _, err := ExecuteDistributedPartialAgg(&vztRows, mixed, spec, &comb, &dec, nil); err != nil {
		t.Fatalf("mixed ExecuteDistributedPartialAgg: %v", err)
	}

	gotMap := rowsToGroupMap(&vztRows, 1)
	wantMap := rowsToGroupMap(&gtRows, 1)
	if len(gotMap) != len(wantMap) {
		t.Fatalf("group count got=%d want=%d", len(gotMap), len(wantMap))
	}
	for k, wantVals := range wantMap {
		gotVals, ok := gotMap[k]
		if !ok {
			t.Fatalf("missing group %q", k)
		}
		for i := range wantVals {
			assertCellsApproxEqual(t, k, gotVals[i], wantVals[i])
		}
	}

	// Corrupt CRC32C inside VZT1 partial batch must fail closed.
	corrupt := append([]byte(nil), vztBatches[0].Data...)
	corrupt[len(corrupt)-1] ^= 0xFF
	badBatches := []exchange.Batch{{Producer: 0, Rows: vztBatches[0].Rows, Data: corrupt, Final: true}}
	if _, err := ExecuteDistributedPartialAgg(&vztRows, badBatches, spec, &comb, &dec, nil); err == nil {
		t.Fatal("expected error for corrupt VZT1 partial batch CRC32C")
	}

	// Composite string key falls back cleanly with usedVZT1=false.
	var comp colwire.Rows
	comp.SetColumn(0, []query.Cell{query.QuotedStringCell([]byte(`"us"`))})
	comp.SetColumn(1, []query.Cell{query.Int64Cell(42)})
	compSpec := PartialAggSpec{GroupKeyCols: []int{0}, Aggs: []PartialAggField{{Op: PartialAggSum, InputCol: 1}}}
	if _, used, err := ShardPartialAggregateVZT1Into(nil, &comp, compSpec, 0, &sc, nil); err != nil || used {
		t.Fatalf("expected clean fallback for string key: used=%v err=%v", used, err)
	}
}

func TestDistributedPartialAggVZT1ZeroAllocsWarm(t *testing.T) {
	spec := PartialAggSpec{
		GroupKeyCols: []int{0},
		Aggs: []PartialAggField{
			{Op: PartialAggCount, InputCol: -1},
			{Op: PartialAggSum, InputCol: 1},
			{Op: PartialAggMin, InputCol: 1},
			{Op: PartialAggMax, InputCol: 1},
			{Op: PartialAggAvg, InputCol: 1},
		},
	}
	shards := makeAggTestShards(16, 1024, 64, 9911, false)
	var sc PartialAggScratch
	var encBufs [16][]byte
	batches := make([]exchange.Batch, 16)
	for i := range shards {
		bt, used, err := ShardPartialAggregateVZT1Into(encBufs[i], &shards[i], spec, uint16(i), &sc, nil)
		if err != nil || !used {
			t.Fatalf("ShardPartialAggregateVZT1Into: used=%v err=%v", used, err)
		}
		encBufs[i] = bt.Data
		batches[i] = bt
	}
	var comb PartialAggCombiner
	var dec exchange.BlockDecoder
	var out, tmp colwire.Rows
	comb.Reserve(64)
	if _, err := ExecuteDistributedPartialAgg(&out, batches, spec, &comb, &dec, &tmp); err != nil {
		t.Fatal(err)
	}
	if !raceDetectorEnabled {
		encAllocs := testing.AllocsPerRun(100, func() {
			bt, used, err := ShardPartialAggregateVZT1Into(encBufs[0], &shards[0], spec, 0, &sc, nil)
			if err != nil || !used {
				t.Fatal(err)
			}
			encBufs[0] = bt.Data
		})
		if encAllocs != 0 {
			t.Fatalf("ShardPartialAggregateVZT1Into warm allocs=%.2f, want 0", encAllocs)
		}
		execAllocs := testing.AllocsPerRun(100, func() {
			if _, err := ExecuteDistributedPartialAgg(&out, batches, spec, &comb, &dec, &tmp); err != nil {
				t.Fatal(err)
			}
		})
		if execAllocs != 0 {
			t.Fatalf("ExecuteDistributedPartialAgg (VZT1) warm allocs=%.2f, want 0", execAllocs)
		}
	}
}

func BenchmarkDistributedPartialAggHighNDVVZT1VsXCB2(b *testing.B) {
	const (
		nShards      = 16
		rowsPerShard = 4096
		numGroups    = 1024
	)
	spec := PartialAggSpec{
		GroupKeyCols: []int{0},
		Aggs: []PartialAggField{
			{Op: PartialAggCount, InputCol: -1},
			{Op: PartialAggSum, InputCol: 1},
			{Op: PartialAggMin, InputCol: 1},
			{Op: PartialAggMax, InputCol: 1},
			{Op: PartialAggAvg, InputCol: 1},
		},
	}
	shards := makeAggTestShards(nShards, rowsPerShard, numGroups, 20261225, false)
	var sc PartialAggScratch
	var pRows colwire.Rows
	var xcbBatches, vztBatches [nShards]exchange.Batch
	var xcbBuf, vztBuf [nShards][]byte
	var xcbBytes, vztBytes int64
	for i := range shards {
		if err := ShardPartialAggregate(&pRows, &shards[i], spec, &sc); err != nil {
			b.Fatal(err)
		}
		xb, err := EncodePartialAggBlock(xcbBuf[i], &pRows, uint16(i), exchange.MaxBatchBytes)
		if err != nil {
			b.Fatal(err)
		}
		xcbBuf[i] = xb.Data
		xcbBatches[i] = xb
		xcbBytes += int64(len(xb.Data))

		vb, used, err := sc.EncodePartialAggVZT1Into(vztBuf[i], uint16(i), nil)
		if err != nil || !used {
			b.Fatalf("EncodePartialAggVZT1Into: used=%v err=%v", used, err)
		}
		vztBuf[i] = vb.Data
		vztBatches[i] = vb
		vztBytes += int64(len(vb.Data))
	}

	report := func(b *testing.B, wireBytes int64) {
		el := b.Elapsed().Seconds()
		totOps := float64(b.N)
		totRows := totOps * float64(nShards*rowsPerShard)
		b.ReportMetric(el*1e9/totRows, "ns/row")
		b.ReportMetric(float64(wireBytes)/float64(nShards*rowsPerShard), "wire_B/row")
		b.ReportMetric((totOps*float64(wireBytes))/el/(1<<30), "GB/s")
		b.ReportMetric(float64(wireBytes), "wire_B")
	}

	b.Run("XCB2_16x4096_g1024", func(b *testing.B) {
		var dec exchange.BlockDecoder
		var tmp, out colwire.Rows
		var comb PartialAggCombiner
		comb.Reserve(numGroups)
		b.ReportAllocs()
		b.SetBytes(xcbBytes)
		for b.Loop() {
			if _, err := ExecuteDistributedPartialAgg(&out, xcbBatches[:], spec, &comb, &dec, &tmp); err != nil {
				b.Fatal(err)
			}
		}
		report(b, xcbBytes)
	})
	b.Run("VZT1_16x4096_g1024", func(b *testing.B) {
		var dec exchange.BlockDecoder
		var tmp, out colwire.Rows
		var comb PartialAggCombiner
		comb.Reserve(numGroups)
		b.ReportAllocs()
		b.SetBytes(vztBytes)
		for b.Loop() {
			if _, err := ExecuteDistributedPartialAgg(&out, vztBatches[:], spec, &comb, &dec, &tmp); err != nil {
				b.Fatal(err)
			}
		}
		report(b, vztBytes)
	})
}
