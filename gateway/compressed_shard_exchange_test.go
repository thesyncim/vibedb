package gateway

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"testing"

	"github.com/thesyncim/vibedb/internal/columnbatch"
)

func buildExchangeLogStripe(t testing.TB, shardIdx, rows int) ([]byte, [][]byte) {
	t.Helper()
	services := []string{"auth", "billing", "catalog", "gateway", "ingest", "metrics", "search", "worker"}
	// Rotate dictionary order per shard so every shard owns completely different EncDict codes!
	hosts := []string{"node-01", "node-02", "node-03", "node-04"}
	wb := &columnbatch.WideBatch{}
	wb.ResetSchema(
		columnbatch.ColSpec{Name: "ts", Type: columnbatch.TypeInt64},
		columnbatch.ColSpec{Name: "service", Type: columnbatch.TypeBytes},
		columnbatch.ColSpec{Name: "host", Type: columnbatch.TypeBytes},
		columnbatch.ColSpec{Name: "status", Type: columnbatch.TypeInt64},
		columnbatch.ColSpec{Name: "latency_ms", Type: columnbatch.TypeFloat64},
		columnbatch.ColSpec{Name: "body", Type: columnbatch.TypeBytes},
	)
	nw := columnbatch.NullWords(rows)
	for i := range wb.Cols {
		wb.Cols[i].Rows = rows
		wb.Cols[i].Nulls = make([]uint64, nw)
	}
	wb.Cols[0].I64 = make([]int64, rows)
	wb.Cols[1].Refs = make([]uint64, rows)
	wb.Cols[2].Refs = make([]uint64, rows)
	wb.Cols[3].I64 = make([]int64, rows)
	wb.Cols[4].F64 = make([]float64, rows)
	wb.Cols[5].Refs = make([]uint64, rows)
	type jsonLogRow struct {
		TS        int64   `json:"ts"`
		Service   string  `json:"service"`
		Host      string  `json:"host"`
		Status    int64   `json:"status"`
		LatencyMS float64 `json:"latency_ms"`
		Body      string  `json:"body"`
	}
	var jsonRows [][]byte
	baseTS := int64(1_700_000_000_000) + int64(shardIdx)*180_000
	svcHasNull := false
	for r := 0; r < rows; r++ {
		ts := baseTS + int64(r)*250
		svcIdx := (r + shardIdx*3) % len(services)
		svc := services[svcIdx]
		host := hosts[(r/4+shardIdx)%len(hosts)]
		status := int64(200)
		if r%17 == 0 {
			status = 500
		} else if r%29 == 0 {
			status = 503
		}
		lat := float64(5+(r*7+shardIdx*3)%120) + 0.25
		body := fmt.Sprintf("GET /api/v1/%s/items status=%d host=%s trace=ok", svc, status, host)
		wb.Cols[0].I64[r] = ts
		if r%53 == 0 {
			wb.Cols[1].Nulls[r>>6] |= uint64(1) << (uint(r) & 63)
			svcHasNull = true
			svc = ""
		} else {
			off := len(wb.Cols[1].Arena)
			wb.Cols[1].Arena = append(wb.Cols[1].Arena, svc...)
			wb.Cols[1].Refs[r] = columnbatch.PackRef(off, len(svc))
		}
		hOff := len(wb.Cols[2].Arena)
		wb.Cols[2].Arena = append(wb.Cols[2].Arena, host...)
		wb.Cols[2].Refs[r] = columnbatch.PackRef(hOff, len(host))
		wb.Cols[3].I64[r] = status
		wb.Cols[4].F64[r] = lat
		bOff := len(wb.Cols[5].Arena)
		wb.Cols[5].Arena = append(wb.Cols[5].Arena, body...)
		wb.Cols[5].Refs[r] = columnbatch.PackRef(bOff, len(body))
		wb.Rows++
		if t != nil {
			if _, ok := t.(*testing.T); ok {
				raw, _ := json.Marshal(jsonLogRow{
					TS: ts, Service: svc, Host: host, Status: status, LatencyMS: lat, Body: body,
				})
				jsonRows = append(jsonRows, raw)
			}
		}
	}
	if svcHasNull {
		wb.Cols[1].RefreshNullState()
	}
	stripe, err := columnbatch.EncodeWideStripe(nil, wb)
	if err != nil {
		t.Fatalf("EncodeWideStripe(shard=%d): %v", shardIdx, err)
	}
	return stripe, jsonRows
}

func buildExchangeDimStripe(t testing.TB, services []string, tiers []int64, repeats int) []byte {
	t.Helper()
	b := columnbatch.GetBatch()
	defer columnbatch.PutBatch(b)
	b.ResetSchema(
		columnbatch.ColSpec{Name: "service", Type: columnbatch.TypeBytes},
		columnbatch.ColSpec{Name: "tier", Type: columnbatch.TypeInt64},
	)
	for rep := 0; rep < repeats; rep++ {
		for i := range services {
			b.Cols[0].AppendBytes([]byte(services[i]))
			b.Cols[1].AppendInt64(tiers[i])
			b.Rows++
		}
	}
	stripe, err := columnbatch.EncodeBatch(nil, b)
	if err != nil {
		t.Fatalf("EncodeBatch(dim): %v", err)
	}
	return stripe
}

func TestCompressedShardExchangeWireFrameValidation(t *testing.T) {
	stripe, jsonRows := buildExchangeLogStripe(t, 0, 2048)
	var jsonBytes int
	for _, r := range jsonRows {
		jsonBytes += len(r) + 1
	}

	frame, err := EncodeCompressedShardFrame(nil, 42, 7, stripe)
	if err != nil {
		t.Fatalf("EncodeCompressedShardFrame: %v", err)
	}
	dec, err := DecodeCompressedShardFrame(frame)
	if err != nil {
		t.Fatalf("DecodeCompressedShardFrame: %v", err)
	}
	if dec.ShardID != 42 || dec.Epoch != 7 || dec.NumCols != 6 || dec.NumRows != 2048 {
		t.Fatalf("decoded header = %+v, want shard=42 epoch=7 cols=6 rows=2048", dec)
	}
	if len(dec.Stripe) != len(stripe) {
		t.Fatalf("decoded stripe len = %d, want %d", len(dec.Stripe), len(stripe))
	}
	ratio := float64(jsonBytes) / float64(len(frame))
	t.Logf("VCSE wire savings (2048 rows): JSON=%d B vs VCSE=%d B (%.1fx smaller)", jsonBytes, len(frame), ratio)
	if ratio < 10.0 {
		t.Fatalf("expected >=10x wire savings vs JSON, got %.1fx", ratio)
	}

	// Strict fail-closed rejection checks.
	if _, err := DecodeCompressedShardFrame(frame[:10]); !errors.Is(err, ErrCompressedShardFrameCorrupt) {
		t.Fatalf("truncated frame err = %v, want ErrCompressedShardFrameCorrupt", err)
	}
	badMagic := append([]byte(nil), frame...)
	badMagic[0] = 'X'
	if _, err := DecodeCompressedShardFrame(badMagic); !errors.Is(err, ErrCompressedShardFrameBadMagic) {
		t.Fatalf("bad magic err = %v, want ErrCompressedShardFrameBadMagic", err)
	}
	badVer := append([]byte(nil), frame...)
	badVer[4] = 9
	if _, err := DecodeCompressedShardFrame(badVer); !errors.Is(err, ErrCompressedShardFrameBadVersion) {
		t.Fatalf("bad version err = %v, want ErrCompressedShardFrameBadVersion", err)
	}
	badFlag := append([]byte(nil), frame...)
	badFlag[5] = 1
	if _, err := DecodeCompressedShardFrame(badFlag); !errors.Is(err, ErrCompressedShardFrameCorrupt) {
		t.Fatalf("bad flag err = %v, want ErrCompressedShardFrameCorrupt", err)
	}
	badReserved := append([]byte(nil), frame...)
	binary.LittleEndian.PutUint16(badReserved[6:8], 3)
	if _, err := DecodeCompressedShardFrame(badReserved); !errors.Is(err, ErrCompressedShardFrameCorrupt) {
		t.Fatalf("bad reserved err = %v, want ErrCompressedShardFrameCorrupt", err)
	}
	bitFlip := append([]byte(nil), frame...)
	bitFlip[len(bitFlip)-1] ^= 0x01
	if _, err := DecodeCompressedShardFrame(bitFlip); !errors.Is(err, ErrCompressedShardFrameBadCRC) {
		t.Fatalf("bit-flip err = %v, want ErrCompressedShardFrameBadCRC", err)
	}
	badRowCount := append([]byte(nil), frame...)
	binary.LittleEndian.PutUint32(badRowCount[20:24], 9999)
	crc := computeVCSECRC(badRowCount[:28], badRowCount[CompressedShardFrameHeaderSize:])
	binary.LittleEndian.PutUint32(badRowCount[28:32], crc)
	if _, err := DecodeCompressedShardFrame(badRowCount); !errors.Is(err, ErrCompressedShardFrameCorrupt) {
		t.Fatalf("row count mismatch err = %v, want ErrCompressedShardFrameCorrupt", err)
	}
	trailing := append(append([]byte(nil), frame...), 0)
	if _, err := DecodeCompressedShardFrame(trailing); !errors.Is(err, ErrCompressedShardFrameCorrupt) {
		t.Fatalf("trailing byte err = %v, want ErrCompressedShardFrameCorrupt", err)
	}

	// Warm encode/decode must allocate 0 B/op, 0 allocs/op.
	dstBuf := make([]byte, len(frame))
	encAllocs := testing.AllocsPerRun(50, func() {
		var e error
		dstBuf, e = EncodeCompressedShardFrame(dstBuf[:0], 42, 7, stripe)
		if e != nil {
			t.Fatal(e)
		}
	})
	decAllocs := testing.AllocsPerRun(50, func() {
		if _, e := DecodeCompressedShardFrame(dstBuf); e != nil {
			t.Fatal(e)
		}
	})
	if encAllocs != 0 || decAllocs != 0 {
		t.Fatalf("warm frame allocs encode=%.2f decode=%.2f, want 0/0", encAllocs, decAllocs)
	}
}

func TestCompressedShardExchangeDictEquiJoinAndZeroAlloc(t *testing.T) {
	const numShards = 4
	const rowsPerShard = 1024
	probeFrames := make([]CompressedShardFrame, numShards)
	probeStripes := make([][]byte, numShards)
	for s := 0; s < numShards; s++ {
		stripe, _ := buildExchangeLogStripe(t, s, rowsPerShard)
		wire, err := EncodeCompressedShardFrame(nil, uint32(s+10), 1, stripe)
		if err != nil {
			t.Fatal(err)
		}
		frame, err := DecodeCompressedShardFrame(wire)
		if err != nil {
			t.Fatal(err)
		}
		probeFrames[s] = frame
		probeStripes[s] = stripe
	}

	// Build two disjoint EncDict dimension shards (repeats=8 so EncodeBatch selects
	// EncDict with independent dictionary code orderings) to exercise multi-build Inner/Semi/Anti.
	const dimRepeats = 8
	dim0Stripe := buildExchangeDimStripe(t, []string{"billing", "auth", "unknown-a"}, []int64{1, 1, 9}, dimRepeats)
	dim1Stripe := buildExchangeDimStripe(t, []string{"metrics", "gateway", "unknown-b"}, []int64{2, 2, 9}, dimRepeats)
	dim0Wire, err := EncodeCompressedShardFrame(nil, 100, 1, dim0Stripe)
	if err != nil {
		t.Fatal(err)
	}
	dim1Wire, err := EncodeCompressedShardFrame(nil, 101, 1, dim1Stripe)
	if err != nil {
		t.Fatal(err)
	}
	dim0, err := DecodeCompressedShardFrame(dim0Wire)
	if err != nil {
		t.Fatal(err)
	}
	dim1, err := DecodeCompressedShardFrame(dim1Wire)
	if err != nil {
		t.Fatal(err)
	}
	buildFrames := []CompressedShardFrame{dim0, dim1}
	buildSet := map[string]bool{"billing": true, "auth": true, "metrics": true, "gateway": true}

	// Compute exact reference counts by decoding rows.
	wantInner, wantSemi, wantAnti := 0, 0, 0
	var tmp columnbatch.Batch
	for s := 0; s < numShards; s++ {
		if err := columnbatch.DecodeWideStripeChunkInto(&tmp, probeStripes[s], 0, rowsPerShard, []int{1}); err != nil {
			t.Fatal(err)
		}
		for r := 0; r < rowsPerShard; r++ {
			if tmp.Cols[0].IsNull(r) {
				continue
			}
			svc := string(tmp.Cols[0].Bytes(r))
			if buildSet[svc] {
				wantInner += dimRepeats
				wantSemi++
			} else {
				wantAnti++
			}
		}
	}

	var sc CompressedShardExchangeScratch
	pairs := make([]ShardJoinPair, 0, numShards*rowsPerShard*dimRepeats)

	for _, tc := range []struct {
		name string
		mode columnbatch.JoinMode
		want int
	}{
		{"inner", columnbatch.JoinInner, wantInner},
		{"semi", columnbatch.JoinSemi, wantSemi},
		{"anti", columnbatch.JoinAnti, wantAnti},
	} {
		var stats ShardJoinStats
		pairs, stats, err = MergeShardDictEquiJoin(buildFrames, 0, probeFrames, 1, tc.mode, pairs[:0], &sc)
		if err != nil {
			t.Fatalf("MergeShardDictEquiJoin(%s): %v", tc.name, err)
		}
		if len(pairs) != tc.want || stats.TotalPairs != tc.want {
			t.Fatalf("join %s pairs=%d stats=%+v, want %d", tc.name, len(pairs), stats, tc.want)
		}
	}

	// Warm execution must allocate 0 B/op, 0 allocs/op.
	allocs := testing.AllocsPerRun(50, func() {
		var st ShardJoinStats
		var e error
		pairs, st, e = MergeShardDictEquiJoin(buildFrames, 0, probeFrames, 1, columnbatch.JoinInner, pairs[:0], &sc)
		if e != nil || st.TotalPairs != wantInner {
			t.Fatalf("warm inner join failed: %d %v", st.TotalPairs, e)
		}
	})
	if allocs != 0 {
		t.Fatalf("warm MergeShardDictEquiJoin allocs = %.2f, want 0", allocs)
	}

	// Disjoint EncDict build shard short-circuits all probe shards cleanly (ShardsSkipped == numShards).
	disjointStripe := buildExchangeDimStripe(t, []string{"nonexistent-svc-1", "nonexistent-svc-2"}, []int64{1, 2}, dimRepeats)
	disjointWire, err := EncodeCompressedShardFrame(nil, 200, 1, disjointStripe)
	if err != nil {
		t.Fatal(err)
	}
	disjointFrame, err := DecodeCompressedShardFrame(disjointWire)
	if err != nil {
		t.Fatal(err)
	}
	pairs, stats, err := MergeShardDictEquiJoin([]CompressedShardFrame{disjointFrame}, 0, probeFrames, 1, columnbatch.JoinInner, pairs[:0], &sc)
	if err != nil || len(pairs) != 0 || stats.ShardsSkipped != numShards {
		t.Fatalf("disjoint short-circuit: pairs=%d stats=%+v err=%v", len(pairs), stats, err)
	}

	// Non-dict EncRaw build shard must fail closed with ErrCompressedShardExchangeFallback.
	rawStripe := buildExchangeDimStripe(t, []string{"svc-a", "svc-b", "svc-c"}, []int64{1, 2, 3}, 1)
	rawWire, err := EncodeCompressedShardFrame(nil, 201, 1, rawStripe)
	if err != nil {
		t.Fatal(err)
	}
	rawFrame, err := DecodeCompressedShardFrame(rawWire)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := MergeShardDictEquiJoin([]CompressedShardFrame{rawFrame}, 0, probeFrames, 1, columnbatch.JoinInner, pairs[:0], &sc); !errors.Is(err, ErrCompressedShardExchangeFallback) {
		t.Fatalf("raw stripe err = %v, want ErrCompressedShardExchangeFallback", err)
	}

	// Single-value EncConst build shard joins cleanly against EncDict probe shards.
	constStripe := buildExchangeDimStripe(t, []string{"billing"}, []int64{1}, 1)
	constWire, err := EncodeCompressedShardFrame(nil, 202, 1, constStripe)
	if err != nil {
		t.Fatal(err)
	}
	constFrame, err := DecodeCompressedShardFrame(constWire)
	if err != nil {
		t.Fatal(err)
	}
	wantBilling := 0
	for s := 0; s < numShards; s++ {
		if err := columnbatch.DecodeWideStripeChunkInto(&tmp, probeStripes[s], 0, rowsPerShard, []int{1}); err != nil {
			t.Fatal(err)
		}
		for r := 0; r < rowsPerShard; r++ {
			if !tmp.Cols[0].IsNull(r) && string(tmp.Cols[0].Bytes(r)) == "billing" {
				wantBilling++
			}
		}
	}
	pairs, stats, err = MergeShardDictEquiJoin([]CompressedShardFrame{constFrame}, 0, probeFrames, 1, columnbatch.JoinInner, pairs[:0], &sc)
	if err != nil || len(pairs) != wantBilling {
		t.Fatalf("EncConst join: pairs=%d want=%d err=%v", len(pairs), wantBilling, err)
	}
}

func TestCompressedShardExchangeTimeBucketMergeAndZeroAlloc(t *testing.T) {
	const (
		numShards    = 4
		rowsPerShard = 1024
		bucketWidth  = int64(60_000)
	)
	frames := make([]CompressedShardFrame, numShards)
	type refKey struct {
		bucket int64
		group  string
		isNull bool
	}
	type refAgg struct {
		count  int64
		sumLat float64
		maxLat float64
		minSt  int64
	}
	ref := make(map[refKey]*refAgg)
	var tmp columnbatch.Batch

	for s := 0; s < numShards; s++ {
		stripe, _ := buildExchangeLogStripe(t, s, rowsPerShard)
		wire, err := EncodeCompressedShardFrame(nil, uint32(s), 1, stripe)
		if err != nil {
			t.Fatal(err)
		}
		frame, err := DecodeCompressedShardFrame(wire)
		if err != nil {
			t.Fatal(err)
		}
		frames[s] = frame

		if err := columnbatch.DecodeWideStripeChunkInto(&tmp, stripe, 0, rowsPerShard, []int{0, 1, 3, 4}); err != nil {
			t.Fatal(err)
		}
		for r := 0; r < rowsPerShard; r++ {
			ts := tmp.Cols[0].I64[r]
			bk := (ts / bucketWidth) * bucketWidth
			isNull := tmp.Cols[1].IsNull(r)
			grp := ""
			if !isNull {
				grp = string(tmp.Cols[1].Bytes(r))
			}
			st := tmp.Cols[2].I64[r]
			lat := tmp.Cols[3].F64[r]
			rk := refKey{bucket: bk, group: grp, isNull: isNull}
			ra := ref[rk]
			if ra == nil {
				ra = &refAgg{maxLat: lat, minSt: st}
				ref[rk] = ra
			} else {
				if lat > ra.maxLat {
					ra.maxLat = lat
				}
				if st < ra.minSt {
					ra.minSt = st
				}
			}
			ra.count++
			ra.sumLat += lat
		}
	}

	specs := []columnbatch.TimeBucketAggSpec{
		{Op: columnbatch.TimeBucketAggCountStar},
		{Col: 4, Op: columnbatch.TimeBucketAggAvg},
		{Col: 4, Op: columnbatch.TimeBucketAggMax},
		{Col: 3, Op: columnbatch.TimeBucketAggMin},
	}

	var merged columnbatch.TimeBucketDictResult
	var sc CompressedShardExchangeScratch
	if err := AggregateAndMergeShardTimeBucketFrames(frames, 0, bucketWidth, true, 1, specs, &merged, &sc); err != nil {
		t.Fatalf("AggregateAndMergeShardTimeBucketFrames: %v", err)
	}
	if len(merged.Keys) != len(ref) {
		t.Fatalf("merged keys=%d, want %d", len(merged.Keys), len(ref))
	}
	for i, k := range merged.Keys {
		grp := ""
		if !k.GroupNull {
			off := merged.GroupBytesOff[k.GroupCode]
			ln := merged.GroupBytesLen[k.GroupCode]
			grp = string(merged.GroupArena[off : off+ln])
		}
		ra, ok := ref[refKey{bucket: k.Bucket, group: grp, isNull: k.GroupNull}]
		if !ok {
			t.Fatalf("unexpected merged key: %+v grp=%q", k, grp)
		}
		aggs := merged.Aggs[i*len(specs) : (i+1)*len(specs)]
		if aggs[0].Count != ra.count {
			t.Fatalf("key %+v count=%d want=%d", k, aggs[0].Count, ra.count)
		}
		gotAvg := aggs[1].SumF64 / float64(aggs[1].Count)
		wantAvg := ra.sumLat / float64(ra.count)
		if math.Abs(gotAvg-wantAvg) > 1e-9 {
			t.Fatalf("key %+v avg=%f want=%f", k, gotAvg, wantAvg)
		}
		if aggs[2].MaxF64 != ra.maxLat {
			t.Fatalf("key %+v maxLat=%f want=%f", k, aggs[2].MaxF64, ra.maxLat)
		}
		if aggs[3].MinI64 != ra.minSt {
			t.Fatalf("key %+v minSt=%d want=%d", k, aggs[3].MinI64, ra.minSt)
		}
	}

	// Verify 0 B/op, 0 allocs/op warm!
	allocs := testing.AllocsPerRun(50, func() {
		if err := AggregateAndMergeShardTimeBucketFrames(frames, 0, bucketWidth, true, 1, specs, &merged, &sc); err != nil {
			t.Fatal(err)
		}
	})
	if allocs != 0 {
		t.Fatalf("warm AggregateAndMergeShardTimeBucketFrames allocs = %.2f, want 0", allocs)
	}
}

func BenchmarkCompressedShardExchangeVsJSON(b *testing.B) {
	const (
		numShards    = 4
		rowsPerShard = 8192
	)
	frames := make([]CompressedShardFrame, numShards)
	var vcseBytes, jsonBytes int64

	type jsonRow struct {
		TS        int64   `json:"ts"`
		Service   string  `json:"service"`
		Host      string  `json:"host"`
		Status    int64   `json:"status"`
		LatencyMS float64 `json:"latency_ms"`
		Body      string  `json:"body"`
	}
	services := []string{"auth", "billing", "catalog", "gateway", "ingest", "metrics", "search", "worker"}
	hosts := []string{"node-01", "node-02", "node-03", "node-04"}
	jsonShardPayloads := make([][]byte, numShards)

	for s := 0; s < numShards; s++ {
		stripe, _ := buildExchangeLogStripe(b, s, rowsPerShard)
		wire, err := EncodeCompressedShardFrame(nil, uint32(s), 1, stripe)
		if err != nil {
			b.Fatal(err)
		}
		vcseBytes += int64(len(wire))
		frame, err := DecodeCompressedShardFrame(wire)
		if err != nil {
			b.Fatal(err)
		}
		frames[s] = frame

		var buf []byte
		baseTS := int64(1_700_000_000_000) + int64(s)*180_000
		for r := 0; r < rowsPerShard; r++ {
			svc := services[(r+s*3)%len(services)]
			host := hosts[(r/4+s)%len(hosts)]
			status := int64(200)
			if r%17 == 0 {
				status = 500
			} else if r%29 == 0 {
				status = 503
			}
			raw, _ := json.Marshal(jsonRow{
				TS:        baseTS + int64(r)*250,
				Service:   svc,
				Host:      host,
				Status:    status,
				LatencyMS: float64(5+(r*7+s*3)%120) + 0.25,
				Body:      fmt.Sprintf("GET /api/v1/%s/items status=%d host=%s trace=ok", svc, status, host),
			})
			buf = append(buf, raw...)
			buf = append(buf, '\n')
		}
		jsonShardPayloads[s] = buf
		jsonBytes += int64(len(buf))
	}

	b.ReportMetric(float64(vcseBytes), "vcse_bytes")
	b.ReportMetric(float64(jsonBytes), "json_bytes")
	b.ReportMetric(float64(jsonBytes)/float64(vcseBytes), "wire_ratio_x")
	b.Logf("VCSE wire savings (%d shards x %d rows = %d rows): JSON=%d B vs VCSE=%d B (%.1fx smaller)",
		numShards, rowsPerShard, numShards*rowsPerShard, jsonBytes, vcseBytes, float64(jsonBytes)/float64(vcseBytes))

	specs := []columnbatch.TimeBucketAggSpec{
		{Op: columnbatch.TimeBucketAggCountStar},
		{Col: 4, Op: columnbatch.TimeBucketAggAvg},
		{Col: 3, Op: columnbatch.TimeBucketAggMax},
	}
	var merged columnbatch.TimeBucketDictResult
	var sc CompressedShardExchangeScratch
	// Warm once.
	if err := AggregateAndMergeShardTimeBucketFrames(frames, 0, 60_000, true, 1, specs, &merged, &sc); err != nil {
		b.Fatal(err)
	}

	b.Run("VCSE_TimeBucketMerge", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if err := AggregateAndMergeShardTimeBucketFrames(frames, 0, 60_000, true, 1, specs, &merged, &sc); err != nil {
				b.Fatal(err)
			}
		}
	})

	dimStripe := buildExchangeDimStripe(b, []string{"auth", "billing", "metrics"}, []int64{1, 1, 2}, 8)
	dimWire, err := EncodeCompressedShardFrame(nil, 99, 1, dimStripe)
	if err != nil {
		b.Fatal(err)
	}
	dimFrame, err := DecodeCompressedShardFrame(dimWire)
	if err != nil {
		b.Fatal(err)
	}
	pairs := make([]ShardJoinPair, 0, numShards*rowsPerShard*8)
	// Warm once.
	if _, _, err := MergeShardDictEquiJoin([]CompressedShardFrame{dimFrame}, 0, frames, 1, columnbatch.JoinInner, pairs[:0], &sc); err != nil {
		b.Fatal(err)
	}

	b.Run("VCSE_DictEquiJoin", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			var err error
			pairs, _, err = MergeShardDictEquiJoin([]CompressedShardFrame{dimFrame}, 0, frames, 1, columnbatch.JoinInner, pairs[:0], &sc)
			if err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("JSON_DecodeAndTimeBucket", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			agg := make(map[string]int64, 64)
			for s := 0; s < numShards; s++ {
				data := jsonShardPayloads[s]
				start := 0
				for j := 0; j < len(data); j++ {
					if data[j] == '\n' {
						var row jsonRow
						if err := json.Unmarshal(data[start:j], &row); err != nil {
							b.Fatal(err)
						}
						key := fmt.Sprintf("%d:%s", (row.TS/60_000)*60_000, row.Service)
						agg[key]++
						start = j + 1
					}
				}
			}
			_ = agg
		}
	})
}
