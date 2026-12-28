package replication

import (
	"bytes"
	"compress/flate"
	"encoding/binary"
	"fmt"
	"math/rand"
	"testing"

	"github.com/pierrec/lz4/v4"
	"github.com/thesyncim/vibedb/internal/hlc"
)

func makeMutationWorkload(name string, n int) []Mutation {
	rng := rand.New(rand.NewSource(101))
	muts := make([]Mutation, n)
	statuses := []string{"pending", "paid", "shipped", "delivered"}
	regions := []string{"us-east-1", "us-west-2", "eu-central-1", "ap-northeast-1"}
	switch name {
	case "oltp_orders":
		for i := range n {
			sec := (i * 7) % 60
			min := ((i * 7) / 60) % 60
			hr := ((i * 7) / 3600) % 24
			doc := fmt.Appendf(nil,
				`{"amount":%d,"currency":"USD","customer_id":%d,"env":"prod","order_id":%d,"region":"%s","status":"%s","ts":"2026-06-15T%02d:%02d:%02d.%03dZ"}`,
				100+rng.Intn(50000), 10000+rng.Intn(500), 1000000+i,
				regions[i%len(regions)], statuses[rng.Intn(len(statuses))],
				hr, min, sec, (i*137)%1000,
			)
			muts[i] = Mutation{
				Kind:  MutationPut,
				Key:   fmt.Appendf(nil, "ord_%08d", i),
				Value: doc,
			}
		}
	case "wide_events":
		for i := range n {
			doc := fmt.Appendf(nil,
				`{"app":"checkout","dc":"iad1","duration_ms":%d,"env":"prod","http":{"method":"POST","path":"/v2/orders/submit","status":%d},"id":%d,"level":"info","region":"%s","service":"orders-api","span":"sp_%08x","tenant":"t_%03d","trace":"tr_%016x","ts":"2026-06-15T12:%02d:%02d.%03dZ","user_id":%d,"version":2}`,
				10+rng.Intn(400), []int{200, 200, 200, 201, 404, 500}[rng.Intn(6)],
				5000000+i, regions[i%len(regions)],
				rng.Uint32(), rng.Intn(16), rng.Uint64(),
				(i/60)%60, i%60, (i*31)%1000, 1000+rng.Intn(200),
			)
			muts[i] = Mutation{
				Kind:  MutationPut,
				Key:   fmt.Appendf(nil, "evt_%08d", i),
				Value: doc,
			}
		}
	case "mixed_shapes":
		for i := range n {
			switch i % 5 {
			case 0:
				muts[i] = Mutation{Kind: MutationDelete, Key: fmt.Appendf(nil, "row_%08d", i)}
			case 1, 2:
				muts[i] = Mutation{
					Kind:  MutationPut,
					Key:   fmt.Appendf(nil, "row_%08d", i),
					Value: fmt.Appendf(nil, `{"kind":"a","name":"item_%d","price":%d}`, i%32, 500+rng.Intn(9000)),
				}
			case 3:
				muts[i] = Mutation{
					Kind:  MutationPutAbsent,
					Key:   fmt.Appendf(nil, "row_%08d", i),
					Value: fmt.Appendf(nil, `{"kind":"b","note":"escaped \"quote\" café %d","qty":%d}`, i, 1+rng.Intn(10)),
				}
			default:
				// Unstructured / binary payload fallback.
				muts[i] = Mutation{
					Kind:  MutationJSONInt64Delta,
					Key:   fmt.Appendf(nil, "row_%08d", i),
					Value: []byte{0x4a, 0x49, 0x44, 0x31, byte(i), 0x01, 0x02, 0x03},
				}
			}
		}
	case "random_opaque":
		for i := range n {
			k := make([]byte, 16)
			v := make([]byte, 128)
			rng.Read(k)
			rng.Read(v)
			muts[i] = Mutation{Kind: MutationPut, Key: k, Value: v}
		}
	}
	return muts
}

func serializeRawMutations(muts []Mutation) []byte {
	var out []byte
	for i := range muts {
		out = append(out, byte(muts[i].Kind))
		out = binary.LittleEndian.AppendUint16(out, uint16(len(muts[i].Key)))
		out = append(out, muts[i].Key...)
		out = binary.LittleEndian.AppendUint32(out, uint32(len(muts[i].Value)))
		out = append(out, muts[i].Value...)
	}
	return out
}

func TestCompactBatchCodecRoundTrip(t *testing.T) {
	var enc CompactBatchEncoder
	var cur CompactBatchCursor
	var kBuf, vBuf []byte
	var tm hlc.StatementTimes

	// Empty batch.
	wire, err := enc.EncodeInto(nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	rest, err := cur.Open(wire)
	if err != nil || len(rest) != 0 || cur.Rows() != 0 {
		t.Fatalf("empty batch: err=%v rest=%d rows=%d", err, len(rest), cur.Rows())
	}
	if _, _, _, _, _, _, ok, err := cur.NextRowInto(kBuf, vBuf, &tm); err != nil || ok {
		t.Fatalf("expected EOF on empty batch: ok=%v err=%v", ok, err)
	}

	// All workloads x all batch sizes (1, 16, 128, 1024).
	for _, name := range []string{"oltp_orders", "wide_events", "mixed_shapes", "random_opaque"} {
		for _, n := range []int{1, 16, 128, 1024} {
			t.Run(fmt.Sprintf("%s/n=%d", name, n), func(t *testing.T) {
				muts := makeMutationWorkload(name, n)
				wire, err := enc.EncodeInto(nil, muts)
				if err != nil {
					t.Fatal(err)
				}
				// Append a second identical frame back-to-back to verify framing boundary.
				wire2, err := enc.EncodeInto(bytes.Clone(wire), muts)
				if err != nil {
					t.Fatal(err)
				}
				rem := wire2
				for frame := range 2 {
					rem, err = cur.Open(rem)
					if err != nil {
						t.Fatalf("frame %d Open: %v", frame, err)
					}
					if cur.Rows() != n {
						t.Fatalf("frame %d rows=%d want %d", frame, cur.Rows(), n)
					}
					for i := range n {
						k, key, val, hasT, _, _, ok, err := cur.NextRowInto(kBuf, vBuf, &tm)
						if err != nil || !ok {
							t.Fatalf("frame %d row %d: ok=%v err=%v", frame, i, ok, err)
						}
						if k != muts[i].Kind || hasT || !bytes.Equal(key, muts[i].Key) || !bytes.Equal(val, muts[i].Value) {
							t.Fatalf("frame %d row %d mismatch:\n got kind=%d key=%q val=%q\nwant kind=%d key=%q val=%q",
								frame, i, k, key, val, muts[i].Kind, muts[i].Key, muts[i].Value)
						}
					}
					if _, _, _, _, _, _, ok, err := cur.NextRowInto(kBuf, vBuf, &tm); err != nil || ok {
						t.Fatalf("frame %d trailing: ok=%v err=%v", frame, ok, err)
					}
				}
				if len(rem) != 0 {
					t.Fatalf("leftover bytes: %d", len(rem))
				}
			})
		}
	}

	// Special cases: >4 KiB doc, non-ASCII UTF-8, duplicate keys, StatementTimes, ExpectedValueDigest.
	t.Run("aux_and_large_docs", func(t *testing.T) {
		big := bytes.Repeat([]byte("héllo \"world\"\\n"), 320)
		ts := hlc.NewStatementTimes(100, 200, 300)
		var dig Digest
		dig[0] = 0xAB
		dig[31] = 0xCD
		muts := []Mutation{
			{Kind: MutationPut, Key: []byte("dup"), Value: fmt.Appendf(nil, `{"blob":"%s","id":1}`, big), Times: &ts},
			{Kind: MutationPut, Key: []byte("dup"), Value: fmt.Appendf(nil, `{"blob":"%s","id":2}`, big)},
			{Kind: MutationPutDigestEqual, Key: []byte("dup"), Value: []byte(`{"id":3}`), ExpectedValueLength: 42, ExpectedValueDigest: dig},
			{Kind: MutationDeleteDigestEqual, Key: []byte("del"), ExpectedValueLength: 7, ExpectedValueDigest: dig},
			{Kind: MutationPut, Key: []byte("empty"), Value: []byte{}},
		}
		wire, err := enc.EncodeInto(nil, muts)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := cur.Open(wire); err != nil {
			t.Fatal(err)
		}
		for i := range muts {
			k, key, val, hasT, expL, expD, ok, err := cur.NextRowInto(kBuf, vBuf, &tm)
			if err != nil || !ok {
				t.Fatalf("row %d: ok=%v err=%v", i, ok, err)
			}
			if k != muts[i].Kind || !bytes.Equal(key, muts[i].Key) || !bytes.Equal(val, muts[i].Value) {
				t.Fatalf("row %d mismatch", i)
			}
			if hasT != (muts[i].Times != nil) {
				t.Fatalf("row %d hasTimes=%v want %v", i, hasT, muts[i].Times != nil)
			}
			if hasT && !hlc.EqualStatementTimes(&tm, muts[i].Times) {
				t.Fatalf("row %d times mismatch", i)
			}
			if muts[i].Kind.carriesCompare() && (expL != muts[i].ExpectedValueLength || expD != muts[i].ExpectedValueDigest) {
				t.Fatalf("row %d compare mismatch", i)
			}
		}
	})
}

func TestCompactBatchCodecCorruptFailsClosed(t *testing.T) {
	muts := makeMutationWorkload("oltp_orders", 32)
	var enc CompactBatchEncoder
	wire, err := enc.EncodeInto(nil, muts)
	if err != nil {
		t.Fatal(err)
	}
	var cur CompactBatchCursor
	for cut := range len(wire) {
		if _, err := cur.Open(wire[:cut]); err == nil {
			t.Fatalf("expected error on truncation cut=%d/%d", cut, len(wire))
		}
	}
	bad := bytes.Clone(wire)
	bad[len(bad)-1] ^= 0x01
	if _, err := cur.Open(bad); err == nil {
		t.Fatal("expected CRC failure")
	}
	bad = bytes.Clone(wire)
	bad[4] = 99
	if _, err := cur.Open(bad); err == nil {
		t.Fatal("expected bad version failure")
	}
	bad = bytes.Clone(wire)
	bad[5] = 7
	if _, err := cur.Open(bad); err == nil {
		t.Fatal("expected bad mode failure")
	}
	bad = bytes.Clone(wire)
	bad[6] = 1 << 4
	if _, err := cur.Open(bad); err == nil {
		t.Fatal("expected unknown flag failure")
	}
}

func FuzzCompactBatchCodec(f *testing.F) {
	var enc CompactBatchEncoder
	for _, name := range []string{"oltp_orders", "wide_events", "mixed_shapes"} {
		if w, err := enc.EncodeInto(nil, makeMutationWorkload(name, 16)); err == nil {
			f.Add(w)
		}
	}
	var cur CompactBatchCursor
	var kBuf, vBuf []byte
	var tm hlc.StatementTimes
	f.Fuzz(func(t *testing.T, data []byte) {
		if _, err := cur.Open(data); err != nil {
			return
		}
		for range cur.Rows() {
			var ok bool
			var err error
			_, kBuf, vBuf, _, _, _, ok, err = cur.NextRowInto(kBuf, vBuf, &tm)
			if err != nil || !ok {
				return
			}
		}
	})
}

func TestCompactBatchCodecZeroAllocs(t *testing.T) {
	muts := makeMutationWorkload("oltp_orders", 128)
	var enc CompactBatchEncoder
	var cur CompactBatchCursor
	wire := make([]byte, 0, 65536)
	kBuf := make([]byte, 0, 256)
	vBuf := make([]byte, 0, 4096)
	var tm hlc.StatementTimes

	encRun := func() {
		var err error
		if wire, err = enc.EncodeInto(wire[:0], muts); err != nil {
			t.Fatal(err)
		}
	}
	for range 4 {
		encRun()
	}
	if allocs := testing.AllocsPerRun(50, encRun); allocs != 0 {
		t.Fatalf("CompactBatchEncoder.EncodeInto: %.1f allocs/run, want 0", allocs)
	}

	decRun := func() {
		if _, err := cur.Open(wire); err != nil {
			t.Fatal(err)
		}
		for range cur.Rows() {
			var ok bool
			var err error
			_, kBuf, vBuf, _, _, _, ok, err = cur.NextRowInto(kBuf, vBuf, &tm)
			if err != nil || !ok {
				t.Fatalf("NextRowInto: ok=%v err=%v", ok, err)
			}
		}
	}
	for range 4 {
		decRun()
	}
	if allocs := testing.AllocsPerRun(50, decRun); allocs != 0 {
		t.Fatalf("CompactBatchCursor streaming decode: %.1f allocs/run, want 0", allocs)
	}
}

func TestCompactBatchSpaceMatrix(t *testing.T) {
	var enc CompactBatchEncoder
	t.Logf("%-14s %5s %8s %8s %8s %8s %7s", "workload", "rows", "rawB/r", "lz4B/r", "flateB/r", "rmbB/r", "vs_raw")
	for _, name := range []string{"oltp_orders", "wide_events", "mixed_shapes", "random_opaque"} {
		for _, n := range []int{1, 16, 128, 1024} {
			muts := makeMutationWorkload(name, n)
			raw := serializeRawMutations(muts)
			lz4Dst := make([]byte, lz4.CompressBlockBound(len(raw)))
			var cLz4 lz4.Compressor
			ln, _ := cLz4.CompressBlock(raw, lz4Dst)
			if ln == 0 {
				ln = len(raw)
			}
			var fb bytes.Buffer
			fw, _ := flate.NewWriter(&fb, flate.BestSpeed)
			_, _ = fw.Write(raw)
			_ = fw.Close()
			rmb, err := enc.EncodeInto(nil, muts)
			if err != nil {
				t.Fatal(err)
			}
			pct := 100.0 * (float64(len(rmb)) - float64(len(raw))) / float64(len(raw))
			t.Logf("%-14s %5d %8.2f %8.2f %8.2f %8.2f %+6.1f%%",
				name, n, float64(len(raw))/float64(n), float64(ln)/float64(n),
				float64(fb.Len())/float64(n), float64(len(rmb))/float64(n), pct)
		}
	}
}

func BenchmarkCompactBatchCodec(b *testing.B) {
	for _, name := range []string{"oltp_orders", "wide_events", "mixed_shapes", "random_opaque"} {
		const n = 1024
		muts := makeMutationWorkload(name, n)
		raw := serializeRawMutations(muts)
		var enc CompactBatchEncoder
		var cur CompactBatchCursor
		wire := make([]byte, 0, len(raw)+1024)
		wire, err := enc.EncodeInto(wire[:0], muts)
		if err != nil {
			b.Fatal(err)
		}
		kBuf := make([]byte, 0, 256)
		vBuf := make([]byte, 0, 4096)
		var tm hlc.StatementTimes

		b.Run(name+"/rmb_enc", func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				wire, _ = enc.EncodeInto(wire[:0], muts)
			}
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*n), "ns/row")
			b.ReportMetric(float64(len(wire))/float64(n), "B/row")
		})
		b.Run(name+"/rmb_stream_dec", func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				_, _ = cur.Open(wire)
				for range cur.Rows() {
					_, kBuf, vBuf, _, _, _, _, _ = cur.NextRowInto(kBuf, vBuf, &tm)
				}
			}
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*n), "ns/row")
			b.ReportMetric(float64(len(wire))/float64(n), "B/row")
		})
		lz4Dst := make([]byte, lz4.CompressBlockBound(len(raw)))
		var cLz4 lz4.Compressor
		b.Run(name+"/lz4_enc", func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				ln, _ := cLz4.CompressBlock(raw, lz4Dst)
				b.ReportMetric(float64(ln)/float64(n), "B/row")
			}
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*n), "ns/row")
		})
		lz4Out := make([]byte, len(raw))
		ln, _ := cLz4.CompressBlock(raw, lz4Dst)
		lz4Src := bytes.Clone(lz4Dst[:ln])
		if ln > 0 {
			b.Run(name+"/lz4_dec", func(b *testing.B) {
				b.ReportAllocs()
				for b.Loop() {
					_, _ = lz4.UncompressBlock(lz4Src, lz4Out)
				}
				b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*n), "ns/row")
			})
		}
		vcrWire, vcrOK, vcrErr := enc.EncodeVCR1MutationsInto(nil, muts)
		if vcrErr == nil && vcrOK {
			b.Run(name+"/vcr1_enc", func(b *testing.B) {
				b.SetBytes(int64(len(raw)))
				b.ReportAllocs()
				for b.Loop() {
					vcrWire, _, _ = enc.EncodeVCR1MutationsInto(vcrWire[:0], muts)
				}
				b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*n), "ns/row")
				b.ReportMetric(float64(len(vcrWire))/float64(n), "B/row")
			})
			b.Run(name+"/vcr1_stream_dec", func(b *testing.B) {
				b.SetBytes(int64(len(raw)))
				b.ReportAllocs()
				for b.Loop() {
					if _, err := cur.Open(vcrWire); err != nil {
						b.Fatal(err)
					}
					for range cur.Rows() {
						_, kBuf, vBuf, _, _, _, _, _ = cur.NextRowInto(kBuf, vBuf, &tm)
					}
				}
				b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*n), "ns/row")
				b.ReportMetric(float64(len(vcrWire))/float64(n), "B/row")
			})
		}
	}
}

func TestCompactBatchVCR1LiveRoundTripAndDispatch(t *testing.T) {
	var enc CompactBatchEncoder
	var cur CompactBatchCursor
	var kBuf, vBuf []byte
	var tm hlc.StatementTimes

	// Build typed multi-row mutation workload with repeated dicts, monotonic ints,
	// prefix+uint keys, and mixed PUT / PUT_ABSENT / DELETE ops.
	rng := rand.New(rand.NewSource(777))
	regions := []string{"us-east-1", "us-west-2", "eu-central-1", "ap-south-1"}
	statuses := []string{"pending", "paid", "shipped", "cancelled"}
	const n = 512
	muts := make([]Mutation, n)
	for i := range n {
		switch i % 7 {
		case 0:
			muts[i] = Mutation{Kind: MutationDelete, Key: fmt.Appendf(nil, "ord_%08d", i)}
		case 1:
			muts[i] = Mutation{
				Kind:  MutationPutAbsent,
				Key:   fmt.Appendf(nil, "ord_%08d", i),
				Value: fmt.Appendf(nil, `{"amount":%d,"env":"prod","id":%d,"region":"%s","status":"%s"}`, 100+rng.Intn(500), 1000+i, regions[i%4], statuses[rng.Intn(4)]),
			}
		default:
			muts[i] = Mutation{
				Kind:  MutationPut,
				Key:   fmt.Appendf(nil, "ord_%08d", i),
				Value: fmt.Appendf(nil, `{"amount":%d,"env":"prod","id":%d,"region":"%s","status":"%s"}`, 100+rng.Intn(500), 1000+i, regions[i%4], statuses[rng.Intn(4)]),
			}
		}
	}

	// 1. Force VCR1 encode and verify "VCR1" magic + exact lossless round-trip.
	vcrWire, ok, err := enc.EncodeVCR1MutationsInto(nil, muts)
	if err != nil || !ok {
		t.Fatalf("EncodeVCR1MutationsInto: ok=%v err=%v", ok, err)
	}
	if len(vcrWire) < 4 || string(vcrWire[:4]) != "VCR1" {
		t.Fatalf("expected VCR1 magic, got %q", vcrWire[:min(4, len(vcrWire))])
	}
	// Back-to-back mixed framing: VCR1 followed by RMB1 (single-row fallback).
	single := []Mutation{{Kind: MutationPut, Key: []byte("one"), Value: []byte(`{"x":1}`)}}
	mixed, err := enc.EncodeInto(bytes.Clone(vcrWire), single)
	if err != nil {
		t.Fatal(err)
	}
	rest, err := cur.Open(mixed)
	if err != nil || !cur.isVCR1 || cur.Rows() != n {
		t.Fatalf("Open VCR1: err=%v isVCR1=%v rows=%d", err, cur.isVCR1, cur.Rows())
	}
	for i := range n {
		k, key, val, hasT, _, _, hasMore, decErr := cur.NextRowInto(kBuf, vBuf, &tm)
		if decErr != nil || !hasMore {
			t.Fatalf("row %d: hasMore=%v err=%v", i, hasMore, decErr)
		}
		if k != muts[i].Kind || hasT || !bytes.Equal(key, muts[i].Key) || !bytes.Equal(val, muts[i].Value) {
			t.Fatalf("row %d mismatch:\n got (%d,%q,%q)\nwant (%d,%q,%q)", i, k, key, val, muts[i].Kind, muts[i].Key, muts[i].Value)
		}
	}
	if _, _, _, _, _, _, hasMore, decErr := cur.NextRowInto(kBuf, vBuf, &tm); decErr != nil || hasMore {
		t.Fatalf("expected EOF after VCR1 frame: hasMore=%v err=%v", hasMore, decErr)
	}
	rest2, err := cur.Open(rest)
	if err != nil || cur.isVCR1 || cur.Rows() != 1 || len(rest2) != 0 {
		t.Fatalf("Open trailing RMB1: err=%v isVCR1=%v rows=%d rest=%d", err, cur.isVCR1, cur.Rows(), len(rest2))
	}

	// 2. Auto-select EncodeInto must pick strictly smaller frame (verify round-trip + zero-alloc warm).
	autoWire, err := enc.EncodeInto(nil, muts)
	if err != nil {
		t.Fatal(err)
	}
	raw := serializeRawMutations(muts)
	t.Logf("typed_orders n=%d: raw=%.2f B/r | auto(%s)=%.2f B/r | vcr1=%.2f B/r",
		n, float64(len(raw))/n, string(autoWire[:4]), float64(len(autoWire))/n, float64(len(vcrWire))/n)
	if len(autoWire) > len(vcrWire) {
		t.Fatalf("EncodeInto chose %d B > VCR1 %d B", len(autoWire), len(vcrWire))
	}

	// 3. Fallback cases: single-row, aux-carrying, and non-{Put,PutAbsent,Delete} kinds.
	if _, ok, err := enc.EncodeVCR1MutationsInto(nil, single); err != nil || ok {
		t.Fatalf("single-row should decline VCR1: ok=%v err=%v", ok, err)
	}
	ts := hlc.NewStatementTimes(1, 2, 3)
	auxMuts := []Mutation{
		{Kind: MutationPut, Key: []byte("a"), Value: []byte("1"), Times: &ts},
		{Kind: MutationPut, Key: []byte("b"), Value: []byte("2")},
	}
	if _, ok, err := enc.EncodeVCR1MutationsInto(nil, auxMuts); err != nil || ok {
		t.Fatalf("aux-carrying should decline VCR1: ok=%v err=%v", ok, err)
	}

	// 4. Warm zero-alloc gate on VCR1 encode + magic-sniffed streaming decode.
	encBuf := make([]byte, 0, len(vcrWire)+256)
	kBuf = make([]byte, 0, 128)
	vBuf = make([]byte, 0, 1024)
	encRun := func() {
		var e error
		var ok2 bool
		encBuf, ok2, e = enc.EncodeVCR1MutationsInto(encBuf[:0], muts)
		if e != nil || !ok2 {
			t.Fatalf("warm enc: ok=%v err=%v", ok2, e)
		}
	}
	decRun := func() {
		if _, e := cur.Open(vcrWire); e != nil {
			t.Fatal(e)
		}
		for range cur.Rows() {
			var more bool
			var e error
			_, kBuf, vBuf, _, _, _, more, e = cur.NextRowInto(kBuf, vBuf, &tm)
			if e != nil || !more {
				t.Fatalf("warm dec: more=%v err=%v", more, e)
			}
		}
	}
	for range 4 {
		encRun()
		decRun()
	}
	if allocs := testing.AllocsPerRun(50, encRun); allocs != 0 {
		t.Fatalf("VCR1 live encode warm allocs=%.1f, want 0", allocs)
	}
	if allocs := testing.AllocsPerRun(50, decRun); allocs != 0 {
		t.Fatalf("VCR1 live streaming decode warm allocs=%.1f, want 0", allocs)
	}
}

func TestCompactBatchVCR1FailClosedAndMagicSpoof(t *testing.T) {
	var enc CompactBatchEncoder
	var cur CompactBatchCursor

	muts := makeMutationWorkload("oltp_orders", 32)
	vcrWire, ok, err := enc.EncodeVCR1MutationsInto(nil, muts)
	if err != nil || !ok {
		t.Fatalf("EncodeVCR1MutationsInto: ok=%v err=%v", ok, err)
	}

	// Every truncation must fail closed.
	for cut := range len(vcrWire) {
		if _, err := cur.Open(vcrWire[:cut]); err == nil {
			t.Fatalf("truncation cut=%d/%d accepted", cut, len(vcrWire))
		}
	}

	// Bit flip anywhere (header, payload, CRC) must fail closed.
	bad := make([]byte, len(vcrWire))
	for i := range vcrWire {
		copy(bad, vcrWire)
		bad[i] ^= 0x01
		if _, err := cur.Open(bad); err == nil {
			t.Fatalf("bit flip at byte %d accepted", i)
		}
	}

	// Magic spoof ("VCR1" prefix with random/garbage body).
	for _, spoof := range [][]byte{
		[]byte("VCR1"),
		[]byte("VCR1garbage-not-a-valid-frame"),
		append([]byte("VCR1"), make([]byte, 128)...),
	} {
		if _, err := cur.Open(spoof); err == nil {
			t.Fatalf("magic spoof len=%d accepted", len(spoof))
		}
	}

	// Raw VCR1 frame without mutation-envelope tag must fail closed in CompactBatchCursor.
	var rawBatch VCRBatchView
	rawBatch.Reset(2, []VCRColumnSchema{{Kind: VCRColString}, {Kind: VCRColString}})
	rawBatch.LSNs[0] = 42 // not vcrBatchMagicTag
	rawBatch.LSNs[1] = 42
	rawBatch.Columns[0].Strs[0] = []byte("a")
	rawBatch.Columns[0].Strs[1] = []byte("b")
	rawBatch.Columns[1].Strs[0] = []byte("1")
	rawBatch.Columns[1].Strs[1] = []byte("2")
	var rawSc VCRScratch
	rawVCR, err := EncodeVCR1Into(nil, &rawBatch, &rawSc)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := cur.Open(rawVCR); err == nil {
		t.Fatal("non-mutation VCR1 frame accepted by CompactBatchCursor")
	}
}

func TestCompactBatchCursorResetFrame(t *testing.T) {
	frame := []byte("borrowed")
	strings := [][]byte{frame, frame}
	cols := []VCRColumnView{
		{NullMask: frame, Strs: strings[:1]},
		{NullMask: frame, Strs: make([][]byte, 0, maxPooledCompactRows+1)},
	}
	c := CompactBatchCursor{body: frame, keyPrefix: frame, vcrSegData: frame, MaxRows: 10}
	c.vcrBatch.Columns = cols[:1]
	c.vcrBatch.PKs = make([]uint64, 0, maxPooledCompactRows+1)
	if !c.resetFrame() || c.MaxRows != 0 || c.body != nil || c.keyPrefix != nil || c.vcrSegData != nil {
		t.Fatal("cursor retained the frame or row limit")
	}
	if strings[0] != nil || strings[1] != nil || cols[0].NullMask != nil || cols[1].NullMask != nil {
		t.Fatal("cursor retained borrowed column data")
	}
	if cap(cols[0].Strs) != 2 || cols[1].Strs != nil || c.vcrBatch.PKs != nil {
		t.Fatal("cursor retained the wrong column capacities")
	}
}
