package colwire

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"math/rand"
	"testing"

	"github.com/thesyncim/vibedb/internal/storeio"
)

func buildPassthroughTestLeaf(t testing.TB, n int) ([]byte, storeio.CompactPrimaryStripeView, []storeio.CommonPrimaryLeafRecord) {
	t.Helper()
	rng := rand.New(rand.NewSource(42))
	regions := []string{"us-east-1", "us-west-2", "eu-central-1", "ap-northeast-1"}
	hosts := []string{"api.example.com", "cdn.vibedb.io", "auth.internal.net", "metrics.prod.local"}
	endpoints := []string{"/v1/users/profile", "/v2/orders/checkout", "/assets/js/bundle.min.js", "/api/events/ingest"}
	records := make([]storeio.CommonPrimaryLeafRecord, n)
	for i := range n {
		sec := (i * 17) % 60
		min := ((i * 17) / 60) % 60
		hr := ((i * 17) / 3600) % 24
		day := 1 + (((i * 17) / 86400) % 28)
		ms := (i * 137) % 1000
		uid := fmt.Sprintf("%08x-%04x-4%03x-a%03x-%012x", rng.Uint32(), rng.Uint32()&0xffff, rng.Uint32()&0xfff, rng.Uint32()&0xfff, rng.Uint64()&0xffffffffffff)
		doc := fmt.Appendf(nil,
			`{"amount":%d,"id":%d,"ip":"%d.%d.%d.%d","region":"%s","ts":"2026-01-%02dT%02d:%02d:%02d.%03dZ","uid":"%s","url":"https://%s%s?req=%08x"}`,
			1000+rng.Intn(50000), i,
			10+(i%200), (i*7)%256, (i*13)%256, (i*29)%256,
			regions[i%len(regions)],
			day, hr, min, sec, ms,
			uid,
			hosts[i%len(hosts)], endpoints[rng.Intn(len(endpoints))], rng.Uint32(),
		)
		records[i] = storeio.CommonPrimaryLeafRecord{
			Key:   fmt.Appendf(nil, "k%08d", i),
			Value: storeio.CommonPrimaryLeafValue{Inline: doc},
		}
	}
	var storeID [16]byte
	storeID[0] = 0x55
	builder := storeio.NewUnifiedPrimaryLeafBuilder()
	payload, err := storeio.BuildCompactPrimaryStripePayload(records, builder)
	if err != nil {
		t.Fatal(err)
	}
	extent := 4096
	for extent < storeio.PageHeaderSize+len(payload)+storeio.PageTrailerSize {
		extent <<= 1
	}
	page := make([]byte, extent)
	if _, err := storeio.EncodeCompactPrimaryStripe(
		page,
		storeio.CommonPrimaryLeafHeader{StoreID: storeID, Generation: 1, Bucket: 0, PageSize: uint32(extent)},
		records, builder,
	); err != nil {
		t.Fatal(err)
	}
	logicalID, _ := storeio.CommonPrimaryLeafLogicalID(0)
	bounds := storeio.CommonPrimaryLeafBounds{
		FileEnd: 1 << 40, NextLogicalID: storeio.PrimaryFirstDynamicLogicalID + 1000, AllocationQuantum: 4096,
	}
	view, err := storeio.OpenCompactPrimaryStripe(
		page, storeID, 0,
		storeio.PageRef{Offset: 4096, Length: uint32(extent), LogicalID: logicalID, Generation: 1, Kind: storeio.PagePrimaryLeaf},
		1, bounds,
	)
	if err != nil {
		t.Fatal(err)
	}
	return page, view, records
}

func TestStripePassthroughRoundTrip(t *testing.T) {
	const n = 256
	_, view, records := buildPassthroughTestLeaf(t, n)
	paths := [][]byte{[]byte("/id"), []byte("/amount"), []byte("/region"), []byte("/ts"), []byte("/uid"), []byte("/ip"), []byte("/url")}
	filter, err := storeio.NewUnifiedProjectionFilter(paths)
	if err != nil {
		t.Fatal(err)
	}

	var rws storeio.RawStreamWorkspace
	rows, streams, ok := rws.ExtractRawColumnStreams(&view, filter)
	if !ok || rows != n || len(streams) != len(paths) {
		t.Fatalf("ExtractRawColumnStreams: ok=%v rows=%d cols=%d", ok, rows, len(streams))
	}

	// Verify we actually exercised FOR/Delta, Dict, Timestamp, UUID, IP, and FSST.
	var sawInt, sawDict, sawTS, sawUUID, sawIP, sawFSST bool
	for _, s := range streams {
		switch s.Kind {
		case storeio.RawStreamFOR, storeio.RawStreamDelta, storeio.RawStreamDeltaPack,
			storeio.RawStreamPrefixInt, storeio.RawStreamRankAffine:
			sawInt = true
		case storeio.RawStreamDictionary:
			sawDict = true
		case storeio.RawStreamStructural:
			switch storeio.StructuralKind(s.SubKind) {
			case storeio.StructuralTimestamp:
				sawTS = true
			case storeio.StructuralUUID:
				sawUUID = true
			case storeio.StructuralIP:
				sawIP = true
			case storeio.StructuralFSST:
				sawFSST = true
			}
		}
	}
	if !sawInt || !sawDict || !sawTS || !sawUUID || !sawIP || !sawFSST {
		t.Fatalf("missing expected stream kinds: int=%v dict=%v ts=%v uuid=%v ip=%v fsst=%v",
			sawInt, sawDict, sawTS, sawUUID, sawIP, sawFSST)
	}

	// Encode two back-to-back frames to verify framing continuation.
	wire, err := AppendPassthroughBatch(nil, rows, streams)
	if err != nil {
		t.Fatal(err)
	}
	wire2, err := AppendPassthroughBatch(wire, rows, streams)
	if err != nil {
		t.Fatal(err)
	}
	if !IsPassthrough(wire2) {
		t.Fatal("IsPassthrough returned false")
	}

	var dec PassthroughDecoder
	rest, err := dec.Decode(wire2)
	if err != nil {
		t.Fatal(err)
	}
	if len(rest) != len(wire) {
		t.Fatalf("rest len=%d want=%d", len(rest), len(wire))
	}
	if dec.Rows() != n || dec.Columns() != len(paths) {
		t.Fatalf("decoded rows=%d cols=%d", dec.Rows(), dec.Columns())
	}

	// Verify exact bit-for-bit equality against normal Record JSON values.
	var cellBuf []byte
	for r := range n {
		doc := records[r].Value.Inline
		for c, p := range paths {
			got, ok := dec.DecodeColumnRow(c, r, cellBuf[:0])
			if !ok {
				t.Fatalf("row %d col %d DecodeColumnRow failed", r, c)
			}
			// Find exact token in doc: "<field>":<val>
			field := p[1:]
			marker := fmt.Appendf(nil, `"%s":`, field)
			idx := bytes.Index(doc, marker)
			if idx < 0 {
				t.Fatalf("missing field %s in %s", field, doc)
			}
			tail := doc[idx+len(marker):]
			end := 0
			if tail[0] == '"' {
				end = 1 + bytes.IndexByte(tail[1:], '"') + 1
			} else {
				for end < len(tail) && tail[end] != ',' && tail[end] != '}' {
					end++
				}
			}
			want := tail[:end]
			if !bytes.Equal(got, want) {
				t.Fatalf("row %d col %s mismatch:\ngot  %s\nwant %s", r, field, got, want)
			}
		}
	}

	// Verify direct timestamp range counting on wire bytes without formatting strings.
	tsCol := dec.Column(3).Structural()
	if tsCol == nil || tsCol.Kind() != storeio.StructuralTimestamp {
		t.Fatal("expected StructuralTimestamp column")
	}
	t0, err := tsCol.TimestampNanos(0)
	if err != nil {
		t.Fatal(err)
	}
	t9, err := tsCol.TimestampNanos(9)
	if err != nil {
		t.Fatal(err)
	}
	cnt, err := tsCol.CountTimestampRange(t0, t9, true, true)
	if err != nil || cnt != 10 {
		t.Fatalf("CountTimestampRange=[t0,t9]: cnt=%d err=%v, want 10", cnt, err)
	}

	// Verify DecodeToBlocks + DecodeColumnInts match exact row count & values.
	var bws PassthroughBlockScratch
	blocks, err := dec.DecodeToBlocks(nil, &bws)
	if err != nil || len(blocks) != len(paths) {
		t.Fatalf("DecodeToBlocks: len=%d err=%v", len(blocks), err)
	}
	ids, err := dec.DecodeColumnInts(0, nil)
	if err != nil || len(ids) != n || ids[0] != 0 || ids[n-1] != n-1 {
		t.Fatalf("DecodeColumnInts(id): len=%d err=%v", len(ids), err)
	}
	bws.Release()

	// Decode second frame.
	rest2, err := dec.Decode(rest)
	if err != nil || len(rest2) != 0 {
		t.Fatalf("second frame: rest=%d err=%v", len(rest2), err)
	}

	// ExtractRawColumnStreamsByHoles works too.
	byHole, ok := storeio.ExtractRawColumnStreamsByHoles(&view, 0, []int{0, 1}, nil)
	if !ok || len(byHole) != 2 {
		t.Fatalf("ExtractRawColumnStreamsByHoles failed: ok=%v len=%d", ok, len(byHole))
	}
	dec.Release()
}

func TestStripePassthroughCorruptFailsClosed(t *testing.T) {
	_, view, _ := buildPassthroughTestLeaf(t, 64)
	filter, err := storeio.NewUnifiedProjectionFilter([][]byte{[]byte("/id"), []byte("/ts"), []byte("/uid"), []byte("/ip"), []byte("/url")})
	if err != nil {
		t.Fatal(err)
	}
	var rws storeio.RawStreamWorkspace
	rows, streams, ok := rws.ExtractRawColumnStreams(&view, filter)
	if !ok {
		t.Fatal("ExtractRawColumnStreams failed")
	}
	valid, err := AppendPassthroughBatch(nil, rows, streams)
	if err != nil {
		t.Fatal(err)
	}

	var dec PassthroughDecoder
	if _, err := dec.Decode(valid); err != nil {
		t.Fatalf("valid frame rejected: %v", err)
	}

	cases := []struct {
		name string
		src  []byte
		cfg  func(*PassthroughDecoder)
	}{
		{"empty", nil, nil},
		{"short magic", []byte("CWP"), nil},
		{"bad magic", append([]byte("XXXX"), valid[4:]...), nil},
		{"bad version", func() []byte { b := bytes.Clone(valid); b[4] = 2; return b }(), nil},
		{"nonzero flags", func() []byte { b := bytes.Clone(valid); b[5] = 1; return b }(), nil},
		{"truncated hdr", valid[:passthroughHdrLen-1], nil},
		{"truncated body", valid[:len(valid)-1], nil},
		{"bad crc", func() []byte { b := bytes.Clone(valid); b[len(b)-1] ^= 0xff; return b }(), nil},
		{"trailing byte in body", func() []byte {
			b := bytes.Clone(valid)
			body := append(b[passthroughHdrLen:], 0)
			binary.LittleEndian.PutUint32(b[12:16], uint32(len(body)))
			b = append(b[:passthroughHdrLen], body...)
			return b
		}(), nil},
		{"max rows exceeded", valid, func(d *PassthroughDecoder) { d.MaxRows = rows - 1 }},
		{"max bytes exceeded", valid, func(d *PassthroughDecoder) { d.MaxBytes = 8 }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var d PassthroughDecoder
			if tc.cfg != nil {
				tc.cfg(&d)
			}
			if _, err := d.Decode(tc.src); !errors.Is(err, ErrCorrupt) {
				t.Fatalf("%s: got %v, want ErrCorrupt", tc.name, err)
			}
		})
	}

	// Out-of-range column/row checks.
	if _, err := dec.Decode(valid); err != nil {
		t.Fatal(err)
	}
	if _, err := dec.DecodeColumnInts(-1, nil); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("neg col: %v", err)
	}
	if _, err := dec.DecodeColumnInts(len(streams), nil); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("oob col: %v", err)
	}
	if _, ok := dec.DecodeColumnRow(0, rows, nil); ok {
		t.Fatal("expected oob row false")
	}
	// Reject wrong SubKind with valid outer CRC.
	bad := bytes.Clone(valid)
	// Corrupt first structural column's subkind and recompute CRC.
	pos := passthroughHdrLen
	for range streams {
		rawLen := int(binary.LittleEndian.Uint32(bad[pos+2 : pos+6]))
		if storeio.RawStreamKind(bad[pos]) == storeio.RawStreamStructural {
			bad[pos+1] = 250 // invalid StructuralKind
			break
		}
		pos += passthroughColHdr + rawLen
	}
	// Rewrite CRC via helper.
	body := bad[passthroughHdrLen:]
	// Recompute CRC32C with package table.
	binary.LittleEndian.PutUint32(bad[16:20], crc32Checksum(body))
	if _, err := dec.Decode(bad); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("invalid subkind accepted: %v", err)
	}
}

func crc32Checksum(b []byte) uint32 {
	var sum uint32 = 0xffffffff
	const poly uint32 = 0x82f63b78
	for _, c := range b {
		sum ^= uint32(c)
		for range 8 {
			if sum&1 != 0 {
				sum = (sum >> 1) ^ poly
			} else {
				sum >>= 1
			}
		}
	}
	return ^sum
}

func FuzzStripePassthroughDecode(f *testing.F) {
	_, view, _ := buildPassthroughTestLeaf(f, 32)
	filter, err := storeio.NewUnifiedProjectionFilter([][]byte{[]byte("/id"), []byte("/region"), []byte("/ts"), []byte("/uid"), []byte("/ip"), []byte("/url")})
	if err != nil {
		f.Fatal(err)
	}
	var rws storeio.RawStreamWorkspace
	rows, streams, ok := rws.ExtractRawColumnStreams(&view, filter)
	if !ok {
		f.Fatal("ExtractRawColumnStreams failed")
	}
	valid, err := AppendPassthroughBatch(nil, rows, streams)
	if err != nil {
		f.Fatal(err)
	}
	f.Add(valid)
	f.Add(valid[:len(valid)/2])
	f.Add([]byte("CWPT"))
	f.Fuzz(func(t *testing.T, data []byte) {
		var dec PassthroughDecoder
		dec.MaxRows = 4096
		dec.MaxBytes = 1 << 20
		if _, err := dec.Decode(data); err != nil {
			return
		}
		var bws PassthroughBlockScratch
		if _, err := dec.DecodeToBlocks(nil, &bws); err != nil {
			return
		}
		var buf []byte
		for c := range dec.Columns() {
			if dec.Rows() > 0 {
				_, _ = dec.DecodeColumnRow(c, 0, buf[:0])
			}
		}
		dec.Release()
	})
}

func TestStripePassthroughZeroAllocs(t *testing.T) {
	const n = 256
	_, view, _ := buildPassthroughTestLeaf(t, n)
	paths := [][]byte{[]byte("/id"), []byte("/amount"), []byte("/region"), []byte("/ts"), []byte("/uid"), []byte("/ip"), []byte("/url")}
	filter, err := storeio.NewUnifiedProjectionFilter(paths)
	if err != nil {
		t.Fatal(err)
	}
	var rws storeio.RawStreamWorkspace
	wire := make([]byte, 0, 64<<10)
	var dec PassthroughDecoder
	var bws PassthroughBlockScratch
	var blocks []storeio.ColumnBlock
	var intBuf []int64
	var rowBuf []byte

	encRun := func() {
		rows, streams, ok := rws.ExtractRawColumnStreams(&view, filter)
		if !ok {
			t.Fatal("ExtractRawColumnStreams failed")
		}
		var err error
		if wire, err = AppendPassthroughBatch(wire[:0], rows, streams); err != nil {
			t.Fatal(err)
		}
	}
	for range 4 {
		encRun()
	}
	if allocs := testing.AllocsPerRun(50, encRun); allocs != 0 {
		t.Fatalf("passthrough encode: %.1f allocs/run, want 0", allocs)
	}

	decRun := func() {
		if _, err := dec.Decode(wire); err != nil {
			t.Fatal(err)
		}
		var err error
		if intBuf, err = dec.DecodeColumnInts(0, intBuf); err != nil {
			t.Fatal(err)
		}
		var ok bool
		if rowBuf, ok = dec.DecodeColumnRow(3, 0, rowBuf[:0]); !ok {
			t.Fatal("DecodeColumnRow failed")
		}
		if _, err := dec.Column(3).Structural().CountTimestampRange(0, 1<<62, true, true); err != nil {
			t.Fatal(err)
		}
	}
	for range 4 {
		decRun()
	}
	if allocs := testing.AllocsPerRun(50, decRun); allocs != 0 {
		t.Fatalf("passthrough decode: %.1f allocs/run, want 0", allocs)
	}

	blocksRun := func() {
		if _, err := dec.Decode(wire); err != nil {
			t.Fatal(err)
		}
		var err error
		if blocks, err = dec.DecodeToBlocks(blocks, &bws); err != nil {
			t.Fatal(err)
		}
	}
	for range 4 {
		blocksRun()
	}
	if allocs := testing.AllocsPerRun(50, blocksRun); allocs != 0 {
		t.Fatalf("passthrough DecodeToBlocks: %.1f allocs/run, want 0", allocs)
	}
}

func BenchmarkStripePassthrough(b *testing.B) {
	const n = 1024
	_, view, records := buildPassthroughTestLeaf(b, n)
	paths := [][]byte{[]byte("/id"), []byte("/amount"), []byte("/region"), []byte("/ts"), []byte("/uid"), []byte("/ip"), []byte("/url")}
	filter, err := storeio.NewUnifiedProjectionFilter(paths)
	if err != nil {
		b.Fatal(err)
	}
	outputs := make([]int, len(paths))
	for i := range outputs {
		outputs[i] = i
	}
	_ = records

	// Extract normal ColumnBlocks using a helper cursor over the single leaf.
	var rws storeio.RawStreamWorkspace
	rows, streams, ok := rws.ExtractRawColumnStreams(&view, filter)
	if !ok {
		b.Fatal("ExtractRawColumnStreams failed")
	}
	ptWire, err := AppendPassthroughBatch(nil, rows, streams)
	if err != nil {
		b.Fatal(err)
	}
	var decPT PassthroughDecoder
	if _, err := decPT.Decode(ptWire); err != nil {
		b.Fatal(err)
	}
	var bws PassthroughBlockScratch
	leafBlocks, err := decPT.DecodeToBlocks(nil, &bws)
	if err != nil {
		b.Fatal(err)
	}

	// Normal colwire encode & decode (plain and LZ4) starting from ColumnBlocks.
	for _, mode := range []struct {
		name string
		opts Options
	}{{"normal", Options{}}, {"normal+lz4", Options{LZ4: true}}} {
		enc := NewEncoder(len(paths), mode.opts)
		buf := make([]byte, 0, 1<<20)
		b.Run(mode.name+"/enc", func(b *testing.B) {
			enc.Reset(len(paths))
			enc.AppendBlocks(n, leafBlocks, outputs)
			buf = enc.AppendBatch(buf[:0])
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				enc.Reset(len(paths))
				enc.AppendBlocks(n, leafBlocks, outputs)
				buf = enc.AppendBatch(buf[:0])
			}
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*n), "ns/row")
			b.ReportMetric(float64(len(buf))/float64(n), "B/row")
		})
		src := bytes.Clone(buf)
		var dec Decoder
		b.Run(mode.name+"/dec", func(b *testing.B) {
			if _, err := dec.Decode(src); err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				if _, err := dec.Decode(src); err != nil {
					b.Fatal(err)
				}
				for c := range len(paths) {
					if _, err := dec.Column(c); err != nil {
						b.Fatal(err)
					}
				}
			}
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*n), "ns/row")
			b.ReportMetric(float64(len(src))/float64(n), "B/row")
		})
	}

	// Passthrough encode & decode (extract raw stream -> single copy + CRC32C -> validate/decode).
	ptBuf := make([]byte, 0, len(ptWire)+64)
	b.Run("passthrough/enc", func(b *testing.B) {
		r, st, ok := rws.ExtractRawColumnStreams(&view, filter)
		if !ok {
			b.Fatal("extract failed")
		}
		ptBuf, _ = AppendPassthroughBatch(ptBuf[:0], r, st)
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			r, st, ok := rws.ExtractRawColumnStreams(&view, filter)
			if !ok {
				b.Fatal("extract failed")
			}
			var err error
			ptBuf, err = AppendPassthroughBatch(ptBuf[:0], r, st)
			if err != nil {
				b.Fatal(err)
			}
		}
		b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*n), "ns/row")
		b.ReportMetric(float64(len(ptBuf))/float64(n), "B/row")
	})
	b.Run("passthrough/dec-view", func(b *testing.B) {
		var d PassthroughDecoder
		if _, err := d.Decode(ptWire); err != nil {
			b.Fatal(err)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			if _, err := d.Decode(ptWire); err != nil {
				b.Fatal(err)
			}
		}
		b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*n), "ns/row")
		b.ReportMetric(float64(len(ptWire))/float64(n), "B/row")
	})
	b.Run("passthrough/dec-blocks", func(b *testing.B) {
		var d PassthroughDecoder
		var ws PassthroughBlockScratch
		var blks []storeio.ColumnBlock
		_, _ = d.Decode(ptWire)
		blks, _ = d.DecodeToBlocks(blks, &ws)
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			if _, err := d.Decode(ptWire); err != nil {
				b.Fatal(err)
			}
			var err error
			if blks, err = d.DecodeToBlocks(blks, &ws); err != nil {
				b.Fatal(err)
			}
		}
		b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*n), "ns/row")
		b.ReportMetric(float64(len(ptWire))/float64(n), "B/row")
	})
}
