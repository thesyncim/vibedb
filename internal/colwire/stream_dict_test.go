package colwire

import (
	"bytes"
	"compress/flate"
	"encoding/binary"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/storeio"
)

func makeStreamDictStrings(rows, card int, prefix string) [][]byte {
	out := make([][]byte, rows)
	for i := range rows {
		out[i] = fmt.Appendf(nil, "%s-%04d", prefix, i%card)
	}
	return out
}

func makeStreamTimestamps(rows, frame int) [][]byte {
	base := time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC).Add(time.Duration(frame*rows) * 10 * time.Millisecond)
	out := make([][]byte, rows)
	for i := range rows {
		out[i] = []byte(base.Add(time.Duration(i) * 10 * time.Millisecond).Format("2006-01-02T15:04:05.000Z"))
	}
	return out
}

func makeStreamUUIDs(rows, frame int) [][]byte {
	out := make([][]byte, rows)
	for i := range rows {
		n := uint64(frame*rows + i)
		out[i] = fmt.Appendf(nil, "%08x-%04x-4%03x-8%03x-%012x",
			uint32(n*2654435761), uint16(n>>16), uint16(n&0xfff), uint16((n>>4)&0xfff), n*0x9e3779b97f4a7c15&0xffffffffffff)
	}
	return out
}

func makeStreamIPv4(rows, frame int) [][]byte {
	out := make([][]byte, rows)
	for i := range rows {
		n := frame*rows + i
		out[i] = fmt.Appendf(nil, "10.%d.%d.%d", (n>>16)&255, (n>>8)&255, n&255)
	}
	return out
}

func makeStreamURLs(rows, frame int) [][]byte {
	hosts := []string{
		"https://api.example.com/v2/accounts/",
		"https://cdn.example.net/assets/images/",
		"https://auth.example.org/oauth2/token?client=",
		"https://metrics.example.io/ingest/events/",
	}
	out := make([][]byte, rows)
	for i := range rows {
		out[i] = fmt.Appendf(nil, "%sitem-%06d/status?region=us-east-1&ver=3", hosts[i%len(hosts)], (frame*rows+i)%2048)
	}
	return out
}

func makeStreamUserAgents(rows, frame int) [][]byte {
	uas := []string{
		"Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 Chrome/126.0.0.0 Safari/537.36",
		"Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 Chrome/125.0.0.0 Safari/537.36",
		"Mozilla/5.0 (iPhone; CPU iPhone OS 17_5 like Mac OS X) AppleWebKit/605.1.15 Mobile/15E148 Safari/604.1",
		"curl/8.7.1",
	}
	out := make([][]byte, rows)
	for i := range rows {
		out[i] = []byte(uas[(i+frame)%len(uas)])
	}
	return out
}

func TestStreamDictRoundTripAndDeltas(t *testing.T) {
	enc := NewStreamDictEncoder(1024)
	dec := NewStreamDictDecoder(1024)
	var sc StreamDictScratch
	var buf []byte
	var ids []uint32
	var got [][]byte

	// Frame 0: constant single value -> bitWidth == 0 (0 ID bytes).
	constRows := [][]byte{[]byte("ok"), []byte("ok"), []byte("ok"), []byte("ok")}
	var delta uint32
	var err error
	buf, delta, err = enc.EncodeFrameInto(buf[:0], constRows, &sc)
	if err != nil || delta != 1 {
		t.Fatalf("const frame: delta=%d err=%v", delta, err)
	}
	if buf[6] != 0 {
		t.Fatalf("const frame bitWidth=%d, want 0", buf[6])
	}
	ids, got, err = dec.DecodeFrameRowsInto(ids[:0], got[:0], buf)
	if err != nil {
		t.Fatalf("decode const frame: %v", err)
	}
	for i := range constRows {
		if !bytes.Equal(got[i], constRows[i]) {
			t.Fatalf("const row %d: got %q want %q", i, got[i], constRows[i])
		}
	}

	// Frame 1: introduce 16 new values.
	f1 := makeStreamDictStrings(256, 16, "region")
	buf, delta, err = enc.EncodeFrameInto(buf[:0], f1, &sc)
	if err != nil || delta != 16 {
		t.Fatalf("frame 1: delta=%d err=%v", delta, err)
	}
	ids, got, err = dec.DecodeFrameRowsInto(ids[:0], got[:0], buf)
	if err != nil {
		t.Fatalf("decode frame 1: %v", err)
	}
	for i := range f1 {
		if !bytes.Equal(got[i], f1[i]) {
			t.Fatalf("f1 row %d mismatch", i)
		}
	}

	// Frame 2: zero new entries -> deltaCount == 0 (0 dictionary bytes repeated!).
	f2 := makeStreamDictStrings(256, 16, "region")
	buf, delta, err = enc.EncodeFrameInto(buf[:0], f2, &sc)
	if err != nil || delta != 0 {
		t.Fatalf("frame 2: delta=%d err=%v, want 0", delta, err)
	}
	ids, got, err = dec.DecodeFrameRowsInto(ids[:0], got[:0], buf)
	if err != nil {
		t.Fatalf("decode frame 2: %v", err)
	}
	for i := range f2 {
		if !bytes.Equal(got[i], f2[i]) {
			t.Fatalf("f2 row %d mismatch", i)
		}
	}

	// Frame 3: mix of old + new values (deltaCount == 5), tests bitWidth bump.
	f3 := append(makeStreamDictStrings(100, 16, "region"), makeStreamDictStrings(5, 5, "new")...)
	buf, delta, err = enc.EncodeFrameInto(buf[:0], f3, &sc)
	if err != nil || delta != 5 {
		t.Fatalf("frame 3: delta=%d err=%v, want 5", delta, err)
	}
	ids, got, err = dec.DecodeFrameRowsInto(ids[:0], got[:0], buf)
	if err != nil {
		t.Fatalf("decode frame 3: %v", err)
	}
	for i := range f3 {
		if !bytes.Equal(got[i], f3[i]) {
			t.Fatalf("f3 row %d mismatch", i)
		}
	}

	// Cap enforcement rolls back encoder cleanly.
	smallEnc := NewStreamDictEncoder(3)
	if _, _, err := smallEnc.EncodeFrameInto(nil, [][]byte{[]byte("a"), []byte("b"), []byte("c"), []byte("d")}, &sc); !errors.Is(err, ErrStreamDictFull) {
		t.Fatalf("expected ErrStreamDictFull, got %v", err)
	}
	if smallEnc.EntryCount() != 0 || smallEnc.Generation() != 0 {
		t.Fatalf("encoder state leaked after ErrStreamDictFull: count=%d gen=%d", smallEnc.EntryCount(), smallEnc.Generation())
	}
}

func TestStreamDictFailClosed(t *testing.T) {
	enc := NewStreamDictEncoder(100)
	dec := NewStreamDictDecoder(100)
	var sc StreamDictScratch
	rows := makeStreamDictStrings(32, 5, "k")
	frame, _, err := enc.EncodeFrameInto(nil, rows, &sc)
	if err != nil {
		t.Fatal(err)
	}

	// Truncated inputs fail closed.
	for i := range len(frame) {
		if _, err := dec.DecodeFrameIDsInto(nil, frame[:i]); !errors.Is(err, ErrStreamDictCorrupt) {
			t.Fatalf("trunc %d: err=%v", i, err)
		}
	}
	// Bit flips fail CRC.
	for _, pos := range []int{0, 4, 6, 8, 16, 20, len(frame) / 2, len(frame) - 1} {
		bad := bytes.Clone(frame)
		bad[pos] ^= 1
		if _, err := dec.DecodeFrameIDsInto(nil, bad); !errors.Is(err, ErrStreamDictCorrupt) {
			t.Fatalf("flip %d: err=%v", pos, err)
		}
	}
	// Wrong generation fails closed without mutating decoder.
	badGen := bytes.Clone(frame)
	binary.LittleEndian.PutUint64(badGen[8:16], 99)
	binary.LittleEndian.PutUint32(badGen[len(badGen)-4:], storeio.PageChecksum(badGen[:len(badGen)-4]))
	if _, err := dec.DecodeFrameIDsInto(nil, badGen); !errors.Is(err, ErrStreamDictGeneration) {
		t.Fatalf("bad gen err=%v", err)
	}
	// Invalid bitWidth > 32 fails closed.
	badWidth := bytes.Clone(frame)
	badWidth[6] = 33
	binary.LittleEndian.PutUint32(badWidth[len(badWidth)-4:], storeio.PageChecksum(badWidth[:len(badWidth)-4]))
	if _, err := dec.DecodeFrameIDsInto(nil, badWidth); !errors.Is(err, ErrStreamDictCorrupt) {
		t.Fatalf("bad width err=%v", err)
	}
	// Out-of-range ID fails closed and rolls back delta entries.
	badID := bytes.Clone(frame)
	// First byte of packed IDs (after header + 5*(1+6) delta bytes).
	idPos := streamDictHeaderBytes + 5*7
	badID[idPos] = 7 // >= deltaCount(5)
	binary.LittleEndian.PutUint32(badID[len(badID)-4:], storeio.PageChecksum(badID[:len(badID)-4]))
	if _, err := dec.DecodeFrameIDsInto(nil, badID); !errors.Is(err, ErrStreamDictID) {
		t.Fatalf("bad id err=%v", err)
	}
	if dec.EntryCount() != 0 || dec.Generation() != 0 {
		t.Fatalf("decoder mutated on failed frame: count=%d gen=%d", dec.EntryCount(), dec.Generation())
	}
	// Nonzero padding bits in final packed byte fail closed.
	rowsOdd := [][]byte{[]byte("a"), []byte("b"), []byte("c")}
	enc2 := NewStreamDictEncoder(16)
	dec2 := NewStreamDictDecoder(16)
	fOdd, _, err := enc2.EncodeFrameInto(nil, rowsOdd, &sc)
	if err != nil {
		t.Fatal(err)
	}
	badPad := bytes.Clone(fOdd)
	badPad[len(badPad)-5] |= 0x80 // set unused top bit
	binary.LittleEndian.PutUint32(badPad[len(badPad)-4:], storeio.PageChecksum(badPad[:len(badPad)-4]))
	if _, err := dec2.DecodeFrameIDsInto(nil, badPad); !errors.Is(err, ErrStreamDictCorrupt) {
		t.Fatalf("bad padding err=%v", err)
	}
}

func TestStreamDictStructuralWireRoundTrip(t *testing.T) {
	var sc StreamDictScratch
	var wire, decodedBytes []byte
	var decodedRows [][]byte
	for _, tc := range []struct {
		name string
		rows [][]byte
		want storeio.StructuralKind
	}{
		{"timestamp", makeStreamTimestamps(128, 0), storeio.StructuralTimestamp},
		{"uuid", makeStreamUUIDs(128, 0), storeio.StructuralUUID},
		{"ipv4", makeStreamIPv4(128, 0), storeio.StructuralIP},
		{"urls", makeStreamURLs(128, 0), storeio.StructuralFSST},
		{"user_agents", makeStreamUserAgents(128, 0), storeio.StructuralFSST},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var kind storeio.StructuralKind
			wire, kind = EncodeStructuralWireInto(wire[:0], tc.rows, &sc)
			if kind != tc.want {
				t.Fatalf("kind=%v want %v", kind, tc.want)
			}
			var err error
			var gotKind storeio.StructuralKind
			decodedBytes, decodedRows, gotKind, err = DecodeStructuralWireInto(decodedBytes[:0], decodedRows[:0], wire, &sc)
			if err != nil || gotKind != tc.want || len(decodedRows) != len(tc.rows) {
				t.Fatalf("decode err=%v kind=%v rows=%d", err, gotKind, len(decodedRows))
			}
			for i := range tc.rows {
				if !bytes.Equal(decodedRows[i], tc.rows[i]) {
					t.Fatalf("row %d mismatch: got %q want %q", i, decodedRows[i], tc.rows[i])
				}
			}
			// Corrupt CRC fails closed.
			bad := bytes.Clone(wire)
			bad[len(bad)-1] ^= 0x10
			if _, _, _, err := DecodeStructuralWireInto(decodedBytes[:0], decodedRows[:0], bad, &sc); !errors.Is(err, ErrStreamDictCorrupt) {
				t.Fatalf("bad crc err=%v", err)
			}
		})
	}
}

func TestStreamDictZeroAllocs(t *testing.T) {
	enc := NewStreamDictEncoder(1024)
	dec := NewStreamDictDecoder(1024)
	var sc StreamDictScratch
	rows := makeStreamDictStrings(4096, 64, "tenant-region")
	frameBuf := make([]byte, 0, 64<<10)
	var err error
	frameBuf, _, err = enc.EncodeFrameInto(frameBuf[:0], rows, &sc)
	if err != nil {
		t.Fatal(err)
	}
	ids := make([]uint32, 4096)
	gotRows := make([][]byte, 4096)
	ids, gotRows, err = dec.DecodeFrameRowsInto(ids[:0], gotRows[:0], frameBuf)
	if err != nil {
		t.Fatal(err)
	}
	// Warm steady-state frame (deltaCount == 0).
	frame2, delta, err := enc.EncodeFrameInto(nil, rows, &sc)
	if err != nil || delta != 0 {
		t.Fatalf("delta=%d err=%v", delta, err)
	}
	if _, _, err := dec.DecodeFrameRowsInto(ids[:0], gotRows[:0], frame2); err != nil {
		t.Fatal(err)
	}

	encAllocs := testing.AllocsPerRun(50, func() {
		enc.generation = 1
		f, d, err := enc.EncodeFrameInto(frameBuf[:0], rows, &sc)
		if err != nil || d != 0 {
			t.Fatalf("enc delta=%d err=%v", d, err)
		}
		frameBuf = f
	})
	if encAllocs != 0 {
		t.Fatalf("EncodeFrameInto steady-state allocs = %v, want 0", encAllocs)
	}

	decAllocs := testing.AllocsPerRun(50, func() {
		dec.generation = 1 // replay valid frame2 (prevGen == 1)
		var err error
		ids, gotRows, err = dec.DecodeFrameRowsInto(ids[:0], gotRows[:0], frame2)
		if err != nil || len(gotRows) != len(rows) {
			t.Fatalf("dec err=%v len=%d", err, len(gotRows))
		}
	})
	if decAllocs != 0 {
		t.Fatalf("DecodeFrameRowsInto steady-state allocs = %v, want 0", decAllocs)
	}
}

func FuzzStreamDictDecode(f *testing.F) {
	enc := NewStreamDictEncoder(128)
	var sc StreamDictScratch
	frame, _, _ := enc.EncodeFrameInto(nil, makeStreamDictStrings(16, 4, "fuzz"), &sc)
	f.Add(frame)
	sw, _ := EncodeStructuralWireInto(nil, makeStreamTimestamps(16, 0), &sc)
	f.Add(sw)
	f.Fuzz(func(t *testing.T, data []byte) {
		dec := NewStreamDictDecoder(128)
		var ids []uint32
		var rows [][]byte
		_, _, _ = dec.DecodeFrameRowsInto(ids, rows, data)
		var b []byte
		var r [][]byte
		var stSc StreamDictScratch
		_, _, _, _ = DecodeStructuralWireInto(b, r, data, &stSc)
	})
}

func flateBytes(src []byte) int {
	var buf bytes.Buffer
	w, err := flate.NewWriter(&buf, flate.BestSpeed)
	if err != nil {
		panic(err)
	}
	_, _ = w.Write(src)
	_ = w.Close()
	return buf.Len()
}

func rowsJSONBytes(rows [][]byte) []byte {
	var buf bytes.Buffer
	buf.WriteByte('[')
	for i, r := range rows {
		if i > 0 {
			buf.WriteByte(',')
		}
		buf.WriteByte('"')
		buf.Write(r)
		buf.WriteByte('"')
	}
	buf.WriteByte(']')
	return buf.Bytes()
}

func TestStreamDictCorpusReport(t *testing.T) {
	const rowsPerFrame = 4096
	for _, frames := range []int{1, 2, 10, 100} {
		// Low-cardinality strings (card=16) and medium-cardinality strings (card=512).
		for _, spec := range []struct {
			name   string
			card   int
			prefix string
		}{
			{"low_card16", 16, "us-east-1-service-gateway"},
			{"med_card512", 512, "acct-region-shard-bucket"},
		} {
			enc := NewStreamDictEncoder(4096)
			var sc StreamDictScratch
			var buf []byte
			var f1Bytes, fNBytes, totalBytes, perFrameTotal, jsonTotal, flateTotal int
			for f := range frames {
				rows := makeStreamDictStrings(rowsPerFrame, spec.card, spec.prefix)
				var err error
				buf, _, err = enc.EncodeFrameInto(buf[:0], rows, &sc)
				if err != nil {
					t.Fatal(err)
				}
				if f == 0 {
					f1Bytes = len(buf)
				} else {
					fNBytes += len(buf)
				}
				totalBytes += len(buf)
				// Compare against per-frame fresh dictionary.
				fresh := NewStreamDictEncoder(4096)
				fBuf, _, _ := fresh.EncodeFrameInto(nil, rows, &sc)
				perFrameTotal += len(fBuf)
				if f < 2 || frames <= 10 {
					jb := rowsJSONBytes(rows)
					jsonTotal += len(jb)
					flateTotal += flateBytes(jb)
				}
			}
			f2Avg := 0.0
			if frames > 1 {
				f2Avg = float64(fNBytes) / float64((frames-1)*rowsPerFrame)
			}
			var jsonAvg, flateAvg float64
			sampleFrames := frames
			if frames > 10 {
				sampleFrames = 2
			}
			jsonAvg = float64(jsonTotal) / float64(sampleFrames*rowsPerFrame)
			flateAvg = float64(flateTotal) / float64(sampleFrames*rowsPerFrame)
			t.Logf("frames=%3d %-12s | json=%5.2f | flate=%5.2f | perFrame=%5.2f | f1=%5.2f | f2..N=%5.2f | total=%5.2f B/row",
				frames, spec.name, jsonAvg, flateAvg,
				float64(perFrameTotal)/float64(frames*rowsPerFrame),
				float64(f1Bytes)/float64(rowsPerFrame), f2Avg,
				float64(totalBytes)/float64(frames*rowsPerFrame))
		}
	}
	// Structural wire column report (4,096 rows).
	var sc StreamDictScratch
	var wire []byte
	for _, tc := range []struct {
		name string
		rows [][]byte
	}{
		{"timestamp_ms", makeStreamTimestamps(rowsPerFrame, 0)},
		{"uuid", makeStreamUUIDs(rowsPerFrame, 0)},
		{"ipv4", makeStreamIPv4(rowsPerFrame, 0)},
		{"urls", makeStreamURLs(rowsPerFrame, 0)},
		{"user_agents", makeStreamUserAgents(rowsPerFrame, 0)},
	} {
		var kind storeio.StructuralKind
		wire, kind = EncodeStructuralWireInto(wire[:0], tc.rows, &sc)
		jb := rowsJSONBytes(tc.rows)
		t.Logf("structural %-12s (%-9s) | json=%5.2f | flate=%5.2f | csw1=%5.2f B/row",
			tc.name, kind, float64(len(jb))/rowsPerFrame, float64(flateBytes(jb))/rowsPerFrame, float64(len(wire))/rowsPerFrame)
	}
}

func BenchmarkStreamDict(b *testing.B) {
	const rowsPerFrame = 4096
	rows := makeStreamDictStrings(rowsPerFrame, 64, "us-east-1-service-gateway")
	var sc StreamDictScratch
	enc := NewStreamDictEncoder(4096)
	dec := NewStreamDictDecoder(4096)
	frame, _, err := enc.EncodeFrameInto(nil, rows, &sc)
	if err != nil {
		b.Fatal(err)
	}
	ids := make([]uint32, rowsPerFrame)
	gotRows := make([][]byte, rowsPerFrame)
	ids, gotRows, err = dec.DecodeFrameRowsInto(ids[:0], gotRows[:0], frame)
	if err != nil {
		b.Fatal(err)
	}
	frame2, delta, err := enc.EncodeFrameInto(nil, rows, &sc)
	if err != nil || delta != 0 {
		b.Fatalf("delta=%d err=%v", delta, err)
	}
	if _, _, err := dec.DecodeFrameRowsInto(ids[:0], gotRows[:0], frame2); err != nil {
		b.Fatal(err)
	}
	encBuf := make([]byte, 0, len(frame2)+64)

	b.Run("EncodeSteady", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			enc.generation = 1
			encBuf, _, err = enc.EncodeFrameInto(encBuf[:0], rows, &sc)
			if err != nil {
				b.Fatal(err)
			}
		}
		b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*rowsPerFrame), "ns/row")
		b.ReportMetric(float64(len(encBuf))/float64(rowsPerFrame), "wireB/row")
	})
	b.Run("DecodeSteady", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			dec.generation = 1
			ids, gotRows, err = dec.DecodeFrameRowsInto(ids[:0], gotRows[:0], frame2)
			if err != nil {
				b.Fatal(err)
			}
		}
		b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*rowsPerFrame), "ns/row")
	})
}

func BenchmarkStreamDictStructural(b *testing.B) {
	const rowsPerFrame = 4096
	for _, tc := range []struct {
		name string
		rows [][]byte
	}{
		{"timestamp_ms", makeStreamTimestamps(rowsPerFrame, 0)},
		{"uuid", makeStreamUUIDs(rowsPerFrame, 0)},
		{"ipv4", makeStreamIPv4(rowsPerFrame, 0)},
		{"urls", makeStreamURLs(rowsPerFrame, 0)},
		{"user_agents", makeStreamUserAgents(rowsPerFrame, 0)},
	} {
		var sc StreamDictScratch
		encBuf := make([]byte, 0, rowsPerFrame*64)
		encBuf, _ = EncodeStructuralWireInto(encBuf[:0], tc.rows, &sc)
		decBytes := make([]byte, 0, rowsPerFrame*128)
		decRows := make([][]byte, 0, rowsPerFrame)

		b.Run("Encode/"+tc.name, func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				encBuf, _ = EncodeStructuralWireInto(encBuf[:0], tc.rows, &sc)
			}
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*rowsPerFrame), "ns/row")
			b.ReportMetric(float64(len(encBuf))/float64(rowsPerFrame), "wireB/row")
		})
		b.Run("Decode/"+tc.name, func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				var err error
				decBytes, decRows, _, err = DecodeStructuralWireInto(decBytes[:0], decRows[:0], encBuf, &sc)
				if err != nil {
					b.Fatal(err)
				}
			}
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*rowsPerFrame), "ns/row")
		})
	}
}
