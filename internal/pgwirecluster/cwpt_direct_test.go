package pgwirecluster

import (
	"bytes"
	"fmt"
	"github.com/thesyncim/vibedb/pgwire"
	"math/rand"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/colwire"
	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/store/durable"
)

func openTestCWPTVJC(t testing.TB, name string, n int, docFn func(int) []byte) *durable.Table {
	t.Helper()
	path := filepath.Join(t.TempDir(), name+".vjc")
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	tbl, err := durable.Create(f, durable.Options{Durability: durable.DurabilityBufferedVisible})
	if err != nil {
		f.Close()
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = tbl.Close() })
	for base := 0; base < n; base += 64 {
		end := min(base+64, n)
		if err := tbl.Update(func(b *durable.WriteBatch) error {
			for i := base; i < end; i++ {
				if err := b.Put(fmt.Appendf(nil, "k%08d", i), docFn(i)); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	if err := tbl.Flush(); err != nil {
		t.Fatal(err)
	}
	return tbl
}

func cwptRich8ColDocs(n int) func(int) []byte {
	rng := rand.New(rand.NewSource(777))
	tenants := []string{"acme", "globex", "initech", "umbrella", "stark", "wayne", "soylent", "oscorp"}
	statuses := []string{"ok", "ok", "ok", "warn", "err"}
	t0 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	docs := make([][]byte, n)
	for i := range n {
		ts := t0.Add(time.Duration(i) * time.Second).Format(time.RFC3339Nano)
		cents := int64(50 + rng.Intn(99950))
		uid := fmt.Sprintf("%08x-%04x-4%03x-a%03x-%012x", i, i&0xffff, i&0xfff, (i*7)&0xfff, uint64(i)*2654435761)
		ip := fmt.Sprintf("10.%d.%d.%d", rng.Intn(256), rng.Intn(256), rng.Intn(256))
		url := fmt.Sprintf("https://api.example.com/v1/tenants/%s/orders/%d?status=%s", tenants[i%len(tenants)], i, statuses[i%len(statuses)])
		docs[i] = fmt.Appendf(nil,
			`{"id":%d,"ts":%q,"tenant":%q,"status":%q,"uid":%q,"ip":%q,"url":%q,"price":%d.%02d}`,
			i+1, ts, tenants[i%len(tenants)], statuses[i%len(statuses)], uid, ip, url, cents/100, cents%100,
		)
	}
	return func(i int) []byte { return docs[i] }
}

func cwptOpt24Docs(n int) func(int) []byte {
	rng := rand.New(rand.NewSource(999))
	docs := make([][]byte, n)
	for i := range n {
		var buf bytes.Buffer
		fmt.Fprintf(&buf, `{"id":%d,"tenant":"t%02d"`, i+1, i%8)
		for k := range 12 {
			if rng.Intn(3) == 0 {
				fmt.Fprintf(&buf, `,"opt%02d":%d`, k, i+k)
			}
		}
		buf.WriteByte('}')
		docs[i] = buf.Bytes()
	}
	return func(i int) []byte { return docs[i] }
}

func cwptALPMixedDocs(n int) func(int) []byte {
	rng := rand.New(rand.NewSource(55))
	specials := []string{"1.5e-4", "19.990", "-0.00", "2.5E+3", "0.0001"}
	docs := make([][]byte, n)
	for i := range n {
		var val string
		if i%20 == 7 {
			val = specials[(i/20)%len(specials)]
		} else {
			cents := int64(-5000 + rng.Intn(50000))
			if cents == 0 {
				cents = 1
			}
			if cents < 0 {
				v := -cents
				val = fmt.Sprintf("-%d.%02d", v/100, v%100)
			} else {
				val = fmt.Sprintf("%d.%02d", cents/100, cents%100)
			}
		}
		docs[i] = fmt.Appendf(nil, `{"id":%d,"val":%s}`, i+1, val)
	}
	return func(i int) []byte { return docs[i] }
}

func appendCWPTTestFrame(dst []byte, frame durable.RawStreamFrame) ([]byte, error) {
	switch frame.Kind {
	case durable.RawFrameSingle:
		return colwire.AppendPassthroughBatch(dst, frame.Rows, frame.Streams)
	case durable.RawFrameMasked:
		return colwire.AppendMaskedPassthroughBatch(dst, frame.Rows, frame.Masked)
	case durable.RawFrameMultiShape:
		return colwire.AppendMultiShapePassthroughBatch(dst, frame.Multi)
	default:
		return dst, fmt.Errorf("unknown frame kind %d", frame.Kind)
	}
}

func encodeTableViaRowEncoderOracle(
	t testing.TB,
	tbl *durable.Table,
	pf *durable.ProjectionFilter,
	cols []column,
	formats []int16,
) []byte {
	t.Helper()
	outputs := make([]int, len(cols))
	for i := range outputs {
		outputs[i] = i
	}
	var snap durable.Snapshot
	if err := tbl.SnapshotInto(&snap); err != nil {
		t.Fatal(err)
	}
	defer snap.Close()
	var blkWS durable.ColumnBlockScratch
	enc := colwire.NewEncoder(len(cols), colwire.Options{})
	var wire []byte
	if _, err := snap.VisitColumnBlocks(pf, nil, nil, false, -1, 0, nil, &blkWS, func(rows int, blocks []storeio.ColumnBlock) error {
		enc.Reset(len(cols))
		enc.AppendBlocks(rows, blocks, outputs)
		wire = enc.AppendBatch(wire)
		return nil
	}, func(raw []byte) error {
		t.Fatalf("unexpected row fallback")
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	var dec colwire.Decoder
	var re pgwire.CellRowEncoder
	var out []byte
	rem := wire
	for len(rem) > 0 {
		var err error
		rem, err = dec.Decode(rem)
		if err != nil {
			t.Fatalf("oracle colwire decode: %v", err)
		}
		out = encodeViaRowEncoder(t, &dec, &re, out, cols, formats)
	}
	dec.Release()
	return out
}

func TestCWPTToPGWireMatchesRowEncoder(t *testing.T) {
	const n = 4096
	richOIDs := []int32{oidInt8, oidTimestamptz, oidText, oidText, oidUUID, oidText, oidText, oidNumeric}
	richCols := []column{
		{name: "id", typ: typeInt8},
		{name: "ts", typ: typeTimestamptz},
		{name: "tenant", typ: typeText},
		{name: "status", typ: typeText},
		{name: "uid", typ: typeUUID},
		{name: "ip", typ: typeText},
		{name: "url", typ: typeText},
		{name: "price", typ: typeNumeric},
	}
	cases := []struct {
		name    string
		paths   []string
		doc     func(int) []byte
		oids    []int32
		cols    []column
		formats []int16
	}{
		{
			name:    "rich_8col_text",
			paths:   []string{"/id", "/ts", "/tenant", "/status", "/uid", "/ip", "/url", "/price"},
			doc:     cwptRich8ColDocs(n),
			oids:    richOIDs,
			cols:    richCols,
			formats: []int16{formatText},
		},
		{
			name:    "rich_8col_binary",
			paths:   []string{"/id", "/ts", "/tenant", "/status", "/uid", "/ip", "/url", "/price"},
			doc:     cwptRich8ColDocs(n),
			oids:    richOIDs,
			cols:    richCols,
			formats: []int16{formatBinary},
		},
		{
			name:    "rich_8col_mixed",
			paths:   []string{"/id", "/ts", "/tenant", "/status", "/uid", "/ip", "/url", "/price"},
			doc:     cwptRich8ColDocs(n),
			oids:    richOIDs,
			cols:    richCols,
			formats: []int16{formatBinary, formatText, formatText, formatBinary, formatBinary, formatText, formatText, formatBinary},
		},
		{
			name:    "opt24_union_binary",
			paths:   []string{"/id", "/tenant", "/opt00", "/opt03", "/opt07"},
			doc:     cwptOpt24Docs(n),
			oids:    []int32{oidInt4, oidText, oidInt8, oidInt4, oidInt8},
			cols:    []column{{typ: typeInt4}, {typ: typeText}, {typ: typeInt8}, {typ: typeInt4}, {typ: typeInt8}},
			formats: []int16{formatBinary},
		},
		{
			name:    "alp_mixed_json",
			paths:   []string{"/id", "/val"},
			doc:     cwptALPMixedDocs(n),
			oids:    []int32{oidInt8, oidJSON},
			cols:    []column{{typ: typeInt8}, {typ: typeJSON}},
			formats: []int16{formatText},
		},
		{
			name:    "alp_mixed_jsonb_binary",
			paths:   []string{"/id", "/val"},
			doc:     cwptALPMixedDocs(n),
			oids:    []int32{oidInt8, oidJSONB},
			cols:    []column{{typ: typeInt8}, {typ: typeJSONB}},
			formats: []int16{formatBinary},
		},
		{
			name:    "alp_mixed_numeric_text",
			paths:   []string{"/id", "/val"},
			doc:     cwptALPMixedDocs(n),
			oids:    []int32{oidInt8, oidNumeric},
			cols:    []column{{typ: typeInt8}, {typ: typeNumeric}},
			formats: []int16{formatText},
		},
		{
			name:    "alp_mixed_numeric_binary",
			paths:   []string{"/id", "/val"},
			doc:     cwptALPMixedDocs(n),
			oids:    []int32{oidInt8, oidNumeric},
			cols:    []column{{typ: typeInt8}, {typ: typeNumeric}},
			formats: []int16{formatBinary},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tbl := openTestCWPTVJC(t, tc.name, n, tc.doc)
			pf, err := durable.NewProjectionFilter(tc.paths)
			if err != nil {
				t.Fatal(err)
			}
			var ws durable.RawStreamScratch
			defer ws.Close()
			var cwpt []byte
			res, err := tbl.VisitRawColumnStreams(pf, nil, nil, false, nil, &ws, func(frame durable.RawStreamFrame) error {
				var aerr error
				cwpt, aerr = appendCWPTTestFrame(cwpt, frame)
				return aerr
			})
			if err != nil || !res.Handled || res.Rows != n {
				t.Fatalf("VisitRawColumnStreams res=%+v err=%v", res, err)
			}

			var w CWPTDataRowWriter
			got, err := w.AppendCWPT(nil, cwpt, tc.oids, tc.formats)
			if err != nil {
				t.Fatalf("AppendCWPT: %v", err)
			}
			want := encodeTableViaRowEncoderOracle(t, tbl, pf, tc.cols, tc.formats)
			if !bytes.Equal(got, want) {
				minLen := min(len(got), len(want))
				diff := -1
				for i := range minLen {
					if got[i] != want[i] {
						diff = i
						break
					}
				}
				t.Fatalf("byte mismatch at %d (got len=%d want len=%d):\n got=%q\nwant=%q",
					diff, len(got), len(want),
					got[max(0, diff-16):min(len(got), diff+48)],
					want[max(0, diff-16):min(len(want), diff+48)])
			}
		})
	}
}

func TestCWPTToPGWireFilteredAndCorrupt(t *testing.T) {
	const n = 512
	tbl := openTestCWPTVJC(t, "filtered", n, cwptRich8ColDocs(n))
	pf, err := durable.NewProjectionFilter([]string{"/id", "/price"})
	if err != nil {
		t.Fatal(err)
	}
	var ws durable.RawStreamScratch
	defer ws.Close()
	var cwpt []byte
	if _, err := tbl.VisitRawColumnStreams(pf, nil, nil, false, nil, &ws, func(frame durable.RawStreamFrame) error {
		var aerr error
		cwpt, aerr = appendCWPTTestFrame(cwpt, frame)
		return aerr
	}); err != nil {
		t.Fatal(err)
	}

	oids := []int32{oidInt8, oidNumeric}
	formats := []int16{formatBinary}
	var w CWPTDataRowWriter
	var dec colwire.PassthroughDecoder
	var sel []uint32
	rem := cwpt
	var filtered []byte
	lo := storeio.ALPDecimal{Mant: 10000, Scale: 2}
	hi := storeio.ALPDecimal{Mant: 25000, Scale: 2}
	totalKept := 0
	for len(rem) > 0 {
		rem, err = dec.Decode(rem)
		if err != nil {
			t.Fatal(err)
		}
		sel, err = dec.FilterALPDecimalRangeInto(1, sel, lo, hi, true, true)
		if err != nil {
			t.Fatal(err)
		}
		totalKept += len(sel)
		filtered, err = w.AppendFrame(filtered, &dec, oids, formats, sel)
		if err != nil {
			t.Fatal(err)
		}
	}
	dec.Release()
	w.Release()
	if totalKept == 0 || bytes.Count(filtered, []byte{'D'}) == 0 {
		t.Fatalf("expected non-empty filtered DataRows, totalKept=%d", totalKept)
	}
	// Corrupt CRC fails closed.
	bad := append([]byte(nil), cwpt...)
	bad[len(bad)-1] ^= 0xff
	if _, err := w.AppendCWPT(nil, bad, oids, formats); err == nil {
		t.Fatal("expected error on corrupt CWPT CRC")
	}
	// Truncated fails closed.
	if _, err := w.AppendCWPT(nil, cwpt[:len(cwpt)-5], oids, formats); err == nil {
		t.Fatal("expected error on truncated CWPT")
	}
}

func TestCWPTToPGWireZeroAllocs(t *testing.T) {
	const n = 4096
	tbl := openTestCWPTVJC(t, "zero_alloc", n, cwptRich8ColDocs(n))
	pf, err := durable.NewProjectionFilter([]string{"/id", "/ts", "/tenant", "/status", "/uid", "/ip", "/url", "/price"})
	if err != nil {
		t.Fatal(err)
	}
	oids := []int32{oidInt8, oidTimestamptz, oidText, oidText, oidUUID, oidText, oidText, oidNumeric}
	var ws durable.RawStreamScratch
	defer ws.Close()
	var w CWPTDataRowWriter
	cwpt := make([]byte, 0, 1<<20)
	out := make([]byte, 0, 2<<20)

	for _, tc := range []struct {
		name    string
		formats []int16
	}{
		{"text", []int16{formatText}},
		{"binary", []int16{formatBinary}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			run := func() error {
				cwpt = cwpt[:0]
				res, err := tbl.VisitRawColumnStreams(pf, nil, nil, false, nil, &ws, func(frame durable.RawStreamFrame) error {
					var aerr error
					cwpt, aerr = appendCWPTTestFrame(cwpt, frame)
					return aerr
				})
				if err != nil || !res.Handled || res.Rows != n {
					return fmt.Errorf("visit: res=%+v err=%v", res, err)
				}
				out, err = w.AppendCWPT(out[:0], cwpt, oids, tc.formats)
				return err
			}
			if err := run(); err != nil {
				t.Fatalf("warmup: %v", err)
			}
			if a := testing.AllocsPerRun(20, func() {
				if err := run(); err != nil {
					t.Fatal(err)
				}
			}); a != 0 {
				t.Fatalf("disk->CWPT->PGv3 (%s) allocated %.2f times, want 0", tc.name, a)
			}
		})
	}
}

func FuzzCWPTToPGWire(f *testing.F) {
	tbl := openTestCWPTVJC(f, "fuzz", 128, cwptRich8ColDocs(128))
	pf, _ := durable.NewProjectionFilter([]string{"/id", "/ts", "/tenant", "/status", "/uid", "/ip", "/url", "/price"})
	var ws durable.RawStreamScratch
	defer ws.Close()
	var seed []byte
	_, _ = tbl.VisitRawColumnStreams(pf, nil, nil, false, nil, &ws, func(frame durable.RawStreamFrame) error {
		var err error
		seed, err = appendCWPTTestFrame(seed, frame)
		return err
	})
	f.Add(seed)
	f.Add([]byte("CWPT"))
	f.Add([]byte{})
	oids := []int32{oidInt8, oidTimestamptz, oidText, oidText, oidUUID, oidText, oidText, oidNumeric}
	f.Fuzz(func(t *testing.T, data []byte) {
		var w CWPTDataRowWriter
		w.MaxRows = 4096
		w.MaxBytes = 1 << 20
		_, _ = w.AppendCWPT(nil, data, oids, []int16{formatText})
		_, _ = w.AppendCWPT(nil, data, oids, []int16{formatBinary})
	})
}

func BenchmarkCWPTToPGWireEndToEnd(b *testing.B) {
	const n = 4096
	tbl := openTestCWPTVJC(b, "bench_e2e", n, cwptRich8ColDocs(n))
	pf, err := durable.NewProjectionFilter([]string{"/id", "/ts", "/tenant", "/status", "/uid", "/ip", "/url", "/price"})
	if err != nil {
		b.Fatal(err)
	}
	oids := []int32{oidInt8, oidTimestamptz, oidText, oidText, oidUUID, oidText, oidText, oidNumeric}
	cols := []column{
		{typ: typeInt8}, {typ: typeTimestamptz}, {typ: typeText}, {typ: typeText},
		{typ: typeUUID}, {typ: typeText}, {typ: typeText}, {typ: typeNumeric},
	}
	outputs := []int{0, 1, 2, 3, 4, 5, 6, 7}

	for _, fmts := range []struct {
		name    string
		formats []int16
	}{
		{"text", []int16{formatText}},
		{"binary", []int16{formatBinary}},
	} {
		b.Run("CWPTDirect_"+fmts.name, func(b *testing.B) {
			var ws durable.RawStreamScratch
			defer ws.Close()
			var w CWPTDataRowWriter
			cwpt := make([]byte, 0, 1<<20)
			out := make([]byte, 0, 2<<20)
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				cwpt = cwpt[:0]
				res, err := tbl.VisitRawColumnStreams(pf, nil, nil, false, nil, &ws, func(frame durable.RawStreamFrame) error {
					var aerr error
					cwpt, aerr = appendCWPTTestFrame(cwpt, frame)
					return aerr
				})
				if err != nil || !res.Handled {
					b.Fatalf("visit: %+v %v", res, err)
				}
				out, err = w.AppendCWPT(out[:0], cwpt, oids, fmts.formats)
				if err != nil {
					b.Fatal(err)
				}
			}
			b.ReportMetric(float64(len(out))/float64(n), "pgB/row")
			b.ReportMetric(float64(len(cwpt))/float64(n), "cwptB/row")
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*n), "ns/row")
		})

		b.Run("LegacyBlocksToColwireToRowEncoder_"+fmts.name, func(b *testing.B) {
			var snap durable.Snapshot
			var blkWS durable.ColumnBlockScratch
			enc := colwire.NewEncoder(8, colwire.Options{})
			var dec colwire.Decoder
			var cdw ColwireDataRowWriter
			wire := make([]byte, 0, 1<<20)
			out := make([]byte, 0, 2<<20)
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				wire = wire[:0]
				out = out[:0]
				if err := tbl.SnapshotInto(&snap); err != nil {
					b.Fatal(err)
				}
				_, err := snap.VisitColumnBlocks(pf, nil, nil, false, -1, 0, nil, &blkWS, func(rows int, blocks []storeio.ColumnBlock) error {
					enc.Reset(8)
					enc.AppendBlocks(rows, blocks, outputs)
					wire = enc.AppendBatch(wire)
					return nil
				}, func(raw []byte) error {
					b.Fatal("unexpected row fallback")
					return nil
				})
				_ = snap.Close()
				if err != nil {
					b.Fatal(err)
				}
				rem := wire
				for len(rem) > 0 {
					var derr error
					rem, derr = dec.Decode(rem)
					if derr != nil {
						b.Fatal(derr)
					}
					out, derr = cdw.AppendBatch(out, &dec, directCols(cols), fmts.formats)
					if derr != nil {
						b.Fatalf("cdw: err=%v", derr)
					}
				}
			}
			dec.Release()
			cdw.Release()
			b.ReportMetric(float64(len(out))/float64(n), "pgB/row")
			b.ReportMetric(float64(len(wire))/float64(n), "colwireB/row")
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*n), "ns/row")
		})
	}
}
