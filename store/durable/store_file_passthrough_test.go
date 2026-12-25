package durable_test

import (
	"bytes"
	"compress/flate"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/alloctest"
	"github.com/thesyncim/vibedb/internal/colwire"
	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/store/durable"
)

func openCWPTTestTable(t testing.TB, name string, opts durable.Options, n int, docFn func(int) []byte) *durable.Table {
	t.Helper()
	path := filepath.Join(t.TempDir(), name+".vjc")
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	tbl, err := durable.Create(f, opts)
	if err != nil {
		f.Close()
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = tbl.Close()
	})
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

func makeALPCorpora(n int) []struct {
	name  string
	field string
	doc   func(int) []byte
} {
	prices := make([][]byte, n)
	{
		rng := rand.New(rand.NewSource(11))
		for i := range n {
			cents := int64(50 + rng.Intn(99950))
			prices[i] = fmt.Appendf(nil, "%d.%02d", cents/100, cents%100)
		}
	}
	geoLat := make([][]byte, n)
	{
		rng := rand.New(rand.NewSource(22))
		for i := range n {
			micro := int64(37_700_000 + rng.Intn(120_000))
			geoLat[i] = fmt.Appendf(nil, "%d.%06d", micro/1_000_000, micro%1_000_000)
		}
	}
	sensor := make([][]byte, n)
	{
		rng := rand.New(rand.NewSource(44))
		milli := int64(21_500)
		for i := range n {
			milli += int64(rng.Intn(11) - 4)
			sensor[i] = fmt.Appendf(nil, "%d.%03d", milli/1000, milli%1000)
		}
	}
	mixed := make([][]byte, n)
	{
		rng := rand.New(rand.NewSource(55))
		specials := []string{"1.5e-4", "19.990", "-0.00", "2.5E+3", "0.0001"}
		for i := range n {
			if i%20 == 7 {
				mixed[i] = []byte(specials[(i/20)%len(specials)])
				continue
			}
			cents := int64(-5000 + rng.Intn(50000))
			if cents == 0 {
				cents = 1
			}
			if cents < 0 {
				v := -cents
				mixed[i] = fmt.Appendf(nil, "-%d.%02d", v/100, v%100)
			} else {
				mixed[i] = fmt.Appendf(nil, "%d.%02d", cents/100, cents%100)
			}
		}
	}
	return []struct {
		name  string
		field string
		doc   func(int) []byte
	}{
		{"prices_2dp", "/price", func(i int) []byte { return fmt.Appendf(nil, `{"id":%d,"price":%s}`, i, prices[i]) }},
		{"geo_lat_6dp", "/lat", func(i int) []byte { return fmt.Appendf(nil, `{"id":%d,"lat":%s}`, i, geoLat[i]) }},
		{"sensor_monotonic_3dp", "/temp", func(i int) []byte { return fmt.Appendf(nil, `{"id":%d,"temp":%s}`, i, sensor[i]) }},
		{"mixed_sci_exceptions", "/val", func(i int) []byte { return fmt.Appendf(nil, `{"id":%d,"val":%s}`, i, mixed[i]) }},
	}
}

func makeRich8ColDoc(n int) func(int) []byte {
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

func makeOpt24UnionDoc(n int) func(int) []byte {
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

func appendCWPTFrame(dst []byte, frame durable.RawStreamFrame) ([]byte, error) {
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

func blockValueAt(b *storeio.ColumnBlock, row int, dst []byte) ([]byte, bool) {
	if b.Kind == storeio.ColumnBlockMissing {
		return dst, false
	}
	if len(b.Nulls) != 0 && (b.Nulls[row>>6]&(uint64(1)<<uint(row&63))) != 0 {
		return dst, false
	}
	dense := row
	if len(b.Nulls) != 0 {
		dense = 0
		for r := range row {
			if (b.Nulls[r>>6] & (uint64(1) << uint(r&63))) == 0 {
				dense++
			}
		}
	}
	switch b.Kind {
	case storeio.ColumnBlockInts:
		return strconv.AppendInt(dst, b.Ints[dense], 10), true
	case storeio.ColumnBlockDict:
		return append(dst, b.Entries[b.Codes[dense]]...), true
	case storeio.ColumnBlockJSON:
		sp := b.Spans[dense]
		return append(dst, b.Data[sp.Start:sp.End]...), true
	default:
		return dst, false
	}
}

func TestDurableCWPTPassthroughMatchesVisitColumnBlocks(t *testing.T) {
	const n = 4096
	corpora := []struct {
		name  string
		paths []string
		doc   func(int) []byte
	}{
		{
			name:  "rich_8col_with_alp",
			paths: []string{"/id", "/ts", "/tenant", "/status", "/uid", "/ip", "/url", "/price"},
			doc:   makeRich8ColDoc(n),
		},
		{
			name:  "opt24_union",
			paths: []string{"/id", "/tenant", "/opt00", "/opt03", "/opt07"},
			doc:   makeOpt24UnionDoc(n),
		},
	}
	for _, alp := range makeALPCorpora(n) {
		corpora = append(corpora, struct {
			name  string
			paths []string
			doc   func(int) []byte
		}{name: alp.name, paths: []string{"/id", alp.field}, doc: alp.doc})
	}

	for _, tc := range corpora {
		t.Run(tc.name, func(t *testing.T) {
			tbl := openCWPTTestTable(t, tc.name, durable.Options{Durability: durable.DurabilityBufferedVisible}, n, tc.doc)
			pf, err := durable.NewProjectionFilter(tc.paths)
			if err != nil {
				t.Fatal(err)
			}
			var rawWS durable.RawStreamScratch
			defer rawWS.Close()
			var wire []byte
			var sawALP bool
			res, err := tbl.VisitRawColumnStreams(pf, nil, nil, false, nil, &rawWS, func(frame durable.RawStreamFrame) error {
				if frame.Kind == durable.RawFrameSingle {
					for _, st := range frame.Streams {
						if st.Kind == storeio.RawStreamStructural && st.SubKind == uint8(storeio.StructuralALP) {
							sawALP = true
						}
					}
				}
				var aerr error
				wire, aerr = appendCWPTFrame(wire, frame)
				return aerr
			})
			if err != nil {
				t.Fatalf("VisitRawColumnStreams: %v", err)
			}
			if !res.Handled || res.Rows != n {
				t.Fatalf("VisitRawColumnStreams Handled=%v Rows=%d, want true/%d", res.Handled, res.Rows, n)
			}
			if tc.name == "rich_8col_with_alp" || tc.name == "prices_2dp" || tc.name == "sensor_monotonic_3dp" || tc.name == "mixed_sci_exceptions" {
				if !sawALP {
					t.Fatalf("expected StructuralALP raw stream for %s", tc.name)
				}
			}

			var dec colwire.PassthroughDecoder
			var pws colwire.PassthroughBlockScratch
			var gotCols []storeio.ColumnBlock
			var gotRows [][]string
			rem := wire
			for len(rem) > 0 {
				var derr error
				rem, derr = dec.Decode(rem)
				if derr != nil {
					t.Fatalf("PassthroughDecoder.Decode: %v", derr)
				}
				if dec.Columns() != len(tc.paths) {
					t.Fatalf("cols=%d want %d", dec.Columns(), len(tc.paths))
				}
				if gotCols, derr = dec.DecodeToBlocks(gotCols, &pws); derr != nil {
					t.Fatalf("DecodeToBlocks: %v", derr)
				}
				var b1 []byte
				for r := range dec.Rows() {
					row := make([]string, len(tc.paths))
					for c := range tc.paths {
						b1, ok := blockValueAt(&gotCols[c], r, b1[:0])
						if ok {
							row[c] = string(b1)
						} else {
							row[c] = "<MISSING>"
						}
					}
					gotRows = append(gotRows, row)
				}
			}
			dec.Release()
			pws.Release()

			var snap durable.Snapshot
			if err := tbl.SnapshotInto(&snap); err != nil {
				t.Fatal(err)
			}
			defer snap.Close()
			var blkWS durable.ColumnBlockScratch
			var wantRows [][]string
			_, err = snap.VisitColumnBlocks(pf, nil, nil, false, -1, 0, nil, &blkWS, func(rows int, cols []storeio.ColumnBlock) error {
				var b2 []byte
				for r := range rows {
					row := make([]string, len(tc.paths))
					for c := range tc.paths {
						b2, ok := blockValueAt(&cols[c], r, b2[:0])
						if ok {
							row[c] = string(b2)
						} else {
							row[c] = "<MISSING>"
						}
					}
					wantRows = append(wantRows, row)
				}
				return nil
			}, func(raw []byte) error {
				t.Fatalf("unexpected row fallback on clean table %s", tc.name)
				return nil
			})
			if err != nil {
				t.Fatal(err)
			}
			if len(gotRows) != len(wantRows) {
				t.Fatalf("row count got=%d want=%d", len(gotRows), len(wantRows))
			}
			for r := range wantRows {
				if !slices.Equal(gotRows[r], wantRows[r]) {
					t.Fatalf("row %d mismatch:\n got=%v\nwant=%v", r, gotRows[r], wantRows[r])
				}
			}

			if tc.name == "rich_8col_with_alp" || tc.name == "prices_2dp" || tc.name == "mixed_sci_exceptions" {
				priceCol := len(tc.paths) - 1
				lo := storeio.ALPDecimal{Mant: 10000, Scale: 2}
				hi := storeio.ALPDecimal{Mant: 25000, Scale: 2}
				rem = wire
				rowOff := 0
				var sel []uint32
				totalCnt := 0
				totalSel := 0
				for len(rem) > 0 {
					var derr error
					rem, derr = dec.Decode(rem)
					if derr != nil {
						t.Fatal(derr)
					}
					cnt, err := dec.CountALPDecimalRange(priceCol, lo, hi, true, true)
					if err != nil {
						t.Fatalf("CountALPDecimalRange: %v", err)
					}
					sel, err = dec.FilterALPDecimalRangeInto(priceCol, sel, lo, hi, true, true)
					if err != nil {
						t.Fatalf("FilterALPDecimalRangeInto: %v", err)
					}
					if cnt != len(sel) {
						t.Fatalf("count=%d != len(sel)=%d", cnt, len(sel))
					}
					totalCnt += cnt
					totalSel += len(sel)
					rowOff += dec.Rows()
				}
				if rowOff != n || totalCnt == 0 || totalCnt != totalSel {
					t.Fatalf("ALP pushdown totals rows=%d cnt=%d sel=%d", rowOff, totalCnt, totalSel)
				}
			}
		})
	}
}

func TestDurableCWPTPassthroughDeclinesDirtyOverlay(t *testing.T) {
	tbl := openCWPTTestTable(t, "dirty_overlay", durable.Options{Durability: durable.DurabilityBufferedVisible}, 256, makeRich8ColDoc(256))
	pf, err := durable.NewProjectionFilter([]string{"/id", "/price"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tbl.Put([]byte("k99999999"), []byte(`{"id":9999,"price":42.50}`)); err != nil {
		t.Fatal(err)
	}
	if tbl.Stats().PrimaryOverlayDirtyBuckets == 0 {
		t.Fatal("expected pending overlay write")
	}
	var ws durable.RawStreamScratch
	defer ws.Close()
	called := 0
	res, err := tbl.VisitRawColumnStreams(pf, nil, nil, false, nil, &ws, func(frame durable.RawStreamFrame) error {
		called++
		return nil
	})
	if err != nil {
		t.Fatalf("VisitRawColumnStreams: %v", err)
	}
	if res.Handled || called != 0 {
		t.Fatalf("expected Handled=false and 0 callbacks on dirty overlay, got Handled=%v called=%d", res.Handled, called)
	}
}

func TestDurableCWPTPassthroughZeroAllocs(t *testing.T) {
	const n = 4096
	tbl := openCWPTTestTable(t, "zero_alloc", durable.Options{Durability: durable.DurabilityBufferedVisible}, n, makeRich8ColDoc(n))
	pf, err := durable.NewProjectionFilter([]string{"/id", "/ts", "/tenant", "/status", "/uid", "/ip", "/url", "/price"})
	if err != nil {
		t.Fatal(err)
	}
	var ws durable.RawStreamScratch
	defer ws.Close()
	var dec colwire.PassthroughDecoder
	wire := make([]byte, 0, 1<<20)
	sel := make([]uint32, 0, 512)
	loTS := time.Date(2026, 1, 1, 0, 5, 0, 0, time.UTC).UnixNano()
	hiTS := time.Date(2026, 1, 1, 0, 20, 0, 0, time.UTC).UnixNano()
	loPrice := storeio.ALPDecimal{Mant: 10000, Scale: 2}
	hiPrice := storeio.ALPDecimal{Mant: 25000, Scale: 2}
	tenantNeedle := []byte(`"acme"`)

	run := func() error {
		wire = wire[:0]
		res, err := tbl.VisitRawColumnStreams(pf, nil, nil, false, nil, &ws, func(frame durable.RawStreamFrame) error {
			var aerr error
			wire, aerr = appendCWPTFrame(wire, frame)
			return aerr
		})
		if err != nil || !res.Handled || res.Rows != n {
			return fmt.Errorf("visit: res=%+v err=%v", res, err)
		}
		rem := wire
		for len(rem) > 0 {
			rem, err = dec.Decode(rem)
			if err != nil {
				return err
			}
			if sel, err = dec.FilterIntRangeInto(0, sel, 100, 1000); err != nil {
				return err
			}
			if sel, err = dec.FilterTimestampRangeInto(1, sel, loTS, hiTS, true, true); err != nil {
				return err
			}
			if sel, err = dec.FilterDictEqInto(2, sel, tenantNeedle); err != nil {
				return err
			}
			if sel, err = dec.FilterALPDecimalRangeInto(7, sel, loPrice, hiPrice, true, true); err != nil {
				return err
			}
		}
		dec.Release()
		return nil
	}
	if err := run(); err != nil {
		t.Fatalf("warmup: %v", err)
	}
	if a := alloctest.PerRun(20, func() {
		if err := run(); err != nil {
			t.Fatal(err)
		}
	}); a != 0 {
		t.Fatalf("end-to-end live .vjc -> CWPT -> pushdown allocated %.2f times, want 0", a)
	}
}

func BenchmarkDurableCWPTPassthrough(b *testing.B) {
	const n = 4096
	tbl := openCWPTTestTable(b, "bench_cwpt", durable.Options{Durability: durable.DurabilityBufferedVisible}, n, makeRich8ColDoc(n))
	pf, err := durable.NewProjectionFilter([]string{"/id", "/ts", "/tenant", "/status", "/uid", "/ip", "/url", "/price"})
	if err != nil {
		b.Fatal(err)
	}
	outputs := []int{0, 1, 2, 3, 4, 5, 6, 7}
	loPrice := storeio.ALPDecimal{Mant: 10000, Scale: 2}
	hiPrice := storeio.ALPDecimal{Mant: 25000, Scale: 2}

	b.Run("CWPT_Encode_4096x8", func(b *testing.B) {
		var ws durable.RawStreamScratch
		defer ws.Close()
		wire := make([]byte, 0, 1<<20)
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			wire = wire[:0]
			res, err := tbl.VisitRawColumnStreams(pf, nil, nil, false, nil, &ws, func(frame durable.RawStreamFrame) error {
				var aerr error
				wire, aerr = appendCWPTFrame(wire, frame)
				return aerr
			})
			if err != nil || !res.Handled {
				b.Fatalf("res=%+v err=%v", res, err)
			}
		}
		b.ReportMetric(float64(len(wire))/float64(n), "wireB/row")
		b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*n), "ns/row")
	})

	b.Run("CWPT_DecodeAndALPPushdown_4096x8", func(b *testing.B) {
		var ws durable.RawStreamScratch
		defer ws.Close()
		wire := make([]byte, 0, 1<<20)
		if _, err := tbl.VisitRawColumnStreams(pf, nil, nil, false, nil, &ws, func(frame durable.RawStreamFrame) error {
			var aerr error
			wire, aerr = appendCWPTFrame(wire, frame)
			return aerr
		}); err != nil {
			b.Fatal(err)
		}
		var dec colwire.PassthroughDecoder
		sel := make([]uint32, 0, 512)
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			rem := wire
			hits := 0
			for len(rem) > 0 {
				var derr error
				rem, derr = dec.Decode(rem)
				if derr != nil {
					b.Fatal(derr)
				}
				sel, derr = dec.FilterALPDecimalRangeInto(7, sel, loPrice, hiPrice, true, true)
				if derr != nil {
					b.Fatal(derr)
				}
				hits += len(sel)
			}
			if hits == 0 {
				b.Fatal("zero hits")
			}
		}
		dec.Release()
		b.ReportMetric(float64(len(wire))/float64(n), "wireB/row")
		b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*n), "ns/row")
	})

	b.Run("NormalBlocks_ToColwire_4096x8", func(b *testing.B) {
		var snap durable.Snapshot
		var blkWS durable.ColumnBlockScratch
		wire := make([]byte, 0, 1<<20)
		enc := colwire.NewEncoder(8, colwire.Options{})
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			wire = wire[:0]
			if err := tbl.SnapshotInto(&snap); err != nil {
				b.Fatal(err)
			}
			_, err := snap.VisitColumnBlocks(pf, nil, nil, false, -1, 0, nil, &blkWS, func(rows int, cols []storeio.ColumnBlock) error {
				enc.Reset(8)
				enc.AppendBlocks(rows, cols, outputs)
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
		}
		b.ReportMetric(float64(len(wire))/float64(n), "wireB/row")
		b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*n), "ns/row")
	})

	b.Run("NormalBlocks_ToColwireFlate_4096x8", func(b *testing.B) {
		var snap durable.Snapshot
		var blkWS durable.ColumnBlockScratch
		wire := make([]byte, 0, 1<<20)
		var comp bytes.Buffer
		fw, _ := flate.NewWriter(&comp, flate.BestSpeed)
		enc := colwire.NewEncoder(8, colwire.Options{})
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			wire = wire[:0]
			comp.Reset()
			fw.Reset(&comp)
			if err := tbl.SnapshotInto(&snap); err != nil {
				b.Fatal(err)
			}
			_, err := snap.VisitColumnBlocks(pf, nil, nil, false, -1, 0, nil, &blkWS, func(rows int, cols []storeio.ColumnBlock) error {
				enc.Reset(8)
				enc.AppendBlocks(rows, cols, outputs)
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
			if _, err := fw.Write(wire); err != nil {
				b.Fatal(err)
			}
			if err := fw.Close(); err != nil {
				b.Fatal(err)
			}
		}
		b.ReportMetric(float64(comp.Len())/float64(n), "wireB/row")
		b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*n), "ns/row")
	})
}
