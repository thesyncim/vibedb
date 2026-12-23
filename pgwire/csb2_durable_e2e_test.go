package pgwire

import (
	"bytes"
	"fmt"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/colwire"
	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/store/durable"
)

func openDurableCSB2E2EFixture(t testing.TB, rows int, withNulls, withExceptions bool) (*durable.Table, *durable.ProjectionFilter, []colwire.StreamColSpec, []column) {
	t.Helper()
	file, err := os.CreateTemp(t.TempDir(), "csb2-e2e-*.vjc")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = file.Close() })
	tbl, err := durable.Create(file, durable.Options{
		ResidentBytes:     128 << 20,
		Backend:           durable.BackendPortable,
		MaxBatchDocuments: 512,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = tbl.Close() })

	base := time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC)
	statuses := []string{"ok", "created", "pending", "retry", "refunded"}
	const batchSize = 512
	for at := 0; at < rows; at += batchSize {
		end := min(rows, at+batchSize)
		if err := tbl.Update(func(batch *durable.WriteBatch) error {
			for i := at; i < end; i++ {
				n := uint64(i)
				ts := base.Add(time.Duration(i) * 10 * time.Millisecond).Format("2006-01-02T15:04:05.000Z")
				tenant := fmt.Sprintf("tenant-prod-%04d", i%16)
				status := statuses[i%len(statuses)]
				uid := fmt.Sprintf("%08x-%04x-4%03x-8%03x-%012x",
					uint32(n*2654435761), uint16(n>>16), uint16(n&0xfff), uint16((n>>4)&0xfff), n*0x9e3779b97f4a7c15&0xffffffffffff)
				ip := fmt.Sprintf("10.%d.%d.%d", (n>>16)&255, (n>>8)&255, n&255)
				cents := 100 + (i*37)%9900
				priceStr := fmt.Sprintf("%d.%02d", cents/100, cents%100)
				if withExceptions {
					switch i % 64 {
					case 0:
						priceStr = "1e-5"
					case 17:
						priceStr = "12345678901234567890.1234"
					case 33:
						priceStr = "-0.42"
					}
				}
				latStr := fmt.Sprintf("%.1f", float64(10+(i*13)%490)/10.0)
				if withExceptions && i%128 == 5 {
					latStr = "-0.0"
				} else if withExceptions && i%128 == 19 {
					latStr = "1e-5"
				}

				var doc []byte
				if withNulls && i%37 == 0 {
					doc = fmt.Appendf(nil,
						`{"id":%d,"ts":%q,"tenant":%q,"status":null,"uid":%q,"ip":%q,"price":%s}`,
						i+1, ts, tenant, uid, ip, priceStr)
				} else {
					doc = fmt.Appendf(nil,
						`{"id":%d,"ts":%q,"tenant":%q,"status":%q,"uid":%q,"ip":%q,"price":%s,"latency_ms":%s}`,
						i+1, ts, tenant, status, uid, ip, priceStr, latStr)
				}
				if err := batch.Put(fmt.Appendf(nil, "k:%08d", i), doc); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	spec, cols := csb2TestSpec()
	filter, err := durable.NewProjectionFilter([]string{"/id", "/ts", "/tenant", "/status", "/uid", "/ip", "/price", "/latency_ms"})
	if err != nil {
		t.Fatal(err)
	}
	return tbl, filter, spec, cols
}

func encodeSnapshotViaRowEncoder(
	snap *durable.Snapshot,
	filter *durable.ProjectionFilter,
	cols []column,
	formats []int16,
	dst []byte,
	re *rowEncoder,
	sc *durable.ColumnBlockScratch,
) ([]byte, error) {
	re.reset(cols, formats)
	res, err := snap.VisitColumnBlocks(filter, nil, nil, false, -1, 4096, nil, sc,
		func(rows int, blocks []storeio.ColumnBlock) error {
			for c := range cols {
				if cap(re.cols[c].cells) < rows {
					re.cols[c].cells = make([]query.Cell, rows)
				} else {
					re.cols[c].cells = re.cols[c].cells[:rows]
				}
				cells := re.cols[c].cells
				blk := &blocks[c]
				vi := 0
				for r := range rows {
					if blk.Kind == storeio.ColumnBlockMissing || (blk.Nulls != nil && r>>6 < len(blk.Nulls) && (blk.Nulls[r>>6]>>(uint(r)&63))&1 != 0) {
						cells[r] = query.NullCell()
						continue
					}
					switch blk.Kind {
					case storeio.ColumnBlockInts:
						if cols[c].typ.oid == typeFloat8.oid {
							cells[r] = query.FloatSpellingCell(float64(blk.Ints[vi]), nil)
						} else {
							cells[r] = query.Int64Cell(blk.Ints[vi])
						}
					case storeio.ColumnBlockDict:
						raw := blk.Entries[blk.Codes[vi]]
						if bytes.Equal(raw, []byte("null")) {
							cells[r] = query.NullCell()
						} else if len(raw) >= 2 && raw[0] == '"' {
							cells[r] = query.QuotedStringCell(raw)
						} else if cols[c].typ.oid == typeFloat8.oid {
							v, _ := strconv.ParseFloat(string(raw), 64)
							cells[r] = query.FloatSpellingCell(v, raw)
						} else {
							cells[r] = query.FloatSpellingCell(0, raw)
						}
					case storeio.ColumnBlockDigits:
						buf := fmt.Appendf(nil, "%s%0*d%s", blk.Prefix, blk.Width, blk.Ints[vi], blk.Suffix)
						cells[r] = query.QuotedStringCell(buf)
					case storeio.ColumnBlockJSON:
						sp := blk.Spans[vi]
						raw := blk.Data[sp.Start:sp.End]
						if bytes.Equal(raw, []byte("null")) {
							cells[r] = query.NullCell()
						} else if len(raw) >= 2 && raw[0] == '"' {
							cells[r] = query.QuotedStringCell(raw)
						} else if cols[c].typ.oid == typeFloat8.oid {
							v, _ := strconv.ParseFloat(string(raw), 64)
							cells[r] = query.FloatSpellingCell(v, raw)
						} else {
							cells[r] = query.FloatSpellingCell(0, raw)
						}
					}
					vi++
				}
			}
			var err error
			dst, _, err = re.appendRows(dst, 0, rows, 1<<30)
			return err
		},
		func(_ []byte) error { return fmt.Errorf("unexpected fallback row") },
	)
	_ = res
	return dst, err
}

func TestDurableCSB2ToPGWireEndToEndParity(t *testing.T) {
	const rows = 8192
	for _, tc := range []struct {
		name           string
		withNulls      bool
		withExceptions bool
	}{
		{"clean", false, false},
		{"nulls", true, false},
		{"alp_exceptions_and_nulls", true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tbl, filter, spec, cols := openDurableCSB2E2EFixture(t, rows, tc.withNulls, tc.withExceptions)
			snap, err := tbl.Snapshot()
			if err != nil {
				t.Fatal(err)
			}
			defer snap.Close()

			formatCases := []struct {
				name    string
				formats []int16
			}{
				{"text", []int16{formatText}},
				{"binary", []int16{formatBinary}},
				{"mixed", []int16{formatBinary, formatBinary, formatText, formatBinary, formatBinary, formatText, formatBinary, formatBinary}},
			}
			for _, fc := range formatCases {
				t.Run(fc.name, func(t *testing.T) {
					emitter := NewCSB2StreamEmitter(spec, 4096)
					dec := colwire.NewStreamBatchDecoder(spec)
					var cw CSB2DataRowWriter
					var got []byte
					var dictAdded [][2]int
					st, err := emitter.StreamCSB2(snap, filter, nil, nil, false, -1, nil, func(frame []byte, nulls [][]uint64, n int) error {
						a2, err := CSB2DictEntryCount(frame, 2)
						if err != nil {
							return err
						}
						a3, err := CSB2DictEntryCount(frame, 3)
						if err != nil {
							return err
						}
						dictAdded = append(dictAdded, [2]int{a2, a3})
						got, _, err = cw.AppendCSB2Batch(got, dec, frame, cols, fc.formats, nulls)
						return err
					})
					if err != nil {
						t.Fatal(err)
					}
					if st.Rows != rows || st.NativeRows != rows || st.Frames < 2 {
						t.Fatalf("stats=%+v want %d rows across >=2 frames", st, rows)
					}
					if dictAdded[0][0] != 16 || (dictAdded[0][1] != 5 && dictAdded[0][1] != 6) {
						t.Fatalf("frame 0 dict entries=%v, want [16 5|6]", dictAdded[0])
					}
					for fi := 1; fi < len(dictAdded); fi++ {
						if dictAdded[fi][0] != 0 || dictAdded[fi][1] != 0 {
							t.Fatalf("frame %d repeated dict entries=%v, want [0 0]", fi, dictAdded[fi])
						}
					}
					var re rowEncoder
					var sc durable.ColumnBlockScratch
					want, err := encodeSnapshotViaRowEncoder(snap, filter, cols, fc.formats, nil, &re, &sc)
					if err != nil {
						t.Fatal(err)
					}
					if !bytes.Equal(got, want) {
						minLen := min(len(got), len(want))
						diff := minLen
						for i := range minLen {
							if got[i] != want[i] {
								diff = i
								break
							}
						}
						lo := max(0, diff-32)
						hiG := min(len(got), diff+48)
						hiW := min(len(want), diff+48)
						t.Fatalf("byte mismatch: got %d B, want %d B at %d\n got=%q\nwant=%q", len(got), len(want), diff, got[lo:hiG], want[lo:hiW])
					}
				})
			}
		})
	}
}

func TestDurableCSB2EndToEndZeroAllocsWarm(t *testing.T) {
	const rows = 4096
	tbl, filter, spec, cols := openDurableCSB2E2EFixture(t, rows, false, false)
	snap, err := tbl.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer snap.Close()

	for _, fc := range []struct {
		name string
		code int16
	}{{"text", formatText}, {"binary", formatBinary}} {
		emitter := NewCSB2StreamEmitter(spec, 4096)
		dec := colwire.NewStreamBatchDecoder(spec)
		var cw CSB2DataRowWriter
		dst := make([]byte, 0, rows*192)
		fmts := []int16{fc.code}
		run := func() {
			emitter.Reset()
			dec.Reset()
			var err error
			dst, _, err = emitter.StreamCSB2ToPGWire(dst[:0], snap, filter, nil, nil, false, -1, nil, dec, &cw, cols, fmts)
			if err != nil {
				t.Fatal(fc.name, err)
			}
		}
		run()
		run()
		if allocs := testing.AllocsPerRun(20, run); allocs != 0 {
			t.Fatalf("%s warm allocs/run = %.2f, want 0", fc.name, allocs)
		}
	}
}

func BenchmarkDurableCSB2EndToEnd16K(b *testing.B) {
	const rows = 16384
	tbl, filter, spec, cols := openDurableCSB2E2EFixture(b, rows, false, false)
	snap, err := tbl.Snapshot()
	if err != nil {
		b.Fatal(err)
	}
	defer snap.Close()

	for _, fc := range []struct {
		name string
		code int16
	}{{"text", formatText}, {"binary", formatBinary}} {
		b.Run("CSB2Pipeline/"+fc.name, func(b *testing.B) {
			emitter := NewCSB2StreamEmitter(spec, 4096)
			dec := colwire.NewStreamBatchDecoder(spec)
			var cw CSB2DataRowWriter
			dst := make([]byte, 0, rows*192)
			var firstB, restB, frames int
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				emitter.Reset()
				dec.Reset()
				dst = dst[:0]
				st, err := emitter.StreamCSB2(snap, filter, nil, nil, false, -1, nil, func(frame []byte, nulls [][]uint64, n int) error {
					var err error
					dst, _, err = cw.AppendCSB2Batch(dst, dec, frame, cols, []int16{fc.code}, nulls)
					return err
				})
				if err != nil {
					b.Fatal(err)
				}
				firstB, restB, frames = st.FirstFrameB, st.RestFrameB, st.Frames
			}
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*rows), "ns/row")
			if frames > 1 {
				b.ReportMetric(float64(firstB)/float64(rows/frames), "f1_B/row")
				b.ReportMetric(float64(restB)/float64(rows-rows/frames), "fN_B/row")
			}
		})

		b.Run("VisitColumnBlocksRowEncoder/"+fc.name, func(b *testing.B) {
			var re rowEncoder
			var sc durable.ColumnBlockScratch
			dst := make([]byte, 0, rows*192)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				var err error
				dst, err = encodeSnapshotViaRowEncoder(snap, filter, cols, []int16{fc.code}, dst[:0], &re, &sc)
				if err != nil {
					b.Fatal(err)
				}
			}
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*rows), "ns/row")
		})
	}
}
