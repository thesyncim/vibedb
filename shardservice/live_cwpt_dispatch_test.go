package shardservice

import (
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/alloctest"
	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/store/durable"
)

func openShardCWPTTestTable(t testing.TB, n int) *durable.Table {
	t.Helper()
	f, err := os.OpenFile(filepath.Join(t.TempDir(), "cwpt_dispatch.vjc"), os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	tbl, err := durable.Create(f, durable.Options{Durability: durable.DurabilityBufferedVisible})
	if err != nil {
		f.Close()
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = tbl.Close() })
	rng := rand.New(rand.NewSource(42))
	tenants := []string{"acme", "globex", "initech", "umbrella"}
	statuses := []string{"ok", "ok", "warn", "err"}
	t0 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	for base := 0; base < n; base += 64 {
		end := min(base+64, n)
		if err := tbl.Update(func(b *durable.WriteBatch) error {
			for i := base; i < end; i++ {
				ts := t0.Add(time.Duration(i) * time.Second).Format(time.RFC3339Nano)
				cents := int64(50 + rng.Intn(99950))
				uid := fmt.Sprintf("%08x-%04x-4%03x-a%03x-%012x", i, i&0xffff, i&0xfff, (i*7)&0xfff, uint64(i)*2654435761)
				ip := fmt.Sprintf("10.%d.%d.%d", rng.Intn(256), rng.Intn(256), rng.Intn(256))
				doc := fmt.Appendf(nil,
					`{"id":%d,"ts":%q,"tenant":%q,"status":%q,"uid":%q,"ip":%q,"price":%d.%02d}`,
					i+1, ts, tenants[i%len(tenants)], statuses[i%len(statuses)], uid, ip, cents/100, cents%100,
				)
				if err := b.Put(fmt.Appendf(nil, "k%08d", i), doc); err != nil {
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

func TestLiveCWPTDispatchZeroAllocs(t *testing.T) {
	const n = 1024
	tbl := openShardCWPTTestTable(t, n)
	var snap durable.Snapshot
	if err := tbl.SnapshotInto(&snap); err != nil {
		t.Fatal(err)
	}
	defer snap.Close()

	names := []string{"id", "ts", "tenant", "status", "uid", "ip", "price"}
	paths := []string{"/id", "/ts", "/tenant", "/status", "/uid", "/ip", "/price"}
	pf, err := durable.NewProjectionFilter(paths)
	if err != nil {
		t.Fatal(err)
	}
	sink := sqlReadSinkPool.Get().(*sqlReadSink)
	defer func() {
		sink.w = resultWriter{}
		sink.dst = nil
		sink.names = nil
		sink.limit = 0
		sink.started = false
		sink.cwptOut = nil
		sink.cwptRows = 0
		sink.cwptUsed = false
		sqlReadSinkPool.Put(sink)
	}()
	dst := make([]byte, 0, 1<<20)
	var ws ResponseDecodeWorkspace

	run := func() error {
		sink.dst, sink.names, sink.limit = dst[:0], names, MaxReplicatedSQLResultBytes
		sink.started, sink.cwptUsed, sink.cwptRows, sink.cwptOut = false, false, 0, nil
		rows, handled, err := sink.TryStreamRaw(&snap, pf, nil, nil, false, -1, -1, nil)
		if err != nil || !handled || rows != n {
			return fmt.Errorf("TryStreamRaw: rows=%d handled=%v err=%v", rows, handled, err)
		}
		out, err := finishSQLRead(sink.cwptOut, sink.cwptRows, nil, names, MaxReplicatedSQLResultBytes)
		if err != nil {
			return err
		}
		dst = out[:0]
		ws.Reset()
		ws.RawColwire = true
		if _, err := DecodeReplicatedSQLResponseInto(out, &ws); err != nil {
			return err
		}
		if !ws.RawIsCWPT {
			return fmt.Errorf("expected RawIsCWPT=true")
		}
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
		t.Fatalf("TryStreamRaw + finishSQLRead + Decode allocated %.2f times, want 0", a)
	}

	// Verify rowLimit overflow cleanly declines so VisitColumnBlocks emits ResultBudgetError.
	sink.dst, sink.names, sink.limit = dst[:0], names, MaxReplicatedSQLResultBytes
	sink.started, sink.cwptUsed, sink.cwptRows, sink.cwptOut = false, false, 0, nil
	if _, handled, err := sink.TryStreamRaw(&snap, pf, nil, nil, false, -1, 10, nil); err != nil || handled || sink.started {
		t.Fatalf("expected clean decline on rowLimit: handled=%v started=%v err=%v", handled, sink.started, err)
	}

	// Verify cancel cleanly declines.
	var cf query.CancelFlag
	cf.Cancel()
	sink.dst, sink.names, sink.limit = dst[:0], names, MaxReplicatedSQLResultBytes
	sink.started, sink.cwptUsed, sink.cwptRows, sink.cwptOut = false, false, 0, nil
	if _, handled, err := sink.TryStreamRaw(&snap, pf, nil, nil, false, -1, -1, &cf); err != nil || handled || sink.started {
		t.Fatalf("expected clean decline on cancel: handled=%v started=%v err=%v", handled, sink.started, err)
	}

	// Verify bounded range clips boundary leaves cleanly and returns exact row count.
	sink.dst, sink.names, sink.limit = dst[:0], names, MaxReplicatedSQLResultBytes
	sink.started, sink.cwptUsed, sink.cwptRows, sink.cwptOut = false, false, 0, nil
	rngRows, rngHandled, err := sink.TryStreamRaw(&snap, pf, []byte("z"), nil, false, -1, -1, nil)
	if err != nil || !rngHandled || rngRows != 0 {
		t.Fatalf("empty upper tail range: rows=%d handled=%v err=%v", rngRows, rngHandled, err)
	}
	sink.dst, sink.names, sink.limit = dst[:0], names, MaxReplicatedSQLResultBytes
	sink.started, sink.cwptUsed, sink.cwptRows, sink.cwptOut = false, false, 0, nil
	midRows, midHandled, err := sink.TryStreamRaw(&snap, pf, []byte("k00000010"), []byte("k00000210"), true, -1, -1, nil)
	if err != nil || !midHandled || midRows != 199 {
		t.Fatalf("exclusive range (10,210): rows=%d handled=%v err=%v, want true/199", midRows, midHandled, err)
	}
	midOut, err := finishSQLRead(sink.cwptOut, sink.cwptRows, nil, names, MaxReplicatedSQLResultBytes)
	if err != nil {
		t.Fatal(err)
	}
	ws.Reset()
	ws.RawColwire = true
	if _, err := DecodeReplicatedSQLResponseInto(midOut, &ws); err != nil {
		t.Fatalf("decode exclusive range: %v", err)
	}
	if !ws.RawIsCWPT || ws.RawRows != 199 {
		t.Fatalf("exclusive range decoded: isCWPT=%v rows=%d, want true/199", ws.RawIsCWPT, ws.RawRows)
	}

	// Verify empty table either declines cleanly or emits a clean empty (non-CWPT) frame.
	emptyTbl := openShardCWPTTestTable(t, 0)
	var emptySnap durable.Snapshot
	if err := emptyTbl.SnapshotInto(&emptySnap); err != nil {
		t.Fatal(err)
	}
	defer emptySnap.Close()
	sink.dst, sink.names, sink.limit = dst[:0], names, MaxReplicatedSQLResultBytes
	sink.started, sink.cwptUsed, sink.cwptRows, sink.cwptOut = false, false, 0, nil
	rows, handled, err := sink.TryStreamRaw(&emptySnap, pf, nil, nil, false, -1, -1, nil)
	if err != nil || rows != 0 {
		t.Fatalf("empty table: rows=%d handled=%v err=%v", rows, handled, err)
	}
	if handled {
		out, err := finishSQLRead(sink.cwptOut, sink.cwptRows, nil, names, MaxReplicatedSQLResultBytes)
		if err != nil {
			t.Fatalf("finish empty: %v", err)
		}
		ws.Reset()
		ws.RawColwire = true
		if _, err := DecodeReplicatedSQLResponseInto(out, &ws); err != nil {
			t.Fatalf("decode empty: %v", err)
		}
		if ws.RawIsCWPT {
			t.Fatal("expected RawIsCWPT=false for empty result")
		}
	} else if sink.started {
		t.Fatal("expected sink.started=false when empty table declined")
	}

	// Verify SQL LIMIT early-stop emits exact row count (cross-leaf partial takeRows).
	sink.dst, sink.names, sink.limit = dst[:0], names, MaxReplicatedSQLResultBytes
	sink.started, sink.cwptUsed, sink.cwptRows, sink.cwptOut = false, false, 0, nil
	limRows, limHandled, err := sink.TryStreamRaw(&snap, pf, nil, nil, false, 150, -1, nil)
	if err != nil || !limHandled || limRows != 150 {
		t.Fatalf("LIMIT 150: rows=%d handled=%v err=%v", limRows, limHandled, err)
	}
	limOut, err := finishSQLRead(sink.cwptOut, sink.cwptRows, nil, names, MaxReplicatedSQLResultBytes)
	if err != nil {
		t.Fatal(err)
	}
	ws.Reset()
	ws.RawColwire = true
	if _, err := DecodeReplicatedSQLResponseInto(limOut, &ws); err != nil {
		t.Fatalf("decode LIMIT 150: %v", err)
	}
	if !ws.RawIsCWPT || ws.RawRows != 150 {
		t.Fatalf("LIMIT 150 decoded: isCWPT=%v rows=%d, want true/150", ws.RawIsCWPT, ws.RawRows)
	}
	// Verify LIMIT 0 emits clean empty frame.
	sink.dst, sink.names, sink.limit = dst[:0], names, MaxReplicatedSQLResultBytes
	sink.started, sink.cwptUsed, sink.cwptRows, sink.cwptOut = false, false, 0, nil
	if zRows, zHandled, err := sink.TryStreamRaw(&snap, pf, nil, nil, false, 0, -1, nil); err != nil || !zHandled || zRows != 0 {
		t.Fatalf("LIMIT 0: rows=%d handled=%v err=%v", zRows, zHandled, err)
	}
	// Verify encoded CWPT frame passes strict DecodeReplicatedSQLResponseInto round-trip.
	sink.dst, sink.names, sink.limit = dst[:0], names, MaxReplicatedSQLResultBytes
	sink.started, sink.cwptUsed, sink.cwptRows, sink.cwptOut = false, false, 0, nil
	if rows, handled, err := sink.TryStreamRaw(&snap, pf, nil, nil, false, -1, -1, nil); err != nil || !handled || rows != n {
		t.Fatalf("TryStreamRaw: rows=%d handled=%v err=%v", rows, handled, err)
	}
	out, err := finishSQLRead(sink.cwptOut, sink.cwptRows, nil, names, MaxReplicatedSQLResultBytes)
	if err != nil {
		t.Fatal(err)
	}
	ws.Reset()
	ws.RawColwire = true
	if _, err := DecodeReplicatedSQLResponseInto(out, &ws); err != nil {
		t.Fatalf("DecodeReplicatedSQLResponseInto: %v", err)
	}
	if !ws.RawIsCWPT {
		t.Fatal("expected RawIsCWPT=true for non-empty CWPT frame")
	}

	// Verify filtered WHERE pushdown via TryStreamRawFiltered (0 allocs warm + exact counts + decodeCWPTToColwire fallback).
	filtQueries := []struct {
		name string
		lq   storeio.LeafQuery
		lim  int
		want int
	}{
		{"tenant_eq", storeio.LeafQuery{Preds: []storeio.LeafPredicate{{Key: []byte("tenant"), Op: storeio.LeafPredEqString, Str: []byte("acme")}}}, -1, n / 4},
		{"tenant_limit10", storeio.LeafQuery{Preds: []storeio.LeafPredicate{{Key: []byte("tenant"), Op: storeio.LeafPredEqString, Str: []byte("acme")}}}, 10, 10},
		{"no_match_skip", storeio.LeafQuery{Preds: []storeio.LeafPredicate{{Key: []byte("tenant"), Op: storeio.LeafPredEqString, Str: []byte("missing_tenant")}}}, -1, 0},
		{"tenant_in", storeio.LeafQuery{Preds: []storeio.LeafPredicate{{Key: []byte("tenant"), Op: storeio.LeafPredInStrings, Strs: [][]byte{[]byte("acme"), []byte("globex")}}}}, -1, n / 2},
	}
	for _, fq := range filtQueries {
		t.Run("filtered_"+fq.name, func(t *testing.T) {
			runFilt := func() error {
				sink.dst, sink.names, sink.limit = dst[:0], names, MaxReplicatedSQLResultBytes
				sink.started, sink.cwptUsed, sink.cwptRows, sink.cwptOut = false, false, 0, nil
				rows, handled, err := sink.TryStreamRawFiltered(&snap, pf, nil, nil, false, &fq.lq, fq.lim, -1, nil)
				if err != nil || !handled || rows != fq.want {
					return fmt.Errorf("TryStreamRawFiltered(%s): rows=%d handled=%v err=%v, want %d", fq.name, rows, handled, err, fq.want)
				}
				out, err := finishSQLRead(sink.cwptOut, sink.cwptRows, nil, names, MaxReplicatedSQLResultBytes)
				if err != nil {
					return err
				}
				dst = out[:0]
				ws.Reset()
				ws.RawColwire = true
				if _, err := DecodeReplicatedSQLResponseInto(out, &ws); err != nil {
					return err
				}
				if fq.want > 0 && (!ws.RawIsCWPT || ws.RawRows != fq.want) {
					return fmt.Errorf("%s decoded: isCWPT=%v rows=%d, want true/%d", fq.name, ws.RawIsCWPT, ws.RawRows, fq.want)
				}
				return nil
			}
			if err := runFilt(); err != nil {
				t.Fatal(err)
			}
			if fq.name == "tenant_eq" || fq.name == "tenant_limit10" {
				if string(ws.RawStream[:4]) != "CSBA" {
					t.Fatalf("%s: expected CSBA magic, got %q", fq.name, string(ws.RawStream[:4]))
				}
				bad := append([]byte(nil), ws.RawStream...)
				bad[len(bad)-1] ^= 0x01
				if _, _, err := scanAdaptiveStream(bad, ws.RawLimits); err == nil {
					t.Fatalf("%s: expected scanAdaptiveStream to reject corrupt CSBA frame", fq.name)
				}
			}
			if fq.name == "tenant_in" && string(ws.RawStream[:4]) != "CWPT" {
				t.Fatalf("%s: expected CWPT magic on 50%% dense leaf, got %q", fq.name, string(ws.RawStream[:4]))
			}
			if a := alloctest.PerRun(20, func() {
				if err := runFilt(); err != nil {
					t.Fatal(err)
				}
			}); a != 0 {
				t.Fatalf("filtered %s allocated %.2f times, want 0", fq.name, a)
			}
			// Verify non-RawColwire decodeCWPTToColwire path also handles row-masked CWPT identically.
			if fq.want > 0 {
				sink.dst, sink.names, sink.limit = dst[:0], names, MaxReplicatedSQLResultBytes
				sink.started, sink.cwptUsed, sink.cwptRows, sink.cwptOut = false, false, 0, nil
				if _, handled, err := sink.TryStreamRawFiltered(&snap, pf, nil, nil, false, &fq.lq, fq.lim, -1, nil); err != nil || !handled {
					t.Fatalf("fallback encode failed: %v %v", handled, err)
				}
				out, err := finishSQLRead(sink.cwptOut, sink.cwptRows, nil, names, MaxReplicatedSQLResultBytes)
				if err != nil {
					t.Fatal(err)
				}
				ws.Reset()
				ws.RawColwire = false
				resp, err := DecodeReplicatedSQLResponseInto(out, &ws)
				if err != nil {
					t.Fatalf("decodeCWPTToColwire(%s): %v", fq.name, err)
				}
				if resp.Rows.Len() != fq.want {
					t.Fatalf("decodeCWPTToColwire(%s): got %d rows, want %d", fq.name, resp.Rows.Len(), fq.want)
				}
				// Verify warm zero-alloc workspace decode for CSBA frames within the
				// workspace retention bound (<= 1024 rows and <= 8192 cells).
				if fq.want <= 1024 && fq.want*len(names) <= 8192 {
					if a := alloctest.PerRun(20, func() {
						ws.Reset()
						ws.RawColwire = false
						r, e := DecodeReplicatedSQLResponseInto(out, &ws)
						if e != nil || r.Rows.Len() != fq.want {
							t.Fatalf("warm decodeCWPTToColwire(%s): err=%v rows=%d", fq.name, e, r.Rows.Len())
						}
					}); a != 0 {
						t.Fatalf("warm decodeCWPTToColwire(%s) allocated %.2f times, want 0", fq.name, a)
					}
				}
			}
		})
	}
}

func BenchmarkLiveCWPTDispatch(b *testing.B) {
	const n = 4096
	tbl := openShardCWPTTestTable(b, n)
	var snap durable.Snapshot
	if err := tbl.SnapshotInto(&snap); err != nil {
		b.Fatal(err)
	}
	defer snap.Close()
	names := []string{"id", "ts", "tenant", "status", "uid", "ip", "price"}
	paths := []string{"/id", "/ts", "/tenant", "/status", "/uid", "/ip", "/price"}
	pf, err := durable.NewProjectionFilter(paths)
	if err != nil {
		b.Fatal(err)
	}
	outputs := []int{0, 1, 2, 3, 4, 5, 6}

	b.Run("CWPT_TryStreamRaw_4096x7", func(b *testing.B) {
		sink := sqlReadSinkPool.Get().(*sqlReadSink)
		defer func() {
			sink.w = resultWriter{}
			sink.dst = nil
			sink.names = nil
			sink.limit = 0
			sink.started = false
			sink.cwptOut = nil
			sink.cwptRows = 0
			sink.cwptUsed = false
			sqlReadSinkPool.Put(sink)
		}()
		dst := make([]byte, 0, 1<<20)
		var wireBytes int
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			sink.dst, sink.names, sink.limit = dst[:0], names, MaxReplicatedSQLResultBytes
			sink.started, sink.cwptUsed, sink.cwptRows, sink.cwptOut = false, false, 0, nil
			rows, handled, err := sink.TryStreamRaw(&snap, pf, nil, nil, false, -1, -1, nil)
			if err != nil || !handled || rows != n {
				b.Fatalf("TryStreamRaw: rows=%d handled=%v err=%v", rows, handled, err)
			}
			out, err := finishSQLRead(sink.cwptOut, sink.cwptRows, nil, names, MaxReplicatedSQLResultBytes)
			if err != nil {
				b.Fatal(err)
			}
			wireBytes = len(out)
			dst = out[:0]
		}
		b.ReportMetric(float64(wireBytes)/float64(n), "wireB/row")
		b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*n), "ns/row")
	})

	b.Run("RawColwire1262_VisitColumnBlocks_4096x7", func(b *testing.B) {
		sink := sqlReadSinkPool.Get().(*sqlReadSink)
		defer func() {
			sink.w = resultWriter{}
			sink.dst = nil
			sink.names = nil
			sink.limit = 0
			sink.started = false
			sink.cwptOut = nil
			sink.cwptRows = 0
			sink.cwptUsed = false
			sqlReadSinkPool.Put(sink)
		}()
		var blkWS durable.ColumnBlockScratch
		dst := make([]byte, 0, 1<<20)
		var wireBytes int
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			sink.dst, sink.names, sink.limit = dst[:0], names, MaxReplicatedSQLResultBytes
			sink.started, sink.cwptUsed, sink.cwptRows, sink.cwptOut = false, false, 0, nil
			if _, err := snap.VisitColumnBlocks(pf, nil, nil, false, -1, 0, nil, &blkWS, func(rows int, blocks []storeio.ColumnBlock) error {
				return sink.AppendBlocks(rows, blocks, outputs)
			}, func(raw []byte) error {
				b.Fatal("unexpected row fallback")
				return nil
			}); err != nil {
				b.Fatal(err)
			}
			buf, rows := sink.w.finishRead(nil)
			out, err := finishSQLRead(buf, rows, nil, names, MaxReplicatedSQLResultBytes)
			if err != nil {
				b.Fatal(err)
			}
			wireBytes = len(out)
			dst = out[:0]
		}
		b.ReportMetric(float64(wireBytes)/float64(n), "wireB/row")
		b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*n), "ns/row")
	})

	b.Run("CWPT_Filtered_tenant_acme_4096x7", func(b *testing.B) {
		sink := sqlReadSinkPool.Get().(*sqlReadSink)
		defer func() {
			sink.w = resultWriter{}
			sink.dst = nil
			sink.names = nil
			sink.limit = 0
			sink.started = false
			sink.cwptOut = nil
			sink.cwptRows = 0
			sink.cwptUsed = false
			sqlReadSinkPool.Put(sink)
		}()
		lq := storeio.LeafQuery{
			Preds: []storeio.LeafPredicate{
				{Key: []byte("tenant"), Op: storeio.LeafPredEqString, Str: []byte("acme")},
				{Key: []byte("price"), Op: storeio.LeafPredRangeDecimal, DecLo: storeio.ALPDecimal{Mant: 50000, Scale: 2}, DecHi: storeio.ALPDecimal{Mant: 100000, Scale: 2}, LoIncl: true, HiIncl: true},
			},
		}
		dst := make([]byte, 0, 1<<20)
		var wireBytes int
		var gotRows int
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			sink.dst, sink.names, sink.limit = dst[:0], names, MaxReplicatedSQLResultBytes
			sink.started, sink.cwptUsed, sink.cwptRows, sink.cwptOut = false, false, 0, nil
			rows, handled, err := sink.TryStreamRawFiltered(&snap, pf, nil, nil, false, &lq, -1, -1, nil)
			if err != nil || !handled {
				b.Fatalf("TryStreamRawFiltered: rows=%d handled=%v err=%v", rows, handled, err)
			}
			out, err := finishSQLRead(sink.cwptOut, sink.cwptRows, nil, names, MaxReplicatedSQLResultBytes)
			if err != nil {
				b.Fatal(err)
			}
			wireBytes = len(out)
			gotRows = rows
			dst = out[:0]
		}
		b.ReportMetric(float64(wireBytes)/float64(max(gotRows, 1)), "wireB/row")
		b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*n), "ns/scan_row")
	})

	for _, dc := range []struct {
		name string
		lq   *storeio.LeafQuery
		want int
	}{
		{"DecodeCSBA_Workspace_tenant_eq", &storeio.LeafQuery{Preds: []storeio.LeafPredicate{{Key: []byte("tenant"), Op: storeio.LeafPredEqString, Str: []byte("acme")}}}, n / 4},
		{"DecodeCWPT_Workspace_tenant_in", &storeio.LeafQuery{Preds: []storeio.LeafPredicate{{Key: []byte("tenant"), Op: storeio.LeafPredInStrings, Strs: [][]byte{[]byte("acme"), []byte("globex")}}}}, n / 2},
	} {
		b.Run(dc.name, func(b *testing.B) {
			sink := sqlReadSinkPool.Get().(*sqlReadSink)
			defer func() {
				sink.w = resultWriter{}
				sink.dst = nil
				sink.names = nil
				sink.limit = 0
				sink.started = false
				sink.cwptOut = nil
				sink.cwptRows = 0
				sink.cwptUsed = false
				sqlReadSinkPool.Put(sink)
			}()
			dst := make([]byte, 0, 1<<20)
			sink.dst, sink.names, sink.limit = dst[:0], names, MaxReplicatedSQLResultBytes
			sink.started, sink.cwptUsed, sink.cwptRows, sink.cwptOut = false, false, 0, nil
			rows, handled, err := sink.TryStreamRawFiltered(&snap, pf, nil, nil, false, dc.lq, -1, -1, nil)
			if err != nil || !handled || rows != dc.want {
				b.Fatalf("encode %s: rows=%d handled=%v err=%v", dc.name, rows, handled, err)
			}
			frame, err := finishSQLRead(sink.cwptOut, sink.cwptRows, nil, names, MaxReplicatedSQLResultBytes)
			if err != nil {
				b.Fatal(err)
			}
			var ws ResponseDecodeWorkspace
			// Warm up once.
			ws.Reset()
			ws.RawColwire = false
			if resp, err := DecodeReplicatedSQLResponseInto(frame, &ws); err != nil || resp.Rows.Len() != dc.want {
				b.Fatalf("warmup %s: err=%v rows=%d", dc.name, err, resp.Rows.Len())
			}
			b.ReportAllocs()
			b.SetBytes(int64(len(frame)))
			b.ResetTimer()
			for b.Loop() {
				ws.Reset()
				ws.RawColwire = false
				resp, err := DecodeReplicatedSQLResponseInto(frame, &ws)
				if err != nil || resp.Rows.Len() != dc.want {
					b.Fatalf("decode %s: err=%v rows=%d", dc.name, err, resp.Rows.Len())
				}
			}
		})
	}
}
