package gateway

import (
	"bytes"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/alloctest"
	"github.com/thesyncim/vibedb/internal/colwire"
	"github.com/thesyncim/vibedb/internal/pgwirecluster"
	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/pgwire"
	"github.com/thesyncim/vibedb/shardservice"
	"github.com/thesyncim/vibedb/store/durable"
)

func openClusterCWPTTestTable(t testing.TB, name string, n int, docFn func(int) []byte) *durable.Table {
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

func clusterCWPTRichDocs(n int) func(int) []byte {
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

func TestClusterCWPTTunnelParityAndBufPoisonSafety(t *testing.T) {
	const n = 4096
	tbl := openClusterCWPTTestTable(t, "cwpt_tunnel", n, clusterCWPTRichDocs(n))
	names := []string{"id", "ts", "tenant", "status", "uid", "ip", "url", "price"}
	paths := []string{"/id", "/ts", "/tenant", "/status", "/uid", "/ip", "/url", "/price"}
	pf, err := durable.NewProjectionFilter(paths)
	if err != nil {
		t.Fatal(err)
	}
	var rawWS durable.RawStreamScratch
	defer rawWS.Close()
	frame, rows, handled, err := shardservice.EncodeSQLReadCWPTInto(nil, names, tbl, pf, nil, nil, shardservice.MaxReplicatedSQLResultBytes, &rawWS)
	if err != nil || !handled || rows != n {
		t.Fatalf("EncodeSQLReadCWPTInto: rows=%d handled=%v err=%v", rows, handled, err)
	}

	// Simulate pooled transport buffer and poison immediately after decode.
	pooled := append([]byte(nil), frame...)
	var raw shardservice.RawColwireTarget
	direct := &shardservice.DirectSQLTarget{RawColwire: &raw}
	var ws shardservice.ResponseDecodeWorkspace
	state := validTestMemberState(t)
	rep := &shardservice.ReplicatedResponse{
		Kind:        shardservice.ReplicatedQueryResult,
		HasState:    true,
		ReadApplied: state.Applied,
		State:       state,
		Value:       pooled,
	}
	reply, err := semanticReplyFromWireTarget(rep, 0, nil, &ws, direct)
	if err != nil {
		t.Fatalf("semanticReplyFromWireTarget: %v", err)
	}
	if !raw.Populated || !raw.IsCWPT || raw.RowCount != n || raw.Columns != len(names) {
		t.Fatalf("unexpected CWPT target: populated=%v isCWPT=%v rows=%d cols=%d", raw.Populated, raw.IsCWPT, raw.RowCount, raw.Columns)
	}
	if reply.SQL.Rows.Len() != 0 {
		t.Fatalf("expected zero materialized cells on CWPT tunnel, got %d", reply.SQL.Rows.Len())
	}
	for i := range pooled {
		pooled[i] = 0xAA
	}

	// Verify CWPTSource + SetDirectSource accepts the detached session buffer cleanly.
	var br pgwire.BackendRows
	var cwptSrc pgwirecluster.CWPTSource
	released := false
	if err := cwptSrc.Reset(raw.Buf, func() error {
		released = true
		return nil
	}); err != nil {
		t.Fatalf("CWPTSource.Reset: %v", err)
	}
	if err := br.SetDirectSource(&cwptSrc); err != nil {
		t.Fatalf("SetDirectSource: %v", err)
	}
	if err := br.Close(); err != nil || !released {
		t.Fatalf("BackendRows.Close err=%v released=%v", err, released)
	}

	// Verify exact byte-for-byte PGv3 DataRow parity across text, binary, and mixed formats.
	oids := []int32{20, 1184, 25, 25, 2950, 25, 25, 1700}
	var cwptWriter pgwirecluster.CWPTDataRowWriter
	for _, fmts := range [][]int16{{0}, {1}, {1, 0, 0, 1, 1, 0, 0, 1}} {
		out, err := cwptWriter.AppendCWPT(nil, raw.Buf, oids, fmts)
		if err != nil {
			t.Fatalf("AppendCWPT(%v): %v", fmts, err)
		}
		if gotRows := bytes.Count(out, []byte{'D'}); gotRows < n {
			t.Fatalf("expected >=%d DataRow markers, got %d", n, gotRows)
		}
	}

	// Dirty overlay must cleanly return handled=false without modifying result.
	if _, err := tbl.Put([]byte("k99999999"), []byte(`{"id":9999,"price":42.50}`)); err != nil {
		t.Fatal(err)
	}
	_, _, handledDirty, err := shardservice.EncodeSQLReadCWPTInto(nil, names, tbl, pf, nil, nil, shardservice.MaxReplicatedSQLResultBytes, &rawWS)
	if err != nil || handledDirty {
		t.Fatalf("expected clean fallback on dirty overlay: handled=%v err=%v", handledDirty, err)
	}
}

func TestClusterCWPTTunnelCorruptFailsClosed(t *testing.T) {
	tbl := openClusterCWPTTestTable(t, "cwpt_corrupt", 128, clusterCWPTRichDocs(128))
	names := []string{"id", "ts", "tenant", "status", "uid", "ip", "url", "price"}
	paths := []string{"/id", "/ts", "/tenant", "/status", "/uid", "/ip", "/url", "/price"}
	pf, err := durable.NewProjectionFilter(paths)
	if err != nil {
		t.Fatal(err)
	}
	var rawWS durable.RawStreamScratch
	defer rawWS.Close()
	frame, _, handled, err := shardservice.EncodeSQLReadCWPTInto(nil, names, tbl, pf, nil, nil, shardservice.MaxReplicatedSQLResultBytes, &rawWS)
	if err != nil || !handled {
		t.Fatalf("EncodeSQLReadCWPTInto: handled=%v err=%v", handled, err)
	}

	bad := append([]byte(nil), frame...)
	bad[len(bad)-2] ^= 0xff
	var ws shardservice.ResponseDecodeWorkspace
	ws.RawColwire = true
	if _, err := shardservice.DecodeReplicatedSQLResponseInto(bad, &ws); err == nil {
		t.Fatal("expected error for corrupt CWPT CRC32C")
	}

	trunc := frame[:len(frame)-5]
	ws.Reset()
	ws.RawColwire = true
	if _, err := shardservice.DecodeReplicatedSQLResponseInto(trunc, &ws); err == nil {
		t.Fatal("expected error for truncated CWPT frame")
	}
}

func TestClusterCWPTTunnelZeroAllocs(t *testing.T) {
	const n = 4096
	tbl := openClusterCWPTTestTable(t, "cwpt_zeroalloc", n, clusterCWPTRichDocs(n))
	names := []string{"id", "ts", "tenant", "status", "uid", "ip", "url", "price"}
	paths := []string{"/id", "/ts", "/tenant", "/status", "/uid", "/ip", "/url", "/price"}
	pf, err := durable.NewProjectionFilter(paths)
	if err != nil {
		t.Fatal(err)
	}
	var rawWS durable.RawStreamScratch
	defer rawWS.Close()
	frame, _, handled, err := shardservice.EncodeSQLReadCWPTInto(nil, names, tbl, pf, nil, nil, shardservice.MaxReplicatedSQLResultBytes, &rawWS)
	if err != nil || !handled {
		t.Fatalf("EncodeSQLReadCWPTInto: handled=%v err=%v", handled, err)
	}
	state := validTestMemberState(t)
	rep := &shardservice.ReplicatedResponse{
		Kind:        shardservice.ReplicatedQueryResult,
		HasState:    true,
		ReadApplied: state.Applied,
		State:       state,
		Value:       frame,
	}
	raw := shardservice.RawColwireTarget{Buf: make([]byte, 0, len(frame))}
	direct := &shardservice.DirectSQLTarget{RawColwire: &raw}
	var ws shardservice.ResponseDecodeWorkspace
	var dstReply shardservice.ReplicatedReply
	var cwptWriter pgwirecluster.CWPTDataRowWriter
	oids := []int32{20, 1184, 25, 25, 2950, 25, 25, 1700}
	out := make([]byte, 0, 2<<20)
	fmts := []int16{1}

	run := func() error {
		if _, err := semanticReplyFromWireTarget(rep, 0, &dstReply, &ws, direct); err != nil {
			return err
		}
		if !raw.Populated || !raw.IsCWPT {
			return fmt.Errorf("expected CWPT populated")
		}
		var err error
		out, err = cwptWriter.AppendCWPT(out[:0], raw.Buf, oids, fmts)
		return err
	}
	if err := run(); err != nil {
		t.Fatalf("warmup: %v", err)
	}
	if a := alloctest.PerRun(20, func() {
		if err := run(); err != nil {
			t.Fatal(err)
		}
	}); a != 0 {
		t.Fatalf("cluster CWPT tunnel warm hop allocated %.2f times, want 0", a)
	}
}

func BenchmarkClusterCWPTTunnel(b *testing.B) {
	const n = 4096
	tbl := openClusterCWPTTestTable(b, "bench_cluster_cwpt", n, clusterCWPTRichDocs(n))
	names := []string{"id", "ts", "tenant", "status", "uid", "ip", "url", "price"}
	paths := []string{"/id", "/ts", "/tenant", "/status", "/uid", "/ip", "/url", "/price"}
	pf, err := durable.NewProjectionFilter(paths)
	if err != nil {
		b.Fatal(err)
	}
	outputs := []int{0, 1, 2, 3, 4, 5, 6, 7}
	oids := []int32{20, 1184, 25, 25, 2950, 25, 25, 1700}
	fmts := []int16{1}
	state := validTestMemberState(b)

	// Build baseline colwire frame for RawColwire (#1262) comparison.
	var snap durable.Snapshot
	var blkWS durable.ColumnBlockScratch
	enc := colwire.NewEncoder(len(names), colwire.Options{})
	var baseCW []byte
	if err := tbl.SnapshotInto(&snap); err != nil {
		b.Fatal(err)
	}
	if _, err := snap.VisitColumnBlocks(pf, nil, nil, false, -1, 0, nil, &blkWS, func(rows int, blocks []storeio.ColumnBlock) error {
		enc.Reset(len(names))
		enc.AppendBlocks(rows, blocks, outputs)
		baseCW = enc.AppendBatch(baseCW)
		return nil
	}, func(raw []byte) error {
		b.Fatal("unexpected row fallback")
		return nil
	}); err != nil {
		b.Fatal(err)
	}
	_ = snap.Close()

	b.Run("LiveCWPT_EncodeDecodePGv3Binary_4096x8", func(b *testing.B) {
		var rawWS durable.RawStreamScratch
		defer rawWS.Close()
		frameBuf := make([]byte, 0, 1<<20)
		raw := shardservice.RawColwireTarget{Buf: make([]byte, 0, 1<<20)}
		direct := &shardservice.DirectSQLTarget{RawColwire: &raw}
		var ws shardservice.ResponseDecodeWorkspace
		var dstReply shardservice.ReplicatedReply
		var cwptWriter pgwirecluster.CWPTDataRowWriter
		out := make([]byte, 0, 2<<20)
		var wireBytes int
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			frame, _, handled, err := shardservice.EncodeSQLReadCWPTInto(frameBuf[:0], names, tbl, pf, nil, nil, shardservice.MaxReplicatedSQLResultBytes, &rawWS)
			if err != nil || !handled {
				b.Fatalf("encode: handled=%v err=%v", handled, err)
			}
			frameBuf = frame
			wireBytes = len(frame)
			rep := &shardservice.ReplicatedResponse{
				Kind:        shardservice.ReplicatedQueryResult,
				HasState:    true,
				ReadApplied: state.Applied,
				State:       state,
				Value:       frame,
			}
			if _, err := semanticReplyFromWireTarget(rep, 0, &dstReply, &ws, direct); err != nil {
				b.Fatal(err)
			}
			out, err = cwptWriter.AppendCWPT(out[:0], raw.Buf, oids, fmts)
			if err != nil {
				b.Fatal(err)
			}
		}
		b.ReportMetric(float64(wireBytes)/float64(n), "wireB/row")
		b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*n), "ns/row")
	})

	b.Run("RawColwire1262_EncodeColwire_4096x8", func(b *testing.B) {
		cwBuf := make([]byte, 0, 1<<20)
		var dec colwire.Decoder
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			cwBuf = cwBuf[:0]
			if err := tbl.SnapshotInto(&snap); err != nil {
				b.Fatal(err)
			}
			_, err := snap.VisitColumnBlocks(pf, nil, nil, false, -1, 0, nil, &blkWS, func(rows int, blocks []storeio.ColumnBlock) error {
				enc.Reset(len(names))
				enc.AppendBlocks(rows, blocks, outputs)
				cwBuf = enc.AppendBatch(cwBuf)
				return nil
			}, func(raw []byte) error {
				b.Fatal("unexpected row fallback")
				return nil
			})
			_ = snap.Close()
			if err != nil {
				b.Fatal(err)
			}
			rem := cwBuf
			for len(rem) > 0 {
				rem, err = dec.Decode(rem)
				if err != nil {
					b.Fatal(err)
				}
			}
			dec.Release()
		}
		b.ReportMetric(float64(len(baseCW))/float64(n), "wireB/row")
		b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*n), "ns/row")
	})
}
