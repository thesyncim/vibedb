package durable

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
	"github.com/thesyncim/vibedb/internal/storeio"
)

func testSOTASchema() storeio.VPK1Schema {
	return storeio.VPK1Schema{
		Cols: []storeio.VPK1ColSchema{
			{Name: "id", Kind: storeio.VPK1Int64},
			{Name: "region", Kind: storeio.VPK1Int64},
			{Name: "amount", Kind: storeio.VPK1Int64},
			{Name: "score", Kind: storeio.VPK1Float64},
			{Name: "active", Kind: storeio.VPK1Bool},
			{Name: "status", Kind: storeio.VPK1String},
		},
	}
}

var sotaStatuses = [][]byte{[]byte("ok"), []byte("pending"), []byte("retry"), []byte("done")}

func fillTestSOTARow(r *SOTARow, pk int64) {
	r.Reset()
	r.SetInt64(0, pk)
	r.SetInt64(1, pk%16)
	r.SetInt64(2, (pk*37)%10000)
	r.SetFloat64(3, float64(pk%1000)*0.25)
	r.SetBool(4, pk%2 == 0)
	r.SetString(5, sotaStatuses[int(pk&3)])
}

func TestSOTAEngineSchemaValidation(t *testing.T) {
	dir := t.TempDir()
	// Empty schema.
	if _, err := OpenSOTAEngine(SOTAEngineOptions{Dir: dir, Schema: storeio.VPK1Schema{}}); !errors.Is(err, ErrSOTAInvalidSchema) {
		t.Fatalf("empty schema got %v, want ErrSOTAInvalidSchema", err)
	}
	// Non-int64 PK column 0.
	if _, err := OpenSOTAEngine(SOTAEngineOptions{
		Dir:    dir,
		Schema: storeio.VPK1Schema{Cols: []storeio.VPK1ColSchema{{Name: "k", Kind: storeio.VPK1String}}},
	}); !errors.Is(err, ErrSOTAInvalidSchema) {
		t.Fatalf("non-int64 PK got %v, want ErrSOTAInvalidSchema", err)
	}
	// Empty column name.
	if _, err := OpenSOTAEngine(SOTAEngineOptions{
		Dir:    dir,
		Schema: storeio.VPK1Schema{Cols: []storeio.VPK1ColSchema{{Name: "", Kind: storeio.VPK1Int64}}},
	}); !errors.Is(err, ErrSOTAInvalidSchema) {
		t.Fatalf("empty col name got %v, want ErrSOTAInvalidSchema", err)
	}
	// Open valid, close, reopen with mismatched schema -> fail closed.
	eng, err := OpenSOTAEngine(SOTAEngineOptions{Dir: dir, Schema: testSOTASchema(), SyncMode: SOTASyncBuffered})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	var r SOTARow
	fillTestSOTARow(&r, 1)
	if _, err := eng.Put(&r); err != nil {
		t.Fatal(err)
	}
	if err := eng.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	if err := eng.Close(); err != nil {
		t.Fatal(err)
	}
	wrong := testSOTASchema()
	wrong.Cols[1].Name = "other"
	if _, err := OpenSOTAEngine(SOTAEngineOptions{Dir: dir, Schema: wrong}); !errors.Is(err, ErrSOTASchemaMismatch) {
		t.Fatalf("schema mismatch got %v, want ErrSOTASchemaMismatch", err)
	}
}

func TestSOTAEngineInsertUpdateDeleteCheckpointReopen(t *testing.T) {
	dir := t.TempDir()
	schema := testSOTASchema()
	eng, err := OpenSOTAEngine(SOTAEngineOptions{
		Dir:         dir,
		Schema:      schema,
		SyncMode:    SOTASyncBuffered,
		MaxLeafRows: 1000, // force multiple VPK1 leaves
	})
	if err != nil {
		t.Fatalf("open: %v", err)
	}

	const n = 2500
	var row SOTARow
	for i := int64(1); i <= n; i++ {
		fillTestSOTARow(&row, i)
		if i%10 == 0 {
			row.Valid[5] = false // exercise NULL string
		}
		if _, err := eng.Put(&row); err != nil {
			t.Fatalf("Put(%d): %v", i, err)
		}
	}
	// Update every 5th row and delete every 7th row.
	for i := int64(5); i <= n; i += 5 {
		fillTestSOTARow(&row, i)
		row.SetInt64(2, 99999+i)
		row.SetString(5, []byte("updated"))
		if _, err := eng.Put(&row); err != nil {
			t.Fatalf("Update(%d): %v", i, err)
		}
	}
	for i := int64(7); i <= n; i += 7 {
		if _, err := eng.Delete(i); err != nil {
			t.Fatalf("Delete(%d): %v", i, err)
		}
	}

	// Compute ground truth before checkpoint.
	var wantCount, wantSum int64
	for i := int64(1); i <= n; i++ {
		if i%7 == 0 {
			continue
		}
		reg := i % 16
		amt := (i * 37) % 10000
		if i%5 == 0 {
			amt = 99999 + i
		}
		if reg >= 2 && reg <= 6 {
			wantCount++
			wantSum += amt
		}
	}

	gc, gs := eng.FilterSumInt64(1, 2, 6, 2)
	if gc != wantCount || gs != wantSum {
		t.Fatalf("pre-ckpt FilterSum got (%d,%d), want (%d,%d)", gc, gs, wantCount, wantSum)
	}

	if err := eng.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}
	st := eng.Stats()
	if st.ColdLeaves < 2 {
		t.Fatalf("expected >=2 VPK1 leaves, got %d", st.ColdLeaves)
	}
	if st.WALBytes != 0 {
		t.Fatalf("expected WAL truncated to 0 after checkpoint, got %d", st.WALBytes)
	}
	if err := eng.Close(); err != nil {
		t.Fatal(err)
	}

	// Reopen and verify every single row + scan + cold-only read after another update/delete.
	re, err := OpenSOTAEngine(SOTAEngineOptions{
		Dir:         dir,
		Schema:      schema,
		SyncMode:    SOTASyncBuffered,
		MaxLeafRows: 1000,
	})
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer func() { _ = re.Close() }()

	gc2, gs2 := re.FilterSumInt64(1, 2, 6, 2)
	if gc2 != wantCount || gs2 != wantSum {
		t.Fatalf("post-reopen FilterSum got (%d,%d), want (%d,%d)", gc2, gs2, wantCount, wantSum)
	}
	var got SOTARow
	for i := int64(1); i <= n; i++ {
		ok := re.GetRowInto(i, &got)
		if i%7 == 0 {
			if ok {
				t.Fatalf("deleted pk=%d resurrected after reopen", i)
			}
			continue
		}
		if !ok {
			t.Fatalf("live pk=%d missing after reopen", i)
		}
		wantAmt := (i * 37) % 10000
		wantStr := string(sotaStatuses[int(i&3)])
		wantStrValid := i%10 != 0
		if i%5 == 0 {
			wantAmt = 99999 + i
			wantStr = "updated"
			wantStrValid = true
		}
		if got.Ints[2] != wantAmt || math.Abs(got.Floats[3]-float64(i%1000)*0.25) > 1e-9 || got.Bools[4] != (i%2 == 0) {
			t.Fatalf("pk=%d mismatch: ints=%d float=%g bool=%v", i, got.Ints[2], got.Floats[3], got.Bools[4])
		}
		if got.Valid[5] != wantStrValid || (wantStrValid && string(got.StringBytes(5)) != wantStr) {
			t.Fatalf("pk=%d string mismatch: valid=%v val=%q wantValid=%v want=%q", i, got.Valid[5], string(got.StringBytes(5)), wantStrValid, wantStr)
		}
	}

	// Post-reopen mutation on top of checkpointed leaves (tests delta+hot no double-count).
	fillTestSOTARow(&row, n+1)
	row.SetInt64(1, 4)
	row.SetInt64(2, 500)
	if _, err := re.Put(&row); err != nil {
		t.Fatal(err)
	}
	if err := re.PublishHot(); err != nil {
		t.Fatal(err)
	}
	// Now mutate one more row after PublishHot() to verify zero double-counting!
	fillTestSOTARow(&row, n+2)
	row.SetInt64(1, 4)
	row.SetInt64(2, 700)
	if _, err := re.Put(&row); err != nil {
		t.Fatal(err)
	}
	gc3, gs3 := re.FilterSumInt64(1, 2, 6, 2)
	if gc3 != wantCount+2 || gs3 != wantSum+1200 {
		t.Fatalf("post-PublishHot+write FilterSum got (%d,%d), want (%d,%d)", gc3, gs3, wantCount+2, wantSum+1200)
	}
}

func TestSOTAEngineCrashRecoveryWALReplayAndTornTailAndBitFlip(t *testing.T) {
	// 1. Crash without checkpoint (pure WAL replay).
	dir := t.TempDir()
	schema := testSOTASchema()
	eng, err := OpenSOTAEngine(SOTAEngineOptions{Dir: dir, Schema: schema, SyncMode: SOTASyncBuffered})
	if err != nil {
		t.Fatal(err)
	}
	var row SOTARow
	for i := int64(1); i <= 200; i++ {
		fillTestSOTARow(&row, i)
		if _, err := eng.Put(&row); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := eng.Delete(42); err != nil {
		t.Fatal(err)
	}
	if err := eng.Flush(); err != nil {
		t.Fatal(err)
	}
	if err := eng.Close(); err != nil {
		t.Fatal(err)
	}

	// Append a truncated trailing VJW2 header prefix (simulates crash mid-frame).
	walPath := filepath.Join(dir, sotaWALName)
	f, err := os.OpenFile(walPath, os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	tornTail := []byte{'V', 'J', 'W', '2', 1, 1, 0, 0, 0x09}
	if _, err := f.Write(tornTail); err != nil {
		t.Fatal(err)
	}
	_ = f.Close()
	origWAL, err := os.ReadFile(walPath)
	if err != nil {
		t.Fatal(err)
	}

	re, err := OpenSOTAEngine(SOTAEngineOptions{Dir: dir, Schema: schema, SyncMode: SOTASyncBuffered})
	if err != nil {
		t.Fatalf("reopen with torn tail failed: %v", err)
	}
	fi, err := os.Stat(walPath)
	if err != nil || fi.Size() != int64(len(origWAL)-len(tornTail)) {
		t.Fatalf("torn tail not truncated: size=%d want=%d err=%v", fi.Size(), len(origWAL)-len(tornTail), err)
	}
	if _, ok := re.GetInt64(42, 2); ok {
		t.Fatal("deleted pk=42 should not exist after WAL replay")
	}
	if v, ok := re.GetInt64(199, 2); !ok || v != (199*37)%10000 {
		t.Fatalf("replayed pk=199 mismatch: ok=%v v=%d", ok, v)
	}
	_ = re.Close()

	// 2. Mid-log bit-flip corruption MUST fail closed.
	corruptWAL := append([]byte(nil), origWAL[:len(origWAL)-len(tornTail)]...)
	corruptWAL[10] ^= 0x40
	if err := os.WriteFile(walPath, corruptWAL, 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := OpenSOTAEngine(SOTAEngineOptions{Dir: dir, Schema: schema}); !errors.Is(err, storeio.ErrVJWCorrupt) {
		t.Fatalf("mid-log bit-flip got %v, want ErrVJW2Corrupt", err)
	}

	// 3. Corrupt MANIFEST.sota and corrupt VPK1 leaf MUST fail closed.
	dir2 := t.TempDir()
	eng2, err := OpenSOTAEngine(SOTAEngineOptions{Dir: dir2, Schema: schema})
	if err != nil {
		t.Fatal(err)
	}
	for i := int64(1); i <= 50; i++ {
		fillTestSOTARow(&row, i)
		_, _ = eng2.Put(&row)
	}
	if err := eng2.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	_ = eng2.Close()

	// Corrupt leaf file.
	lp := filepath.Join(dir2, fmt.Sprintf("%s%016x%s", sotaLeafPrefix, uint64(1), sotaLeafSuffix))
	lb, err := os.ReadFile(lp)
	if err != nil {
		t.Fatal(err)
	}
	lb[len(lb)/2] ^= 0x80
	if err := os.WriteFile(lp, lb, 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := OpenSOTAEngine(SOTAEngineOptions{Dir: dir2, Schema: schema}); !errors.Is(err, storeio.ErrVPK1Corrupt) {
		t.Fatalf("corrupt VPK1 leaf got %v, want ErrVPK1Corrupt", err)
	}

	// Corrupt manifest file.
	mp := filepath.Join(dir2, sotaManifestName)
	mb, err := os.ReadFile(mp)
	if err != nil {
		t.Fatal(err)
	}
	mb[12] ^= 0x01
	if err := os.WriteFile(mp, mb, 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := OpenSOTAEngine(SOTAEngineOptions{Dir: dir2, Schema: schema}); !errors.Is(err, ErrSOTAManifestCorrupt) {
		t.Fatalf("corrupt manifest got %v, want ErrSOTAManifestCorrupt", err)
	}
}

func TestSOTAEngineConcurrentWritersStrictAndBuffered(t *testing.T) {
	schema := testSOTASchema()

	t.Run("strict_fsync_64w", func(t *testing.T) {
		dir := t.TempDir()
		eng, err := OpenSOTAEngine(SOTAEngineOptions{Dir: dir, Schema: schema, SyncMode: SOTASyncStrict})
		if err != nil {
			t.Fatal(err)
		}
		const writers = 64
		const perWriter = 10
		var wg sync.WaitGroup
		errCh := make(chan error, writers)
		for w := range writers {
			wg.Add(1)
			go func(id int) {
				defer wg.Done()
				var r SOTARow
				for i := range perWriter {
					pk := int64(id*1000 + i + 1)
					fillTestSOTARow(&r, pk)
					if _, err := eng.Put(&r); err != nil {
						errCh <- err
						return
					}
				}
			}(w)
		}
		wg.Wait()
		close(errCh)
		for err := range errCh {
			t.Fatal(err)
		}
		st := eng.Stats()
		if st.WALSyncs == 0 || st.WALSyncs >= uint64(writers*perWriter) {
			t.Logf("group-commit syncs=%d for %d ops", st.WALSyncs, writers*perWriter)
		}
		if err := eng.Close(); err != nil {
			t.Fatal(err)
		}
		re, err := OpenSOTAEngine(SOTAEngineOptions{Dir: dir, Schema: schema, SyncMode: SOTASyncStrict})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = re.Close() }()
		for w := range writers {
			for i := range perWriter {
				pk := int64(w*1000 + i + 1)
				if v, ok := re.GetInt64(pk, 2); !ok || v != (pk*37)%10000 {
					t.Fatalf("missing/corrupt pk=%d after strict reopen: ok=%v v=%d", pk, ok, v)
				}
			}
		}
	})

	t.Run("buffered_concurrent", func(t *testing.T) {
		dir := t.TempDir()
		eng, err := OpenSOTAEngine(SOTAEngineOptions{Dir: dir, Schema: schema, SyncMode: SOTASyncBuffered})
		if err != nil {
			t.Fatal(err)
		}
		const writers = 16
		const perWriter = 200
		var wg sync.WaitGroup
		for w := range writers {
			wg.Add(1)
			go func(id int) {
				defer wg.Done()
				var r SOTARow
				for i := range perWriter {
					pk := int64(id*1000 + i + 1)
					fillTestSOTARow(&r, pk)
					_, _ = eng.Put(&r)
				}
			}(w)
		}
		wg.Wait()
		if err := eng.Checkpoint(); err != nil {
			t.Fatal(err)
		}
		if st := eng.Stats(); st.ColdRows != writers*perWriter {
			t.Fatalf("cold rows=%d, want %d", st.ColdRows, writers*perWriter)
		}
		_ = eng.Close()
	})
}

func TestSOTAEngineWarmReadZeroAllocsAndBytesPerRow(t *testing.T) {
	dir := t.TempDir()
	schema := testSOTASchema()
	eng, err := OpenSOTAEngine(SOTAEngineOptions{Dir: dir, Schema: schema, SyncMode: SOTASyncBuffered})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = eng.Close() }()

	const rows = 10_000
	var r SOTARow
	var jsonBytes int64
	for i := int64(1); i <= rows; i++ {
		fillTestSOTARow(&r, i)
		if _, err := eng.Put(&r); err != nil {
			t.Fatal(err)
		}
		if i <= 100 {
			jb, _ := json.Marshal(map[string]any{
				"id": i, "region": i % 16, "amount": (i * 37) % 10000,
				"score": float64(i%1000) * 0.25, "active": i%2 == 0, "status": string(sotaStatuses[int(i&3)]),
			})
			jsonBytes += int64(len(jb))
		}
	}
	if err := eng.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	st := eng.Stats()
	avgJSON := float64(jsonBytes) / 100.0
	avgVPK1 := float64(st.LeafBytes) / float64(rows)
	t.Logf("Disk footprint (10k rows): VPK1=%.2f B/row (%d bytes total, %d leaves) vs JSON=%.2f B/row (%.1fx smaller)",
		avgVPK1, st.LeafBytes, st.ColdLeaves, avgJSON, avgJSON/avgVPK1)

	if avgVPK1 >= avgJSON {
		t.Fatalf("expected VPK1 (%.2f B/row) smaller than JSON (%.2f B/row)", avgVPK1, avgJSON)
	}

	var got SOTARow
	got.StrBuf = make([]byte, 0, 64)
	_, _ = eng.GetInt64(5000, 2)
	_ = eng.GetRowInto(5000, &got)
	_, _ = eng.FilterSumInt64(1, 2, 6, 2)

	if a := alloctest.PerRun(200, func() {
		if _, ok := eng.GetInt64(5000, 2); !ok {
			panic("missing")
		}
	}); a != 0 {
		t.Errorf("GetInt64 allocated %.2f allocs/run, want 0", a)
	}
	if a := alloctest.PerRun(200, func() {
		if !eng.GetRowInto(5000, &got) {
			panic("missing")
		}
	}); a != 0 {
		t.Errorf("GetRowInto allocated %.2f allocs/run, want 0", a)
	}
	if a := alloctest.PerRun(100, func() {
		c, _ := eng.FilterSumInt64(1, 2, 6, 2)
		if c == 0 {
			panic("empty")
		}
	}); a != 0 {
		t.Errorf("FilterSumInt64 allocated %.2f allocs/run, want 0", a)
	}
}

func BenchmarkSOTAEngine_BufferedWrite(b *testing.B) {
	dir := b.TempDir()
	eng, err := OpenSOTAEngine(SOTAEngineOptions{Dir: dir, Schema: testSOTASchema(), SyncMode: SOTASyncBuffered})
	if err != nil {
		b.Fatal(err)
	}
	defer func() { _ = eng.Close() }()
	var r SOTARow
	fillTestSOTARow(&r, 1)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		r.Ints[0] = int64(i + 1)
		if _, err := eng.Put(&r); err != nil {
			b.Fatal(err)
		}
	}
	b.StopTimer()
	sec := b.Elapsed().Seconds()
	if sec > 0 {
		b.ReportMetric(float64(b.N)/sec, "ops/s")
	}
}

func BenchmarkSOTAEngine_StrictFsync64Writers(b *testing.B) {
	dir := b.TempDir()
	eng, err := OpenSOTAEngine(SOTAEngineOptions{Dir: dir, Schema: testSOTASchema(), SyncMode: SOTASyncStrict})
	if err != nil {
		b.Fatal(err)
	}
	defer func() { _ = eng.Close() }()

	const writers = 64
	var pkCounter atomic.Int64
	b.ResetTimer()
	b.SetParallelism(writers)
	b.ReportAllocs()
	var wg sync.WaitGroup
	perG := max(1, b.N/writers)
	totalOps := writers * perG
	for range writers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			var r SOTARow
			for range perG {
				pk := pkCounter.Add(1)
				fillTestSOTARow(&r, pk)
				if _, err := eng.Put(&r); err != nil {
					panic(err)
				}
			}
		}()
	}
	wg.Wait()
	b.StopTimer()
	sec := b.Elapsed().Seconds()
	if sec > 0 {
		b.ReportMetric(float64(totalOps)/sec, "tps")
	}
	st := eng.Stats()
	if st.WALSyncs > 0 {
		b.ReportMetric(float64(totalOps)/float64(st.WALSyncs), "ops/sync")
	}
}

func BenchmarkSOTAEngine_HotPointRead(b *testing.B) {
	dir := b.TempDir()
	eng, err := OpenSOTAEngine(SOTAEngineOptions{Dir: dir, Schema: testSOTASchema(), SyncMode: SOTASyncBuffered})
	if err != nil {
		b.Fatal(err)
	}
	defer func() { _ = eng.Close() }()
	const rows = 65_536
	var r SOTARow
	for i := int64(1); i <= rows; i++ {
		fillTestSOTARow(&r, i)
		if _, err := eng.Put(&r); err != nil {
			b.Fatal(err)
		}
	}
	if err := eng.Checkpoint(); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	var sink int64
	for i := 0; i < b.N; i++ {
		pk := int64((i & (rows - 1)) + 1)
		v, _ := eng.GetInt64(pk, 2)
		sink += v
	}
	if sink == -1 {
		b.Fatal("impossible")
	}
}

func BenchmarkSOTAEngine_ColumnarFilterSum(b *testing.B) {
	dir := b.TempDir()
	eng, err := OpenSOTAEngine(SOTAEngineOptions{Dir: dir, Schema: testSOTASchema(), SyncMode: SOTASyncBuffered})
	if err != nil {
		b.Fatal(err)
	}
	defer func() { _ = eng.Close() }()
	const rows = 131_072
	var r SOTARow
	for i := int64(1); i <= rows; i++ {
		fillTestSOTARow(&r, i)
		if _, err := eng.Put(&r); err != nil {
			b.Fatal(err)
		}
	}
	if err := eng.Checkpoint(); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	var sink int64
	for i := 0; i < b.N; i++ {
		c, s := eng.FilterSumInt64(1, 2, 6, 2)
		sink += c + s
	}
	b.StopTimer()
	if sink == -1 {
		b.Fatal("impossible")
	}
	sec := b.Elapsed().Seconds()
	if sec > 0 {
		b.ReportMetric(float64(b.N)*float64(rows)/sec/1e9, "Grows/s")
	}
}

func TestWALVJWSOTARowStringLenFastPathBoundaries(t *testing.T) {
	schema := testSOTASchema()
	var key [8]byte
	binary.LittleEndian.PutUint64(key[:], 42)
	var src, dst SOTARow
	var buf []byte
	for _, n := range []int{0, 1, 127, 128, 300} {
		src.Reset()
		src.SetInt64(0, 42)
		src.SetInt64(1, int64(n))
		src.SetString(5, bytes.Repeat([]byte{'a' + byte(n%26)}, n))
		buf = encodeSOTARowPayloadInto(buf[:0], schema, &src)
		if err := decodeSOTARowPayloadInto(&dst, schema, key[:], buf); err != nil {
			t.Fatalf("len=%d decode: %v", n, err)
		}
		if dst.Ints[0] != 42 || dst.Ints[1] != int64(n) || !bytes.Equal(dst.StringBytes(5), src.StringBytes(5)) {
			t.Fatalf("len=%d roundtrip mismatch", n)
		}
	}
}

func TestWALVJWStrictConcurrentCheckpointCloseRace(t *testing.T) {
	dir := t.TempDir()
	schema := testSOTASchema()
	eng, err := OpenSOTAEngine(SOTAEngineOptions{
		Dir:         dir,
		Schema:      schema,
		SyncMode:    SOTASyncStrict,
		MaxLeafRows: 128,
	})
	if err != nil {
		t.Fatalf("open: %v", err)
	}

	const writers = 8
	const perWriter = 60
	var acknowledged sync.Map // map[int64]bool
	stop := make(chan struct{})

	var auxWG sync.WaitGroup
	// Concurrent checkpointer.
	auxWG.Add(1)
	go func() {
		defer auxWG.Done()
		for {
			select {
			case <-stop:
				return
			default:
				if err := eng.Checkpoint(); err != nil && !errors.Is(err, ErrSOTAClosed) {
					t.Errorf("Checkpoint: %v", err)
					return
				}
			}
		}
	}()
	// Concurrent readers (exercise both wait-free fast path and slow path).
	for range 2 {
		auxWG.Add(1)
		go func() {
			defer auxWG.Done()
			var r SOTARow
			for i := int64(0); ; i++ {
				select {
				case <-stop:
					return
				default:
					_, _ = eng.GetInt64(i%512, 2)
					_ = eng.GetRowInto(i%512, &r)
					_, _ = eng.FilterSumInt64(1, 0, 15, 2)
				}
			}
		}()
	}

	var writeWG sync.WaitGroup
	for w := range writers {
		writeWG.Add(1)
		go func(w int) {
			defer writeWG.Done()
			var r SOTARow
			for i := range perWriter {
				pk := int64(w*1000 + i + 1)
				fillTestSOTARow(&r, pk)
				if _, err := eng.Put(&r); err != nil {
					t.Errorf("Put(%d): %v", pk, err)
					return
				}
				acknowledged.Store(pk, true)
				if i%7 == 0 {
					if _, err := eng.Delete(pk); err != nil {
						t.Errorf("Delete(%d): %v", pk, err)
						return
					}
					acknowledged.Store(pk, false)
				}
			}
		}(w)
	}
	writeWG.Wait()
	close(stop)
	auxWG.Wait()

	// Concurrent Close calls while a trailing Put races Close must never panic
	// or report a data race.
	var closeWG sync.WaitGroup
	closeWG.Add(2)
	go func() {
		defer closeWG.Done()
		var r SOTARow
		fillTestSOTARow(&r, 999999)
		if _, err := eng.Put(&r); err == nil {
			acknowledged.Store(int64(999999), true)
		} else if !errors.Is(err, ErrSOTAClosed) {
			t.Errorf("trailing Put unexpected error: %v", err)
		}
	}()
	go func() {
		defer closeWG.Done()
		if err := eng.Close(); err != nil {
			t.Errorf("Close: %v", err)
		}
	}()
	closeWG.Wait()

	reopened, err := OpenSOTAEngine(SOTAEngineOptions{
		Dir:      dir,
		Schema:   schema,
		SyncMode: SOTASyncStrict,
	})
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer func() { _ = reopened.Close() }()

	acknowledged.Range(func(k, v any) bool {
		pk := k.(int64)
		wantLive := v.(bool)
		got, ok := reopened.GetInt64(pk, 2)
		if wantLive {
			want := (pk * 37) % 10000
			if !ok || got != want {
				t.Errorf("reopened pk=%d got=(%d,%v), want=(%d,true)", pk, got, ok, want)
			}
		} else if ok {
			t.Errorf("reopened deleted pk=%d still present with %d", pk, got)
		}
		return true
	})
}

func TestWALVJWColdOnlyCheckpointRaceAndReopen(t *testing.T) {
	dir := t.TempDir()
	schema := testSOTASchema()
	eng, err := OpenSOTAEngine(SOTAEngineOptions{
		Dir:                    dir,
		Schema:                 schema,
		SyncMode:               SOTASyncBuffered,
		KeepHotAfterCheckpoint: false,
		disableDefaultKeepHot:  true,
		MaxLeafRows:            64,
	})
	if err != nil {
		t.Fatalf("open: %v", err)
	}

	var r SOTARow
	for i := int64(1); i <= 150; i++ {
		fillTestSOTARow(&r, i)
		if _, err := eng.Put(&r); err != nil {
			t.Fatal(err)
		}
	}

	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
				_, _ = eng.GetInt64(42, 2)
				_, _ = eng.FilterSumInt64(1, 0, 15, 2)
			}
		}
	}()
	for range 5 {
		if err := eng.Checkpoint(); err != nil {
			close(stop)
			wg.Wait()
			t.Fatal(err)
		}
	}
	close(stop)
	wg.Wait()

	if err := eng.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := OpenSOTAEngine(SOTAEngineOptions{
		Dir:      dir,
		Schema:   schema,
		SyncMode: SOTASyncBuffered,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = reopened.Close() }()
	for i := int64(1); i <= 150; i++ {
		got, ok := reopened.GetInt64(i, 2)
		want := (i * 37) % 10000
		if !ok || got != want {
			t.Fatalf("pk=%d got=(%d,%v), want=(%d,true)", i, got, ok, want)
		}
	}
}
