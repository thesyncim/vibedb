package driver

import (
	"bytes"
	"context"
	"fmt"
	"math"
	"math/bits"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibedb/internal/storeio"
)

func TestAnalyzeVCS1HLLAccuracyVsLegacy128(t *testing.T) {
	// Compare reference 128-register HLL (old analyze.go) against storeio.VCS1HLL (1024 regs).
	const (
		hll128Prec  = 7
		hll128Regs  = 1 << hll128Prec
		hll128Alpha = 0.7213 / (1.0 + 1.079/float64(hll128Regs))
	)
	est128 := func(regs *[hll128Regs]uint8) uint64 {
		sum := 0.0
		zeros := 0
		for _, r := range regs {
			if r == 0 {
				zeros++
			}
			sum += math.Ldexp(1.0, -int(r))
		}
		est := hll128Alpha * float64(hll128Regs) * float64(hll128Regs) / sum
		if est <= 2.5*float64(hll128Regs) && zeros > 0 {
			est = float64(hll128Regs) * math.Log(float64(hll128Regs)/float64(zeros))
		}
		return uint64(math.Round(est))
	}

	for _, n := range []int{1000, 10000} {
		var sumErr128, sumErrVCS1, maxErr128, maxErrVCS1 float64
		const trials = 20
		for seed := 1; seed <= trials; seed++ {
			var r128 [hll128Regs]uint8
			var vcs1 storeio.VCS1HLL
			for i := 0; i < n; i++ {
				key := fmt.Sprintf("s%d-item-%06d", seed, i)
				hk := storeio.VCS1HashString(key)
				h := vcs1Mix64(hk)
				idx := h >> (64 - hll128Prec)
				w := h << hll128Prec
				rho := uint8(64 - hll128Prec + 1)
				if w != 0 {
					rho = uint8(bits.LeadingZeros64(w)) + 1
				}
				if rho > r128[idx] {
					r128[idx] = rho
				}
				vcs1.AddHash(h)
			}
			e128 := math.Abs(float64(est128(&r128))-float64(n)) / float64(n)
			eV := math.Abs(float64(vcs1.Estimate())-float64(n)) / float64(n)
			sumErr128 += e128
			sumErrVCS1 += eV
			if e128 > maxErr128 {
				maxErr128 = e128
			}
			if eV > maxErrVCS1 {
				maxErrVCS1 = eV
			}
		}
		mean128 := sumErr128 / trials
		meanV := sumErrVCS1 / trials
		t.Logf("N=%d trials=%d: hll128 mean=%.2f%% max=%.2f%% | VCS1HLL(1024) mean=%.2f%% max=%.2f%%",
			n, trials, mean128*100, maxErr128*100, meanV*100, maxErrVCS1*100)
		if meanV >= mean128 {
			t.Fatalf("N=%d: expected VCS1HLL mean error (%.4f) < hll128 mean error (%.4f)", n, meanV, mean128)
		}
		if maxErrVCS1 > 0.12 {
			t.Fatalf("N=%d: VCS1HLL max error too high: %.2f%%", n, maxErrVCS1*100)
		}
	}
}

func TestAnalyzeVCS1HistMCVCorrAndVRS1Parity(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "analyze_vcs1.vdb")
	dbHandle, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer dbHandle.Close()

	sess, err := dbHandle.NewSession(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer sess.Close()

	exec := func(sql string) {
		t.Helper()
		st, err := sess.Prepare(ctx, sql)
		if err != nil {
			t.Fatalf("prepare %q: %v", sql, err)
		}
		defer st.Close()
		if _, err := st.Exec(ctx, nil); err != nil {
			t.Fatalf("exec %q: %v", sql, err)
		}
	}

	exec(`CREATE TABLE items (id INTEGER PRIMARY KEY, val INTEGER, region TEXT, active BOOLEAN, score DOUBLE PRECISION)`)

	const totalRows = 1000
	ins, err := sess.Prepare(ctx, `INSERT INTO items (id, val, region, active, score) VALUES (?, ?, ?, ?, ?)`)
	if err != nil {
		t.Fatal(err)
	}
	defer ins.Close()

	if err := sess.Begin(ctx, TxOptions{}); err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= totalRows; i++ {
		region := "rare-" + fmt.Sprintf("%02d", i%20)
		if i <= 600 {
			region = "hot-us"
		}
		val := int64(i*3 + 7) // perfect linear correlation with id
		active := i%2 == 0
		score := float64(i) * 0.5
		if _, err := ins.Exec(ctx, []any{int64(i), val, region, active, score}); err != nil {
			_ = sess.Rollback(ctx)
			t.Fatalf("insert %d: %v", i, err)
		}
	}
	if err := sess.Commit(ctx); err != nil {
		t.Fatal(err)
	}

	// Pass 1: JSON scan fallback (no VRS1 attached yet).
	exec(`ANALYZE items`)
	jsonStats, err := sess.TableStats(ctx, "items")
	if err != nil {
		t.Fatal(err)
	}
	jsonView, ok, err := sess.TableVCS1Stats(ctx, "items")
	if err != nil || !ok {
		t.Fatalf("JSON TableVCS1Stats: ok=%v err=%v", ok, err)
	}
	jsonBytes, ok, err := sess.TableVCS1StatsBytes(ctx, "items")
	if err != nil || !ok || len(jsonBytes) == 0 {
		t.Fatalf("JSON TableVCS1StatsBytes: ok=%v len=%d err=%v", ok, len(jsonBytes), err)
	}

	// Verify CRC32C tamper fails closed.
	corrupt := append([]byte(nil), jsonBytes...)
	corrupt[len(corrupt)-1] ^= 0xFF
	var badView storeio.VCS1StatsView
	if err := storeio.OpenVCS1Into(corrupt, &badView); err == nil {
		t.Fatal("expected OpenVCS1Into to reject corrupted VCS1 blob")
	}

	// Pass 2: Attach live TableVRS1Index and run zero-JSON fast path.
	vrs1Idx, err := dbHandle.RefreshTableVRS1("items")
	if err != nil || vrs1Idx == nil {
		t.Fatalf("RefreshTableVRS1: idx=%v err=%v", vrs1Idx, err)
	}
	exec(`ANALYZE items`)
	vrs1Stats, err := sess.TableStats(ctx, "items")
	if err != nil {
		t.Fatal(err)
	}
	vrs1View, ok, err := sess.TableVCS1Stats(ctx, "items")
	if err != nil || !ok {
		t.Fatalf("VRS1 TableVCS1Stats: ok=%v err=%v", ok, err)
	}

	// Strict parity between JSON fallback and VRS1 zero-JSON fast path.
	if jsonStats.RowCount != vrs1Stats.RowCount || len(jsonStats.Columns) != len(vrs1Stats.Columns) {
		t.Fatalf("TableStats shape mismatch: json=%+v vrs1=%+v", jsonStats, vrs1Stats)
	}
	for i := range jsonStats.Columns {
		jc, vc := jsonStats.Columns[i], vrs1Stats.Columns[i]
		if jc != vc {
			t.Fatalf("col %d mismatch: json=%+v vrs1=%+v", i, jc, vc)
		}
	}
	if jsonView.ColCount != vrs1View.ColCount || jsonView.CorrCount != vrs1View.CorrCount || jsonView.RowCount != vrs1View.RowCount {
		t.Fatalf("VCS1 header mismatch: json=(%d,%d,%d) vrs1=(%d,%d,%d)",
			jsonView.ColCount, jsonView.CorrCount, jsonView.RowCount,
			vrs1View.ColCount, vrs1View.CorrCount, vrs1View.RowCount)
	}
	for i := 0; i < jsonView.ColCount; i++ {
		jc, vc := jsonView.ColumnAt(i), vrs1View.ColumnAt(i)
		if jc.ColID != vc.ColID || jc.Kind != vc.Kind || jc.Flags != vc.Flags ||
			jc.NonNullCount != vc.NonNullCount || jc.NullCount != vc.NullCount ||
			jc.NDV != vc.NDV || jc.MinVal != vc.MinVal || jc.MaxVal != vc.MaxVal ||
			jc.AvgWidth != vc.AvgWidth || jc.BucketCount != vc.BucketCount ||
			jc.MCVCount != vc.MCVCount ||
			!bytes.Equal(jc.HLL, vc.HLL) ||
			!bytes.Equal(jc.HistRaw, vc.HistRaw) ||
			!bytes.Equal(jc.MCVRaw, vc.MCVRaw) {
			t.Fatalf("VCS1 column %d mismatch between JSON and VRS1 paths", i)
		}
	}
	for i := 0; i < jsonView.CorrCount; i++ {
		if jsonView.CorrAt(i) != vrs1View.CorrAt(i) {
			t.Fatalf("VCS1 corr %d mismatch: json=%+v vrs1=%+v", i, jsonView.CorrAt(i), vrs1View.CorrAt(i))
		}
	}

	// Verify semantic richness of VCS1 output (columns sorted: active=0, id=1, region=2, score=3, val=4).
	regionCol, ok := vrs1View.LookupColumn(2)
	if !ok || regionCol.MCVCount == 0 {
		t.Fatalf("region MCV missing: ok=%v col=%+v", ok, regionCol)
	}
	topMCV := regionCol.MCV(0)
	if topMCV.Key != storeio.VCS1HashString("hot-us") || topMCV.Count != 600 {
		t.Fatalf("region top MCV = %+v, want key=hash(hot-us) count=600", topMCV)
	}
	eqHot := regionCol.EstimateEqualFraction(storeio.VCS1HashString("hot-us"), storeio.VCS1OrderKeyString("hot-us"))
	if math.Abs(eqHot-0.60) > 0.001 {
		t.Fatalf("region hot-us eq fraction = %.4f, want 0.60", eqHot)
	}

	idCol, ok := vrs1View.LookupColumn(1)
	if !ok || idCol.BucketCount != storeio.VCS1MaxBuckets {
		t.Fatalf("id histogram buckets = %d, want %d", idCol.BucketCount, storeio.VCS1MaxBuckets)
	}
	var bucketSum uint64
	for b := 0; b < int(idCol.BucketCount); b++ {
		bucketSum += uint64(idCol.Bucket(b).Count)
	}
	if bucketSum != totalRows {
		t.Fatalf("id histogram sum = %d, want %d", bucketSum, totalRows)
	}

	// Verify id <-> val correlation (CorrMilli == 1000, VCD1 + VFD1) and id -> region FD (FDABMilli == 1000).
	idValCorr, ok := vrs1View.LookupCorr(1, 4)
	if !ok || idValCorr.CorrMilli != 1000 || idValCorr.Flags&storeio.VCS1CorrFlagVCD1 == 0 {
		t.Fatalf("id<->val corr = (%+v, %v), want CorrMilli=1000 + VCD1", idValCorr, ok)
	}
	idRegionCorr, ok := vrs1View.LookupCorr(1, 2)
	if !ok || idRegionCorr.FDABMilli != 1000 || idRegionCorr.Flags&storeio.VCS1CorrFlagVFD1 == 0 {
		t.Fatalf("id->region corr = (%+v, %v), want FDABMilli=1000 + VFD1", idRegionCorr, ok)
	}

	// Partial ANALYZE invalidates stale full-table VCS1 blob.
	exec(`ANALYZE items (val)`)
	if _, hasVCS1, err := sess.TableVCS1Stats(ctx, "items"); err != nil || hasVCS1 {
		t.Fatalf("expected partial ANALYZE to clear stale VCS1 blob, got has=%v err=%v", hasVCS1, err)
	}
}

func TestAnalyzeVCS1EdgeCases(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "analyze_edges.vdb")
	dbHandle, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer dbHandle.Close()
	sess, err := dbHandle.NewSession(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer sess.Close()
	exec := func(sql string) {
		t.Helper()
		st, err := sess.Prepare(ctx, sql)
		if err != nil {
			t.Fatalf("prepare %q: %v", sql, err)
		}
		defer st.Close()
		if _, err := st.Exec(ctx, nil); err != nil {
			t.Fatalf("exec %q: %v", sql, err)
		}
	}

	// 1. Empty table
	exec(`CREATE TABLE empty_t (id INTEGER PRIMARY KEY, note TEXT)`)
	exec(`ANALYZE empty_t`)
	v, ok, err := sess.TableVCS1Stats(ctx, "empty_t")
	if err != nil || !ok || v.RowCount != 0 || v.ColCount != 2 {
		t.Fatalf("empty_t VCS1 = (rows=%d cols=%d ok=%v err=%v)", v.RowCount, v.ColCount, ok, err)
	}

	// 2. All-NULL column (both JSON and VRS1)
	exec(`CREATE TABLE nulls_t (id INTEGER PRIMARY KEY, note TEXT)`)
	exec(`INSERT INTO nulls_t VALUES (1, NULL), (2, NULL), (3, NULL)`)
	exec(`ANALYZE nulls_t`)
	stJSON, err := sess.TableStats(ctx, "nulls_t")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := dbHandle.RefreshTableVRS1("nulls_t"); err != nil {
		t.Fatal(err)
	}
	exec(`ANALYZE nulls_t`)
	stVRS1, err := sess.TableStats(ctx, "nulls_t")
	if err != nil {
		t.Fatal(err)
	}
	for i := range stJSON.Columns {
		if stJSON.Columns[i] != stVRS1.Columns[i] {
			t.Fatalf("nulls_t col %d mismatch: json=%+v vrs1=%+v", i, stJSON.Columns[i], stVRS1.Columns[i])
		}
	}

	// 3. Mixed JSON column types + int->float promotion + nested object
	exec(`CREATE TABLE mixed_t (doc JSONB)`)
	exec(`INSERT INTO mixed_t VALUES ('{"num":1,"mix":10,"obj":{"a":1}}'), ('{"num":2.5,"mix":"hello","obj":{"a":2}}')`)
	exec(`ANALYZE mixed_t`)
	mv, ok, err := sess.TableVCS1Stats(ctx, "mixed_t")
	if err != nil || !ok {
		t.Fatalf("mixed_t VCS1: ok=%v err=%v", ok, err)
	}
	// Only "num" (promoted int64->float64) is VCS1-eligible; "mix" and "obj" are gracefully excluded.
	if mv.ColCount != 1 {
		t.Fatalf("mixed_t VCS1 ColCount = %d, want 1", mv.ColCount)
	}
	numCol := mv.ColumnAt(0)
	if numCol.Kind != storeio.VCS1KindFloat64 || numCol.NDV != 2 {
		t.Fatalf("mixed_t num col = %+v, want Float64 NDV=2", numCol)
	}
}

func BenchmarkAnalyzeVRS1VsJSON(b *testing.B) {
	ctx := context.Background()
	const rows = 10000
	regions := []string{"us-east", "us-west", "eu-central", "ap-south"}

	dbHandle, err := Open(filepath.Join(b.TempDir(), "bench_analyze_direct.vdb"))
	if err != nil {
		b.Fatal(err)
	}
	defer dbHandle.Close()
	sess, err := dbHandle.NewSession(ctx)
	if err != nil {
		b.Fatal(err)
	}
	defer sess.Close()
	execSess := func(sql string) {
		st, err := sess.Prepare(ctx, sql)
		if err != nil {
			b.Fatal(err)
		}
		defer st.Close()
		if _, err := st.Exec(ctx, nil); err != nil {
			b.Fatal(err)
		}
	}
	execSess(`CREATE TABLE metrics (id INTEGER PRIMARY KEY, grp INTEGER, val INTEGER, region TEXT, active BOOLEAN, score DOUBLE PRECISION)`)
	insS, err := sess.Prepare(ctx, `INSERT INTO metrics (id, grp, val, region, active, score) VALUES (?, ?, ?, ?, ?, ?)`)
	if err != nil {
		b.Fatal(err)
	}
	if err := sess.Begin(ctx, TxOptions{}); err != nil {
		b.Fatal(err)
	}
	for i := 1; i <= rows; i++ {
		if _, err := insS.Exec(ctx, []any{int64(i), int64(i % 50), int64(i*7 + 3), regions[i%len(regions)], i%2 == 0, float64(i) * 0.25}); err != nil {
			b.Fatal(err)
		}
	}
	_ = insS.Close()
	if err := sess.Commit(ctx); err != nil {
		b.Fatal(err)
	}

	b.Run("json_scan_10k", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			execSess(`ANALYZE metrics`)
		}
	})

	if _, err := dbHandle.RefreshTableVRS1("metrics"); err != nil {
		b.Fatal(err)
	}
	b.Run("vrs1_zero_json_10k", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			execSess(`ANALYZE metrics`)
		}
	})

	// Measure pure stats computation (excluding catalog fsync).
	metaCopy := cloneTableMeta(dbHandle.connector.db.tables["metrics"].meta)
	tbl := dbHandle.connector.db.tables["metrics"].collection
	snap, err := tbl.Snapshot()
	if err != nil {
		b.Fatal(err)
	}
	defer snap.Close()
	vrs1Idx := tbl.AttachedVRS1ForSnapshot(snap)
	if vrs1Idx == nil {
		b.Fatal("expected live VRS1 index")
	}
	b.Run("compute_only_json_10k", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if _, _, _, err := computeTableStatsWithVRS1(ctx, metaCopy, snap, nil); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("compute_only_vrs1_10k", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if _, _, _, err := computeTableStatsWithVRS1(ctx, metaCopy, snap, vrs1Idx); err != nil {
				b.Fatal(err)
			}
		}
	})
}
