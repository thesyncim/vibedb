package driver

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math/rand/v2"
	"runtime"
	"testing"
)

// encodeStandardQueryPGv3 runs p.QueryInto and encodes the resulting rows into
// standard PG v3 DataRow ('D') frames using the same primitive formatters as
// pgwire, providing a strict byte-for-byte parity oracle for WriteMemoryDirectPGv3.
func encodeStandardQueryPGv3(t testing.TB, p *Prepared, colOIDs []int32, formats []int16, args []any) ([]byte, int64) {
	t.Helper()
	var buf []byte
	var rows int64
	var cur Cursor
	if err := p.QueryInto(t.Context(), args, &cur); err != nil {
		t.Fatalf("QueryInto: %v", err)
	}
	defer func() { _ = cur.Close() }()
	for cur.Next() {
		width := len(colOIDs)
		start := len(buf)
		buf = append(buf, 'D', 0, 0, 0, 0, byte(width>>8), byte(width))
		for i := range width {
			cell := cur.Cell(i)
			if cell.IsNull() {
				buf = append(buf, 0xff, 0xff, 0xff, 0xff)
				continue
			}
			oid := colOIDs[i]
			fmtCode := pgDirectFormatFor(formats, i)
			var okEnc bool
			if v, isInt := cell.Int64(); isInt {
				buf, okEnc = appendPGDirectInt64(buf, v, oid, fmtCode)
			} else if f, isF := cell.Float64(); isF {
				buf, okEnc = appendPGDirectFloat64(buf, f, oid, fmtCode)
			} else if b, isB := cell.Bool(); isB {
				buf, okEnc = appendPGDirectBool(buf, b, oid, fmtCode)
			} else if s, isT := cell.Text(); isT {
				buf, okEnc = appendPGDirectText(buf, []byte(s), oid, fmtCode)
			}
			if !okEnc {
				t.Fatalf("oracle failed to encode col=%d oid=%d fmt=%d", i, oid, fmtCode)
			}
		}
		binary.BigEndian.PutUint32(buf[start+1:start+5], uint32(len(buf)-start-1))
		rows++
	}
	if err := cur.Close(); err != nil {
		t.Fatalf("cur.Close: %v", err)
	}
	return buf, rows
}

func makeCopyBytesBatch(vals []string) CopyColumnBatch {
	var data []byte
	offs := make([]uint32, len(vals)+1)
	for i, s := range vals {
		data = append(data, s...)
		offs[i+1] = uint32(len(data))
	}
	return CopyColumnBatch{
		Kind:    CopyColumnBytes,
		Data:    data,
		Offsets: offs,
		Nulls:   make([]uint64, (len(vals)+63)>>6),
	}
}

func makeCopyIntBatch(vals []int64) CopyColumnBatch {
	return CopyColumnBatch{
		Kind:  CopyColumnInt64,
		Ints:  vals,
		Nulls: make([]uint64, (len(vals)+63)>>6),
	}
}

func TestMemoryDirectPGv3ParityAndZeroAllocs(t *testing.T) {
	s := NewMemorySession()
	defer func() { _ = s.Close() }()

	rng := rand.New(rand.NewPCG(20261224, 12345))
	populateMemoryBenchTable(t, s, "orders", 1024, rng)

	cases := []struct {
		name    string
		sql     string
		oids    []int32
		formats []int16
		args    []any
	}{
		{
			name: "CountAll_Text",
			sql:  "SELECT COUNT(*) FROM orders",
			oids: []int32{pgDirectOIDInt8},
		},
		{
			name:    "CountAll_Binary",
			sql:     "SELECT COUNT(*) FROM orders",
			oids:    []int32{pgDirectOIDInt8},
			formats: []int16{1},
		},
		{
			name: "AggFiltered_ExprJIT",
			sql:  "SELECT COUNT(*), SUM(val), MIN(val), MAX(val) FROM orders WHERE grp >= 10 AND grp <= 30 AND val > 0",
			oids: []int32{pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8},
		},
		{
			name:    "AggFiltered_Binary",
			sql:     "SELECT COUNT(*), SUM(val), MIN(val), MAX(val) FROM orders WHERE val BETWEEN -100 AND 500",
			oids:    []int32{pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8},
			formats: []int16{1},
		},
		{
			name: "AggEmptyFilter",
			sql:  "SELECT COUNT(*), SUM(val), MIN(val), MAX(val) FROM orders WHERE grp > 999",
			oids: []int32{pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8},
		},
		{
			name: "PointLookup_Hit_Text",
			sql:  "SELECT id, grp, val, tag FROM orders WHERE id = ?",
			oids: []int32{pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDText},
			args: []any{int64(512)},
		},
		{
			name:    "PointLookup_Hit_Binary",
			sql:     "SELECT id, grp, val, tag FROM orders WHERE id = ?",
			oids:    []int32{pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDText},
			formats: []int16{1, 1, 1, 0},
			args:    []any{int64(512)},
		},
		{
			name: "PointLookup_Miss",
			sql:  "SELECT id, val FROM orders WHERE id = ?",
			oids: []int32{pgDirectOIDInt8, pgDirectOIDInt8},
			args: []any{int64(999999)},
		},
		{
			name: "ScanLimit_Text",
			sql:  "SELECT id, grp, val, tag FROM orders LIMIT 64",
			oids: []int32{pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDText},
		},
		{
			name: "ScanFiltered_ExprJIT",
			sql:  "SELECT id, val, tag FROM orders WHERE grp = 5 AND val >= 0",
			oids: []int32{pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDText},
		},
		{
			name: "ScanFiltered_Or_Not",
			sql:  "SELECT id, grp FROM orders WHERE grp = 1 OR (NOT (grp > 2))",
			oids: []int32{pgDirectOIDInt8, pgDirectOIDInt8},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p := runtimePrepare(t, s, tc.sql)
			defer func() { _ = p.Close() }()

			wantBytes, wantRows := encodeStandardQueryPGv3(t, p, tc.oids, tc.formats, tc.args)
			gotBuf := make([]byte, 0, len(wantBytes)+64)
			gotBytes, gotRows, handled, err := p.WriteMemoryDirectPGv3(t.Context(), gotBuf, tc.oids, tc.formats, tc.args, nil)
			if err != nil {
				t.Fatalf("WriteMemoryDirectPGv3 err: %v", err)
			}
			if !handled {
				t.Fatalf("expected handled=true for %s", tc.name)
			}
			if gotRows != wantRows {
				t.Fatalf("rows got=%d want=%d", gotRows, wantRows)
			}
			if !bytes.Equal(gotBytes, wantBytes) {
				t.Fatalf("wire bytes mismatch: got %d bytes, want %d bytes", len(gotBytes), len(wantBytes))
			}

			// Warm zero-alloc check for fixed-shape queries (warm past TieredExprExecutor JIT promotion threshold).
			if tc.name == "CountAll_Binary" || tc.name == "AggFiltered_ExprJIT" || tc.name == "PointLookup_Hit_Binary" {
				warmBuf := make([]byte, 0, 256)
				ctx := t.Context()
				for range 16 {
					var err error
					warmBuf, _, _, err = p.WriteMemoryDirectPGv3(ctx, warmBuf[:0], tc.oids, tc.formats, tc.args, nil)
					if err != nil {
						t.Fatal(err)
					}
				}
				if !raceDetectorEnabled() {
					if allocs := testing.AllocsPerRun(50, func() {
						var err error
						warmBuf, _, _, err = p.WriteMemoryDirectPGv3(ctx, warmBuf[:0], tc.oids, tc.formats, tc.args, nil)
						if err != nil {
							t.Fatal(err)
						}
					}); allocs != 0 {
						t.Fatalf("%s warm allocs=%v, want 0", tc.name, allocs)
					}
				}
			}
		})
	}

	// GROUP BY parity (group order is unspecified, compare decoded map by key).
	t.Run("GroupByRadix_ParityAndZeroAlloc", func(t *testing.T) {
		p := runtimePrepare(t, s, "SELECT grp, COUNT(*), SUM(val), MIN(val), MAX(val) FROM orders GROUP BY grp")
		defer func() { _ = p.Close() }()
		oids := []int32{pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8}
		fmts := []int16{1}

		// Decode PGv3 binary DataRow stream into map[int64][4]int64.
		decodeMap := func(raw []byte) map[int64][4]int64 {
			m := make(map[int64][4]int64)
			for off := 0; off < len(raw); {
				if raw[off] != 'D' {
					t.Fatalf("expected 'D' tag at %d, got %q", off, raw[off])
				}
				ln := int(binary.BigEndian.Uint32(raw[off+1 : off+5]))
				off += 7 // tag(1)+len(4)+ncols(2)
				var vals [5]int64
				for c := range 5 {
					flen := int(binary.BigEndian.Uint32(raw[off : off+4]))
					off += 4
					if flen != 8 {
						t.Fatalf("expected 8-byte int8, got %d", flen)
					}
					vals[c] = int64(binary.BigEndian.Uint64(raw[off : off+8]))
					off += 8
				}
				m[vals[0]] = [4]int64{vals[1], vals[2], vals[3], vals[4]}
				_ = ln
			}
			return m
		}

		wantRaw, wantRows := encodeStandardQueryPGv3(t, p, oids, fmts, nil)
		gotRaw, gotRows, handled, err := p.WriteMemoryDirectPGv3(t.Context(), make([]byte, 0, len(wantRaw)), oids, fmts, nil, nil)
		if err != nil || !handled {
			t.Fatalf("WriteMemoryDirectPGv3: handled=%v err=%v", handled, err)
		}
		if gotRows != wantRows {
			t.Fatalf("group rows got=%d want=%d", gotRows, wantRows)
		}
		wantMap := decodeMap(wantRaw)
		gotMap := decodeMap(gotRaw)
		if len(gotMap) != len(wantMap) {
			t.Fatalf("group count got=%d want=%d", len(gotMap), len(wantMap))
		}
		for k, w := range wantMap {
			if g, ok := gotMap[k]; !ok || g != w {
				t.Fatalf("group key=%d got=%v want=%v (ok=%v)", k, g, w, ok)
			}
		}

		warmBuf := make([]byte, 0, len(wantRaw)+64)
		ctx := t.Context()
		if !raceDetectorEnabled() {
			if allocs := testing.AllocsPerRun(50, func() {
				var err error
				warmBuf, _, _, err = p.WriteMemoryDirectPGv3(ctx, warmBuf[:0], oids, fmts, nil, nil)
				if err != nil {
					t.Fatal(err)
				}
			}); allocs != 0 {
				t.Fatalf("GroupByRadix warm allocs=%v, want 0", allocs)
			}
		}
	})

	// Fail-closed checks: unsupported OID, unbounded ORDER BY, and narrowing overflow restore dst cleanly.
	t.Run("FailClosedFallback", func(t *testing.T) {
		p := runtimePrepare(t, s, "SELECT id, val FROM orders ORDER BY val DESC")
		defer func() { _ = p.Close() }()
		prefix := []byte("keep")
		out, rows, handled, err := p.WriteMemoryDirectPGv3(t.Context(), prefix, []int32{pgDirectOIDInt8, pgDirectOIDInt8}, nil, nil, nil)
		if err != nil || handled || rows != 0 || !bytes.Equal(out, prefix) {
			t.Fatalf("unbounded ORDER BY should fall back cleanly: handled=%v rows=%d err=%v out=%q", handled, rows, err, out)
		}
		p2 := runtimePrepare(t, s, "SELECT id FROM orders LIMIT 5")
		defer func() { _ = p2.Close() }()
		out, rows, handled, err = p2.WriteMemoryDirectPGv3(t.Context(), prefix, []int32{9999}, nil, nil, nil)
		if err != nil || handled || rows != 0 || !bytes.Equal(out, prefix) {
			t.Fatalf("unknown OID should fall back cleanly: handled=%v rows=%d err=%v out=%q", handled, rows, err, out)
		}
	})

	t.Run("BinaryWireInt64ScanParityAndZeroAlloc", func(t *testing.T) {
		oids := []int32{pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8}
		fmts := []int16{1}
		for _, tc := range []struct {
			name string
			sql  string
		}{
			{"unfiltered", "SELECT id, grp, val FROM orders"},
			{"filtered", "SELECT id, grp, val FROM orders WHERE grp >= 10 AND grp <= 40 AND val > 0"},
			{"limit", "SELECT id, grp, val FROM orders LIMIT 128"},
		} {
			p := runtimePrepare(t, s, tc.sql)
			defer func() { _ = p.Close() }()
			wantBytes, wantRows := encodeStandardQueryPGv3(t, p, oids, fmts, nil)
			gotBuf := make([]byte, 0, len(wantBytes)+64)
			gotBytes, gotRows, handled, err := p.WriteMemoryDirectPGv3(t.Context(), gotBuf, oids, fmts, nil, nil)
			if err != nil || !handled || gotRows != wantRows || !bytes.Equal(gotBytes, wantBytes) {
				t.Fatalf("%s mismatch: handled=%v err=%v rows=%d/%d bytes=%d/%d", tc.name, handled, err, gotRows, wantRows, len(gotBytes), len(wantBytes))
			}
			// Warm zero-alloc check.
			ctx := t.Context()
			warmBuf := make([]byte, 0, len(wantBytes)+64)
			for range 4 {
				warmBuf, _, _, err = p.WriteMemoryDirectPGv3(ctx, warmBuf[:0], oids, fmts, nil, nil)
				if err != nil {
					t.Fatal(err)
				}
			}
			if !raceDetectorEnabled() {
				if allocs := testing.AllocsPerRun(20, func() {
					var e error
					warmBuf, _, _, e = p.WriteMemoryDirectPGv3(ctx, warmBuf[:0], oids, fmts, nil, nil)
					if e != nil {
						t.Fatal(e)
					}
				}); allocs != 0 {
					t.Fatalf("%s binary wire warm allocs=%v, want 0", tc.name, allocs)
				}
			}
		}
	})
}

func TestMemoryCopyBulkParityAndRollback(t *testing.T) {
	ctx := t.Context()
	sBulk := NewMemorySession()
	defer func() { _ = sBulk.Close() }()
	sIns := NewMemorySession()
	defer func() { _ = sIns.Close() }()

	ddl := "CREATE TABLE items(id BIGINT PRIMARY KEY, grp BIGINT NOT NULL, val BIGINT NOT NULL, tag TEXT NOT NULL)"
	columnExec(t, sBulk, ddl)
	columnExec(t, sIns, ddl)

	const n = 5000
	tags := []string{"alpha", "beta", "gamma", "delta"}
	ids := make([]int64, n)
	grps := make([]int64, n)
	vals := make([]int64, n)
	tvals := make([]string, n)
	ins := runtimePrepare(t, sIns, "INSERT INTO items(id,grp,val,tag) VALUES (?,?,?,?)")
	for i := range n {
		// Include sparse gap after row 100.
		id := int64(i + 1)
		if i >= 100 {
			id += 50
		}
		ids[i] = id
		grps[i] = int64(i % 16)
		vals[i] = int64((i * 17) - 1000)
		tvals[i] = tags[i%len(tags)]
		if _, err := ins.Exec(ctx, []any{ids[i], grps[i], vals[i], tvals[i]}); err != nil {
			t.Fatalf("insert row %d: %v", i, err)
		}
	}

	bw, ok, err := sBulk.BeginMemoryCopyBulk(ctx, "items", []string{"id", "grp", "val", "tag"})
	if err != nil || !ok || bw == nil {
		t.Fatalf("BeginMemoryCopyBulk: ok=%v err=%v", ok, err)
	}
	batches := []CopyColumnBatch{
		makeCopyIntBatch(ids),
		makeCopyIntBatch(grps),
		makeCopyIntBatch(vals),
		makeCopyBytesBatch(tvals),
	}
	if err := bw.WriteBatch(batches, n); err != nil {
		t.Fatalf("WriteBatch: %v", err)
	}
	// Duplicate PK batch must fail atomically and leave count == n.
	dupBatches := []CopyColumnBatch{
		makeCopyIntBatch([]int64{ids[n-1] + 1000, ids[10]}),
		makeCopyIntBatch([]int64{1, 2}),
		makeCopyIntBatch([]int64{10, 20}),
		makeCopyBytesBatch([]string{"alpha", "beta"}),
	}
	if err := bw.WriteBatch(dupBatches, 2); err == nil {
		t.Fatal("expected duplicate PK error")
	}
	// NOT NULL violation must fail atomically and leave count == n.
	nullBatch := makeCopyIntBatch([]int64{99999})
	nullBatch.Nulls[0] = 1
	nullBatch.NullCount = 1
	if err := bw.WriteBatch([]CopyColumnBatch{
		nullBatch,
		makeCopyIntBatch([]int64{1}),
		makeCopyIntBatch([]int64{2}),
		makeCopyBytesBatch([]string{"alpha"}),
	}, 1); err == nil {
		t.Fatal("expected NOT NULL violation error")
	}
	bw.Close()

	// Compare exact PGv3 wire output of bulk COPY vs row-by-row INSERT.
	q := "SELECT id, grp, val, tag FROM items"
	pBulk := runtimePrepare(t, sBulk, q)
	defer func() { _ = pBulk.Close() }()
	pIns := runtimePrepare(t, sIns, q)
	defer func() { _ = pIns.Close() }()
	oids := []int32{pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDText}
	wantBytes, wantRows := encodeStandardQueryPGv3(t, pIns, oids, nil, nil)
	gotBytes, gotRows, handled, err := pBulk.WriteMemoryDirectPGv3(ctx, nil, oids, nil, nil, nil)
	if err != nil || !handled {
		t.Fatalf("WriteMemoryDirectPGv3: handled=%v err=%v", handled, err)
	}
	if gotRows != wantRows || !bytes.Equal(gotBytes, wantBytes) {
		t.Fatalf("bulk COPY parity mismatch: rows=%d/%d bytes=%d/%d", gotRows, wantRows, len(gotBytes), len(wantBytes))
	}

	// Unsorted PK batch fallback must preserve exact row count and reject dup PKs atomically.
	bw2, ok, err := sBulk.BeginMemoryCopyBulk(ctx, "items", []string{"id", "grp", "val", "tag"})
	if err != nil || !ok {
		t.Fatalf("BeginMemoryCopyBulk 2: ok=%v err=%v", ok, err)
	}
	if err := bw2.WriteBatch([]CopyColumnBatch{
		makeCopyIntBatch([]int64{50, 999999, 50}), // dup inside batch
		makeCopyIntBatch([]int64{1, 2, 3}),
		makeCopyIntBatch([]int64{10, 20, 30}),
		makeCopyBytesBatch([]string{"alpha", "beta", "gamma"}),
	}, 3); err == nil {
		t.Fatal("expected duplicate PK error on unsorted fallback batch")
	}
	bw2.Close()

	// Text PK table round-trip.
	t.Run("TextPK", func(t *testing.T) {
		columnExec(t, sBulk, "CREATE TABLE kv(k TEXT PRIMARY KEY, v BIGINT NOT NULL)")
		tbw, ok, err := sBulk.BeginMemoryCopyBulk(ctx, "kv", []string{"k", "v"})
		if err != nil || !ok {
			t.Fatalf("BeginMemoryCopyBulk(kv): ok=%v err=%v", ok, err)
		}
		defer tbw.Close()
		if err := tbw.WriteBatch([]CopyColumnBatch{
			makeCopyBytesBatch([]string{"k1", "k2", "k3"}),
			makeCopyIntBatch([]int64{10, 20, 30}),
		}, 3); err != nil {
			t.Fatalf("WriteBatch(kv): %v", err)
		}
		pk := runtimePrepare(t, sBulk, "SELECT k, v FROM kv WHERE k = ?")
		defer func() { _ = pk.Close() }()
		oids := []int32{pgDirectOIDText, pgDirectOIDInt8}
		want, wr := encodeStandardQueryPGv3(t, pk, oids, nil, []any{"k2"})
		got, gr, handled, err := pk.WriteMemoryDirectPGv3(ctx, nil, oids, nil, []any{"k2"}, nil)
		if err != nil || !handled || gr != wr || !bytes.Equal(got, want) {
			t.Fatalf("kv point mismatch: handled=%v rows=%d/%d err=%v", handled, gr, wr, err)
		}
	})
}

func BenchmarkMemoryDirectPGv3(b *testing.B) {
	s := NewMemorySession()
	defer func() { _ = s.Close() }()
	const rows = 10_000
	rng := rand.New(rand.NewPCG(77, 88))
	populateMemoryBenchTable(b, s, "events", rows, rng)

	ctx := b.Context()
	b.Run("AggFiltered_StandardQueryInto", func(b *testing.B) {
		p := runtimePrepare(b, s, "SELECT COUNT(*), SUM(val), MIN(val), MAX(val) FROM events WHERE grp >= 10 AND grp <= 30")
		defer func() { _ = p.Close() }()
		oids := []int32{pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8}
		b.ReportAllocs()
		for b.Loop() {
			_, _ = encodeStandardQueryPGv3(b, p, oids, []int16{1}, nil)
		}
		b.ReportMetric(float64(rows*b.N)/b.Elapsed().Seconds(), "rows/s")
	})

	b.Run("AggFiltered_WriteMemoryDirectPGv3", func(b *testing.B) {
		p := runtimePrepare(b, s, "SELECT COUNT(*), SUM(val), MIN(val), MAX(val) FROM events WHERE grp >= 10 AND grp <= 30")
		defer func() { _ = p.Close() }()
		oids := []int32{pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8}
		buf := make([]byte, 0, 128)
		b.ReportAllocs()
		for b.Loop() {
			var err error
			buf, _, _, err = p.WriteMemoryDirectPGv3(ctx, buf[:0], oids, []int16{1}, nil, nil)
			if err != nil {
				b.Fatal(err)
			}
		}
		b.ReportMetric(float64(rows*b.N)/b.Elapsed().Seconds(), "rows/s")
	})

	b.Run("GroupByRadix_WriteMemoryDirectPGv3", func(b *testing.B) {
		p := runtimePrepare(b, s, "SELECT grp, COUNT(*), SUM(val), MIN(val), MAX(val) FROM events GROUP BY grp")
		defer func() { _ = p.Close() }()
		oids := []int32{pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8}
		buf := make([]byte, 0, 4096)
		b.ReportAllocs()
		for b.Loop() {
			var err error
			buf, _, _, err = p.WriteMemoryDirectPGv3(ctx, buf[:0], oids, []int16{1}, nil, nil)
			if err != nil {
				b.Fatal(err)
			}
		}
		b.ReportMetric(float64(rows*b.N)/b.Elapsed().Seconds(), "rows/s")
	})

	b.Run("Scan_WriteMemoryDirectPGv3", func(b *testing.B) {
		p := runtimePrepare(b, s, "SELECT id, grp, val, tag FROM events")
		defer func() { _ = p.Close() }()
		oids := []int32{pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDText}
		buf := make([]byte, 0, rows*48)
		b.ReportAllocs()
		for b.Loop() {
			var err error
			buf, _, _, err = p.WriteMemoryDirectPGv3(ctx, buf[:0], oids, []int16{1, 1, 1, 0}, nil, nil)
			if err != nil {
				b.Fatal(err)
			}
		}
		b.ReportMetric(float64(rows*b.N)/b.Elapsed().Seconds(), "rows/s")
	})

	b.Run("CopyBulk_10kRows", func(b *testing.B) {
		ids := make([]int64, rows)
		grps := make([]int64, rows)
		vals := make([]int64, rows)
		tvals := make([]string, rows)
		for i := range rows {
			ids[i] = int64(i + 1)
			grps[i] = int64(i % 64)
			vals[i] = int64(i * 3)
			tvals[i] = fmt.Sprintf("t%d", i%8)
		}
		batches := []CopyColumnBatch{
			makeCopyIntBatch(ids),
			makeCopyIntBatch(grps),
			makeCopyIntBatch(vals),
			makeCopyBytesBatch(tvals),
		}
		b.ReportAllocs()
		for b.Loop() {
			sb := NewMemorySession()
			columnExec(b, sb, "CREATE TABLE bulk(id BIGINT PRIMARY KEY, grp BIGINT NOT NULL, val BIGINT NOT NULL, tag TEXT NOT NULL)")
			bw, ok, err := sb.BeginMemoryCopyBulk(ctx, "bulk", []string{"id", "grp", "val", "tag"})
			if err != nil || !ok {
				b.Fatalf("BeginMemoryCopyBulk: ok=%v err=%v", ok, err)
			}
			if err := bw.WriteBatch(batches, rows); err != nil {
				b.Fatal(err)
			}
			bw.Close()
			_ = sb.Close()
		}
		b.ReportMetric(float64(rows*b.N)/b.Elapsed().Seconds(), "rows/s")
	})
}

func TestMemoryDirectPGv3DelegationAndCopyBulkRollback(t *testing.T) {
	s := NewMemorySession()
	defer func() { _ = s.Close() }()
	ctx := t.Context()

	rng := rand.New(rand.NewPCG(20261224, 999))
	populateMemoryBenchTable(t, s, "orders", 128, rng)

	// Seam #1: WriteDirectPGv3 delegates automatically to WriteMemoryDirectPGv3.
	p, err := s.Prepare(ctx, "SELECT COUNT(*) FROM orders")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = p.Close() }()
	oids := []int32{pgDirectOIDInt8}
	got, nRows, handled, err := p.WriteDirectPGv3(ctx, nil, oids, nil, nil, nil)
	if err != nil || !handled || nRows != 1 {
		t.Fatalf("WriteDirectPGv3: handled=%v rows=%d err=%v", handled, nRows, err)
	}
	want, wantRows := encodeStandardQueryPGv3(t, p, oids, nil, nil)
	if nRows != wantRows || !bytes.Equal(got, want) {
		t.Fatalf("WriteDirectPGv3 mismatch: got=%x want=%x", got, want)
	}
	var scratch []byte
	if !raceDetectorEnabled() {
		allocs := testing.AllocsPerRun(20, func() {
			var werr error
			scratch, _, handled, werr = p.WriteDirectPGv3(ctx, scratch[:0], oids, nil, nil, nil)
			if werr != nil || !handled {
				t.Fatalf("warm WriteDirectPGv3: handled=%v err=%v", handled, werr)
			}
		})
		if allocs != 0 {
			t.Fatalf("WriteDirectPGv3 warm allocs/run = %.2f, want 0", allocs)
		}
	}

	// Seam #2: BeginCopyBulk handles memory sessions (c.tx == nil) with atomic tx rollback.
	columnExec(t, s, "CREATE TABLE mem_copy(id BIGINT PRIMARY KEY, tag TEXT NOT NULL)")
	if err := s.Begin(ctx, TxOptions{}); err != nil {
		t.Fatal(err)
	}
	bw, ok, err := s.BeginCopyBulk(ctx, "mem_copy", []string{"id", "tag"})
	if err != nil || !ok || bw == nil {
		t.Fatalf("BeginCopyBulk(memory): ok=%v bw=%v err=%v", ok, bw, err)
	}
	batch1 := []CopyColumnBatch{makeCopyIntBatch([]int64{1, 2}), makeCopyBytesBatch([]string{"a", "b"})}
	if err := bw.WriteBatch(batch1, 2); err != nil {
		bw.Close()
		t.Fatalf("batch1: %v", err)
	}
	batch2 := []CopyColumnBatch{makeCopyIntBatch([]int64{3, 2}), makeCopyBytesBatch([]string{"c", "dup"})}
	if err := bw.WriteBatch(batch2, 2); err == nil {
		bw.Close()
		t.Fatal("expected duplicate PK error on batch2")
	}
	bw.Close()
	if err := s.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	cnt, err := s.Prepare(ctx, "SELECT COUNT(*) FROM mem_copy")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = cnt.Close() }()
	var cur Cursor
	if err := cnt.QueryInto(ctx, nil, &cur); err != nil {
		t.Fatal(err)
	}
	if !cur.Next() {
		t.Fatal("expected count row")
	}
	if v, _ := cur.Cell(0).Int64(); v != 0 {
		t.Fatalf("after rollback mem_copy count = %d, want 0", v)
	}
	_ = cur.Close()

	// Seam #2: read-only memory transaction refuses BeginCopyBulk fast path.
	if err := s.Begin(ctx, TxOptions{ReadOnly: true}); err != nil {
		t.Fatal(err)
	}
	if _, roOK, roErr := s.BeginCopyBulk(ctx, "mem_copy", []string{"id", "tag"}); roErr != nil || roOK {
		t.Fatalf("BeginCopyBulk(read-only): ok=%v err=%v, want false/nil", roOK, roErr)
	}
	_ = s.Rollback(ctx)
}

func parsePGv3DataRowSet(t testing.TB, wire []byte) []string {
	t.Helper()
	var rows []string
	for off := 0; off < len(wire); {
		if wire[off] != 'D' {
			t.Fatalf("unexpected frame tag %q at %d", wire[off], off)
		}
		frameLen := int(binary.BigEndian.Uint32(wire[off+1 : off+5]))
		rows = append(rows, string(wire[off:off+1+frameLen]))
		off += 1 + frameLen
	}
	return rows
}

func TestMemoryDirectTopKAndFilteredGroupByParityAndZeroAlloc(t *testing.T) {
	ctx := t.Context()
	s := NewMemorySession()
	defer func() { _ = s.Close() }()

	columnExec(t, s, "CREATE TABLE tk(id BIGINT PRIMARY KEY, grp BIGINT NOT NULL, val BIGINT NOT NULL, uval BIGINT NOT NULL, tag TEXT NOT NULL)")
	const n = 10_000
	tags := []string{"alpha", "beta", "gamma", "delta", "epsilon"}
	ids := make([]int64, n)
	grps := make([]int64, n)
	vals := make([]int64, n)
	uvals := make([]int64, n)
	tvals := make([]string, n)
	rng := rand.New(rand.NewPCG(4242, 9999))
	for i := range n {
		id := int64(i + 1)
		if i >= 250 {
			id += 17
		}
		ids[i] = id
		grps[i] = int64(i % 16)
		vals[i] = int64(rng.IntN(2000) - 500)
		// Unique pseudo-shuffled values for deterministic Top-K byte parity.
		uvals[i] = int64((i*7919)%n)*10 + int64(i%7)
		tvals[i] = tags[i%len(tags)]
	}
	bw, ok, err := s.BeginMemoryCopyBulk(ctx, "tk", []string{"id", "grp", "val", "uval", "tag"})
	if err != nil || !ok {
		t.Fatalf("BeginMemoryCopyBulk: ok=%v err=%v", ok, err)
	}
	if err := bw.WriteBatch([]CopyColumnBatch{
		makeCopyIntBatch(ids),
		makeCopyIntBatch(grps),
		makeCopyIntBatch(vals),
		makeCopyIntBatch(uvals),
		makeCopyBytesBatch(tvals),
	}, n); err != nil {
		bw.Close()
		t.Fatalf("WriteBatch: %v", err)
	}
	bw.Close()

	exactCases := []struct {
		name    string
		sql     string
		oids    []int32
		formats []int16
	}{
		{"TopK_Desc_Text", "SELECT id, grp, uval, tag FROM tk ORDER BY uval DESC LIMIT 20", []int32{pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDText}, nil},
		{"TopK_Asc_Text", "SELECT id, grp, uval, tag FROM tk ORDER BY uval ASC LIMIT 20", []int32{pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDText}, nil},
		{"TopK_Filtered_Desc", "SELECT id, grp, uval, tag FROM tk WHERE grp >= 4 AND grp <= 10 ORDER BY uval DESC LIMIT 25", []int32{pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDText}, nil},
		{"TopK_EmptyFilter", "SELECT id, grp, uval FROM tk WHERE val > 999999999 ORDER BY uval DESC LIMIT 10", []int32{pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8}, nil},
		{"TopK_LimitZero", "SELECT id, grp, uval FROM tk ORDER BY uval DESC LIMIT 0", []int32{pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8}, nil},
		{"TopK_Binary64", "SELECT id, grp, uval FROM tk ORDER BY uval DESC LIMIT 64", []int32{pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8}, []int16{1}},
	}
	for _, tc := range exactCases {
		t.Run(tc.name, func(t *testing.T) {
			p := runtimePrepare(t, s, tc.sql)
			defer func() { _ = p.Close() }()
			wantBytes, wantRows := encodeStandardQueryPGv3(t, p, tc.oids, tc.formats, nil)
			gotBytes, gotRows, handled, err := p.WriteMemoryDirectPGv3(ctx, nil, tc.oids, tc.formats, nil, nil)
			if err != nil || !handled {
				t.Fatalf("WriteMemoryDirectPGv3: handled=%v err=%v", handled, err)
			}
			if gotRows != wantRows || !bytes.Equal(gotBytes, wantBytes) {
				t.Fatalf("mismatch: rows=%d/%d bytes=%d/%d", gotRows, wantRows, len(gotBytes), len(wantBytes))
			}
		})
	}

	t.Run("TopK_NonUnique_Desc", func(t *testing.T) {
		p := runtimePrepare(t, s, "SELECT val FROM tk ORDER BY val DESC LIMIT 20")
		defer func() { _ = p.Close() }()
		oids := []int32{pgDirectOIDInt8}
		wantBytes, wantRows := encodeStandardQueryPGv3(t, p, oids, nil, nil)
		gotBytes, gotRows, handled, err := p.WriteMemoryDirectPGv3(ctx, nil, oids, nil, nil, nil)
		if err != nil || !handled || gotRows != wantRows || !bytes.Equal(gotBytes, wantBytes) {
			t.Fatalf("non-unique val mismatch: handled=%v rows=%d/%d err=%v", handled, gotRows, wantRows, err)
		}
	})

	groupCases := []struct {
		name string
		sql  string
		oids []int32
	}{
		{"GroupBy_Int_Filtered", "SELECT grp, COUNT(*), SUM(val), MIN(val), MAX(val) FROM tk WHERE val > 0 AND grp < 12 GROUP BY grp", []int32{pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8}},
		{"GroupBy_Dict_Filtered", "SELECT tag, COUNT(*), SUM(val) FROM tk WHERE val >= 100 GROUP BY tag", []int32{pgDirectOIDText, pgDirectOIDInt8, pgDirectOIDInt8}},
	}
	for _, tc := range groupCases {
		t.Run(tc.name, func(t *testing.T) {
			p := runtimePrepare(t, s, tc.sql)
			defer func() { _ = p.Close() }()
			wantBytes, wantRows := encodeStandardQueryPGv3(t, p, tc.oids, nil, nil)
			gotBytes, gotRows, handled, err := p.WriteMemoryDirectPGv3(ctx, nil, tc.oids, nil, nil, nil)
			if err != nil || !handled || gotRows != wantRows {
				t.Fatalf("WriteMemoryDirectPGv3: handled=%v rows=%d/%d err=%v", handled, gotRows, wantRows, err)
			}
			wantSet := make(map[string]int, wantRows)
			for _, r := range parsePGv3DataRowSet(t, wantBytes) {
				wantSet[r]++
			}
			gotSet := make(map[string]int, gotRows)
			for _, r := range parsePGv3DataRowSet(t, gotBytes) {
				gotSet[r]++
			}
			if len(wantSet) != len(gotSet) {
				t.Fatalf("group count mismatch: got=%d want=%d", len(gotSet), len(wantSet))
			}
			for k, wv := range wantSet {
				if gotSet[k] != wv {
					t.Fatalf("group row mismatch: %q got=%d want=%d", k, gotSet[k], wv)
				}
			}
		})
	}

	// Warm 0 allocs/op gates.
	allocCases := []struct {
		name string
		sql  string
		oids []int32
	}{
		{"TopK_Desc20", "SELECT id, grp, uval, tag FROM tk ORDER BY uval DESC LIMIT 20", []int32{pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDText}},
		{"TopK_Filtered_Desc20", "SELECT id, grp, uval, tag FROM tk WHERE grp >= 4 ORDER BY uval DESC LIMIT 20", []int32{pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDText}},
		{"GroupBy_Filtered", "SELECT grp, COUNT(*), SUM(val), MIN(val), MAX(val) FROM tk WHERE val > 0 GROUP BY grp", []int32{pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8}},
	}
	dst := make([]byte, 0, 16384)
	for _, tc := range allocCases {
		p := runtimePrepare(t, s, tc.sql)
		_, _, handled, err := p.WriteMemoryDirectPGv3(ctx, dst[:0], tc.oids, nil, nil, nil)
		if err != nil || !handled {
			_ = p.Close()
			t.Fatalf("warmup %s: handled=%v err=%v", tc.name, handled, err)
		}
		if !raceDetectorEnabled() {
			allocs := testing.AllocsPerRun(10, func() {
				var ok bool
				dst, _, ok, err = p.WriteMemoryDirectPGv3(ctx, dst[:0], tc.oids, nil, nil, nil)
				if err != nil || !ok {
					t.Fatalf("%s: ok=%v err=%v", tc.name, ok, err)
				}
			})
			if allocs != 0 {
				_ = p.Close()
				t.Fatalf("%s warm allocs/op = %v, want 0", tc.name, allocs)
			}
		}
		_ = p.Close()
	}
}

func BenchmarkMemoryDirectTopKAndFilteredGroupBy100k(b *testing.B) {
	ctx := b.Context()
	s := NewMemorySession()
	b.Cleanup(func() { _ = s.Close() })
	rng := rand.New(rand.NewPCG(9090, 1010))
	populateMemoryBenchTable(b, s, "ev", 100_000, rng)

	cases := []struct {
		name string
		sql  string
		oids []int32
	}{
		{"TopK20_Desc", "SELECT id, grp, val FROM ev ORDER BY val DESC LIMIT 20", []int32{pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8}},
		{"TopK20_Filtered_Desc", "SELECT id, grp, val FROM ev WHERE grp >= 4 AND grp <= 12 ORDER BY val DESC LIMIT 20", []int32{pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8}},
		{"GroupBy_Filtered", "SELECT grp, COUNT(*), SUM(val), MIN(val), MAX(val) FROM ev WHERE val > 0 GROUP BY grp", []int32{pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8}},
	}
	dst := make([]byte, 0, 64*1024)
	for _, tc := range cases {
		p := runtimePrepare(b, s, tc.sql)
		b.Cleanup(func() { _ = p.Close() })
		b.Run(tc.name+"/WriteMemoryDirectPGv3", func(b *testing.B) {
			_, _, handled, err := p.WriteMemoryDirectPGv3(ctx, dst[:0], tc.oids, nil, nil, nil)
			if err != nil || !handled {
				b.Fatalf("warmup: handled=%v err=%v", handled, err)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				var ok bool
				var err error
				dst, _, ok, err = p.WriteMemoryDirectPGv3(ctx, dst[:0], tc.oids, nil, nil, nil)
				if err != nil || !ok {
					b.Fatalf("direct: ok=%v err=%v", ok, err)
				}
			}
		})
		b.Run(tc.name+"/StandardSQL", func(b *testing.B) {
			var cur Cursor
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				if err := p.QueryInto(ctx, nil, &cur); err != nil {
					b.Fatal(err)
				}
				for cur.Next() {
				}
				_ = cur.Close()
			}
		})
	}
}

func TestMemoryDirectExprAndMultiAggParity(t *testing.T) {
	ctx := t.Context()
	s := NewMemorySession()
	defer func() { _ = s.Close() }()

	// Table with 80 distinct dictionary tags (>64 exercises OpBitsetSlot).
	columnExec(t, s, "CREATE TABLE ex(id BIGINT PRIMARY KEY, grp BIGINT NOT NULL, val BIGINT NOT NULL, tag TEXT NOT NULL)")
	ins := runtimePrepare(t, s, "INSERT INTO ex(id,grp,val,tag) VALUES (?,?,?,?)")
	rng := rand.New(rand.NewPCG(4242, 7777))
	var rowArgs [4]any
	for i := range 1000 {
		rowArgs[0] = int64(i + 1)
		rowArgs[1] = int64(i % 64)
		rowArgs[2] = int64(rng.IntN(2000) - 500)
		switch i % 8 {
		case 0:
			rowArgs[3] = "alpha"
		case 1:
			rowArgs[3] = "apricot"
		case 2:
			rowArgs[3] = "beta"
		case 3:
			rowArgs[3] = "gamma"
		default:
			rowArgs[3] = fmt.Sprintf("tag_%02d", i%80)
		}
		if _, err := ins.Exec(ctx, rowArgs[:]); err != nil {
			t.Fatalf("insert %d: %v", i, err)
		}
	}

	i8 := []int32{pgDirectOIDInt8}
	i8x4 := []int32{pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8}
	i8x5 := []int32{pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8}
	scanOIDs := []int32{pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDText}
	aggAvgOIDs := []int32{pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDFloat8}

	cases := []struct {
		name string
		sql  string
		oids []int32
		args []any
	}{
		{"DictEq", "SELECT id, grp, val, tag FROM ex WHERE tag = 'alpha'", scanOIDs, nil},
		{"DictNe", "SELECT id, grp, val, tag FROM ex WHERE tag != 'alpha'", scanOIDs, nil},
		{"DictLt", "SELECT id, grp, val, tag FROM ex WHERE tag < 'gamma'", scanOIDs, nil},
		{"DictLe", "SELECT id, grp, val, tag FROM ex WHERE tag <= 'beta'", scanOIDs, nil},
		{"DictGt", "SELECT id, grp, val, tag FROM ex WHERE tag > 'tag_70'", scanOIDs, nil},
		{"DictGe", "SELECT id, grp, val, tag FROM ex WHERE tag >= 'tag_75'", scanOIDs, nil},
		{"DictIn_Small", "SELECT COUNT(*), SUM(val), MIN(val), MAX(val) FROM ex WHERE tag IN ('alpha', 'beta')", i8x4, nil},
		{"DictNotIn_Small", "SELECT COUNT(*), SUM(val), MIN(val), MAX(val) FROM ex WHERE tag NOT IN ('alpha', 'beta')", i8x4, nil},
		{"DictIn_BitsetSlot", "SELECT COUNT(*), SUM(val), MIN(val), MAX(val) FROM ex WHERE tag IN ('alpha', 'tag_05', 'tag_65', 'tag_72', 'tag_79')", i8x4, nil},
		{"DictLike_Prefix", "SELECT COUNT(*), SUM(val), MIN(val), MAX(val) FROM ex WHERE tag LIKE 'a%'", i8x4, nil},
		{"DictLike_Mid", "SELECT COUNT(*), SUM(val), MIN(val), MAX(val) FROM ex WHERE tag LIKE '%_7%'", i8x4, nil},
		{"DictLike_Underscore", "SELECT COUNT(*) FROM ex WHERE tag LIKE 'b_ta'", i8, nil},
		{"DictILike", "SELECT COUNT(*), SUM(val), MIN(val), MAX(val) FROM ex WHERE tag ILIKE 'AL%'", i8x4, nil},
		{"DictNotLike", "SELECT COUNT(*), SUM(val), MIN(val), MAX(val) FROM ex WHERE tag NOT LIKE 'tag_%'", i8x4, nil},
		{"DictAbsent_Eq_Agg", "SELECT COUNT(*) FROM ex WHERE tag = 'nonexistent'", i8, nil},
		{"DictAbsent_Eq_Scan", "SELECT id, grp, val, tag FROM ex WHERE tag = 'nonexistent'", scanOIDs, nil},
		{"DictAbsent_Ne_Agg", "SELECT COUNT(*) FROM ex WHERE tag != 'nonexistent'", i8, nil},
		{"DictAbsent_Ne_Scan", "SELECT id, grp, val, tag FROM ex WHERE tag != 'nonexistent'", scanOIDs, nil},
		{"DictAll_Like", "SELECT COUNT(*), SUM(val), MIN(val), MAX(val) FROM ex WHERE tag LIKE '%'", i8x4, nil},
		{"Dict_TopK", "SELECT id, grp, val, tag FROM ex WHERE tag LIKE 'a%' OR tag = 'tag_75' ORDER BY val DESC LIMIT 15", scanOIDs, nil},
		{"IntIn_Dense", "SELECT COUNT(*), SUM(val), MIN(val), MAX(val) FROM ex WHERE grp IN (1, 2, 5, 10, 40)", i8x4, nil},
		{"IntNotIn_Dense", "SELECT COUNT(*), SUM(val), MIN(val), MAX(val) FROM ex WHERE grp NOT IN (1, 2, 5, 10)", i8x4, nil},
		{"IntIn_Sparse", "SELECT COUNT(*), SUM(val), MIN(val), MAX(val) FROM ex WHERE id IN (1, 100, 500, 1000)", i8x4, nil},
		{"IntNotIn_Sparse", "SELECT COUNT(*), SUM(val), MIN(val), MAX(val) FROM ex WHERE id NOT IN (1, 100, 500, 1000)", i8x4, nil},
		{"ColToCol_Cmp", "SELECT COUNT(*), SUM(val), MIN(val), MAX(val) FROM ex WHERE val > grp", i8x4, nil},
		{"ArithWhere", "SELECT COUNT(*), SUM(val), MIN(val), MAX(val) FROM ex WHERE val * 2 - grp > 500", i8x4, nil},
		{"ComputedAggs", "SELECT SUM(val * 2 + grp), MIN(val - grp), MAX(val * 3), AVG(val + 1) FROM ex WHERE grp >= 5", aggAvgOIDs, nil},
		{"MultiCol_MultiAgg", "SELECT COUNT(*), SUM(val), SUM(grp), MIN(val), MAX(grp) FROM ex WHERE tag LIKE 'a%' OR tag = 'tag_70'", i8x5, nil},
		{"Param_Reuse_Int", "SELECT COUNT(*), SUM(val), MIN(val), MAX(val) FROM ex WHERE grp >= $1 AND val > $2", i8x4, []any{int64(10), int64(0)}},
		{"Param_Reuse_Text", "SELECT COUNT(*), SUM(val), MIN(val), MAX(val) FROM ex WHERE tag = $1", i8x4, []any{"alpha"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p := runtimePrepare(t, s, tc.sql)
			defer func() { _ = p.Close() }()
			wantBytes, wantRows := encodeStandardQueryPGv3(t, p, tc.oids, nil, tc.args)
			gotBytes, gotRows, handled, err := p.WriteMemoryDirectPGv3(ctx, nil, tc.oids, nil, tc.args, nil)
			if err != nil || !handled || gotRows != wantRows {
				t.Fatalf("WriteMemoryDirectPGv3(%s): handled=%v rows=%d/%d err=%v", tc.name, handled, gotRows, wantRows, err)
			}
			if !bytes.Equal(gotBytes, wantBytes) {
				t.Fatalf("%s byte mismatch (got %dB want %dB)", tc.name, len(gotBytes), len(wantBytes))
			}
		})
	}

	// Filtered GROUP BY with dictionary predicate (order-independent row set check).
	t.Run("DictIn_FilteredGroupBy", func(t *testing.T) {
		p := runtimePrepare(t, s, "SELECT grp, COUNT(*), SUM(val), MIN(val), MAX(val) FROM ex WHERE tag IN ('alpha', 'beta', 'tag_70', 'tag_75') GROUP BY grp")
		defer func() { _ = p.Close() }()
		wantBytes, wantRows := encodeStandardQueryPGv3(t, p, i8x5, nil, nil)
		gotBytes, gotRows, handled, err := p.WriteMemoryDirectPGv3(ctx, nil, i8x5, nil, nil, nil)
		if err != nil || !handled || gotRows != wantRows {
			t.Fatalf("handled=%v rows=%d/%d err=%v", handled, gotRows, wantRows, err)
		}
		wantSet, gotSet := map[string]int{}, map[string]int{}
		for _, r := range parsePGv3DataRowSet(t, wantBytes) {
			wantSet[r]++
		}
		for _, r := range parsePGv3DataRowSet(t, gotBytes) {
			gotSet[r]++
		}
		if len(wantSet) != len(gotSet) {
			t.Fatalf("group count mismatch: got=%d want=%d", len(gotSet), len(wantSet))
		}
		for k, wv := range wantSet {
			if gotSet[k] != wv {
				t.Fatalf("group mismatch %q: got=%d want=%d", k, gotSet[k], wv)
			}
		}
	})

	// IN with NULL now executes with exact SQL 3VL; NOT IN with NULL remains fail-closed.
	{
		p := runtimePrepare(t, s, "SELECT COUNT(*) FROM ex WHERE grp IN (1, NULL)")
		want, wantRows := encodeStandardQueryPGv3(t, p, i8, nil, nil)
		got, gotRows, handled, err := p.WriteMemoryDirectPGv3(ctx, nil, i8, nil, nil, nil)
		_ = p.Close()
		if err != nil || !handled || gotRows != wantRows || !bytes.Equal(got, want) {
			t.Fatalf("IN (1, NULL) parity: handled=%v rows=%d/%d err=%v", handled, gotRows, wantRows, err)
		}
	}
	{
		p := runtimePrepare(t, s, "SELECT COUNT(*) FROM ex WHERE grp NOT IN (1, NULL)")
		_, _, handled, err := p.WriteMemoryDirectPGv3(ctx, nil, i8, nil, nil, nil)
		_ = p.Close()
		if err != nil || handled {
			t.Fatalf("expected fail-closed for NOT IN (1, NULL), got handled=%v err=%v", handled, err)
		}
	}

	// Fail-closed: interval-proven int64 overflow must bypass fast path cleanly.
	columnExec(t, s, "CREATE TABLE big(id BIGINT PRIMARY KEY, val BIGINT NOT NULL)")
	insBig := runtimePrepare(t, s, "INSERT INTO big(id,val) VALUES (?,?)")
	if _, err := insBig.Exec(ctx, []any{int64(1), int64(1_000_000_000_000)}); err != nil {
		t.Fatal(err)
	}
	pBig := runtimePrepare(t, s, "SELECT SUM(val * val) FROM big")
	_, _, handled, err := pBig.WriteMemoryDirectPGv3(ctx, nil, i8, nil, nil, nil)
	_ = pBig.Close()
	if err != nil || handled {
		t.Fatalf("expected overflow fail-closed, got handled=%v err=%v", handled, err)
	}

	// Parameterized $1 reuse across varying int & string args at 0 allocs/op warm.
	pParamInt := runtimePrepare(t, s, "SELECT COUNT(*), SUM(val), MIN(val), MAX(val) FROM ex WHERE grp >= $1 AND val > $2")
	defer func() { _ = pParamInt.Close() }()
	pParamTxt := runtimePrepare(t, s, "SELECT COUNT(*), SUM(val), MIN(val), MAX(val) FROM ex WHERE tag = $1")
	defer func() { _ = pParamTxt.Close() }()
	dst := make([]byte, 0, 16384)
	argsI := []any{int64(5), int64(10)}
	argsT := []any{"alpha"}
	for _, tc := range []struct {
		name string
		p    *Prepared
		oids []int32
		args []any
	}{
		{"ParamInt_Warm", pParamInt, i8x4, argsI},
		{"ParamText_Warm", pParamTxt, i8x4, argsT},
	} {
		for range 2 {
			if _, _, ok, err := tc.p.WriteMemoryDirectPGv3(ctx, dst[:0], tc.oids, nil, tc.args, nil); err != nil || !ok {
				t.Fatalf("warmup %s: ok=%v err=%v", tc.name, ok, err)
			}
		}
		if !raceDetectorEnabled() {
			allocs := testing.AllocsPerRun(20, func() {
				var ok bool
				var err error
				dst, _, ok, err = tc.p.WriteMemoryDirectPGv3(ctx, dst[:0], tc.oids, nil, tc.args, nil)
				if err != nil || !ok {
					t.Fatalf("%s: ok=%v err=%v", tc.name, ok, err)
				}
			})
			if allocs != 0 {
				t.Fatalf("%s warm allocs/op = %v, want 0", tc.name, allocs)
			}
		}
	}
	// Verify changing parameter values yields exact oracle output.
	for _, a := range [][]any{{int64(20), int64(-100)}, {int64(50), int64(500)}} {
		wantBytes, _ := encodeStandardQueryPGv3(t, pParamInt, i8x4, nil, a)
		gotBytes, _, ok, err := pParamInt.WriteMemoryDirectPGv3(ctx, dst[:0], i8x4, nil, a, nil)
		if err != nil || !ok || !bytes.Equal(gotBytes, wantBytes) {
			t.Fatalf("param int %v mismatch: ok=%v err=%v", a, ok, err)
		}
	}
	for _, a := range [][]any{{"beta"}, {"tag_77"}, {"missing"}} {
		wantBytes, _ := encodeStandardQueryPGv3(t, pParamTxt, i8x4, nil, a)
		gotBytes, _, ok, err := pParamTxt.WriteMemoryDirectPGv3(ctx, dst[:0], i8x4, nil, a, nil)
		if err != nil || !ok || !bytes.Equal(gotBytes, wantBytes) {
			t.Fatalf("param txt %v mismatch: ok=%v err=%v", a, ok, err)
		}
	}

	// Warm 0 allocs/op gates for new Wave 5 paths.
	allocCases := []struct {
		name string
		sql  string
		oids []int32
	}{
		{"DictLike_Agg", "SELECT COUNT(*), SUM(val), MIN(val), MAX(val) FROM ex WHERE tag LIKE 'a%'", i8x4},
		{"DictIn_BitsetSlot_Agg", "SELECT COUNT(*), SUM(val), MIN(val), MAX(val) FROM ex WHERE tag IN ('alpha', 'tag_05', 'tag_65', 'tag_72', 'tag_79')", i8x4},
		{"DictIn_FilteredGroupBy", "SELECT grp, COUNT(*), SUM(val), MIN(val), MAX(val) FROM ex WHERE tag IN ('alpha', 'beta', 'tag_70') GROUP BY grp", i8x5},
		{"ArithWhere_ComputedSum", "SELECT SUM(val * 2 + grp), MIN(val - grp), MAX(val * 3), AVG(val + 1) FROM ex WHERE val * 2 - grp > 100", aggAvgOIDs},
		{"MultiCol_MultiAgg", "SELECT COUNT(*), SUM(val), SUM(grp), MIN(val), MAX(grp) FROM ex WHERE tag LIKE 'a%'", i8x5},
	}
	for _, tc := range allocCases {
		p := runtimePrepare(t, s, tc.sql)
		for range 2 {
			if _, _, ok, err := p.WriteMemoryDirectPGv3(ctx, dst[:0], tc.oids, nil, nil, nil); err != nil || !ok {
				_ = p.Close()
				t.Fatalf("warmup %s: ok=%v err=%v", tc.name, ok, err)
			}
		}
		if !raceDetectorEnabled() {
			allocs := testing.AllocsPerRun(20, func() {
				var ok bool
				var err error
				dst, _, ok, err = p.WriteMemoryDirectPGv3(ctx, dst[:0], tc.oids, nil, nil, nil)
				if err != nil || !ok {
					t.Fatalf("%s: ok=%v err=%v", tc.name, ok, err)
				}
			})
			if allocs != 0 {
				_ = p.Close()
				t.Fatalf("%s warm allocs/op = %v, want 0", tc.name, allocs)
			}
		}
		_ = p.Close()
	}
}

func BenchmarkMemoryDirectExprAndMultiAgg100k(b *testing.B) {
	ctx := b.Context()
	s := NewMemorySession()
	b.Cleanup(func() { _ = s.Close() })
	rng := rand.New(rand.NewPCG(3131, 4242))
	populateMemoryBenchTable(b, s, "exb", 100_000, rng)

	i8x4 := []int32{pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8}
	i8x5 := []int32{pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8}
	cases := []struct {
		name string
		sql  string
		oids []int32
	}{
		{"DictLike_Agg", "SELECT COUNT(*), SUM(val), MIN(val), MAX(val) FROM exb WHERE tag LIKE 'a%'", i8x4},
		{"DictIn_FilteredGroupBy", "SELECT grp, COUNT(*), SUM(val), MIN(val), MAX(val) FROM exb WHERE tag IN ('alpha', 'beta', 'gamma') GROUP BY grp", i8x5},
		{"ArithWhere_ComputedSum", "SELECT SUM(val * 2 + grp) FROM exb WHERE val * 2 - grp > 500", []int32{pgDirectOIDInt8}},
		{"MultiCol_MultiAgg", "SELECT COUNT(*), SUM(val), SUM(grp), MIN(val), MAX(grp) FROM exb WHERE tag LIKE 'a%'", i8x5},
	}
	dst := make([]byte, 0, 64*1024)
	for _, tc := range cases {
		p := runtimePrepare(b, s, tc.sql)
		b.Cleanup(func() { _ = p.Close() })
		b.Run(tc.name+"/WriteMemoryDirectPGv3", func(b *testing.B) {
			if _, _, ok, err := p.WriteMemoryDirectPGv3(ctx, dst[:0], tc.oids, nil, nil, nil); err != nil || !ok {
				b.Fatalf("warmup: ok=%v err=%v", ok, err)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				var ok bool
				var err error
				dst, _, ok, err = p.WriteMemoryDirectPGv3(ctx, dst[:0], tc.oids, nil, nil, nil)
				if err != nil || !ok {
					b.Fatalf("direct: ok=%v err=%v", ok, err)
				}
			}
		})
		b.Run(tc.name+"/StandardSQL", func(b *testing.B) {
			var cur Cursor
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				if err := p.QueryInto(ctx, nil, &cur); err != nil {
					b.Fatal(err)
				}
				for cur.Next() {
				}
				_ = cur.Close()
			}
		})
	}
}

func TestMemoryDirectGroupMultiAggParityAndZeroAlloc(t *testing.T) {
	ctx := t.Context()
	s := NewMemorySession()
	defer func() { _ = s.Close() }()

	columnExec(t, s, "CREATE TABLE gm(id BIGINT PRIMARY KEY, g1 BIGINT NOT NULL, g2 BIGINT NOT NULL, a BIGINT NOT NULL, b BIGINT NOT NULL, tag TEXT NOT NULL)")
	const n = 5000
	tags := []string{"alpha", "beta", "gamma", "delta"}
	ids := make([]int64, n)
	g1 := make([]int64, n)
	g2 := make([]int64, n)
	a := make([]int64, n)
	bcol := make([]int64, n)
	tvals := make([]string, n)
	for i := range n {
		ids[i] = int64(i + 1)
		g1[i] = int64(i % 8)
		g2[i] = int64((i % 5) - 2)
		a[i] = int64((i * 17) % 100)
		bcol[i] = int64((i*31)%50 - 10)
		tvals[i] = tags[i%len(tags)]
	}
	bw, ok, err := s.BeginMemoryCopyBulk(ctx, "gm", []string{"id", "g1", "g2", "a", "b", "tag"})
	if err != nil || !ok {
		t.Fatalf("BeginMemoryCopyBulk: ok=%v err=%v", ok, err)
	}
	if err := bw.WriteBatch([]CopyColumnBatch{
		makeCopyIntBatch(ids),
		makeCopyIntBatch(g1),
		makeCopyIntBatch(g2),
		makeCopyIntBatch(a),
		makeCopyIntBatch(bcol),
		makeCopyBytesBatch(tvals),
	}, n); err != nil {
		bw.Close()
		t.Fatalf("WriteBatch: %v", err)
	}
	bw.Close()

	cases := []struct {
		name string
		sql  string
		oids []int32
		fmts []int16
	}{
		{"1Col_MultiColAgg_Text", "SELECT g1, COUNT(*), SUM(a), SUM(b), MIN(a), MAX(b) FROM gm GROUP BY g1", []int32{pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8}, nil},
		{"1Col_MultiColAgg_Bin", "SELECT g1, COUNT(*), SUM(a), SUM(b), AVG(a) FROM gm WHERE a > 20 GROUP BY g1", []int32{pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDFloat8}, []int16{1}},
		{"2Col_IntInt_Text", "SELECT g1, g2, COUNT(*), SUM(a), SUM(b) FROM gm GROUP BY g1, g2", []int32{pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8}, nil},
		{"2Col_IntDict_Bin", "SELECT g1, tag, COUNT(*), SUM(a), MIN(b), MAX(b) FROM gm WHERE tag IN ('alpha', 'gamma') GROUP BY g1, tag", []int32{pgDirectOIDInt8, pgDirectOIDText, pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8}, []int16{1}},
		{"2Col_ComputedAgg", "SELECT g1, g2, SUM(a * 2 + b) FROM gm WHERE a >= 10 GROUP BY g1, g2", []int32{pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8}, nil},
		{"2Col_NoAgg_KeysOnly", "SELECT g1, g2 FROM gm GROUP BY g1, g2", []int32{pgDirectOIDInt8, pgDirectOIDInt8}, []int16{1}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p := runtimePrepare(t, s, tc.sql)
			defer func() { _ = p.Close() }()
			wantBytes, wantRows := encodeStandardQueryPGv3(t, p, tc.oids, tc.fmts, nil)
			gotBytes, gotRows, handled, err := p.WriteMemoryDirectPGv3(ctx, nil, tc.oids, tc.fmts, nil, nil)
			if err != nil || !handled || gotRows != wantRows {
				t.Fatalf("WriteMemoryDirectPGv3: handled=%v rows=%d/%d err=%v", handled, gotRows, wantRows, err)
			}
			wm := make(map[string]int, wantRows)
			for _, r := range parsePGv3DataRowSet(t, wantBytes) {
				wm[r]++
			}
			gm := make(map[string]int, gotRows)
			for _, r := range parsePGv3DataRowSet(t, gotBytes) {
				gm[r]++
			}
			if len(wm) != len(gm) {
				t.Fatalf("group count mismatch: got=%d want=%d", len(gm), len(wm))
			}
			for k, wv := range wm {
				if gm[k] != wv {
					t.Fatalf("row mismatch: %q got=%d want=%d", k, gm[k], wv)
				}
			}
		})
	}

	dst := make([]byte, 0, 16384)
	allocCases := []struct {
		name string
		sql  string
		oids []int32
	}{
		{"1Col_MultiAgg", "SELECT g1, COUNT(*), SUM(a), SUM(b), MIN(a), MAX(b) FROM gm GROUP BY g1", []int32{pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8}},
		{"2Col_GroupBy", "SELECT g1, g2, COUNT(*), SUM(a), SUM(b) FROM gm WHERE a > 10 GROUP BY g1, g2", []int32{pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8}},
	}
	for _, tc := range allocCases {
		p := runtimePrepare(t, s, tc.sql)
		for range 2 {
			if _, _, h, err := p.WriteMemoryDirectPGv3(ctx, dst[:0], tc.oids, nil, nil, nil); err != nil || !h {
				_ = p.Close()
				t.Fatalf("warmup %s: h=%v err=%v", tc.name, h, err)
			}
		}
		if !raceDetectorEnabled() {
			if allocs := testing.AllocsPerRun(20, func() {
				var h bool
				var werr error
				dst, _, h, werr = p.WriteMemoryDirectPGv3(ctx, dst[:0], tc.oids, nil, nil, nil)
				if werr != nil || !h {
					t.Fatalf("%s: h=%v err=%v", tc.name, h, werr)
				}
			}); allocs != 0 {
				_ = p.Close()
				t.Fatalf("%s warm allocs = %.2f, want 0", tc.name, allocs)
			}
		}
		_ = p.Close()
	}
}

func BenchmarkMemoryDirectGroupMultiAgg(b *testing.B) {
	ctx := b.Context()
	s := NewMemorySession()
	b.Cleanup(func() { _ = s.Close() })
	columnExec(b, s, "CREATE TABLE gmb(id BIGINT PRIMARY KEY, g1 BIGINT NOT NULL, g2 BIGINT NOT NULL, a BIGINT NOT NULL, b BIGINT NOT NULL)")
	const n = 100_000
	ids := make([]int64, n)
	g1 := make([]int64, n)
	g2 := make([]int64, n)
	a := make([]int64, n)
	bcol := make([]int64, n)
	for i := range n {
		ids[i] = int64(i + 1)
		g1[i] = int64(i % 16)
		g2[i] = int64(i % 8)
		a[i] = int64((i * 17) % 1000)
		bcol[i] = int64((i * 31) % 500)
	}
	bw, ok, err := s.BeginMemoryCopyBulk(ctx, "gmb", []string{"id", "g1", "g2", "a", "b"})
	if err != nil || !ok {
		b.Fatalf("BeginMemoryCopyBulk: ok=%v err=%v", ok, err)
	}
	if err := bw.WriteBatch([]CopyColumnBatch{
		makeCopyIntBatch(ids),
		makeCopyIntBatch(g1),
		makeCopyIntBatch(g2),
		makeCopyIntBatch(a),
		makeCopyIntBatch(bcol),
	}, n); err != nil {
		bw.Close()
		b.Fatalf("WriteBatch: %v", err)
	}
	bw.Close()

	cases := []struct {
		name string
		sql  string
		oids []int32
	}{
		{"1Col_MultiAgg", "SELECT g1, COUNT(*), SUM(a), SUM(b), MIN(a), MAX(b) FROM gmb GROUP BY g1", []int32{pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8}},
		{"2Col_MultiAgg", "SELECT g1, g2, COUNT(*), SUM(a), SUM(b) FROM gmb GROUP BY g1, g2", []int32{pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8}},
	}
	dst := make([]byte, 0, 64*1024)
	for _, tc := range cases {
		p := runtimePrepare(b, s, tc.sql)
		b.Cleanup(func() { _ = p.Close() })
		b.Run(tc.name+"/WriteMemoryDirectPGv3", func(b *testing.B) {
			if _, _, h, err := p.WriteMemoryDirectPGv3(ctx, dst[:0], tc.oids, nil, nil, nil); err != nil || !h {
				b.Fatalf("warmup: h=%v err=%v", h, err)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				var h bool
				var werr error
				dst, _, h, werr = p.WriteMemoryDirectPGv3(ctx, dst[:0], tc.oids, nil, nil, nil)
				if werr != nil || !h {
					b.Fatalf("exec: h=%v err=%v", h, werr)
				}
			}
		})
		b.Run(tc.name+"/StandardSQL", func(b *testing.B) {
			var cur Cursor
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				if err := p.QueryInto(ctx, nil, &cur); err != nil {
					b.Fatal(err)
				}
				for cur.Next() {
				}
				_ = cur.Close()
			}
		})
	}
}

func TestMemoryDirectProjectJITParityAndZeroAlloc(t *testing.T) {
	ctx := t.Context()
	s := NewMemorySession()
	defer func() { _ = s.Close() }()

	columnExec(t, s, "CREATE TABLE mp(id BIGINT PRIMARY KEY, grp BIGINT NOT NULL, qty BIGINT NOT NULL, price BIGINT NOT NULL, bonus BIGINT NOT NULL)")
	const n = 2000
	ids := make([]int64, n)
	grps := make([]int64, n)
	qtys := make([]int64, n)
	prices := make([]int64, n)
	bonuses := make([]int64, n)
	for i := range n {
		ids[i] = int64(i + 1)
		grps[i] = int64(i % 10)
		qtys[i] = int64((i % 25) + 1)
		prices[i] = int64((i%100)*10 + 50)
		bonuses[i] = int64((i % 7) - 3)
	}
	bw, ok, err := s.BeginMemoryCopyBulk(ctx, "mp", []string{"id", "grp", "qty", "price", "bonus"})
	if err != nil || !ok {
		t.Fatalf("BeginMemoryCopyBulk: ok=%v err=%v", ok, err)
	}
	if err := bw.WriteBatch([]CopyColumnBatch{
		makeCopyIntBatch(ids),
		makeCopyIntBatch(grps),
		makeCopyIntBatch(qtys),
		makeCopyIntBatch(prices),
		makeCopyIntBatch(bonuses),
	}, n); err != nil {
		bw.Close()
		t.Fatalf("WriteBatch: %v", err)
	}
	bw.Close()

	i8x3 := []int32{pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8}
	i8x4 := []int32{pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8}
	cases := []struct {
		name string
		sql  string
		oids []int32
		fmts []int16
		args []any
	}{
		{"Unfiltered_Bin", "SELECT id, qty * price, qty + bonus FROM mp", i8x3, []int16{1}, nil},
		{"Unfiltered_Txt", "SELECT id, qty * price, price - bonus FROM mp", i8x3, []int16{0}, nil},
		{"Filtered_Bin", "SELECT id, qty * price, (qty + bonus) * 2 FROM mp WHERE grp >= 2 AND grp <= 6", i8x3, []int16{1}, nil},
		{"Filtered_Unary_Param_Txt", "SELECT id, -qty, qty * $1 + bonus FROM mp WHERE grp = 3", i8x3, []int16{0}, []any{int64(7)}},
		{"SharedCol_Bin", "SELECT id, qty * price, qty + 1, qty * 3 - bonus FROM mp WHERE qty > 5", i8x4, []int16{1}, nil},
		{"Limit_Txt", "SELECT id, qty * price, qty + bonus FROM mp LIMIT 40", i8x3, []int16{0}, nil},
		{"TopK_Bin", "SELECT id, qty * price, qty + bonus FROM mp WHERE grp >= 1 ORDER BY price DESC LIMIT 80", i8x3, []int16{1}, nil},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p := runtimePrepare(t, s, tc.sql)
			defer func() { _ = p.Close() }()
			wantBytes, wantRows := encodeStandardQueryPGv3(t, p, tc.oids, tc.fmts, tc.args)
			gotBytes, gotRows, handled, err := p.WriteMemoryDirectPGv3(ctx, nil, tc.oids, tc.fmts, tc.args, nil)
			if err != nil || !handled || gotRows != wantRows {
				t.Fatalf("WriteMemoryDirectPGv3(%s): handled=%v rows=%d/%d err=%v", tc.name, handled, gotRows, wantRows, err)
			}
			if !bytes.Equal(gotBytes, wantBytes) {
				t.Fatalf("%s byte mismatch: got=%dB want=%dB", tc.name, len(gotBytes), len(wantBytes))
			}
		})
	}

	// Overflow fallback check: val * val overflows signed int64 interval bounds.
	columnExec(t, s, "CREATE TABLE mp_ov(id BIGINT PRIMARY KEY, val BIGINT NOT NULL)")
	bwOv, ok, err := s.BeginMemoryCopyBulk(ctx, "mp_ov", []string{"id", "val"})
	if err != nil || !ok {
		t.Fatalf("BeginMemoryCopyBulk(mp_ov): ok=%v err=%v", ok, err)
	}
	if err := bwOv.WriteBatch([]CopyColumnBatch{
		makeCopyIntBatch([]int64{1, 2}),
		makeCopyIntBatch([]int64{1_000_000_000_000, 2}),
	}, 2); err != nil {
		bwOv.Close()
		t.Fatalf("WriteBatch(mp_ov): %v", err)
	}
	bwOv.Close()
	pOv := runtimePrepare(t, s, "SELECT id, val * val FROM mp_ov")
	defer func() { _ = pOv.Close() }()
	prefix := []byte("keep")
	if out, rows, h, err := pOv.WriteMemoryDirectPGv3(ctx, prefix, []int32{pgDirectOIDInt8, pgDirectOIDInt8}, []int16{1}, nil, nil); err != nil || h || rows != 0 || !bytes.Equal(out, prefix) {
		t.Fatalf("overflow fallback: h=%v rows=%d err=%v out=%q", h, rows, err, out)
	}

	// Warm 0 allocs/op on both binary CompileWireBinary and text appendRow paths.
	dst := make([]byte, 0, n*64)
	for _, tc := range []struct {
		name string
		sql  string
		fmts []int16
	}{
		{"Bin_FilteredProj", "SELECT id, qty * price, (qty + bonus) * 2 FROM mp WHERE grp >= 2 AND grp <= 6", []int16{1}},
		{"Txt_FilteredProj", "SELECT id, qty * price, qty + bonus FROM mp WHERE grp >= 2 AND grp <= 6", []int16{0}},
	} {
		p := runtimePrepare(t, s, tc.sql)
		for range 4 {
			if _, _, h, err := p.WriteMemoryDirectPGv3(ctx, dst[:0], i8x3, tc.fmts, nil, nil); err != nil || !h {
				_ = p.Close()
				t.Fatalf("warmup %s: h=%v err=%v", tc.name, h, err)
			}
		}
		if !raceDetectorEnabled() {
			if allocs := testing.AllocsPerRun(20, func() {
				var h bool
				var werr error
				dst, _, h, werr = p.WriteMemoryDirectPGv3(ctx, dst[:0], i8x3, tc.fmts, nil, nil)
				if werr != nil || !h {
					t.Fatalf("%s: h=%v err=%v", tc.name, h, werr)
				}
			}); allocs != 0 {
				_ = p.Close()
				t.Fatalf("%s warm allocs = %.2f, want 0", tc.name, allocs)
			}
		}
		_ = p.Close()
	}
}

func BenchmarkMemoryDirectProjectJIT(b *testing.B) {
	ctx := b.Context()
	s := NewMemorySession()
	b.Cleanup(func() { _ = s.Close() })
	columnExec(b, s, "CREATE TABLE mpb(id BIGINT PRIMARY KEY, grp BIGINT NOT NULL, qty BIGINT NOT NULL, price BIGINT NOT NULL, bonus BIGINT NOT NULL)")
	const n = 50_000
	ids := make([]int64, n)
	grps := make([]int64, n)
	qtys := make([]int64, n)
	prices := make([]int64, n)
	bonuses := make([]int64, n)
	for i := range n {
		ids[i] = int64(i + 1)
		grps[i] = int64(i % 16)
		qtys[i] = int64((i % 25) + 1)
		prices[i] = int64((i%100)*10 + 50)
		bonuses[i] = int64((i % 7) - 3)
	}
	bw, ok, err := s.BeginMemoryCopyBulk(ctx, "mpb", []string{"id", "grp", "qty", "price", "bonus"})
	if err != nil || !ok {
		b.Fatalf("BeginMemoryCopyBulk: ok=%v err=%v", ok, err)
	}
	if err := bw.WriteBatch([]CopyColumnBatch{
		makeCopyIntBatch(ids),
		makeCopyIntBatch(grps),
		makeCopyIntBatch(qtys),
		makeCopyIntBatch(prices),
		makeCopyIntBatch(bonuses),
	}, n); err != nil {
		bw.Close()
		b.Fatalf("WriteBatch: %v", err)
	}
	bw.Close()

	oids := []int32{pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8}
	fmts := []int16{1}
	q := "SELECT id, qty * price, qty + bonus FROM mpb WHERE grp >= 4 AND grp <= 11"
	p := runtimePrepare(b, s, q)
	b.Cleanup(func() { _ = p.Close() })
	dst := make([]byte, 0, n*48)

	b.Run("WriteMemoryDirectPGv3", func(b *testing.B) {
		if _, _, h, err := p.WriteMemoryDirectPGv3(ctx, dst[:0], oids, fmts, nil, nil); err != nil || !h {
			b.Fatalf("warmup: h=%v err=%v", h, err)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			var h bool
			var werr error
			dst, _, h, werr = p.WriteMemoryDirectPGv3(ctx, dst[:0], oids, fmts, nil, nil)
			if werr != nil || !h {
				b.Fatalf("exec: h=%v err=%v", h, werr)
			}
		}
	})
	b.Run("QueryScan", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			_, _ = encodeStandardQueryPGv3(b, p, oids, fmts, nil)
		}
	})
}

func setupMemoryWave11Tables(tb testing.TB, s *Session, rows int) {
	tb.Helper()
	ctx := tb.Context()
	columnExec(tb, s, "CREATE TABLE mw11(id BIGINT PRIMARY KEY, grp BIGINT NOT NULL, qty BIGINT NOT NULL, status TEXT NOT NULL)")
	columnExec(tb, s, "CREATE TABLE mw11_str(pk TEXT PRIMARY KEY, grp BIGINT NOT NULL, qty BIGINT NOT NULL)")
	statuses := []string{"paid", "pending", "shipped", "void"}
	ids := make([]int64, rows)
	grps := make([]int64, rows)
	qtys := make([]int64, rows)
	stat := make([]string, rows)
	pks := make([]string, rows)
	for i := range rows {
		ids[i] = int64(i + 1)
		grps[i] = int64(i % 8)
		qtys[i] = int64((i % 50) + 1)
		stat[i] = statuses[i%len(statuses)]
		pks[i] = fmt.Sprintf("ord-%06d", i+1)
	}
	bw, ok, err := s.BeginMemoryCopyBulk(ctx, "mw11", []string{"id", "grp", "qty", "status"})
	if err != nil || !ok {
		tb.Fatalf("BeginMemoryCopyBulk mw11: ok=%v err=%v", ok, err)
	}
	if err := bw.WriteBatch([]CopyColumnBatch{
		makeCopyIntBatch(ids),
		makeCopyIntBatch(grps),
		makeCopyIntBatch(qtys),
		makeCopyBytesBatch(stat),
	}, rows); err != nil {
		bw.Close()
		tb.Fatalf("WriteBatch mw11: %v", err)
	}
	bw.Close()

	bw2, ok, err := s.BeginMemoryCopyBulk(ctx, "mw11_str", []string{"pk", "grp", "qty"})
	if err != nil || !ok {
		tb.Fatalf("BeginMemoryCopyBulk mw11_str: ok=%v err=%v", ok, err)
	}
	if err := bw2.WriteBatch([]CopyColumnBatch{
		makeCopyBytesBatch(pks),
		makeCopyIntBatch(grps),
		makeCopyIntBatch(qtys),
	}, rows); err != nil {
		bw2.Close()
		tb.Fatalf("WriteBatch mw11_str: %v", err)
	}
	bw2.Close()
}

func TestMemoryDirectWave11ParityAndZeroAlloc(t *testing.T) {
	ctx := t.Context()
	s := NewMemorySession()
	defer s.Close()
	setupMemoryWave11Tables(t, s, 20_000)

	i8f8 := []int32{pgDirectOIDInt8, pgDirectOIDFloat8}
	i8x2 := []int32{pgDirectOIDInt8, pgDirectOIDInt8}
	txtI8 := []int32{pgDirectOIDText, pgDirectOIDInt8}
	aggF64 := []int32{pgDirectOIDInt8, pgDirectOIDFloat8, pgDirectOIDFloat8, pgDirectOIDFloat8, pgDirectOIDFloat8}
	binFmt := []int16{1}
	txtFmt := []int16{0}

	cases := []struct {
		name      string
		sql       string
		oids      []int32
		fmts      []int16
		args      []any
		zeroAlloc bool
	}{
		{"ProjectF64_Mul_Bin", "SELECT id, qty * 1.5 FROM mw11 WHERE grp = 1", i8f8, binFmt, nil, true},
		{"ProjectF64_Div_Txt", "SELECT id, (qty + 10) / 2.0 FROM mw11 WHERE qty > 40", i8f8, txtFmt, nil, true},
		{"ProjectF64_Param_Bin", "SELECT id, (qty * 1.0) * $1 FROM mw11 WHERE status = 'paid' AND id <= 500", i8f8, binFmt, []any{float64(2.25)}, true},
		{"MultiAgg_F64_FloatWhere", "SELECT COUNT(*), SUM(qty * 1.5), AVG(qty * 0.5), MIN(qty / 2.0), MAX(qty * 1.5) FROM mw11 WHERE qty > 10.5", aggF64, binFmt, nil, true},
		{"TopK_Fused_DictWhere_20k", "SELECT id, qty FROM mw11 WHERE status = 'paid' AND qty > 5 ORDER BY qty DESC LIMIT 20", i8x2, binFmt, nil, true},
		{"TopK_Fused_IsNotNull", "SELECT id, qty FROM mw11 WHERE status IS NOT NULL ORDER BY id DESC LIMIT 16", i8x2, binFmt, nil, true},
		{"Where_IsNull_Empty", "SELECT id, qty FROM mw11 WHERE status IS NULL", i8x2, binFmt, nil, true},
		{"MultiAgg_IsNull", "SELECT COUNT(*), SUM(qty * 1.0), AVG(qty * 1.0), MIN(qty * 1.0), MAX(qty * 1.0) FROM mw11 WHERE status IS NULL", aggF64, binFmt, nil, true},
		{"StrPK_Cmp_Scan", "SELECT pk, qty FROM mw11_str WHERE pk >= 'ord-000100' AND pk < 'ord-000120'", txtI8, txtFmt, nil, true},
		{"StrPK_Like_Agg", "SELECT COUNT(*), SUM(qty * 1.5), AVG(qty * 1.0), MIN(qty * 1.0), MAX(qty * 1.0) FROM mw11_str WHERE pk LIKE 'ord-0012%'", aggF64, binFmt, nil, true},
		{"StrPK_TopK_Fused", "SELECT pk, qty FROM mw11_str WHERE pk LIKE 'ord-00%' ORDER BY qty DESC LIMIT 12", txtI8, txtFmt, nil, true},
		{"StrPK_NotEq_TopK", "SELECT pk, qty FROM mw11_str WHERE NOT (pk = 'ord-000001') AND pk < 'ord-000050' ORDER BY qty DESC LIMIT 10", txtI8, txtFmt, nil, true},
		{"StrPK_IsNotNull_Agg", "SELECT COUNT(*), SUM(qty * 1.0), AVG(qty * 1.0), MIN(qty * 1.0), MAX(qty * 1.0) FROM mw11_str WHERE pk IS NOT NULL", aggF64, binFmt, nil, true},
	}

	buf := make([]byte, 0, 20_000*64)
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p := runtimePrepare(t, s, tc.sql)
			defer p.Close()
			want, wantRows := encodeStandardQueryPGv3(t, p, tc.oids, tc.fmts, tc.args)
			got, gotRows, handled, err := p.WriteMemoryDirectPGv3(ctx, buf[:0], tc.oids, tc.fmts, tc.args, nil)
			if err != nil || !handled || gotRows != wantRows {
				t.Fatalf("WriteMemoryDirectPGv3: handled=%v rows=%d/%d err=%v", handled, gotRows, wantRows, err)
			}
			if !bytes.Equal(got, want) {
				t.Fatalf("wire mismatch:\ngot  (%d bytes): %x\nwant (%d bytes): %x", len(got), got[:min(len(got), 128)], len(want), want[:min(len(want), 128)])
			}
			buf = got
			if tc.zeroAlloc && !raceDetectorEnabled() {
				allocs := testing.AllocsPerRun(50, func() {
					var h bool
					var werr error
					buf, _, h, werr = p.WriteMemoryDirectPGv3(ctx, buf[:0], tc.oids, tc.fmts, tc.args, nil)
					if werr != nil || !h {
						t.Fatalf("warm alloc: h=%v err=%v", h, werr)
					}
				})
				if allocs != 0 {
					t.Fatalf("%s warm allocs = %.2f, want 0", tc.name, allocs)
				}
			}
		})
	}
}

func BenchmarkMemoryDirectWave11(b *testing.B) {
	ctx := b.Context()
	s := NewMemorySession()
	b.Cleanup(func() { _ = s.Close() })
	setupMemoryWave11Tables(b, s, 50_000)

	cases := []struct {
		name string
		sql  string
		oids []int32
		fmts []int16
	}{
		{"SinkProjectF64", "SELECT id, qty * 1.5 FROM mw11 WHERE grp >= 2 AND grp <= 5", []int32{pgDirectOIDInt8, pgDirectOIDFloat8}, []int16{1}},
		{"MultiAggF64", "SELECT COUNT(*), SUM(qty * 1.5), AVG(qty * 0.5), MIN(qty / 2.0), MAX(qty * 1.5) FROM mw11 WHERE qty > 10.5", []int32{pgDirectOIDInt8, pgDirectOIDFloat8, pgDirectOIDFloat8, pgDirectOIDFloat8, pgDirectOIDFloat8}, []int16{1}},
		{"TopK_Fused_DictWhere", "SELECT id, qty FROM mw11 WHERE status = 'paid' AND qty > 5 ORDER BY qty DESC LIMIT 20", []int32{pgDirectOIDInt8, pgDirectOIDInt8}, []int16{1}},
		{"TopK_Fused_StrPK", "SELECT pk, qty FROM mw11_str WHERE pk LIKE 'ord-00%' ORDER BY qty DESC LIMIT 20", []int32{pgDirectOIDText, pgDirectOIDInt8}, []int16{0}},
	}
	dst := make([]byte, 0, 50_000*48)
	for _, tc := range cases {
		p := runtimePrepare(b, s, tc.sql)
		b.Run(tc.name+"/WriteMemoryDirectPGv3", func(b *testing.B) {
			if _, _, h, err := p.WriteMemoryDirectPGv3(ctx, dst[:0], tc.oids, tc.fmts, nil, nil); err != nil || !h {
				b.Fatalf("warmup: h=%v err=%v", h, err)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				var h bool
				var werr error
				dst, _, h, werr = p.WriteMemoryDirectPGv3(ctx, dst[:0], tc.oids, tc.fmts, nil, nil)
				if werr != nil || !h {
					b.Fatalf("exec: h=%v err=%v", h, werr)
				}
			}
		})
		p.Close()
	}
}

func TestMemoryDirectUnifiedTopKParityAndZeroAlloc(t *testing.T) {
	ctx := t.Context()
	s := NewMemorySession()
	defer func() { _ = s.Close() }()
	setupMemoryWave11Tables(t, s, 40_000)
	i8x2 := []int32{pgDirectOIDInt8, pgDirectOIDInt8}
	txtI8 := []int32{pgDirectOIDText, pgDirectOIDInt8}
	binFmt := []int16{1}
	txtFmt := []int16{0}

	cases := []struct {
		name string
		sql  string
		oids []int32
		fmts []int16
	}{
		{"Unfiltered_Desc", "SELECT id, qty FROM mw11 ORDER BY qty DESC LIMIT 20", i8x2, binFmt},
		{"Unfiltered_Asc", "SELECT id, qty FROM mw11 ORDER BY qty ASC LIMIT 20", i8x2, binFmt},
		{"OrderInWhere_Dict_Desc", "SELECT id, qty FROM mw11 WHERE status = 'paid' AND qty > 5 ORDER BY qty DESC LIMIT 20", i8x2, binFmt},
		{"OrderInWhere_Dict_Asc", "SELECT id, qty FROM mw11 WHERE status = 'paid' AND qty < 40 ORDER BY qty ASC LIMIT 20", i8x2, binFmt},
		{"NonOrderCompressed_Desc", "SELECT id, qty FROM mw11 WHERE grp >= 2 AND grp <= 5 ORDER BY qty DESC LIMIT 20", i8x2, binFmt},
		{"ConstFalse_Where", "SELECT id, qty FROM mw11 WHERE status IS NULL ORDER BY qty DESC LIMIT 20", i8x2, binFmt},
		{"ConstTrue_Where", "SELECT id, qty FROM mw11 WHERE status IS NOT NULL ORDER BY qty DESC LIMIT 20", i8x2, binFmt},
		{"StrPK_Like_Desc", "SELECT pk, qty FROM mw11_str WHERE pk LIKE 'ord-00%' ORDER BY qty DESC LIMIT 16", txtI8, txtFmt},
	}
	buf := make([]byte, 0, 8192)
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p := runtimePrepare(t, s, tc.sql)
			defer p.Close()
			want, wantRows := encodeStandardQueryPGv3(t, p, tc.oids, tc.fmts, nil)
			got, gotRows, handled, err := p.WriteMemoryDirectPGv3(ctx, buf[:0], tc.oids, tc.fmts, nil, nil)
			if err != nil || !handled || gotRows != wantRows {
				t.Fatalf("WriteMemoryDirectPGv3: handled=%v rows=%d/%d err=%v", handled, gotRows, wantRows, err)
			}
			if !bytes.Equal(got, want) {
				t.Fatalf("wire mismatch: got %d bytes, want %d bytes", len(got), len(want))
			}
			buf = got
			eval := func() {
				var h bool
				var werr error
				buf, _, h, werr = p.WriteMemoryDirectPGv3(ctx, buf[:0], tc.oids, tc.fmts, nil, nil)
				if werr != nil || !h {
					t.Fatalf("%s alloc: h=%v err=%v", tc.name, h, werr)
				}
			}
			if !raceDetectorEnabled() {
				runtime.GC()
				allocs := testing.AllocsPerRun(50, eval)
				if allocs != 0 {
					runtime.GC()
					allocs = testing.AllocsPerRun(50, eval)
				}
				if allocs != 0 {
					t.Fatalf("%s warm allocs = %.2f, want 0", tc.name, allocs)
				}
			}
		})
	}
}

func setupWave13Tables(t testing.TB, s *Session, n int) {
	t.Helper()
	ctx := t.Context()
	columnExec(t, s, `CREATE TABLE items (
		id BIGINT PRIMARY KEY,
		tenant_id BIGINT NOT NULL,
		status TEXT NOT NULL,
		qty BIGINT NOT NULL,
		score BIGINT NOT NULL
	)`)
	columnExec(t, s, `CREATE TABLE records (
		label TEXT PRIMARY KEY,
		tenant_id BIGINT NOT NULL,
		status TEXT NOT NULL,
		qty BIGINT NOT NULL
	)`)
	statuses := []string{"active", "pending", "paused", "closed", "archived"}
	ids := make([]int64, n)
	tenants := make([]int64, n)
	stVals := make([]string, n)
	qtys := make([]int64, n)
	scores := make([]int64, n)
	labels := make([]string, n)
	for i := range n {
		ids[i] = int64(i)
		tenants[i] = int64(i % 16)
		stVals[i] = statuses[i%len(statuses)]
		qtys[i] = int64((i * 17) % 100)
		scores[i] = int64((i * 31) % 5000)
		if i%2 == 0 {
			labels[i] = fmt.Sprintf("Item-%06d-Alpha", i)
		} else {
			labels[i] = fmt.Sprintf("item-%06d-beta", i)
		}
	}
	bw, ok, err := s.BeginMemoryCopyBulk(ctx, "items", []string{"id", "tenant_id", "status", "qty", "score"})
	if err != nil || !ok {
		t.Fatalf("BeginMemoryCopyBulk items: ok=%v err=%v", ok, err)
	}
	if err := bw.WriteBatch([]CopyColumnBatch{
		makeCopyIntBatch(ids), makeCopyIntBatch(tenants), makeCopyBytesBatch(stVals), makeCopyIntBatch(qtys), makeCopyIntBatch(scores),
	}, n); err != nil {
		bw.Close()
		t.Fatalf("WriteBatch items: %v", err)
	}
	bw.Close()

	bw2, ok, err := s.BeginMemoryCopyBulk(ctx, "records", []string{"label", "tenant_id", "status", "qty"})
	if err != nil || !ok {
		t.Fatalf("BeginMemoryCopyBulk records: ok=%v err=%v", ok, err)
	}
	if err := bw2.WriteBatch([]CopyColumnBatch{
		makeCopyBytesBatch(labels), makeCopyIntBatch(tenants), makeCopyBytesBatch(stVals), makeCopyIntBatch(qtys),
	}, n); err != nil {
		bw2.Close()
		t.Fatalf("WriteBatch records: %v", err)
	}
	bw2.Close()
}

func assertWarmZeroAllocs(t *testing.T, name string, fn func()) {
	t.Helper()
	if raceDetectorEnabled() {
		return
	}
	runtime.GC()
	runtime.Gosched()
	allocs := testing.AllocsPerRun(50, fn)
	if allocs != 0 {
		runtime.GC()
		runtime.Gosched()
		allocs = testing.AllocsPerRun(50, fn)
	}
	if allocs != 0 {
		t.Fatalf("%s warm allocs = %.2f, want 0", name, allocs)
	}
}

func TestMemoryDirectWave13ScalarParityAndZeroAlloc(t *testing.T) {
	ctx := t.Context()
	s := NewMemorySession()
	defer func() { _ = s.Close() }()
	setupWave13Tables(t, s, 2048)

	i8 := []int32{pgDirectOIDInt8}
	i8x2 := []int32{pgDirectOIDInt8, pgDirectOIDInt8}
	i8f8 := []int32{pgDirectOIDInt8, pgDirectOIDFloat8}
	i8x3 := []int32{pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8}
	binFmt := []int16{1}

	cases := []struct {
		name      string
		sql       string
		oids      []int32
		fmts      []int16
		wantBail  bool
		zeroAlloc bool
	}{
		{"Sum_Case_Searched_Else0", "SELECT COUNT(*), SUM(CASE WHEN status = 'active' AND qty > 20 THEN qty ELSE 0 END) FROM items", i8x2, binFmt, false, true},
		{"Sum_Case_Searched_ElseNull", "SELECT COUNT(*), SUM(CASE WHEN status = 'active' THEN qty ELSE NULL END), AVG(CASE WHEN status = 'active' THEN qty ELSE NULL END) FROM items", []int32{pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDFloat8}, binFmt, false, true},
		{"Sum_Case_Simple", "SELECT SUM(CASE tenant_id WHEN 1 THEN qty WHEN 2 THEN qty * 2 ELSE 0 END) FROM items", i8, binFmt, false, true},
		{"Sum_Case_Float", "SELECT COUNT(*), SUM(CASE WHEN qty > 50 THEN qty * 1.5 ELSE 0.0 END) FROM items", i8f8, binFmt, false, true},
		{"Where_Case_Searched", "SELECT id, qty FROM items WHERE CASE WHEN tenant_id < 4 THEN 1 ELSE 0 END = 1 AND qty > 80", i8x2, binFmt, false, true},
		{"Where_Case_NoElse_3VL", "SELECT id, qty FROM items WHERE CASE WHEN tenant_id < 2 THEN qty END > 50", i8x2, binFmt, false, true},
		{"Proj_Coalesce_NullLeft_Bail", "SELECT id, COALESCE(NULL, qty) FROM items WHERE tenant_id = 1", i8x2, binFmt, false, true},
		{"Proj_Coalesce_NullIf", "SELECT id, COALESCE(NULLIF(qty, 5), -1) FROM items WHERE tenant_id < 4", i8x2, binFmt, false, true},
		{"Proj_Coalesce_3Arg", "SELECT id, COALESCE(NULLIF(tenant_id, 0), NULLIF(qty, 0), 99) FROM items WHERE id < 200", i8x2, binFmt, false, true},
		{"Proj_NullIf_Float", "SELECT id, NULLIF(qty * 1.0, 5.0) FROM items WHERE tenant_id = 2", i8f8, binFmt, true, false},
		{"Proj_Least_NullSemantics_Bail", "SELECT id, LEAST(NULL, 5), LEAST(qty, 25) FROM items WHERE tenant_id = 0", i8x3, binFmt, false, true},
		{"Proj_Greatest_NullSemantics_Bail", "SELECT id, GREATEST(NULL, 5), GREATEST(5, NULL) FROM items WHERE tenant_id = 0", i8x3, binFmt, false, true},
		{"Proj_Least_AllNull_Bail", "SELECT id, LEAST(NULLIF(tenant_id, tenant_id), NULL) FROM items WHERE id < 10", i8x2, binFmt, true, false},
		{"Proj_Greatest_Float_Bail", "SELECT id, GREATEST(NULL, qty * 1.5) FROM items WHERE tenant_id = 3", i8f8, binFmt, false, true},
		{"Where_Least_Null", "SELECT id, qty FROM items WHERE LEAST(NULL, qty) < 10 AND tenant_id < 4", i8x2, binFmt, false, true},
		{"Where_Greatest_NullIf", "SELECT id, qty FROM items WHERE GREATEST(NULLIF(qty, 0), 10) >= 80", i8x2, binFmt, false, true},
		{"Where_Greatest_Null_Exact", "SELECT id, qty FROM items WHERE GREATEST(NULL, 5) = 5 AND LEAST(NULL, 5) = 5 AND id < 10", i8x2, binFmt, false, true},
		{"Where_IsDistinctFrom", "SELECT id, qty FROM items WHERE NULLIF(tenant_id, 0) IS DISTINCT FROM 1", i8x2, binFmt, false, true},
		{"Where_IsNotDistinctFrom_Null", "SELECT id, qty FROM items WHERE NULLIF(tenant_id, 0) IS NOT DISTINCT FROM NULL", i8x2, binFmt, false, true},
		{"Where_IsDistinctFrom_BothNull", "SELECT id, qty FROM items WHERE NULLIF(tenant_id, tenant_id) IS DISTINCT FROM NULL", i8x2, binFmt, false, true},
		{"Where_IsDistinctFrom_Float", "SELECT id, qty FROM items WHERE NULLIF(qty * 1.0, 5.0) IS DISTINCT FROM 5.0", i8x2, binFmt, false, true},
		{"Where_ScalarIsNull", "SELECT id, qty FROM items WHERE NULLIF(qty, 10) IS NULL", i8x2, binFmt, false, true},
		{"Where_ScalarIsNotNull", "SELECT id, qty FROM items WHERE NULLIF(qty, 10) IS NOT NULL AND tenant_id = 1", i8x2, binFmt, false, true},
		{"Where_ConstTrue", "SELECT id, qty FROM items WHERE TRUE AND tenant_id = 2", i8x2, binFmt, false, true},
		{"Where_ConstFalse", "SELECT id, qty FROM items WHERE FALSE", i8x2, binFmt, false, true},
		{"Where_NullIf_Float_NegZero", "SELECT id, qty FROM items WHERE NULLIF(-0.0, 0.0) IS NULL AND id < 5", i8x2, binFmt, false, true},
	}

	buf := make([]byte, 0, 2048*64)
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p := runtimePrepare(t, s, tc.sql)
			defer p.Close()
			want, wantRows := encodeStandardQueryPGv3(t, p, tc.oids, tc.fmts, nil)
			got, gotRows, handled, err := p.WriteMemoryDirectPGv3(ctx, buf[:0], tc.oids, tc.fmts, nil, nil)
			if err != nil {
				t.Fatalf("WriteMemoryDirectPGv3 err: %v", err)
			}
			if tc.wantBail {
				if handled {
					t.Fatalf("expected handled=false bail for %s", tc.name)
				}
				return
			}
			if !handled || gotRows != wantRows {
				t.Fatalf("WriteMemoryDirectPGv3: handled=%v rows=%d/%d", handled, gotRows, wantRows)
			}
			if !bytes.Equal(got, want) {
				t.Fatalf("wire mismatch:\ngot  (%d): %x\nwant (%d): %x", len(got), got[:min(len(got), 96)], len(want), want[:min(len(want), 96)])
			}
			buf = got
			if tc.zeroAlloc {
				assertWarmZeroAllocs(t, tc.name, func() {
					var h bool
					var werr error
					buf, _, h, werr = p.WriteMemoryDirectPGv3(ctx, buf[:0], tc.oids, tc.fmts, nil, nil)
					if werr != nil || !h {
						t.Fatalf("%s warm: h=%v err=%v", tc.name, h, werr)
					}
				})
			}
		})
	}
}

func TestMemoryDirectWave13FilteredAggParityAndZeroAlloc(t *testing.T) {
	ctx := t.Context()
	s := NewMemorySession()
	defer func() { _ = s.Close() }()
	setupWave13Tables(t, s, 1024)
	columnExec(t, s, `CREATE TABLE empty_items (id BIGINT PRIMARY KEY, tenant_id BIGINT NOT NULL, qty BIGINT NOT NULL)`)
	columnExec(t, s, `INSERT INTO empty_items VALUES (1, 1, 10)`)
	columnExec(t, s, `DELETE FROM empty_items WHERE id = 1`)

	callDirectAgg := func(p *Prepared, dst []byte, oids []int32, fmts []int16) ([]byte, int64, bool, error) {
		tbl, _, _ := p.session.conn.temps.lookup(p.statement.tree.Select.From[0].Name)
		if tbl == nil {
			return dst, 0, false, nil
		}
		exec := p.session.conn.memory.fastExec()
		sel := p.statement.tree.Select
		// Empty tables after DELETE may drop columnar storage; test the zero-row
		// columnar path using a shallow header copy pointing at items' schema.
		if tbl.rows.columns == nil && p.statement.tree.Select.From[0].Name == "empty_items" {
			itemsTbl, _, _ := p.session.conn.temps.lookup("items")
			emptyTbl := *itemsTbl
			emptyTbl.rows.count = 0
			return p.writeMemoryDirectAgg(ctx, dst, len(dst), &emptyTbl, emptyTbl.rows.columns, sel, oids, fmts, nil, exec)
		}
		if tbl.rows.columns == nil {
			return dst, 0, false, nil
		}
		if len(sel.GroupBy) > 0 {
			return p.writeMemoryDirectGroupBy(ctx, dst, len(dst), tbl, tbl.rows.columns, sel, oids, fmts, nil, false, exec, nil)
		}
		return p.writeMemoryDirectAgg(ctx, dst, len(dst), tbl, tbl.rows.columns, sel, oids, fmts, nil, exec)
	}

	binFmt := []int16{1}
	cases := []struct {
		name string
		sql  string
		oids []int32
	}{
		{
			"CountFilter_Only",
			"SELECT COUNT(*) FILTER (WHERE status = 'active' AND qty >= 50) FROM items",
			[]int32{pgDirectOIDInt8},
		},
		{
			"CountFilter_ZeroMatch",
			"SELECT COUNT(*) FILTER (WHERE qty > 999), SUM(qty) FILTER (WHERE qty > 999) FROM items",
			[]int32{pgDirectOIDInt8, pgDirectOIDInt8},
		},
		{
			"CountFilter_EmptyTable",
			"SELECT COUNT(*) FILTER (WHERE qty > 0), SUM(qty) FILTER (WHERE qty > 0) FROM empty_items",
			[]int32{pgDirectOIDInt8, pgDirectOIDInt8},
		},
		{
			"MultiAgg_AllFilterKinds",
			"SELECT COUNT(*) FILTER (WHERE status = 'active'), COUNT(qty) FILTER (WHERE status = 'pending'), SUM(qty) FILTER (WHERE status = 'active'), MIN(qty) FILTER (WHERE status = 'paused'), MAX(qty) FILTER (WHERE status = 'closed'), AVG(qty) FILTER (WHERE status = 'active') FROM items",
			[]int32{pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDFloat8},
		},
		{
			"MultiAgg_FilterFloat",
			"SELECT COUNT(*) FILTER (WHERE qty > 30), SUM(qty * 1.5) FILTER (WHERE qty > 30), AVG(qty * 0.5) FILTER (WHERE qty > 30) FROM items",
			[]int32{pgDirectOIDInt8, pgDirectOIDFloat8, pgDirectOIDFloat8},
		},
		{
			"GroupBy_FilterAggs",
			"SELECT tenant_id, COUNT(*) FILTER (WHERE status = 'active'), SUM(qty) FILTER (WHERE qty >= 50) FROM items GROUP BY tenant_id",
			[]int32{pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8},
		},
	}

	buf := make([]byte, 0, 16384)
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p := runtimePrepare(t, s, tc.sql)
			defer p.Close()
			want, wantRows := encodeStandardQueryPGv3(t, p, tc.oids, binFmt, nil)
			got, gotRows, handled, err := callDirectAgg(p, buf[:0], tc.oids, binFmt)
			if err != nil || !handled || gotRows != wantRows {
				t.Fatalf("direct filtered agg: handled=%v rows=%d/%d err=%v", handled, gotRows, wantRows, err)
			}
			if len(p.statement.tree.Select.GroupBy) == 0 {
				if !bytes.Equal(got, want) {
					t.Fatalf("wire mismatch:\ngot  (%d): %x\nwant (%d): %x", len(got), got, len(want), want)
				}
			} else {
				gotRowsMap := decodePGDirectRowsSet(t, got, len(tc.oids))
				wantRowsMap := decodePGDirectRowsSet(t, want, len(tc.oids))
				if len(gotRowsMap) != len(wantRowsMap) {
					t.Fatalf("group row count mismatch: got %d want %d", len(gotRowsMap), len(wantRowsMap))
				}
				for k, v := range wantRowsMap {
					if gotRowsMap[k] != v {
						t.Fatalf("group row mismatch for %x: got %d want %d", k, gotRowsMap[k], v)
					}
				}
			}
			buf = got
			assertWarmZeroAllocs(t, tc.name, func() {
				var h bool
				var werr error
				buf, _, h, werr = callDirectAgg(p, buf[:0], tc.oids, binFmt)
				if werr != nil || !h {
					t.Fatalf("%s warm: h=%v err=%v", tc.name, h, werr)
				}
			})
		})
	}
}

func decodePGDirectRowsSet(t *testing.T, data []byte, _ int) map[string]int {
	t.Helper()
	m := make(map[string]int)
	for off := 0; off < len(data); {
		if data[off] != 'D' {
			t.Fatalf("expected 'D' frame at %d", off)
		}
		sz := int(binary.BigEndian.Uint32(data[off+1 : off+5]))
		frame := data[off : off+1+sz]
		m[string(frame)]++
		off += 1 + sz
	}
	return m
}

func makeSparseIntList(n int) string {
	var b []byte
	for i := range n {
		if i > 0 {
			b = append(b, ',')
		}
		b = append(b, fmt.Sprintf("%d", i*137+11)...)
	}
	return string(b)
}

func TestMemoryDirectWave13InAndAnyAllParityAndZeroAlloc(t *testing.T) {
	ctx := t.Context()
	s := NewMemorySession()
	defer func() { _ = s.Close() }()
	setupWave13Tables(t, s, 4096)

	i8x2 := []int32{pgDirectOIDInt8, pgDirectOIDInt8}
	txtI8 := []int32{pgDirectOIDText, pgDirectOIDInt8}
	binFmt := []int16{1}
	txtFmt := []int16{0}
	sparse32 := makeSparseIntList(32)
	sparse120 := makeSparseIntList(120)

	cases := []struct {
		name      string
		sql       string
		oids      []int32
		fmts      []int16
		wantBail  bool
		zeroAlloc bool
	}{
		{"Int_In_Bitset64", "SELECT id, qty FROM items WHERE qty IN (1, 5, 17, 33, 60)", i8x2, binFmt, false, true},
		{"Int_In_HashProbe32", "SELECT id, score FROM items WHERE score IN (" + sparse32 + ")", i8x2, binFmt, false, true},
		{"Int_NotIn_HashProbe32", "SELECT COUNT(*), SUM(qty) FROM items WHERE score NOT IN (" + sparse32 + ")", i8x2, binFmt, false, true},
		{"Int_In_HashProbe120", "SELECT COUNT(*), SUM(qty) FROM items WHERE score IN (" + sparse120 + ")", i8x2, binFmt, false, true},
		{"Int_AnyArray_HashProbe32", "SELECT id, score FROM items WHERE score = ANY(ARRAY[" + sparse32 + "])", i8x2, binFmt, false, true},
		{"Int_AllArray_HashProbe32", "SELECT COUNT(*), SUM(qty) FROM items WHERE score != ALL(ARRAY[" + sparse32 + "])", i8x2, binFmt, false, true},
		{"Int_In_WithNull_3VL", "SELECT id, qty FROM items WHERE qty IN (5, NULL, 17) AND id < 200", i8x2, binFmt, false, true},
		{"Int_Not_In_WithNull_3VL", "SELECT id, qty FROM items WHERE NOT (qty IN (5, NULL, 17)) AND id < 200", i8x2, binFmt, false, true},
		{"Int_NotIn_WithNull_Bail", "SELECT id, qty FROM items WHERE score NOT IN (11, NULL, 148)", i8x2, binFmt, true, false},
		{"Int_In_HashProbe_WithNull", "SELECT COUNT(*), SUM(qty) FROM items WHERE score IN (" + sparse32 + ", NULL)", i8x2, binFmt, false, true},
		{"Int_In_HashProbe_TopK", "SELECT id, score FROM items WHERE score IN (" + sparse32 + ") ORDER BY score DESC LIMIT 10", i8x2, binFmt, false, true},
		{"Dict_In_Large", "SELECT COUNT(*), SUM(qty) FROM items WHERE status IN ('active', 'pending', 'paused', 'missing1', 'missing2', 'missing3', 'missing4', 'missing5', 'missing6')", i8x2, binFmt, false, true},
		{"Dict_NotIn_WithNull_Bail", "SELECT id, qty FROM items WHERE status NOT IN ('active', NULL)", i8x2, binFmt, true, false},
		{"StrPK_In8_MaxSlots", "SELECT label, qty FROM records WHERE label IN ('Item-000000-Alpha','item-000001-beta','Item-000002-Alpha','item-000003-beta','Item-000004-Alpha','item-000005-beta','Item-000006-Alpha','item-000007-beta')", txtI8, txtFmt, false, true},
		{"StrPK_In9_HashProbe", "SELECT label, qty FROM records WHERE label IN ('k0','k1','k2','k3','k4','k5','k6','k7','k8')", txtI8, txtFmt, false, true},
		{"StrPK_In_WithNull", "SELECT label, qty FROM records WHERE label IN ('Item-000000-Alpha', NULL, 'item-000001-beta')", txtI8, txtFmt, false, true},
		{"StrPK_NotIn_WithNull_Bail", "SELECT label, qty FROM records WHERE label NOT IN ('Item-000000-Alpha', NULL)", txtI8, txtFmt, true, false},
	}

	buf := make([]byte, 0, 4096*64)
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p := runtimePrepare(t, s, tc.sql)
			defer p.Close()
			want, wantRows := encodeStandardQueryPGv3(t, p, tc.oids, tc.fmts, nil)
			got, gotRows, handled, err := p.WriteMemoryDirectPGv3(ctx, buf[:0], tc.oids, tc.fmts, nil, nil)
			if err != nil {
				t.Fatalf("err: %v", err)
			}
			if tc.wantBail {
				if handled {
					t.Fatalf("expected handled=false bail for %s", tc.name)
				}
				return
			}
			if !handled || gotRows != wantRows {
				t.Fatalf("WriteMemoryDirectPGv3: handled=%v rows=%d/%d", handled, gotRows, wantRows)
			}
			if !bytes.Equal(got, want) {
				t.Fatalf("wire mismatch:\ngot  (%d): %x\nwant (%d): %x", len(got), got[:min(len(got), 96)], len(want), want[:min(len(want), 96)])
			}
			buf = got
			if tc.zeroAlloc {
				assertWarmZeroAllocs(t, tc.name, func() {
					var h bool
					var werr error
					buf, _, h, werr = p.WriteMemoryDirectPGv3(ctx, buf[:0], tc.oids, tc.fmts, nil, nil)
					if werr != nil || !h {
						t.Fatalf("%s warm: h=%v err=%v", tc.name, h, werr)
					}
				})
			}
		})
	}
}

func TestMemoryDirectWave13StrViewLikeAndUnicodeFallback(t *testing.T) {
	ctx := t.Context()
	s := NewMemorySession()
	defer func() { _ = s.Close() }()
	setupWave13Tables(t, s, 2048)

	// Unicode table for fallback parity checks.
	columnExec(t, s, `CREATE TABLE urecords (label TEXT PRIMARY KEY, status TEXT NOT NULL, qty BIGINT NOT NULL)`)
	bwu, ok, err := s.BeginMemoryCopyBulk(ctx, "urecords", []string{"label", "status", "qty"})
	if err != nil || !ok {
		t.Fatalf("BeginMemoryCopyBulk urecords: ok=%v err=%v", ok, err)
	}
	if err := bwu.WriteBatch([]CopyColumnBatch{
		makeCopyBytesBatch([]string{"café-01", "CAFÉ-02", "alpha-03"}),
		makeCopyBytesBatch([]string{"café", "CAFÉ", "ok"}),
		makeCopyIntBatch([]int64{10, 20, 30}),
	}, 3); err != nil {
		bwu.Close()
		t.Fatalf("WriteBatch urecords: %v", err)
	}
	bwu.Close()

	txtI8 := []int32{pgDirectOIDText, pgDirectOIDInt8}
	txtFmt := []int16{0}

	cases := []struct {
		name      string
		sql       string
		args      []any
		wantBail  bool
		zeroAlloc bool
	}{
		{"Like_Prefix", "SELECT label, qty FROM records WHERE label LIKE 'Item-0001%'", nil, false, true},
		{"Like_Contains", "SELECT label, qty FROM records WHERE label LIKE '%0042%'", nil, false, true},
		{"Like_Exact", "SELECT label, qty FROM records WHERE label LIKE 'Item-000004-Alpha'", nil, false, true},
		{"Like_AnyPct", "SELECT label, qty FROM records WHERE label LIKE '%' AND qty = 0", nil, false, true},
		{"ILike_Prefix", "SELECT label, qty FROM records WHERE label ILIKE 'item-0001%'", nil, false, true},
		{"ILike_Contains", "SELECT label, qty FROM records WHERE label ILIKE '%0042-alpha%'", nil, false, true},
		{"ILike_Exact", "SELECT label, qty FROM records WHERE label ILIKE 'ITEM-000004-ALPHA'", nil, false, true},
		{"Lower_Like_Prefix", "SELECT label, qty FROM records WHERE LOWER(label) LIKE 'item-0001%'", nil, false, true},
		{"Lower_Like_Contains", "SELECT label, qty FROM records WHERE LOWER(label) LIKE '%0042-alpha%'", nil, false, true},
		{"Lower_Like_Exact", "SELECT label, qty FROM records WHERE LOWER(label) LIKE 'item-000004-alpha'", nil, false, true},
		{"Lower_Like_UpperNeedle", "SELECT label, qty FROM records WHERE LOWER(label) LIKE 'ITEM-0001%'", nil, false, true},
		{"Lower_Eq", "SELECT label, qty FROM records WHERE LOWER(label) = 'item-000004-alpha'", nil, false, true},
		{"Param_ILike_Prefix", "SELECT label, qty FROM records WHERE label ILIKE $1", []any{"ITEM-0001%"}, false, true},
		{"Param_Lower_Like_Prefix", "SELECT label, qty FROM records WHERE LOWER(label) LIKE $1", []any{"item-0001%"}, false, true},
		{"Dict_ILike", "SELECT label, qty FROM records WHERE status ILIKE 'ACT%' AND qty < 10", nil, false, true},
		{"Dict_Lower_Like", "SELECT label, qty FROM records WHERE LOWER(status) LIKE 'act%' AND qty < 10", nil, false, true},
		{"Dict_Lower_Eq", "SELECT label, qty FROM records WHERE LOWER(status) = 'active' AND qty < 10", nil, false, true},
		{"Reject_SuffixOnly", "SELECT label, qty FROM records WHERE label LIKE '%Alpha'", nil, true, false},
		{"Reject_Underscore", "SELECT label, qty FROM records WHERE label LIKE 'Item_0001%'", nil, true, false},
		{"Reject_MultiWildcard", "SELECT label, qty FROM records WHERE label LIKE 'Item%Alpha%'", nil, true, false},
		{"Reject_Escape", `SELECT label, qty FROM records WHERE label LIKE 'Item\%0001%'`, nil, true, false},
		{"Reject_NonASCIINeedle", "SELECT label, qty FROM records WHERE label ILIKE 'café%'", nil, true, false},
		{"UnicodeKey_ILike_Bail", "SELECT label, qty FROM urecords WHERE label ILIKE 'café%'", nil, true, false},
		{"UnicodeKey_LowerLike_Bail", "SELECT label, qty FROM urecords WHERE LOWER(label) LIKE 'cafe%'", nil, true, false},
		{"UnicodeDict_LowerLike_Bail", "SELECT label, qty FROM urecords WHERE LOWER(status) LIKE 'cafe%'", nil, true, false},
	}

	buf := make([]byte, 0, 2048*48)
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p := runtimePrepare(t, s, tc.sql)
			defer p.Close()
			want, wantRows := encodeStandardQueryPGv3(t, p, txtI8, txtFmt, tc.args)
			got, gotRows, handled, err := p.WriteMemoryDirectPGv3(ctx, buf[:0], txtI8, txtFmt, tc.args, nil)
			if err != nil {
				t.Fatalf("err: %v", err)
			}
			if tc.wantBail {
				if handled {
					t.Fatalf("expected handled=false bail for %s", tc.name)
				}
				return
			}
			if !handled || gotRows != wantRows {
				t.Fatalf("WriteMemoryDirectPGv3: handled=%v rows=%d/%d", handled, gotRows, wantRows)
			}
			if !bytes.Equal(got, want) {
				t.Fatalf("wire mismatch:\ngot  (%d): %x\nwant (%d): %x", len(got), got[:min(len(got), 96)], len(want), want[:min(len(want), 96)])
			}
			buf = got
			if tc.zeroAlloc {
				assertWarmZeroAllocs(t, tc.name, func() {
					var h bool
					var werr error
					buf, _, h, werr = p.WriteMemoryDirectPGv3(ctx, buf[:0], txtI8, txtFmt, tc.args, nil)
					if werr != nil || !h {
						t.Fatalf("%s warm: h=%v err=%v", tc.name, h, werr)
					}
				})
			}
		})
	}
}

func TestMemoryDirectWave13KeysetTupleParityAndZeroAlloc(t *testing.T) {
	ctx := t.Context()
	s := NewMemorySession()
	defer func() { _ = s.Close() }()
	setupWave13Tables(t, s, 2048)

	i8x3 := []int32{pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8}
	binFmt := []int16{1}
	args := []any{int64(7), int64(50)}

	cases := []struct {
		name string
		sql  string
	}{
		{"Tuple_Lt", "SELECT id, tenant_id, qty FROM items WHERE (tenant_id, qty) < ($1, $2)"},
		{"Tuple_Le", "SELECT id, tenant_id, qty FROM items WHERE (tenant_id, qty) <= ($1, $2)"},
		{"Tuple_Gt", "SELECT id, tenant_id, qty FROM items WHERE (tenant_id, qty) > ($1, $2)"},
		{"Tuple_Ge", "SELECT id, tenant_id, qty FROM items WHERE (tenant_id, qty) >= ($1, $2)"},
		{"Tuple_Eq", "SELECT id, tenant_id, qty FROM items WHERE (tenant_id, qty) = ($1, $2)"},
		{"Tuple_Ne", "SELECT id, tenant_id, qty FROM items WHERE (tenant_id, qty) <> ($1, $2)"},
		{"Tuple_Gt_TopK", "SELECT id, tenant_id, qty FROM items WHERE (tenant_id, qty) > ($1, $2) ORDER BY qty DESC LIMIT 16"},
	}

	buf := make([]byte, 0, 2048*48)
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p := runtimePrepare(t, s, tc.sql)
			defer p.Close()
			want, wantRows := encodeStandardQueryPGv3(t, p, i8x3, binFmt, args)
			got, gotRows, handled, err := p.WriteMemoryDirectPGv3(ctx, buf[:0], i8x3, binFmt, args, nil)
			if err != nil || !handled || gotRows != wantRows {
				t.Fatalf("WriteMemoryDirectPGv3: handled=%v rows=%d/%d err=%v", handled, gotRows, wantRows, err)
			}
			if !bytes.Equal(got, want) {
				t.Fatalf("wire mismatch: got %d bytes, want %d bytes", len(got), len(want))
			}
			buf = got
			assertWarmZeroAllocs(t, tc.name, func() {
				var h bool
				var werr error
				buf, _, h, werr = p.WriteMemoryDirectPGv3(ctx, buf[:0], i8x3, binFmt, args, nil)
				if werr != nil || !h {
					t.Fatalf("%s warm: h=%v err=%v", tc.name, h, werr)
				}
			})
		})
	}
}

func BenchmarkMemoryDirectWave13(b *testing.B) {
	ctx := b.Context()
	s := NewMemorySession()
	b.Cleanup(func() { _ = s.Close() })
	setupWave13Tables(b, s, 50_000)

	sparse32 := makeSparseIntList(32)
	cases := []struct {
		name string
		sql  string
		oids []int32
		fmts []int16
		args []any
	}{
		{"SumCase", "SELECT COUNT(*), SUM(CASE WHEN status = 'active' AND qty > 20 THEN qty ELSE 0 END) FROM items", []int32{pgDirectOIDInt8, pgDirectOIDInt8}, []int16{1}, nil},
		{"CoalesceNullIfDistinct", "SELECT COUNT(*), SUM(qty) FROM items WHERE COALESCE(NULLIF(qty, 5), 0) > 10 AND NULLIF(tenant_id, 0) IS DISTINCT FROM 3", []int32{pgDirectOIDInt8, pgDirectOIDInt8}, []int16{1}, nil},
		{"LargeIn_HashProbe32", "SELECT COUNT(*), SUM(qty) FROM items WHERE score IN (" + sparse32 + ")", []int32{pgDirectOIDInt8, pgDirectOIDInt8}, []int16{1}, nil},
		{"StrPK_ILikeContains", "SELECT label, qty FROM records WHERE label ILIKE '%0042%'", []int32{pgDirectOIDText, pgDirectOIDInt8}, []int16{0}, nil},
		{"StrPK_In8", "SELECT label, qty FROM records WHERE label IN ('Item-000000-Alpha','item-000001-beta','Item-000002-Alpha','item-000003-beta','Item-000004-Alpha','item-000005-beta','Item-000006-Alpha','item-000007-beta')", []int32{pgDirectOIDText, pgDirectOIDInt8}, []int16{0}, nil},
		{"KeysetTuple_Gt", "SELECT COUNT(*), SUM(qty) FROM items WHERE (tenant_id, qty) > ($1, $2)", []int32{pgDirectOIDInt8, pgDirectOIDInt8}, []int16{1}, []any{int64(7), int64(50)}},
	}
	dst := make([]byte, 0, 50_000*48)
	for _, tc := range cases {
		p := runtimePrepare(b, s, tc.sql)
		b.Run(tc.name+"/WriteMemoryDirectPGv3", func(b *testing.B) {
			if _, _, h, err := p.WriteMemoryDirectPGv3(ctx, dst[:0], tc.oids, tc.fmts, tc.args, nil); err != nil || !h {
				b.Fatalf("warmup: h=%v err=%v", h, err)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				var h bool
				var werr error
				dst, _, h, werr = p.WriteMemoryDirectPGv3(ctx, dst[:0], tc.oids, tc.fmts, tc.args, nil)
				if werr != nil || !h {
					b.Fatalf("exec: h=%v err=%v", h, werr)
				}
			}
		})
		p.Close()
	}
	b.Run("FilterWhereAgg/WriteMemoryDirectAgg", func(b *testing.B) {
		oids := []int32{pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8}
		fmts := []int16{1}
		p := runtimePrepare(b, s, "SELECT COUNT(*) FILTER (WHERE status = 'active'), SUM(qty) FILTER (WHERE status = 'active' AND qty >= 50), MAX(qty) FILTER (WHERE status = 'pending') FROM items")
		defer p.Close()
		tbl, _, _ := p.session.conn.temps.lookup("items")
		exec := p.session.conn.memory.fastExec()
		sel := p.statement.tree.Select
		if _, _, h, err := p.writeMemoryDirectAgg(ctx, dst[:0], 0, tbl, tbl.rows.columns, sel, oids, fmts, nil, exec); err != nil || !h {
			b.Fatalf("warmup: h=%v err=%v", h, err)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			var h bool
			var werr error
			dst, _, h, werr = p.writeMemoryDirectAgg(ctx, dst[:0], 0, tbl, tbl.rows.columns, sel, oids, fmts, nil, exec)
			if werr != nil || !h {
				b.Fatalf("exec: h=%v err=%v", h, werr)
			}
		}
	})
}

func TestMemoryDirectWave14UnGatedAndMultiKeyTopK(t *testing.T) {
	ctx := t.Context()
	s := NewMemorySession()
	defer func() { _ = s.Close() }()
	setupWave13Tables(t, s, 2048)

	// Add a table with heavy ties on priority to exercise TieBreak thoroughly.
	columnExec(t, s, `CREATE TABLE events (id BIGINT PRIMARY KEY, priority BIGINT NOT NULL, status TEXT NOT NULL, score BIGINT NOT NULL)`)
	const nEvents = 2048
	evIDs := make([]int64, nEvents)
	evPrio := make([]int64, nEvents)
	evStatus := make([]string, nEvents)
	evScore := make([]int64, nEvents)
	stPool := []string{"alpha", "beta", "gamma", "delta"}
	for i := range nEvents {
		evIDs[i] = int64(i)
		evPrio[i] = int64(i % 5) // heavy ties
		evStatus[i] = stPool[(i/5)%len(stPool)]
		evScore[i] = int64((i * 13) % 17)
	}
	bw, ok, err := s.BeginMemoryCopyBulk(ctx, "events", []string{"id", "priority", "status", "score"})
	if err != nil || !ok {
		t.Fatalf("BeginMemoryCopyBulk events: ok=%v err=%v", ok, err)
	}
	if err := bw.WriteBatch([]CopyColumnBatch{
		makeCopyIntBatch(evIDs), makeCopyIntBatch(evPrio), makeCopyBytesBatch(evStatus), makeCopyIntBatch(evScore),
	}, nEvents); err != nil {
		bw.Close()
		t.Fatalf("WriteBatch events: %v", err)
	}
	bw.Close()

	i8 := []int32{pgDirectOIDInt8}
	i8x2 := []int32{pgDirectOIDInt8, pgDirectOIDInt8}
	i8x3 := []int32{pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8}
	evOIDs := []int32{pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDText, pgDirectOIDInt8}
	binFmt := []int16{1}
	mixedFmt := []int16{1, 1, 0, 1}

	cases := []struct {
		name      string
		sql       string
		oids      []int32
		fmts      []int16
		args      []any
		wantBail  bool
		zeroAlloc bool
		unordered bool
	}{
		{"UnGated_FilterAgg", "SELECT COUNT(*) FILTER (WHERE status = 'active'), SUM(qty) FILTER (WHERE status = 'active' AND qty >= 50), MAX(qty) FILTER (WHERE status = 'pending') FROM items", i8x3, binFmt, nil, false, true, false},
		{"UnGated_GroupBy_FilterAgg", "SELECT tenant_id, COUNT(*) FILTER (WHERE status = 'active'), SUM(qty) FILTER (WHERE qty >= 50) FROM items GROUP BY tenant_id", i8x3, binFmt, nil, false, true, true},
		{"UnGated_SelectCase_Searched", "SELECT id, CASE WHEN status = 'active' AND qty > 20 THEN qty ELSE 0 END FROM items WHERE tenant_id < 4", i8x2, binFmt, nil, false, true, false},
		{"UnGated_SelectCase_Simple", "SELECT id, CASE tenant_id WHEN 1 THEN qty WHEN 2 THEN qty * 2 ELSE -1 END FROM items WHERE id < 200", i8x2, binFmt, nil, false, true, false},
		{"UnGated_SelectCase_ElseNull_Bail", "SELECT id, CASE WHEN status = 'active' THEN qty ELSE NULL END FROM items WHERE id < 20", i8x2, binFmt, nil, true, false, false},
		{"UnGated_SelectCase_NoElse_Bail", "SELECT id, CASE WHEN status = 'active' THEN qty END FROM items WHERE id < 20", i8x2, binFmt, nil, true, false, false},
		{"UnGated_SelectNull_Only", "SELECT NULL FROM items WHERE id < 10", i8, binFmt, nil, false, true, false},
		{"UnGated_SelectIdAndNull", "SELECT id, NULL FROM items WHERE id < 20", i8x2, binFmt, nil, false, true, false},
		{"TopK_MultiKey_HeavyTies_DescAsc", "SELECT id, priority, status, score FROM events ORDER BY priority DESC, id ASC LIMIT 25", evOIDs, mixedFmt, nil, false, true, false},
		{"TopK_MultiKey_3Key_DictTie", "SELECT id, priority, status, score FROM events ORDER BY priority DESC, status ASC, score DESC, id ASC LIMIT 40", evOIDs, mixedFmt, nil, false, true, false},
		{"TopK_MultiKey_AscDesc", "SELECT id, priority, status, score FROM events ORDER BY priority ASC, score DESC, id DESC LIMIT 20", evOIDs, mixedFmt, nil, false, true, false},
		{"TopK_MultiKey_TextPKTie", "SELECT label, qty FROM records ORDER BY tenant_id DESC, label ASC LIMIT 25", []int32{pgDirectOIDText, pgDirectOIDInt8}, []int16{0}, nil, false, true, false},
		{"TopK_MultiKey_Limit0", "SELECT id, priority, status, score FROM events ORDER BY priority DESC, id ASC LIMIT 0", evOIDs, mixedFmt, nil, false, true, false},
		{"TopK_MultiKey_Offset", "SELECT id, priority, status, score FROM events ORDER BY priority DESC, score DESC, id ASC LIMIT 15 OFFSET 10", evOIDs, mixedFmt, nil, false, true, false},
		{"TopK_MultiKey_OffsetPastEnd", "SELECT id, priority, status, score FROM events ORDER BY priority DESC, id ASC LIMIT 10 OFFSET 3000", evOIDs, mixedFmt, nil, true, false, false},
		{"TopK_MultiKey_OffsetAll", "SELECT id, priority, status, score FROM events ORDER BY priority DESC, id ASC LIMIT 10 OFFSET 500", evOIDs, mixedFmt, nil, false, true, false},
		{"TopK_MultiKey_OutputOrdinal", "SELECT id, priority, status, score FROM events ORDER BY 2 DESC, 4 ASC, 1 DESC LIMIT 20", evOIDs, mixedFmt, nil, false, true, false},
		{"TopK_MultiKey_NullsFirstLast", "SELECT id, priority, status, score FROM events ORDER BY priority DESC NULLS LAST, score ASC NULLS FIRST, id ASC LIMIT 20", evOIDs, mixedFmt, nil, false, true, false},
		{"TopK_MultiKey_Filtered", "SELECT id, priority, status, score FROM events WHERE status = 'alpha' AND score >= 5 ORDER BY priority DESC, score ASC, id DESC LIMIT 18", evOIDs, mixedFmt, nil, false, true, false},
		{"TopK_OrderByCoalesce", "SELECT id, qty, score FROM items ORDER BY COALESCE(NULLIF(qty, 0), score) DESC, id ASC LIMIT 16", i8x3, binFmt, nil, false, true, false},
		{"TopK_OrderByCase", "SELECT id, qty, score FROM items ORDER BY CASE WHEN status = 'active' THEN score ELSE qty END DESC, id ASC LIMIT 16", i8x3, binFmt, nil, false, true, false},
		{"TopK_Keyset_Paginated", "SELECT id, priority, score FROM events WHERE (priority, id) < ($1, $2) ORDER BY priority DESC, id DESC LIMIT 17", i8x3, binFmt, []any{int64(3), int64(1500)}, false, true, false},
	}

	buf := make([]byte, 0, 2048*64)
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p := runtimePrepare(t, s, tc.sql)
			defer p.Close()
			want, wantRows := encodeStandardQueryPGv3(t, p, tc.oids, tc.fmts, tc.args)
			got, gotRows, handled, err := p.WriteMemoryDirectPGv3(ctx, buf[:0], tc.oids, tc.fmts, tc.args, nil)
			if err != nil {
				t.Fatalf("WriteMemoryDirectPGv3 err: %v", err)
			}
			if tc.wantBail {
				if handled {
					t.Fatalf("expected handled=false for %s", tc.name)
				}
				return
			}
			if !handled || gotRows != wantRows {
				t.Fatalf("WriteMemoryDirectPGv3: handled=%v rows=%d/%d", handled, gotRows, wantRows)
			}
			if tc.unordered {
				gotSet := decodePGDirectRowsSet(t, got, len(tc.oids))
				wantSet := decodePGDirectRowsSet(t, want, len(tc.oids))
				if len(gotSet) != len(wantSet) {
					t.Fatalf("group row count mismatch: got %d want %d", len(gotSet), len(wantSet))
				}
				for k, v := range wantSet {
					if gotSet[k] != v {
						t.Fatalf("group row mismatch for %x: got %d want %d", k, gotSet[k], v)
					}
				}
			} else if !bytes.Equal(got, want) {
				t.Fatalf("wire mismatch for %s:\ngot  (%d): %x\nwant (%d): %x", tc.name, len(got), got[:min(len(got), 96)], len(want), want[:min(len(want), 96)])
			}
			buf = got
			if tc.zeroAlloc {
				assertWarmZeroAllocs(t, tc.name, func() {
					var h bool
					var werr error
					buf, _, h, werr = p.WriteMemoryDirectPGv3(ctx, buf[:0], tc.oids, tc.fmts, tc.args, nil)
					if werr != nil || !h {
						t.Fatalf("%s warm: h=%v err=%v", tc.name, h, werr)
					}
				})
			}
		})
	}
}

func setupDurableWave14DB(t testing.TB, n int) (*Database, *Session) {
	t.Helper()
	ctx := t.Context()
	db, err := Open(t.TempDir() + "/w14_topk.db")
	if err != nil {
		t.Fatal(err)
	}
	sess, err := db.NewSession(ctx)
	if err != nil {
		_ = db.Close()
		t.Fatal(err)
	}
	if _, err := sess.Exec(ctx, `CREATE TABLE records (
		id BIGINT PRIMARY KEY,
		priority BIGINT,
		score DOUBLE PRECISION,
		amount BIGINT,
		flag BOOLEAN,
		status TEXT
	) USING columnar`); err != nil {
		_ = sess.Close()
		_ = db.Close()
		t.Fatal(err)
	}
	if _, err := sess.Exec(ctx, `CREATE TABLE few_records (
		id BIGINT PRIMARY KEY,
		priority BIGINT,
		score DOUBLE PRECISION
	) USING columnar`); err != nil {
		_ = sess.Close()
		_ = db.Close()
		t.Fatal(err)
	}
	if _, err := sess.Exec(ctx, `CREATE TABLE all_null_records (
		id BIGINT PRIMARY KEY,
		priority BIGINT,
		score DOUBLE PRECISION
	) USING columnar`); err != nil {
		_ = sess.Close()
		_ = db.Close()
		t.Fatal(err)
	}
	statuses := []string{"active", "pending", "paused", "closed"}
	for start := 0; start < n; start += 128 {
		end := min(start+128, n)
		if err := sess.Begin(ctx, TxOptions{}); err != nil {
			t.Fatal(err)
		}
		for i := start; i < end; i++ {
			var prio, amt, flag, score, status any
			if i%4 != 0 {
				prio = int64(i % 5) // heavy ties + 25% NULL
			}
			if i%5 != 0 {
				score = float64((i%7)*10) + 0.5
			}
			if i%6 != 0 {
				amt = int64((i * 19) % 100)
			}
			if i%7 != 0 {
				flag = (i % 2) == 0
			}
			if i%8 != 0 {
				status = statuses[i%len(statuses)]
			}
			if _, err := sess.Exec(ctx, `INSERT INTO records VALUES (?, ?, ?, ?, ?, ?)`, int64(i), prio, score, amt, flag, status); err != nil {
				t.Fatal(err)
			}
		}
		if err := sess.Commit(ctx); err != nil {
			t.Fatal(err)
		}
	}
	if err := sess.Begin(ctx, TxOptions{}); err != nil {
		t.Fatal(err)
	}
	for i := range 32 {
		var prio, score any
		if i == 5 || i == 17 || i == 29 {
			prio = int64(i)
			score = float64(i) * 1.25
		}
		if _, err := sess.Exec(ctx, `INSERT INTO few_records VALUES (?, ?, ?)`, int64(i), prio, score); err != nil {
			t.Fatal(err)
		}
		if _, err := sess.Exec(ctx, `INSERT INTO all_null_records VALUES (?, NULL, NULL)`, int64(i)); err != nil {
			t.Fatal(err)
		}
	}
	if err := sess.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	return db, sess
}

func TestDurableColumnarWave14MultiKeyNullableTopK(t *testing.T) {
	ctx := t.Context()
	db, sess := setupDurableWave14DB(t, 512)
	defer db.Close()
	defer sess.Close()

	i8x2 := []int32{pgDirectOIDInt8, pgDirectOIDInt8}
	i8x3 := []int32{pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8}
	i8f8 := []int32{pgDirectOIDInt8, pgDirectOIDFloat8}
	recOIDs := []int32{pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDFloat8, pgDirectOIDInt8, pgDirectOIDBool, pgDirectOIDText}
	binFmt := []int16{1}
	recFmt := []int16{1, 1, 1, 1, 1, 0}

	cases := []struct {
		name      string
		sql       string
		oids      []int32
		fmts      []int16
		args      []any
		zeroAlloc bool
	}{
		{"I64_Asc_DefaultNullsLast", "SELECT id, priority, amount FROM records ORDER BY priority ASC, id ASC LIMIT 20", i8x3, binFmt, nil, true},
		{"I64_Desc_DefaultNullsFirst", "SELECT id, priority, amount FROM records ORDER BY priority DESC, id ASC LIMIT 20", i8x3, binFmt, nil, true},
		{"I64_Asc_NullsFirst", "SELECT id, priority, amount FROM records ORDER BY priority ASC NULLS FIRST, id ASC LIMIT 20", i8x3, binFmt, nil, true},
		{"I64_Desc_NullsLast", "SELECT id, priority, amount FROM records ORDER BY priority DESC NULLS LAST, id ASC LIMIT 20", i8x3, binFmt, nil, true},
		{"I64_HeavyTies_MultiKey_MixedNulls", "SELECT id, priority, score, amount, flag, status FROM records ORDER BY priority DESC NULLS LAST, status ASC NULLS FIRST, amount DESC NULLS LAST, id ASC LIMIT 40", recOIDs, recFmt, nil, true},
		{"I64_TieBreak_AllNull_Tie", "SELECT id, priority, status FROM records ORDER BY priority DESC NULLS FIRST, status ASC NULLS LAST, id ASC LIMIT 25", []int32{pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDText}, []int16{1, 1, 0}, nil, true},
		{"F64_Asc_DefaultNullsLast", "SELECT id, score FROM records ORDER BY score ASC, id ASC LIMIT 20", i8f8, binFmt, nil, true},
		{"F64_Desc_NullsLast", "SELECT id, score FROM records ORDER BY score DESC NULLS LAST, id DESC LIMIT 20", i8f8, binFmt, nil, true},
		{"F64_Desc_DefaultNullsFirst", "SELECT id, score FROM records ORDER BY score DESC, id ASC LIMIT 20", i8f8, binFmt, nil, true},
		{"Bool_Desc_NullsLast", "SELECT id, flag, amount FROM records ORDER BY flag DESC NULLS LAST, amount ASC NULLS FIRST, id ASC LIMIT 25", []int32{pgDirectOIDInt8, pgDirectOIDBool, pgDirectOIDInt8}, binFmt, nil, true},
		{"FewNonNull_Desc_NullsLast", "SELECT id, priority FROM few_records ORDER BY priority DESC NULLS LAST, id ASC LIMIT 10", i8x2, binFmt, nil, true},
		{"FewNonNull_Desc_NullsFirst", "SELECT id, priority FROM few_records ORDER BY priority DESC NULLS FIRST, id ASC LIMIT 10", i8x2, binFmt, nil, true},
		{"FewNonNull_Asc_NullsLast", "SELECT id, priority FROM few_records ORDER BY priority ASC NULLS LAST, id ASC LIMIT 10", i8x2, binFmt, nil, true},
		{"FewNonNull_F64_NullsLast", "SELECT id, score FROM few_records ORDER BY score DESC NULLS LAST, id ASC LIMIT 10", i8f8, binFmt, nil, true},
		{"AllNull_Asc_NullsLast", "SELECT id, priority FROM all_null_records ORDER BY priority ASC NULLS LAST, id DESC LIMIT 8", i8x2, binFmt, nil, true},
		{"AllNull_Desc_NullsFirst", "SELECT id, priority FROM all_null_records ORDER BY priority DESC NULLS FIRST, id ASC LIMIT 8", i8x2, binFmt, nil, true},
		{"AllNull_F64_NullsFirst", "SELECT id, score FROM all_null_records ORDER BY score DESC NULLS FIRST, id ASC LIMIT 8", i8f8, binFmt, nil, true},
		{"Limit0", "SELECT id, priority FROM records ORDER BY priority DESC, id ASC LIMIT 0", i8x2, binFmt, nil, true},
		{"Offset_IntoNulls", "SELECT id, priority FROM few_records ORDER BY priority DESC NULLS LAST, id ASC LIMIT 8 OFFSET 2", i8x2, binFmt, nil, true},
		{"Filtered_3VL_NullableMultiKey", "SELECT id, priority, amount FROM records WHERE status = 'active' AND score > 15.0 ORDER BY priority DESC NULLS LAST, amount ASC NULLS FIRST, id ASC LIMIT 16", i8x3, binFmt, nil, true},
		{"OrderBy_Coalesce", "SELECT id, priority, amount FROM records ORDER BY COALESCE(priority, amount) DESC NULLS LAST, id ASC LIMIT 20", i8x3, binFmt, nil, true},
		{"OrderBy_Coalesce_AllNullFallback", "SELECT id, priority FROM all_null_records ORDER BY COALESCE(priority, id) DESC, id ASC LIMIT 10", i8x2, binFmt, nil, true},
		{"OrderBy_Case_Nullable", "SELECT id, priority, amount FROM records ORDER BY CASE WHEN flag = TRUE THEN amount ELSE priority END DESC NULLS FIRST, id ASC LIMIT 20", i8x3, binFmt, nil, true},
		{"OrderBy_Case_ElseNull", "SELECT id, priority, amount FROM records ORDER BY CASE WHEN amount > 50 THEN priority ELSE NULL END DESC NULLS LAST, id ASC LIMIT 20", i8x3, binFmt, nil, true},
		{"Keyset_Pagination_MultiKey", "SELECT id, priority, amount FROM records WHERE (priority, id) < ($1, $2) ORDER BY priority DESC, id DESC LIMIT 17", i8x3, binFmt, []any{int64(3), int64(400)}, true},
		{"Keyset_Pagination_Asc", "SELECT id, priority, amount FROM records WHERE (priority, id) > ($1, $2) ORDER BY priority ASC, id ASC LIMIT 17", i8x3, binFmt, []any{int64(1), int64(100)}, true},
	}

	buf := make([]byte, 0, 512*64)
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p, err := sess.Prepare(ctx, tc.sql)
			if err != nil {
				t.Fatalf("Prepare: %v", err)
			}
			defer p.Close()
			want, wantRows := encodeStandardQueryPGv3(t, p, tc.oids, tc.fmts, tc.args)
			got, gotRows, handled, err := p.WriteDirectPGv3(ctx, buf[:0], tc.oids, tc.fmts, tc.args, nil)
			if err != nil || !handled || gotRows != wantRows {
				t.Fatalf("WriteDirectPGv3: handled=%v rows=%d/%d err=%v", handled, gotRows, wantRows, err)
			}
			if !bytes.Equal(got, want) {
				t.Fatalf("wire mismatch for %s:\ngot  (%d): %x\nwant (%d): %x", tc.name, len(got), got[:min(len(got), 128)], len(want), want[:min(len(want), 128)])
			}
			buf = got
			if tc.zeroAlloc {
				assertWarmZeroAllocs(t, tc.name, func() {
					var h bool
					var werr error
					buf, _, h, werr = p.WriteDirectPGv3(ctx, buf[:0], tc.oids, tc.fmts, tc.args, nil)
					if werr != nil || !h {
						t.Fatalf("%s warm: h=%v err=%v", tc.name, h, werr)
					}
				})
			}
		})
	}
}

func BenchmarkWave14MultiKeyTopK(b *testing.B) {
	ctx := b.Context()
	dst := make([]byte, 0, 50_000*64)

	b.Run("Memory", func(b *testing.B) {
		s := NewMemorySession()
		b.Cleanup(func() { _ = s.Close() })
		setupWave13Tables(b, s, 50_000)

		cases := []struct {
			name string
			sql  string
			oids []int32
			fmts []int16
			args []any
		}{
			{"UnGated_FilterAgg", "SELECT COUNT(*) FILTER (WHERE status = 'active'), SUM(qty) FILTER (WHERE status = 'active' AND qty >= 50), MAX(qty) FILTER (WHERE status = 'pending') FROM items", []int32{pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8}, []int16{1}, nil},
			{"UnGated_SelectCase", "SELECT id, CASE WHEN status = 'active' AND qty > 20 THEN qty ELSE 0 END FROM items WHERE tenant_id = 3", []int32{pgDirectOIDInt8, pgDirectOIDInt8}, []int16{1}, nil},
			{"MultiKeyTopK_Ties", "SELECT id, qty, score FROM items ORDER BY qty DESC, score ASC, id ASC LIMIT 32", []int32{pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8}, []int16{1}, nil},
			{"KeysetTopK", "SELECT id, qty, score FROM items WHERE (qty, id) < ($1, $2) ORDER BY qty DESC, id DESC LIMIT 32", []int32{pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8}, []int16{1}, []any{int64(80), int64(25000)}},
		}
		for _, tc := range cases {
			p := runtimePrepare(b, s, tc.sql)
			b.Run(tc.name, func(b *testing.B) {
				if _, _, h, err := p.WriteMemoryDirectPGv3(ctx, dst[:0], tc.oids, tc.fmts, tc.args, nil); err != nil || !h {
					b.Fatalf("warmup: h=%v err=%v", h, err)
				}
				b.ReportAllocs()
				b.ResetTimer()
				for range b.N {
					var h bool
					var werr error
					dst, _, h, werr = p.WriteMemoryDirectPGv3(ctx, dst[:0], tc.oids, tc.fmts, tc.args, nil)
					if werr != nil || !h {
						b.Fatalf("exec: h=%v err=%v", h, werr)
					}
				}
			})
			p.Close()
		}
	})

	b.Run("Durable", func(b *testing.B) {
		db, sess := setupDurableWave14DB(b, 20_000)
		defer db.Close()
		defer sess.Close()
		i8x3 := []int32{pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8}
		binFmt := []int16{1}
		cases := []struct {
			name string
			sql  string
			args []any
		}{
			{"MultiKeyTopK_Ties", "SELECT id, priority, amount FROM records ORDER BY priority DESC NULLS LAST, amount ASC NULLS FIRST, id ASC LIMIT 32", nil},
			{"NullableTopK_NullsFirst", "SELECT id, priority, amount FROM records ORDER BY priority DESC NULLS FIRST, id ASC LIMIT 32", nil},
			{"NullableTopK_NullsLast", "SELECT id, priority, amount FROM records ORDER BY priority DESC NULLS LAST, id ASC LIMIT 32", nil},
			{"OrderByCoalesce", "SELECT id, priority, amount FROM records ORDER BY COALESCE(priority, amount) DESC NULLS LAST, id ASC LIMIT 32", nil},
			{"OrderByCase", "SELECT id, priority, amount FROM records ORDER BY CASE WHEN flag = TRUE THEN amount ELSE priority END DESC NULLS LAST, id ASC LIMIT 32", nil},
			{"KeysetTopK", "SELECT id, priority, amount FROM records WHERE (priority, id) < ($1, $2) ORDER BY priority DESC, id DESC LIMIT 32", []any{int64(3), int64(10000)}},
		}
		for _, tc := range cases {
			p, err := sess.Prepare(ctx, tc.sql)
			if err != nil {
				b.Fatalf("Prepare %s: %v", tc.name, err)
			}
			b.Run(tc.name, func(b *testing.B) {
				if _, _, h, err := p.WriteDirectPGv3(ctx, dst[:0], i8x3, binFmt, tc.args, nil); err != nil || !h {
					b.Fatalf("warmup: h=%v err=%v", h, err)
				}
				b.ReportAllocs()
				b.ResetTimer()
				for range b.N {
					var h bool
					var werr error
					dst, _, h, werr = p.WriteDirectPGv3(ctx, dst[:0], i8x3, binFmt, tc.args, nil)
					if werr != nil || !h {
						b.Fatalf("exec: h=%v err=%v", h, werr)
					}
				}
			})
			p.Close()
		}
	})
}
