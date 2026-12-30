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
		if allocs := testing.AllocsPerRun(50, func() {
			var err error
			warmBuf, _, _, err = p.WriteMemoryDirectPGv3(ctx, warmBuf[:0], oids, fmts, nil, nil)
			if err != nil {
				t.Fatal(err)
			}
		}); allocs != 0 {
			t.Fatalf("GroupByRadix warm allocs=%v, want 0", allocs)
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
		allocs := testing.AllocsPerRun(10, func() {
			var ok bool
			dst, _, ok, err = p.WriteMemoryDirectPGv3(ctx, dst[:0], tc.oids, nil, nil, nil)
			if err != nil || !ok {
				t.Fatalf("%s: ok=%v err=%v", tc.name, ok, err)
			}
		})
		_ = p.Close()
		if allocs != 0 {
			t.Fatalf("%s warm allocs/op = %v, want 0", tc.name, allocs)
		}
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

	// Fail-closed: IN/NOT IN with NULL must bypass fast path cleanly.
	for _, sql := range []string{
		"SELECT COUNT(*) FROM ex WHERE grp IN (1, NULL)",
		"SELECT COUNT(*) FROM ex WHERE grp NOT IN (1, NULL)",
	} {
		p := runtimePrepare(t, s, sql)
		_, _, handled, err := p.WriteMemoryDirectPGv3(ctx, nil, i8, nil, nil, nil)
		_ = p.Close()
		if err != nil || handled {
			t.Fatalf("expected fail-closed for %q, got handled=%v err=%v", sql, handled, err)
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
		allocs := testing.AllocsPerRun(20, func() {
			var ok bool
			var err error
			dst, _, ok, err = p.WriteMemoryDirectPGv3(ctx, dst[:0], tc.oids, nil, nil, nil)
			if err != nil || !ok {
				t.Fatalf("%s: ok=%v err=%v", tc.name, ok, err)
			}
		})
		_ = p.Close()
		if allocs != 0 {
			t.Fatalf("%s warm allocs/op = %v, want 0", tc.name, allocs)
		}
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
			if tc.zeroAlloc {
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
			runtime.GC()
			allocs := testing.AllocsPerRun(50, eval)
			if allocs != 0 {
				runtime.GC()
				allocs = testing.AllocsPerRun(50, eval)
			}
			if allocs != 0 {
				t.Fatalf("%s warm allocs = %.2f, want 0", tc.name, allocs)
			}
		})
	}
}
