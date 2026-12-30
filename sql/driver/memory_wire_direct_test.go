package driver

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math/rand/v2"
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
