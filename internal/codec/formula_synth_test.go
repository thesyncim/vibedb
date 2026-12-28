package codec

import (
	"bytes"
	"compress/gzip"
	"encoding/binary"
	"fmt"
	"math/rand/v2"
	"testing"

	"github.com/pierrec/lz4/v4"
	"github.com/thesyncim/vibedb/internal/storeio"
)

func makeEnterpriseOrdersTable(rows int) ([]FormulaColumn, []TreeColumn, []string, int) {
	rng := rand.New(rand.NewPCG(2026, 77))
	names := []string{
		"order_id", "qty", "unit_price", "subtotal", "tax", "total", "discount", "loyalty_pts",
		"first_name", "last_name", "full_name",
		"username", "domain", "email",
		"host", "path", "url",
		"rand_token",
	}

	orderID := make([]int64, rows)
	qty := make([]int64, rows)
	unitPrice := make([]int64, rows)
	subtotal := make([]int64, rows)
	tax := make([]int64, rows)
	total := make([]int64, rows)
	discount := make([]int64, rows)
	loyaltyPts := make([]int64, rows)

	firstNames := [][]byte{[]byte("Alice"), []byte("Bob"), []byte("Carol"), []byte("David"), []byte("Elena"), []byte("Frank")}
	lastNames := [][]byte{[]byte("Smith"), []byte("Jones"), []byte("Brown"), []byte("Taylor"), []byte("Miller"), []byte("Clark")}
	domains := [][]byte{[]byte("example.org"), []byte("example.net"), []byte("sample.io")}
	hosts := [][]byte{[]byte("api.example.org"), []byte("cdn.example.net")}
	paths := [][]byte{[]byte("/v1/accounts"), []byte("/v1/entities"), []byte("/v1/memberships"), []byte("/v1/profiles")}

	first := make([][]byte, rows)
	last := make([][]byte, rows)
	full := make([][]byte, rows)
	user := make([][]byte, rows)
	dom := make([][]byte, rows)
	email := make([][]byte, rows)
	host := make([][]byte, rows)
	path := make([][]byte, rows)
	url := make([][]byte, rows)
	token := make([][]byte, rows)

	rawBytes := 0
	for i := range rows {
		orderID[i] = int64(1_000_000 + i)
		q := int64(1 + rng.IntN(20))
		p := int64(100 + rng.IntN(50_000))
		sub := q * p
		tx := (sub*8 + 50) / 100
		tot := sub + tx
		disc := sub - tot
		loy := 3*sub + 100 + int64(rng.IntN(5)-2) // noisy OLS

		qty[i] = q
		unitPrice[i] = p
		subtotal[i] = sub
		tax[i] = tx
		total[i] = tot
		discount[i] = disc
		loyaltyPts[i] = loy

		fn := firstNames[rng.IntN(len(firstNames))]
		ln := lastNames[rng.IntN(len(lastNames))]
		fl := make([]byte, 0, len(fn)+1+len(ln))
		fl = append(fl, fn...)
		fl = append(fl, ' ')
		fl = append(fl, ln...)
		first[i], last[i], full[i] = fn, ln, fl

		u := fmt.Appendf(nil, "acct%05d", i%4096)
		d := domains[rng.IntN(len(domains))]
		em := make([]byte, 0, len(u)+1+len(d))
		em = append(em, u...)
		em = append(em, '@')
		em = append(em, d...)
		if i%200 == 0 {
			// 0.5% exception email!
			em = []byte("override@special.example")
		}
		user[i], dom[i], email[i] = u, d, em

		h := hosts[rng.IntN(len(hosts))]
		pt := paths[rng.IntN(len(paths))]
		ur := make([]byte, 0, 8+len(h)+len(pt))
		ur = append(ur, "https://"...)
		ur = append(ur, h...)
		ur = append(ur, pt...)
		host[i], path[i], url[i] = h, pt, ur

		var tok [16]byte
		binary.LittleEndian.PutUint64(tok[0:8], rng.Uint64())
		binary.LittleEndian.PutUint64(tok[8:16], rng.Uint64())
		token[i] = tok[:]

		rawBytes += 8*8 + len(fn) + len(ln) + len(fl) + len(u) + len(d) + len(em) + len(h) + len(pt) + len(ur) + len(tok)
	}

	fCols := []FormulaColumn{
		{Kind: FormulaInt64, Ints: orderID},
		{Kind: FormulaInt64, Ints: qty},
		{Kind: FormulaInt64, Ints: unitPrice},
		{Kind: FormulaInt64, Ints: subtotal},
		{Kind: FormulaInt64, Ints: tax},
		{Kind: FormulaInt64, Ints: total},
		{Kind: FormulaInt64, Ints: discount},
		{Kind: FormulaInt64, Ints: loyaltyPts},
		{Kind: FormulaBytes, Bytes: first},
		{Kind: FormulaBytes, Bytes: last},
		{Kind: FormulaBytes, Bytes: full},
		{Kind: FormulaBytes, Bytes: user},
		{Kind: FormulaBytes, Bytes: dom},
		{Kind: FormulaBytes, Bytes: email},
		{Kind: FormulaBytes, Bytes: host},
		{Kind: FormulaBytes, Bytes: path},
		{Kind: FormulaBytes, Bytes: url},
		{Kind: FormulaBytes, Bytes: token},
	}
	tCols := []TreeColumn{
		{Kind: TreeInt64, Ints: orderID},
		{Kind: TreeInt64, Ints: qty},
		{Kind: TreeInt64, Ints: unitPrice},
		{Kind: TreeInt64, Ints: subtotal},
		{Kind: TreeInt64, Ints: tax},
		{Kind: TreeInt64, Ints: total},
		{Kind: TreeInt64, Ints: discount},
		{Kind: TreeInt64, Ints: loyaltyPts},
		{Kind: TreeBytes, Bytes: first},
		{Kind: TreeBytes, Bytes: last},
		{Kind: TreeBytes, Bytes: full},
		{Kind: TreeBytes, Bytes: user},
		{Kind: TreeBytes, Bytes: dom},
		{Kind: TreeBytes, Bytes: email},
		{Kind: TreeBytes, Bytes: host},
		{Kind: TreeBytes, Bytes: path},
		{Kind: TreeBytes, Bytes: url},
		{Kind: TreeBytes, Bytes: token},
	}
	return fCols, tCols, names, rawBytes
}

func frlFlattenRaw(cols []FormulaColumn) []byte {
	var buf bytes.Buffer
	for _, c := range cols {
		if c.Kind == FormulaInt64 {
			var b [8]byte
			for _, v := range c.Ints {
				binary.LittleEndian.PutUint64(b[:], uint64(v))
				buf.Write(b[:])
			}
		} else {
			for _, s := range c.Bytes {
				buf.Write(s)
			}
		}
	}
	return buf.Bytes()
}

func TestFRL1SynthesisParityAndFailClosed(t *testing.T) {
	const rows = 4096
	fCols, _, names, rawBytes := makeEnterpriseOrdersTable(rows)
	var sc FormulaScratch
	frame, metas, err := EncodeFormulaInto(nil, fCols, &sc)
	if err != nil {
		t.Fatalf("EncodeFormulaInto: %v", err)
	}
	for i, m := range metas {
		t.Logf("  col=%-11s op=%-16s parent=(%2d,%2d) bytes=%6d", names[i], m.Op, m.ColA, m.ColB, m.Bytes)
	}
	t.Logf("FRL1 (%d rows): raw=%d B -> FRL1=%d B (%.2fx)", rows, rawBytes, len(frame), float64(rawBytes)/float64(len(frame)))

	// Verify exact formula discovery on derived enterprise columns.
	if metas[3].Op != OpIntMul || metas[3].Bytes != 0 {
		t.Fatalf("subtotal expected exact A*B (0 B), got %+v", metas[3])
	}
	if metas[4].Op != OpIntRational || metas[4].Bytes != 0 {
		t.Fatalf("tax expected exact rational (0 B), got %+v", metas[4])
	}
	if metas[5].Op != OpIntAdd || metas[5].Bytes != 0 {
		t.Fatalf("total expected exact A+B (0 B), got %+v", metas[5])
	}
	if metas[6].Op != OpIntSub || metas[6].Bytes != 0 {
		t.Fatalf("discount expected exact A-B (0 B), got %+v", metas[6])
	}
	if metas[10].Op != OpStrConcat || metas[10].Bytes > 64 {
		t.Fatalf("full_name expected exact str_concat, got %+v", metas[10])
	}
	if metas[13].Op != OpStrConcat {
		t.Fatalf("email expected str_concat with exceptions, got %+v", metas[13])
	}
	if metas[16].Op != OpStrConcat || metas[16].Bytes > 64 {
		t.Fatalf("url expected exact str_concat, got %+v", metas[16])
	}

	// Open and verify every cell of every column!
	view, err := OpenFormulaFrame(frame)
	if err != nil {
		t.Fatalf("OpenFormulaFrame: %v", err)
	}
	var intBuf []int64
	var strBuf []byte
	for ci, c := range fCols {
		if c.Kind == FormulaInt64 {
			intBuf, err = view.DecodeInt64ColumnInto(intBuf[:0], ci, &sc)
			if err != nil {
				t.Fatalf("decode int col %s: %v", names[ci], err)
			}
			for r, want := range c.Ints {
				if intBuf[r] != want {
					t.Fatalf("col=%s row=%d got=%d want=%d", names[ci], r, intBuf[r], want)
				}
			}
			if metas[ci].Bytes == 0 {
				v, ok := view.DecodeInt64At(ci, 17)
				if !ok || v != c.Ints[17] {
					t.Fatalf("DecodeInt64At(%s, 17) = (%d,%v) want %d", names[ci], v, ok, c.Ints[17])
				}
			}
		} else {
			for r, want := range c.Bytes {
				strBuf, err = view.DecodeBytesAtInto(strBuf[:0], ci, r, &sc)
				if err != nil || !bytes.Equal(strBuf, want) {
					t.Fatalf("col=%s op=%s row=%d got=%q err=%v want=%q", names[ci], metas[ci].Op, r, strBuf, err, want)
				}
			}
		}
	}

	// Fail-closed corruption checks.
	for _, cut := range []int{0, 4, frlHeaderLen, len(frame) - 1} {
		if _, err := OpenFormulaFrame(frame[:cut]); err == nil {
			t.Fatalf("trunc %d unexpectedly accepted", cut)
		}
	}
	for _, pos := range []int{0, 4, 5, 22, frlHeaderLen + 2, len(frame) - 1} {
		bad := bytes.Clone(frame)
		bad[pos] ^= 0x20
		if _, err := OpenFormulaFrame(bad); err == nil {
			t.Fatalf("flip pos=%d unexpectedly accepted", pos)
		}
	}
	if _, err := OpenFormulaFrame(append(bytes.Clone(frame), 0)); err == nil {
		t.Fatal("trailing byte unexpectedly accepted")
	}
	// Crafted DAG cycle (col 0 referencing col 1) with valid CRCs must fail closed.
	badDAG := bytes.Clone(frame)
	badDAG[frlHeaderLen+2] = 1 // col 0 colA = 1 (>= 0)
	bodyEnd := len(badDAG) - frameCRCLen
	binary.LittleEndian.PutUint32(badDAG[bodyEnd:], storeio.PageChecksum(badDAG[frlHeaderLen:bodyEnd]))
	if _, err := OpenFormulaFrame(badDAG); err == nil {
		t.Fatal("DAG cycle unexpectedly accepted")
	}
	// Crafted unknown opcode with valid CRCs must fail closed.
	badOp := bytes.Clone(frame)
	badOp[frlHeaderLen+1] = 0x7F
	binary.LittleEndian.PutUint32(badOp[bodyEnd:], storeio.PageChecksum(badOp[frlHeaderLen:bodyEnd]))
	if _, err := OpenFormulaFrame(badOp); err == nil {
		t.Fatal("unknown opcode unexpectedly accepted")
	}
	// Crafted rational den=0 with valid CRCs must fail closed.
	badDen := bytes.Clone(frame)
	dirOff := frlHeaderLen + 4*frlDirLen // tax (OpIntRational)
	binary.LittleEndian.PutUint32(badDen[dirOff+20:dirOff+24], 0)
	binary.LittleEndian.PutUint32(badDen[bodyEnd:], storeio.PageChecksum(badDen[frlHeaderLen:bodyEnd]))
	if _, err := OpenFormulaFrame(badDen); err == nil {
		t.Fatal("rational den=0 unexpectedly accepted")
	}

	// Zero-alloc warm decode gate (exact formula + OLS residual + string concat).
	intBuf, _ = view.DecodeInt64ColumnInto(intBuf[:0], 7, &sc)
	strBuf, _ = view.DecodeBytesAtInto(strBuf[:0], 13, 200, &sc)
	strBuf, _ = view.DecodeBytesAtInto(strBuf[:0], 16, 100, &sc)
	if a := testing.AllocsPerRun(50, func() {
		_, ok := view.DecodeInt64At(5, 100)
		if !ok {
			panic("bad point int")
		}
	}); a != 0 {
		t.Fatalf("DecodeInt64At: got %.2f allocs/run, want 0", a)
	}
	if a := testing.AllocsPerRun(50, func() {
		intBuf, err = view.DecodeInt64ColumnInto(intBuf[:0], 7, &sc)
		if err != nil {
			panic(err)
		}
	}); a != 0 {
		t.Fatalf("DecodeInt64ColumnInto(OLS): got %.2f allocs/run, want 0", a)
	}
	if a := testing.AllocsPerRun(50, func() {
		strBuf, err = view.DecodeBytesAtInto(strBuf[:0], 13, 200, &sc)
		if err != nil {
			panic(err)
		}
	}); a != 0 {
		t.Fatalf("DecodeBytesAtInto(email_exc): got %.2f allocs/run, want 0", a)
	}
	if a := testing.AllocsPerRun(50, func() {
		strBuf, err = view.DecodeBytesAtInto(strBuf[:0], 16, 100, &sc)
		if err != nil {
			panic(err)
		}
	}); a != 0 {
		t.Fatalf("DecodeBytesAtInto(url): got %.2f allocs/run, want 0", a)
	}
}

func TestFRL1NegativeOLSAndNestedConcatAndMDLGuard(t *testing.T) {
	const rows = 512
	rng := rand.New(rand.NewPCG(99, 123))

	// Negative OLS intercept (-750) + signed residuals.
	x := make([]int64, rows)
	y := make([]int64, rows)
	a := make([][]byte, rows)
	b := make([][]byte, rows)
	ab := make([][]byte, rows)
	abc := make([][]byte, rows)
	for i := range rows {
		x[i] = int64(100 + rng.IntN(500))
		y[i] = 4*x[i] - 750 + int64(rng.IntN(3)-1)
		a[i] = fmt.Appendf(nil, "a%03d", i%128)
		b[i] = fmt.Appendf(nil, "b%03d", i%64)
		ab[i] = fmt.Appendf(nil, "%s:%s", a[i], b[i])
		abc[i] = fmt.Appendf(nil, "[%s]", ab[i])
	}
	cols := []FormulaColumn{
		{Kind: FormulaInt64, Ints: x},
		{Kind: FormulaInt64, Ints: y},
		{Kind: FormulaBytes, Bytes: a},
		{Kind: FormulaBytes, Bytes: b},
		{Kind: FormulaBytes, Bytes: ab},
		{Kind: FormulaBytes, Bytes: abc},
	}
	var sc FormulaScratch
	frame, metas, err := EncodeFormulaInto(nil, cols, &sc)
	if err != nil {
		t.Fatal(err)
	}
	if metas[1].Op != OpIntOLS || metas[1].ParamB >= 0 {
		t.Fatalf("expected negative-intercept OLS, got %+v", metas[1])
	}
	if metas[4].Op != OpStrConcat || metas[5].Op != OpStrConcat {
		t.Fatalf("expected nested str_concat, got %+v / %+v", metas[4], metas[5])
	}
	view, err := OpenFormulaFrame(frame)
	if err != nil {
		t.Fatal(err)
	}
	ys, err := view.DecodeInt64ColumnInto(nil, 1, &sc)
	if err != nil {
		t.Fatal(err)
	}
	var sbuf []byte
	for i := range rows {
		if ys[i] != y[i] {
			t.Fatalf("ols row %d got %d want %d", i, ys[i], y[i])
		}
		sbuf, err = view.DecodeBytesAtInto(sbuf[:0], 5, i, &sc)
		if err != nil || !bytes.Equal(sbuf, abc[i]) {
			t.Fatalf("nested concat row %d got %q err %v want %q", i, sbuf, err, abc[i])
		}
	}

	// Independent crypto-like random columns must NEVER expand past raw + header/dir/CRC.
	r1 := make([]int64, rows)
	r2 := make([]int64, rows)
	r3 := make([]int64, rows)
	for i := range rows {
		r1[i] = int64(rng.Uint64())
		r2[i] = int64(rng.Uint64())
		r3[i] = int64(rng.Uint64())
	}
	rCols := []FormulaColumn{
		{Kind: FormulaInt64, Ints: r1},
		{Kind: FormulaInt64, Ints: r2},
		{Kind: FormulaInt64, Ints: r3},
	}
	rFrame, rMetas, err := EncodeFormulaInto(nil, rCols, &sc)
	if err != nil {
		t.Fatal(err)
	}
	maxExpected := 3*rows*8 + frlHeaderLen + 3*frlDirLen + frameCRCLen
	if len(rFrame) > maxExpected {
		t.Fatalf("MDL guard violated: got %d > %d", len(rFrame), maxExpected)
	}
	for i, m := range rMetas {
		if m.Op != OpIntRaw {
			t.Fatalf("random col %d expected OpIntRaw, got %s", i, m.Op)
		}
	}
}

func BenchmarkFRL1VsCTR1GzipLZ4_64k(b *testing.B) {
	const rows = 65_536
	fCols, tCols, _, rawBytes := makeEnterpriseOrdersTable(rows)
	flatRaw := frlFlattenRaw(fCols)

	var lz4Comp lz4.Compressor
	lz4Buf := make([]byte, lz4.CompressBlockBound(len(flatRaw)))
	lz4N, _ := lz4Comp.CompressBlock(flatRaw, lz4Buf)

	var gzBuf bytes.Buffer
	gw := gzip.NewWriter(&gzBuf)
	_, _ = gw.Write(flatRaw)
	_ = gw.Close()

	ctrFrame, _, err := EncodeTreeInto(nil, tCols)
	if err != nil {
		b.Fatal(err)
	}
	var sc FormulaScratch
	frlFrame, _, err := EncodeFormulaInto(nil, fCols, &sc)
	if err != nil {
		b.Fatal(err)
	}
	b.Logf("65,536 rows enterprise Orders/Users/Sessions (%d B raw):", rawBytes)
	b.Logf("  Raw  : %7d B (1.00x)", rawBytes)
	b.Logf("  LZ4  : %7d B (%.2fx)", lz4N, float64(rawBytes)/float64(lz4N))
	b.Logf("  gzip : %7d B (%.2fx)", gzBuf.Len(), float64(rawBytes)/float64(gzBuf.Len()))
	b.Logf("  CTR1 : %7d B (%.2fx)", len(ctrFrame), float64(rawBytes)/float64(len(ctrFrame)))
	b.Logf("  FRL1 : %7d B (%.2fx)", len(frlFrame), float64(rawBytes)/float64(len(frlFrame)))

	view, err := OpenFormulaFrame(frlFrame)
	if err != nil {
		b.Fatal(err)
	}
	var intBuf []int64
	var strBuf []byte

	b.Run("PointDecode_Int64_total", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			_, _ = view.DecodeInt64At(5, 1024)
		}
	})
	b.Run("PointDecode_Str_url", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			strBuf, _ = view.DecodeBytesAtInto(strBuf[:0], 16, 1024, &sc)
		}
	})
	b.Run("BatchDecode_Int64_OLS_64k", func(b *testing.B) {
		b.SetBytes(rows * 8)
		b.ReportAllocs()
		for range b.N {
			intBuf, _ = view.DecodeInt64ColumnInto(intBuf[:0], 7, &sc)
		}
	})
	urlRawBytes := int64(0)
	for _, u := range fCols[16].Bytes {
		urlRawBytes += int64(len(u))
	}
	b.Run("BatchDecode_Str_url_64k", func(b *testing.B) {
		b.SetBytes(urlRawBytes)
		b.ReportAllocs()
		for range b.N {
			for r := range rows {
				strBuf, _ = view.DecodeBytesAtInto(strBuf[:0], 16, r, &sc)
			}
		}
	})
}

func TestFormulaDictionaryZeroAllocAndWireOrder(t *testing.T) {
	// First-seen entries are "ab", "", "c". Empty and nil share code 1.
	vals := [][]byte{[]byte("ab"), {}, []byte("c"), nil, []byte("ab"), []byte("c")}
	want := []byte{
		3, 0, 0, 0, 2, 0, 0, 0,
		0, 0, 0, 0, 2, 0, 0, 0, 2, 0, 0, 0, 3, 0, 0, 0,
		'a', 'b', 'c', 0x64, 0x08,
	}
	var sc FormulaScratch
	if tryEncodeStrDict(vals, len(vals), len(want), &sc) {
		t.Fatal("dictionary must be strictly smaller than the current best")
	}
	if allocs := testing.AllocsPerRun(100, func() {
		if !tryEncodeStrDict(vals, len(vals), len(want)+1, &sc) || !bytes.Equal(sc.trialBuf, want) {
			t.Fatalf("got %x, want %x", sc.trialBuf, want)
		}
	}); allocs != 0 {
		t.Fatalf("warm dictionary allocated %g times per run", allocs)
	}

	// At capacity, duplicates still fit but another distinct value must lose.
	full := make([][]byte, frlMaxDictStr+1)
	for i := range full {
		full[i] = binary.LittleEndian.AppendUint32(nil, uint32(i))
	}
	if tryEncodeStrDict(full, len(full), 1<<20, &sc) {
		t.Fatal("accepted oversized dictionary")
	}
	full[frlMaxDictStr] = full[0]
	if !tryEncodeStrDict(full, len(full), 1<<20, &sc) {
		t.Fatal("rejected duplicate at dictionary limit")
	}
	if !tryEncodeStrDict(vals, len(vals), len(want)+1, &sc) || !bytes.Equal(sc.trialBuf, want) {
		t.Fatal("dictionary retained entries across scratch reuse")
	}
}
