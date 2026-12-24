package codec

import (
	"bytes"
	"fmt"
	"math/rand/v2"
	"os"
	"slices"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/internal/storeio"
)

func TestShredNoUnsafeNoGoroutines(t *testing.T) {
	for _, fn := range []string{"shred.go", "shred_pred.go"} {
		data, err := os.ReadFile(fn)
		if err != nil {
			t.Fatal(err)
		}
		src := string(data)
		if strings.Contains(src, `"unsafe"`) {
			t.Fatalf("%s must not import unsafe", fn)
		}
		if strings.Contains(src, "go func") {
			t.Fatalf("%s must not spawn goroutines", fn)
		}
	}
}

func makeAPIPathRows(n int) [][]byte {
	rows := make([][]byte, n)
	for i := range n {
		switch i & 3 {
		case 0:
			rows[i] = []byte(fmt.Sprintf("/api/v2/accounts/%d/orders/%d", 1000+(i%5000), 100000+i))
		case 1:
			rows[i] = []byte(fmt.Sprintf("/api/v2/accounts/%d/invoices/%d", 1000+(i%5000), 50000+i))
		case 2:
			rows[i] = []byte(fmt.Sprintf("/api/v2/tenants/%d/members/%d", 10+(i%128), 200000+i))
		default:
			rows[i] = []byte(fmt.Sprintf("/api/v2/health/check/%d", i%64))
		}
	}
	return rows
}

func makeLogRows(n int) [][]byte {
	rows := make([][]byte, n)
	for i := range n {
		lvl := "INFO"
		if i%100 == 0 {
			lvl = "ERROR"
		}
		rows[i] = []byte(fmt.Sprintf("ts=%d level=%s svc=auth req_id=%d latency_ms=%d", 1700000000+i, lvl, 1000+i, i%250))
	}
	return rows
}

func makeUUIDRows(n int) [][]byte {
	rng := rand.New(rand.NewPCG(42, 99))
	rows := make([][]byte, n)
	for i := range n {
		rows[i] = []byte(fmt.Sprintf("%08x-%04x-4%03x-%04x-%012x",
			rng.Uint32(), rng.Uint32()&0xffff, rng.Uint32()&0xfff, (rng.Uint32()&0x3fff)|0x8000, rng.Uint64()&0xffffffffffff))
	}
	return rows
}

func makeMixedRows(n int) [][]byte {
	rows := make([][]byte, n)
	for i := range n {
		switch i % 7 {
		case 0:
			rows[i] = []byte(fmt.Sprintf("/api/v2/accounts/%d/orders/%d", i, i*3))
		case 1:
			rows[i] = []byte("")
		case 2:
			rows[i] = []byte("007") // leading-zero must roundtrip bit-exact
		case 3:
			rows[i] = []byte(fmt.Sprintf("deadbeef%x", i)) // variable-length lowercase hex
		case 4:
			rows[i] = []byte("FREE FORM PROSE with café and 日本語")
		case 5:
			rows[i] = []byte("18446744073709551615") // MaxUint64
		default:
			rows[i] = []byte(fmt.Sprintf("hex=%x/end", 0xabc0+i))
		}
	}
	return rows
}

func verifyRoundtrip(t *testing.T, name string, rows [][]byte) *ShredFrame {
	t.Helper()
	framed := MarshalShredInto(nil, rows)
	var rawSize uint64 = shredHdrLen + shredCRCLen + uint64(len(rows)+1)*4
	for _, r := range rows {
		rawSize += uint64(len(r))
	}
	// Strict MDL gate: never worse than raw baseline frame size.
	if uint64(len(framed)) > rawSize {
		t.Fatalf("%s: MDL violation framed=%d > raw=%d", name, len(framed), rawSize)
	}
	f, err := OpenShredFrame(framed)
	if err != nil {
		t.Fatalf("%s: OpenShredFrame failed: %v", name, err)
	}
	if f.RowCount() != len(rows) {
		t.Fatalf("%s: rowCount=%d want=%d", name, f.RowCount(), len(rows))
	}
	var buf []byte
	for i, want := range rows {
		got, err := f.DecodeAtInto(buf, i)
		if err != nil {
			t.Fatalf("%s: DecodeAtInto(%d): %v", name, i, err)
		}
		buf = got
		if !bytes.Equal(got, want) {
			t.Fatalf("%s: row %d mismatch got=%q want=%q", name, i, got, want)
		}
	}
	return f
}

func TestShredRoundtripAllDistributions(t *testing.T) {
	fAPI := verifyRoundtrip(t, "api_paths", makeAPIPathRows(4096))
	if !fAPI.IsShredded() {
		t.Fatal("expected api_paths to be grammar-shredded")
	}
	fLog := verifyRoundtrip(t, "logs", makeLogRows(4096))
	if !fLog.IsShredded() {
		t.Fatal("expected logs to be grammar-shredded")
	}
	verifyRoundtrip(t, "uuids", makeUUIDRows(1024))
	prose := make([][]byte, 256)
	rng := rand.New(rand.NewPCG(7, 13))
	for i := range prose {
		b := make([]byte, 32)
		for j := range b {
			b[j] = byte(33 + rng.IntN(90))
		}
		prose[i] = b
	}
	fProse := verifyRoundtrip(t, "random_prose", prose)
	if fProse.IsShredded() {
		t.Fatal("expected random_prose to gracefully fall back via MDL gate")
	}
	verifyRoundtrip(t, "mixed", makeMixedRows(2048))
	verifyRoundtrip(t, "empty", nil)
	verifyRoundtrip(t, "empty_strings", [][]byte{{}, {}, {}})
}

func TestShredFailClosedCorruption(t *testing.T) {
	framed := MarshalShredInto(nil, makeAPIPathRows(256))
	// Header bit-flip.
	badHdr := append([]byte(nil), framed...)
	badHdr[10] ^= 0x01
	if _, err := OpenShredFrame(badHdr); err == nil {
		t.Fatal("expected error for header bit flip")
	}
	// Body bit-flip.
	badBody := append([]byte(nil), framed...)
	badBody[shredHdrLen+5] ^= 0x80
	if _, err := OpenShredFrame(badBody); err == nil {
		t.Fatal("expected error for body bit flip")
	}
	// Truncation.
	if _, err := OpenShredFrame(framed[:len(framed)-1]); err == nil {
		t.Fatal("expected error for truncated frame")
	}
	// Out-of-range row decode.
	f, err := OpenShredFrame(framed)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.DecodeAtInto(nil, -1); err == nil {
		t.Fatal("expected error for negative row")
	}
	if _, err := f.DecodeAtInto(nil, f.RowCount()); err == nil {
		t.Fatal("expected error for row == RowCount")
	}
}

func TestShredPredicateOracle(t *testing.T) {
	rows := makeAPIPathRows(2048)
	rows = append(rows, []byte("unmatched_prose_row"), []byte(""))
	f := verifyRoundtrip(t, "pred_oracle", rows)

	prefixes := []string{"", "/api/v2/accounts/", "/api/v2/invoices/", "/api/v2/accounts/1005/", "/missing/"}
	var dst []uint32
	var rowBuf []byte
	for _, pfx := range prefixes {
		pred := f.CompilePrefix([]byte(pfx))
		got, err := f.EvalPrefixInto(dst, pred, &rowBuf)
		if err != nil {
			t.Fatal(err)
		}
		dst = got
		var want []uint32
		for i, r := range rows {
			if bytes.HasPrefix(r, []byte(pfx)) {
				want = append(want, uint32(i))
			}
		}
		if !slices.Equal(got, want) {
			t.Fatalf("prefix %q mismatch: got len=%d want len=%d", pfx, len(got), len(want))
		}
	}
	// Verify {Never, Always} pruning actually triggers on template predicates.
	never, always, _ := f.CompilePrefix([]byte("/api/v2/accounts/")).StateStats()
	if always < 1 || never < 2 {
		t.Fatalf("expected Always>=1 and Never>=2 for /api/v2/accounts/, got never=%d always=%d", never, always)
	}
	if n, a, m := f.CompileLike("%/orders/%").StateStats(); a != 1 || n < 3 || m != 0 {
		t.Fatalf("expected %%/orders/%% -> (never>=3, always=1, maybe=0), got (%d, %d, %d)", n, a, m)
	}

	likes := []string{
		"", "%", "%%",
		"/api/v2/accounts/%",
		"%/orders/%",
		"%/invoices/%",
		"%/health/check/0",
		"/api/v2/accounts/100_/orders/%",
		"%/nonexistent/%",
		`trailing\`,
		"%prose%",
	}
	for _, pat := range likes {
		pred := f.CompileLike(pat)
		got, err := f.EvalLikeInto(dst, pred, &rowBuf)
		if err != nil {
			t.Fatal(err)
		}
		dst = got
		var want []uint32
		for i, r := range rows {
			if shredLikeMatch(pat, r) {
				want = append(want, uint32(i))
			}
		}
		if !slices.Equal(got, want) {
			t.Fatalf("LIKE %q mismatch: got len=%d want len=%d", pat, len(got), len(want))
		}
	}
}

func TestShredZeroAllocsWarm(t *testing.T) {
	rows := makeAPIPathRows(4096)
	framed := MarshalShredInto(nil, rows)
	f, err := OpenShredFrame(framed)
	if err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, 0, 128)
	if allocs := testing.AllocsPerRun(200, func() {
		buf, _ = f.DecodeAtInto(buf, 1234)
	}); allocs != 0 {
		t.Fatalf("DecodeAtInto warm allocs=%.2f, want 0.00", allocs)
	}

	pred := f.CompileLike("%/orders/%")
	matches := make([]uint32, 0, len(rows))
	matches, _ = f.EvalLikeInto(matches, pred, &buf)
	if allocs := testing.AllocsPerRun(50, func() {
		matches, _ = f.EvalLikeInto(matches, pred, &buf)
	}); allocs != 0 {
		t.Fatalf("EvalLikeInto warm allocs=%.2f, want 0.00", allocs)
	}
}

func TestOpenShredFrameIntoZeroAllocs(t *testing.T) {
	rows := makeAPIPathRows(256)
	framed := MarshalShredInto(nil, rows)
	var sf ShredFrame
	var buf []byte
	if err := OpenShredFrameInto(&sf, framed); err != nil {
		t.Fatalf("OpenShredFrameInto: %v", err)
	}
	if allocs := testing.AllocsPerRun(50, func() {
		if err := OpenShredFrameInto(&sf, framed); err != nil {
			t.Fatal(err)
		}
		var err error
		buf, err = sf.DecodeAtInto(buf[:0], 7)
		if err != nil {
			t.Fatal(err)
		}
	}); allocs != 0 {
		t.Fatalf("OpenShredFrameInto+DecodeAtInto warm allocs=%.2f, want 0.00", allocs)
	}
	if openAllocs := testing.AllocsPerRun(50, func() {
		of, err := OpenShredFrame(framed)
		if err != nil || of.RowCount() != len(rows) {
			t.Fatal(err)
		}
	}); openAllocs > 2 {
		t.Fatalf("OpenShredFrame warm allocs=%.2f, want <= 2.00 (inline arrays)", openAllocs)
	}
}

var shredBenchSink uint64

func BenchmarkShredVsRawAndFSST(b *testing.B) {
	const n = 65536
	for _, ds := range []struct {
		name string
		rows [][]byte
	}{
		{"APIPaths", makeAPIPathRows(n)},
		{"Logs", makeLogRows(n)},
	} {
		rawBytes := 0
		for _, r := range ds.rows {
			rawBytes += len(r)
		}
		shredFramed := MarshalShredInto(nil, ds.rows)
		f, err := OpenShredFrame(shredFramed)
		if err != nil {
			b.Fatal(err)
		}
		var sc storeio.StructuralScratch
		fsstFramed, fsstKind := storeio.EncodeStructuralStringsInto(nil, ds.rows, &sc)

		b.Run(ds.name+"/Ratios", func(b *testing.B) {
			b.ReportMetric(float64(rawBytes)/float64(n), "raw_B/row")
			b.ReportMetric(float64(len(fsstFramed))/float64(n), "fsst_B/row")
			b.ReportMetric(float64(len(shredFramed))/float64(n), "shred_B/row")
			b.ReportMetric(float64(rawBytes)/float64(len(shredFramed)), "vs_raw_x")
			b.ReportMetric(float64(len(fsstFramed))/float64(len(shredFramed)), "vs_fsst_x")
			b.Logf("%s: raw=%.2f B/row, storeio(%v)=%.2f B/row, shred=%.2f B/row (%.2fx vs raw, %.2fx vs fsst)",
				ds.name, float64(rawBytes)/float64(n), fsstKind, float64(len(fsstFramed))/float64(n),
				float64(len(shredFramed))/float64(n),
				float64(rawBytes)/float64(len(shredFramed)), float64(len(fsstFramed))/float64(len(shredFramed)))
			for range b.N {
				shredBenchSink += uint64(len(shredFramed))
			}
		})
		b.Run(ds.name+"/DecodeAtInto", func(b *testing.B) {
			buf := make([]byte, 0, 128)
			b.SetBytes(int64(rawBytes / n))
			b.ReportAllocs()
			for i := range b.N {
				buf, _ = f.DecodeAtInto(buf, i&(n-1))
				shredBenchSink += uint64(len(buf))
			}
		})
		b.Run(ds.name+"/EvalLike_TemplatePruned", func(b *testing.B) {
			pat := "%/orders/%"
			if ds.name == "Logs" {
				pat = "%level=ERROR%"
			}
			pred := f.CompileLike(pat)
			matches := make([]uint32, 0, n)
			rowBuf := make([]byte, 0, 128)
			b.ResetTimer()
			b.ReportAllocs()
			for range b.N {
				matches, _ = f.EvalLikeInto(matches, pred, &rowBuf)
				shredBenchSink += uint64(len(matches))
			}
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N)/float64(n), "ns/row")
		})
	}
}
