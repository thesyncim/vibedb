package ext

import (
	"bytes"
	"crypto/hmac"
	"crypto/md5"
	"crypto/pbkdf2"
	"crypto/sha1"
	"crypto/sha256"
	"crypto/sha512"
	"encoding/binary"
	"hash"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/statstatements"
)

func enableAllBuiltins(t *testing.T) *Manager {
	t.Helper()
	m := NewManager()
	for _, name := range []string{
		"uuid-ossp", "pgcrypto", "citext", "pg_trgm", "vector", "pg_stat_statements",
		"unaccent", "fuzzystrmatch", "daterange", "pg_compat_format",
	} {
		if err := m.CreateExtension(name, CreateOptions{}); err != nil {
			t.Fatalf("CreateExtension(%q): %v", name, err)
		}
	}
	return m
}

func TestUUIDOSSP(t *testing.T) {
	m := enableAllBuiltins(t)
	buf := make([]byte, 0, 64)

	// uuid_nil
	out, kind, isNull, err := m.EvalScalar("uuid_nil", buf[:0], nil)
	if err != nil || isNull || kind != KindUUID || string(out) != "00000000-0000-0000-0000-000000000000" {
		t.Fatalf("uuid_nil = %q kind=%v isNull=%v err=%v", out, kind, isNull, err)
	}

	// uuid_generate_v4: RFC 4122 version 4 & variant bits + uniqueness.
	seen := make(map[string]struct{}, 2000)
	for i := 0; i < 2000; i++ {
		out, kind, isNull, err = m.EvalScalar("uuid_generate_v4", buf[:0], nil)
		if err != nil || isNull || kind != KindUUID || len(out) != 36 {
			t.Fatalf("uuid_generate_v4[%d] = %q kind=%v err=%v", i, out, kind, err)
		}
		if out[14] != '4' {
			t.Fatalf("uuid_generate_v4 version char = %c, want '4' (%q)", out[14], out)
		}
		v := out[19]
		if v != '8' && v != '9' && v != 'a' && v != 'b' {
			t.Fatalf("uuid_generate_v4 variant char = %c, want [89ab] (%q)", v, out)
		}
		s := string(out)
		if _, dup := seen[s]; dup {
			t.Fatalf("duplicate uuid_generate_v4: %s", s)
		}
		seen[s] = struct{}{}
	}

	// uuid_generate_v5: RFC 4122 standard vector: DNS + "python.org"
	// Python uuid.uuid5(uuid.NAMESPACE_DNS, "python.org") == 886313e1-3b8a-5372-9b90-0c9aee199e5d
	dnsNS, _, _, _ := m.EvalScalar("uuid_ns_dns", buf[:0], nil)
	args := []Arg{UUIDArg(bytes.Clone(dnsNS)), TextArg([]byte("python.org"))}
	out, kind, isNull, err = m.EvalScalar("uuid_generate_v5", buf[:0], args)
	if err != nil || isNull || kind != KindUUID {
		t.Fatalf("uuid_generate_v5 err=%v", err)
	}
	if string(out) != "886313e1-3b8a-5372-9b90-0c9aee199e5d" {
		t.Fatalf("uuid_generate_v5(DNS, python.org) = %q, want 886313e1-3b8a-5372-9b90-0c9aee199e5d", out)
	}

	// Long name (> 240 bytes) exercises pooled SHA-1 path deterministically.
	longName := bytes.Repeat([]byte("vibedb-ext-"), 40)
	out1, _, _, err := m.EvalScalar("uuid_generate_v5", buf[:0], []Arg{UUIDArg(UUIDNamespaceURL[:]), TextArg(longName)})
	if err != nil {
		t.Fatal(err)
	}
	got1 := string(out1)
	out2, _, _, err := m.EvalScalar("uuid_generate_v5", buf[:0], []Arg{UUIDArg(UUIDNamespaceURL[:]), TextArg(longName)})
	if err != nil || string(out2) != got1 || out2[14] != '5' {
		t.Fatalf("long uuid_generate_v5 mismatch: %q vs %q", out2, got1)
	}

	// Batch uuid_generate_v4
	var bout BatchOutput
	if err := m.EvalBatch("uuid_generate_v4", 128, nil, &bout); err != nil {
		t.Fatalf("batch uuid_generate_v4: %v", err)
	}
	if len(bout.Offsets) != 129 || len(bout.Bytes) != 128*36 {
		t.Fatalf("batch uuid_generate_v4 shape: offsets=%d bytes=%d", len(bout.Offsets), len(bout.Bytes))
	}
}

func TestPGCrypto(t *testing.T) {
	m := enableAllBuiltins(t)
	buf := make([]byte, 0, 128)
	payload := []byte("VibeDB zero-alloc cryptography!")

	// 1. digest parity against stdlib across all 5 hashes.
	digests := []struct {
		alg  string
		want []byte
	}{
		{"md5", func() []byte { s := md5.Sum(payload); return s[:] }()},
		{"sha1", func() []byte { s := sha1.Sum(payload); return s[:] }()},
		{"SHA256", func() []byte { s := sha256.Sum256(payload); return s[:] }()},
		{"sha384", func() []byte { s := sha512.Sum384(payload); return s[:] }()},
		{"sha512", func() []byte { s := sha512.Sum512(payload); return s[:] }()},
	}
	for _, tc := range digests {
		out, kind, isNull, err := m.EvalScalar("digest", buf[:0], []Arg{BytesArg(payload), TextArg([]byte(tc.alg))})
		if err != nil || isNull || kind != KindBytes || !bytes.Equal(out, tc.want) {
			t.Fatalf("digest(%s) = %x (err=%v), want %x", tc.alg, out, err, tc.want)
		}
	}
	_, _, _, err := m.EvalScalar("digest", buf[:0], []Arg{BytesArg(payload), TextArg([]byte("bogus"))})
	requireSQLState(t, err, SQLStateInvalidParamValue, ErrInvalidArgument)

	// 2. hmac bit-for-bit parity against stdlib crypto/hmac across short, exact-block, and >block keys.
	hmacAlgs := []struct {
		name string
		newH func() hash.Hash
	}{
		{"md5", md5.New},
		{"sha1", sha1.New},
		{"sha256", sha256.New},
		{"sha384", sha512.New384},
		{"sha512", sha512.New},
	}
	keys := [][]byte{
		nil,
		[]byte("short-key"),
		bytes.Repeat([]byte("K"), 64),
		bytes.Repeat([]byte("L"), 128),
		bytes.Repeat([]byte("X"), 200),
	}
	for _, ha := range hmacAlgs {
		for _, k := range keys {
			mac := hmac.New(ha.newH, k)
			mac.Write(payload)
			want := mac.Sum(nil)
			out, kind, isNull, err := m.EvalScalar("hmac", buf[:0], []Arg{
				BytesArg(payload), BytesArg(k), TextArg([]byte(ha.name)),
			})
			if err != nil || isNull || kind != KindBytes || !bytes.Equal(out, want) {
				t.Fatalf("hmac(%s, keylen=%d) mismatch: got %x want %x err=%v", ha.name, len(k), out, want, err)
			}
		}
	}

	// 3. PBKDF2HMACSHA256 bit-for-bit parity against stdlib crypto/pbkdf2.Key.
	var gotKey [32]byte
	if err := PBKDF2HMACSHA256(gotKey[:], []byte("s3cr3t!"), []byte("saltsalt1234"), 256); err != nil {
		t.Fatal(err)
	}
	wantKey, err := pbkdf2.Key(sha256.New, "s3cr3t!", []byte("saltsalt1234"), 256, 32)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(gotKey[:], wantKey) {
		t.Fatalf("PBKDF2HMACSHA256 = %x, want %x", gotKey[:], wantKey)
	}

	// 4. gen_random_bytes and gen_random_uuid.
	r1, kind, _, err := m.EvalScalar("gen_random_bytes", buf[:0], []Arg{Int64Arg(32)})
	if err != nil || kind != KindBytes || len(r1) != 32 {
		t.Fatalf("gen_random_bytes(32): len=%d err=%v", len(r1), err)
	}
	r1Copy := bytes.Clone(r1)
	r2, _, _, err := m.EvalScalar("gen_random_bytes", buf[:0], []Arg{Int64Arg(32)})
	if err != nil || bytes.Equal(r1Copy, r2) {
		t.Fatal("gen_random_bytes returned identical 32-byte blocks")
	}
	_, _, _, err = m.EvalScalar("gen_random_bytes", buf[:0], []Arg{Int64Arg(0)})
	requireSQLState(t, err, SQLStateInvalidParamValue, ErrInvalidArgument)
	_, _, _, err = m.EvalScalar("gen_random_bytes", buf[:0], []Arg{Int64Arg(1025)})
	requireSQLState(t, err, SQLStateInvalidParamValue, ErrInvalidArgument)

	u, kind, _, err := m.EvalScalar("gen_random_uuid", buf[:0], nil)
	if err != nil || kind != KindUUID || len(u) != 36 || u[14] != '4' {
		t.Fatalf("gen_random_uuid = %q err=%v", u, err)
	}

	// 5. gen_salt + crypt verification round-trip for both 'bf' and 'sha256'.
	for _, tc := range []struct {
		name string
		args []Arg
		pref string
	}{
		{"bf-default", []Arg{TextArg([]byte("bf"))}, "$2a$06$"},
		{"bf-cost8", []Arg{TextArg([]byte("bf")), Int64Arg(8)}, "$2a$08$"},
		{"sha256-default", []Arg{TextArg([]byte("sha256"))}, "$5$rounds=5000$"},
		{"sha256-2000", []Arg{TextArg([]byte("sha256")), Int64Arg(2000)}, "$5$rounds=2000$"},
	} {
		saltOut, _, _, err := m.EvalScalar("gen_salt", buf[:0], tc.args)
		if err != nil {
			t.Fatalf("%s gen_salt: %v", tc.name, err)
		}
		salt := bytes.Clone(saltOut)
		if !strings.HasPrefix(string(salt), tc.pref) {
			t.Fatalf("%s salt = %q, want prefix %q", tc.name, salt, tc.pref)
		}
		h1Out, _, _, err := m.EvalScalar("crypt", buf[:0], []Arg{TextArg([]byte("correct-horse")), TextArg(salt)})
		if err != nil {
			t.Fatalf("%s crypt: %v", tc.name, err)
		}
		h1 := bytes.Clone(h1Out)
		// Re-crypting with the stored hash must reproduce h1 identically.
		h2Out, _, _, err := m.EvalScalar("crypt", buf[:0], []Arg{TextArg([]byte("correct-horse")), TextArg(h1)})
		if err != nil || !bytes.Equal(h1, h2Out) {
			t.Fatalf("%s verify failed: %q != %q (err=%v)", tc.name, h2Out, h1, err)
		}
		// Wrong password must NOT match.
		hWrong, _, _, err := m.EvalScalar("crypt", buf[:0], []Arg{TextArg([]byte("wrong-horse")), TextArg(h1)})
		if err != nil || bytes.Equal(h1, hWrong) {
			t.Fatalf("%s wrong password matched!", tc.name)
		}
	}
}

func TestCitext(t *testing.T) {
	m := enableAllBuiltins(t)
	buf := make([]byte, 0, 32)

	pairs := []struct {
		a, b   string
		wantEq bool
		wantCm int64
	}{
		{"Hello", "hello", true, 0},
		{"VibeDB", "VIBEDB", true, 0},
		{"apple", "Banana", false, -1},
		{"Zebra", "alpha", false, 1},
		{"café", "CAFÉ", true, 0},
		{"Über", "über", true, 0},
		{"Μαΐου", "μαΐου", true, 0},
		{"\u212a", "k", true, 0}, // Kelvin sign folds to 'k' (3 bytes vs 1 byte!)
		{"abc", "abcd", false, -1},
		{"", "", true, 0},
	}
	for _, tc := range pairs {
		eqOut, _, _, err := m.EvalScalar("citext_eq", buf[:0], []Arg{TextArg([]byte(tc.a)), TextArg([]byte(tc.b))})
		if err != nil || DecodeBool(eqOut) != tc.wantEq {
			t.Fatalf("citext_eq(%q, %q) = %v (err=%v), want %v", tc.a, tc.b, DecodeBool(eqOut), err, tc.wantEq)
		}
		cmpOut, _, _, err := m.EvalScalar("citext_cmp", buf[:0], []Arg{TextArg([]byte(tc.a)), TextArg([]byte(tc.b))})
		if err != nil || DecodeInt64(cmpOut) != tc.wantCm {
			t.Fatalf("citext_cmp(%q, %q) = %d (err=%v), want %d", tc.a, tc.b, DecodeInt64(cmpOut), err, tc.wantCm)
		}
		if tc.wantEq {
			ha, _, _, _ := m.EvalScalar("citext_hash", buf[:0], []Arg{TextArg([]byte(tc.a))})
			haVal := DecodeInt64(ha)
			hb, _, _, _ := m.EvalScalar("citext_hash", buf[:0], []Arg{TextArg([]byte(tc.b))})
			hbVal := DecodeInt64(hb)
			if haVal != hbVal {
				t.Fatalf("citext_hash(%q)=%d != citext_hash(%q)=%d", tc.a, haVal, tc.b, hbVal)
			}
		}
	}
}

func TestPGTrgm(t *testing.T) {
	m := enableAllBuiltins(t)
	buf := make([]byte, 0, 256)

	// show_trgm matches PostgreSQL pg_trgm exactly.
	out, _, _, err := m.EvalScalar("show_trgm", buf[:0], []Arg{TextArg([]byte("cat"))})
	if err != nil || string(out) != `{"  c"," ca","at ","cat"}` {
		t.Fatalf("show_trgm('cat') = %q (err=%v)", out, err)
	}
	out, _, _, err = m.EvalScalar("show_trgm", buf[:0], []Arg{TextArg([]byte("a"))})
	if err != nil || string(out) != `{"  a"," a "}` {
		t.Fatalf("show_trgm('a') = %q (err=%v)", out, err)
	}

	// similarity checks.
	if s := Similarity([]byte("cat"), []byte("CAT")); s != 1.0 {
		t.Fatalf("Similarity(cat, CAT) = %v, want 1.0", s)
	}
	if s := Similarity([]byte("cat"), []byte("dog")); s != 0.0 {
		t.Fatalf("Similarity(cat, dog) = %v, want 0.0", s)
	}
	sAB := Similarity([]byte("postgresql"), []byte("postgres"))
	sBA := Similarity([]byte("postgres"), []byte("postgresql"))
	if sAB <= 0.5 || sAB >= 1.0 || math.Abs(sAB-sBA) > 1e-12 {
		t.Fatalf("Similarity symmetry/range failed: %v vs %v", sAB, sBA)
	}

	// UTF-8 and >256-byte path.
	longA := bytes.Repeat([]byte("alpha beta gamma "), 25)
	longB := bytes.Repeat([]byte("ALPHA BETA GAMMA "), 25)
	if s := Similarity(longA, longB); s != 1.0 {
		t.Fatalf("long Similarity = %v, want 1.0", s)
	}
	if s := Similarity([]byte("café noir"), []byte("CAFÉ NOIR")); s != 1.0 {
		t.Fatalf("UTF-8 Similarity = %v, want 1.0", s)
	}

	// word_similarity checks.
	if ws := WordSimilarity([]byte("cat"), []byte("the cat sat on the mat")); ws != 1.0 {
		t.Fatalf("WordSimilarity(cat, sentence) = %v, want 1.0", ws)
	}
	if ws := WordSimilarity([]byte("word"), []byte("two words")); ws <= 0.5 || ws >= 1.0 {
		t.Fatalf("WordSimilarity(word, two words) = %v, want (0.5, 1.0)", ws)
	}
	if ws := WordSimilarity([]byte("xyz"), []byte("the cat sat")); ws != 0.0 {
		t.Fatalf("WordSimilarity(xyz, sentence) = %v, want 0.0", ws)
	}
	if ws := WordSimilarity([]byte("café"), []byte("un bon CAFÉ chaud")); ws != 1.0 {
		t.Fatalf("UTF-8 WordSimilarity = %v, want 1.0", ws)
	}
}

func TestVectorSIMDDifferentialAndFormats(t *testing.T) {
	m := enableAllBuiltins(t)
	buf := make([]byte, 0, 64)

	// Differential test: SIMD kernels vs scalar oracle across every edge length.
	dimsList := []int{0, 1, 2, 3, 4, 5, 7, 8, 9, 15, 16, 17, 31, 32, 64, 128, 384, 768, 1536}
	for _, d := range dimsList {
		a32 := make([]float32, d)
		b32 := make([]float32, d)
		a64 := make([]float64, d)
		b64 := make([]float64, d)
		for i := 0; i < d; i++ {
			va := float64((i*17)%31-15) * 0.125
			vb := float64((i*23)%29-14) * 0.125
			a32[i], b32[i] = float32(va), float32(vb)
			a64[i], b64[i] = va, vb
		}

		checkClose := func(name string, got, want, tol float64) {
			t.Helper()
			if math.IsNaN(want) {
				if !math.IsNaN(got) {
					t.Fatalf("dims=%d %s: got %v, want NaN", d, name, got)
				}
				return
			}
			if math.Abs(got-want) > tol {
				t.Fatalf("dims=%d %s: got %.12g, want %.12g (diff=%g > tol=%g)", d, name, got, want, math.Abs(got-want), tol)
			}
		}

		// F32 tolerance accounts for float32 SIMD lane accumulation vs float64 scalar.
		checkClose("L2F32", L2DistanceF32(a32, b32), math.Sqrt(l2DistSqF32Scalar(a32, b32)), 1e-4)
		checkClose("CosineF32", CosineDistanceF32(a32, b32), cosineDistF32Scalar(a32, b32), 1e-5)
		checkClose("InnerF32", InnerProductF32(a32, b32), innerProductF32Scalar(a32, b32), 1e-3)
		checkClose("L1F32", L1DistanceF32(a32, b32), l1DistF32Scalar(a32, b32), 1e-3)
		checkClose("NormF32", VectorNormF32(a32), math.Sqrt(normSqF32Scalar(a32)), 1e-4)

		checkClose("L2F64", L2DistanceF64(a64, b64), math.Sqrt(l2DistSqF64Scalar(a64, b64)), 1e-11)
		checkClose("CosineF64", CosineDistanceF64(a64, b64), cosineDistF64Scalar(a64, b64), 1e-12)
		checkClose("InnerF64", InnerProductF64(a64, b64), innerProductF64Scalar(a64, b64), 1e-10)
		checkClose("L1F64", L1DistanceF64(a64, b64), l1DistF64Scalar(a64, b64), 1e-10)
		checkClose("NormF64", VectorNormF64(a64), math.Sqrt(normSqF64Scalar(a64)), 1e-11)
	}

	// Text format & packed bytes format & dimension mismatch.
	out, _, _, err := m.EvalScalar("l2_distance", buf[:0], []Arg{
		TextArg([]byte("[0, 0]")), TextArg([]byte("[3, 4]")),
	})
	if err != nil || math.Abs(DecodeFloat64(out)-5.0) > 1e-9 {
		t.Fatalf("text l2_distance = %v err=%v, want 5", DecodeFloat64(out), err)
	}

	var packed [12]byte
	binary.LittleEndian.PutUint32(packed[0:4], math.Float32bits(3))
	binary.LittleEndian.PutUint32(packed[4:8], math.Float32bits(4))
	binary.LittleEndian.PutUint32(packed[8:12], math.Float32bits(0))
	out, _, _, err = m.EvalScalar("vector_norm", buf[:0], []Arg{{Kind: KindVector32, Bytes: packed[:]}})
	if err != nil || math.Abs(DecodeFloat64(out)-5.0) > 1e-9 {
		t.Fatalf("packed vector_norm = %v err=%v, want 5", DecodeFloat64(out), err)
	}
	out, _, _, err = m.EvalScalar("vector_dims", buf[:0], []Arg{{Kind: KindVector32, Bytes: packed[:]}})
	if err != nil || DecodeInt64(out) != 3 {
		t.Fatalf("packed vector_dims = %d err=%v, want 3", DecodeInt64(out), err)
	}

	// Dimension mismatch -> SQLSTATE 22000.
	_, _, _, err = m.EvalScalar("l2_distance", buf[:0], []Arg{
		Vector32Arg([]float32{1, 2}), Vector32Arg([]float32{1, 2, 3}),
	})
	requireSQLState(t, err, SQLStateDataException, ErrDimensionMismatch)

	// Zero-vector cosine -> NaN.
	out, _, _, err = m.EvalScalar("cosine_distance", buf[:0], []Arg{
		Vector32Arg([]float32{0, 0, 0}), Vector32Arg([]float32{1, 2, 3}),
	})
	if err != nil || !math.IsNaN(DecodeFloat64(out)) {
		t.Fatalf("zero cosine_distance = %v err=%v, want NaN", DecodeFloat64(out), err)
	}
}

func TestPGStatStatementsExtension(t *testing.T) {
	m := NewManager()
	reg := statstatements.NewRegistry(100)
	m.SetStatStatementsRegistry(reg)

	// Disabled before CREATE EXTENSION.
	_, err := m.StatStatementRows(statstatements.SnapshotOptions{})
	requireSQLState(t, err, SQLStateUndefinedObject, ErrExtensionNotFound)

	if err := m.CreateExtension("pg_stat_statements", CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	reg.RecordQuery("app", "alice", "SELECT * FROM users WHERE id = 42", 2*time.Millisecond, 1, nil)
	reg.RecordQuery("app", "alice", "SELECT * FROM users WHERE id = 99", 4*time.Millisecond, 1, nil)

	rows, err := m.StatStatementRows(statstatements.SnapshotOptions{})
	if err != nil {
		t.Fatalf("StatStatementRows: %v", err)
	}
	if len(rows) != 1 || rows[0].Calls != 2 || rows[0].Rows != 2 || rows[0].DBName != "app" {
		t.Fatalf("unexpected StatStatementRows: %+v", rows)
	}

	// Inspect via TableFunc SPI.
	tdef, ok := m.LookupTable("pg_stat_statements")
	if !ok {
		t.Fatal("pg_stat_statements table func not found")
	}
	scanned := 0
	if err := tdef.Func.Scan(nil, func(row []Arg) bool {
		if len(row) != 15 || row[4].Int64 != 2 {
			t.Fatalf("unexpected table row: %+v", row)
		}
		scanned++
		return true
	}); err != nil {
		t.Fatalf("TableFunc.Scan: %v", err)
	}
	if scanned != 1 {
		t.Fatalf("scanned = %d, want 1", scanned)
	}

	// Reset via ScalarFunc SPI.
	if _, _, isNull, err := m.EvalScalar("pg_stat_statements_reset", nil, nil); err != nil || !isNull {
		t.Fatalf("pg_stat_statements_reset: isNull=%v err=%v", isNull, err)
	}
	rows, err = m.StatStatementRows(statstatements.SnapshotOptions{})
	if err != nil || len(rows) != 0 {
		t.Fatalf("after reset rows = %+v (err=%v), want empty", rows, err)
	}
}

func TestZeroAllocHotPaths(t *testing.T) {
	if raceDetectorEnabled {
		t.Skip("allocation gate skipped under -race")
	}

	m := enableAllBuiltins(t)
	dst := make([]byte, 0, 2048)

	assertZeroAllocs := func(name string, fn func()) {
		t.Helper()
		// Warm up pools once.
		fn()
		fn()
		allocs := testing.AllocsPerRun(200, fn)
		if allocs != 0 {
			t.Errorf("%s allocated %.2f allocs/op, want 0", name, allocs)
		}
	}

	// Manager lock-free lookups.
	assertZeroAllocs("Manager.LookupScalar(lower)", func() {
		if _, ok := m.LookupScalar("cosine_distance"); !ok {
			t.Fatal("missing")
		}
	})
	assertZeroAllocs("Manager.LookupScalar(UPPER)", func() {
		if _, ok := m.LookupScalar("COSINE_DISTANCE"); !ok {
			t.Fatal("missing")
		}
	})
	assertZeroAllocs("Manager.LookupBatch", func() {
		if _, ok := m.LookupBatch("cosine_distance"); !ok {
			t.Fatal("missing")
		}
	})
	assertZeroAllocs("Manager.IsEnabled", func() {
		if !m.IsEnabled("UUID-OSSP") {
			t.Fatal("disabled")
		}
	})

	// uuid-ossp.
	var noArgs []Arg
	assertZeroAllocs("uuid_generate_v4", func() {
		var err error
		dst, _, _, err = m.EvalScalar("uuid_generate_v4", dst[:0], noArgs)
		if err != nil {
			t.Fatal(err)
		}
	})
	v5Args := []Arg{UUIDArg(UUIDNamespaceDNS[:]), TextArg([]byte("vibedb.dev"))}
	assertZeroAllocs("uuid_generate_v5(short)", func() {
		var err error
		dst, _, _, err = m.EvalScalar("uuid_generate_v5", dst[:0], v5Args)
		if err != nil {
			t.Fatal(err)
		}
	})
	v5LongArgs := []Arg{UUIDArg(UUIDNamespaceDNS[:]), TextArg(bytes.Repeat([]byte("a"), 300))}
	assertZeroAllocs("uuid_generate_v5(long)", func() {
		var err error
		dst, _, _, err = m.EvalScalar("uuid_generate_v5", dst[:0], v5LongArgs)
		if err != nil {
			t.Fatal(err)
		}
	})
	assertZeroAllocs("uuid_nil", func() {
		var err error
		dst, _, _, err = m.EvalScalar("uuid_nil", dst[:0], noArgs)
		if err != nil {
			t.Fatal(err)
		}
	})

	// pgcrypto.
	digArgs := []Arg{BytesArg([]byte("hello world payload for sha256")), TextArg([]byte("sha256"))}
	assertZeroAllocs("pgcrypto.digest(sha256)", func() {
		var err error
		dst, _, _, err = m.EvalScalar("digest", dst[:0], digArgs)
		if err != nil {
			t.Fatal(err)
		}
	})
	hmacArgs := []Arg{BytesArg([]byte("hello world")), BytesArg([]byte("secret-key-123456")), TextArg([]byte("sha256"))}
	assertZeroAllocs("pgcrypto.hmac(sha256)", func() {
		var err error
		dst, _, _, err = m.EvalScalar("hmac", dst[:0], hmacArgs)
		if err != nil {
			t.Fatal(err)
		}
	})
	randBytesArgs := []Arg{Int64Arg(32)}
	assertZeroAllocs("pgcrypto.gen_random_bytes(32)", func() {
		var err error
		dst, _, _, err = m.EvalScalar("gen_random_bytes", dst[:0], randBytesArgs)
		if err != nil {
			t.Fatal(err)
		}
	})
	assertZeroAllocs("pgcrypto.gen_random_uuid", func() {
		var err error
		dst, _, _, err = m.EvalScalar("gen_random_uuid", dst[:0], noArgs)
		if err != nil {
			t.Fatal(err)
		}
	})
	saltBFArgs := []Arg{TextArg([]byte("bf")), Int64Arg(4)}
	assertZeroAllocs("pgcrypto.gen_salt(bf)", func() {
		var err error
		dst, _, _, err = m.EvalScalar("gen_salt", dst[:0], saltBFArgs)
		if err != nil {
			t.Fatal(err)
		}
	})
	saltBF, _, _, _ := m.EvalScalar("gen_salt", nil, saltBFArgs)
	cryptBFArgs := []Arg{TextArg([]byte("password")), TextArg(saltBF)}
	assertZeroAllocs("pgcrypto.crypt(bf)", func() {
		var err error
		dst, _, _, err = m.EvalScalar("crypt", dst[:0], cryptBFArgs)
		if err != nil {
			t.Fatal(err)
		}
	})
	saltSHAArgs := []Arg{TextArg([]byte("sha256")), Int64Arg(1000)}
	assertZeroAllocs("pgcrypto.gen_salt(sha256)", func() {
		var err error
		dst, _, _, err = m.EvalScalar("gen_salt", dst[:0], saltSHAArgs)
		if err != nil {
			t.Fatal(err)
		}
	})
	saltSHA, _, _, _ := m.EvalScalar("gen_salt", nil, saltSHAArgs)
	cryptSHAArgs := []Arg{TextArg([]byte("password")), TextArg(saltSHA)}
	assertZeroAllocs("pgcrypto.crypt(sha256)", func() {
		var err error
		dst, _, _, err = m.EvalScalar("crypt", dst[:0], cryptSHAArgs)
		if err != nil {
			t.Fatal(err)
		}
	})

	// citext (ASCII and UTF-8).
	ciASCII := []Arg{TextArg([]byte("PostgreSQL_Extension")), TextArg([]byte("postgresql_extension"))}
	assertZeroAllocs("citext_eq(ASCII)", func() {
		var err error
		dst, _, _, err = m.EvalScalar("citext_eq", dst[:0], ciASCII)
		if err != nil {
			t.Fatal(err)
		}
	})
	assertZeroAllocs("citext_cmp(ASCII)", func() {
		var err error
		dst, _, _, err = m.EvalScalar("citext_cmp", dst[:0], ciASCII)
		if err != nil {
			t.Fatal(err)
		}
	})
	ciUTF8 := []Arg{TextArg([]byte("Café Über Μαΐου")), TextArg([]byte("CAFÉ ÜBER μαΐου"))}
	assertZeroAllocs("citext_cmp(UTF8)", func() {
		var err error
		dst, _, _, err = m.EvalScalar("citext_cmp", dst[:0], ciUTF8)
		if err != nil {
			t.Fatal(err)
		}
	})
	ciHashUTF8 := []Arg{TextArg([]byte("Café Über Μαΐου"))}
	assertZeroAllocs("citext_hash(UTF8)", func() {
		var err error
		dst, _, _, err = m.EvalScalar("citext_hash", dst[:0], ciHashUTF8)
		if err != nil {
			t.Fatal(err)
		}
	})

	// pg_trgm.
	trgmArgs := []Arg{TextArg([]byte("postgresql database engine")), TextArg([]byte("postgres database system"))}
	assertZeroAllocs("pg_trgm.similarity", func() {
		var err error
		dst, _, _, err = m.EvalScalar("similarity", dst[:0], trgmArgs)
		if err != nil {
			t.Fatal(err)
		}
	})
	wordTrgmArgs := []Arg{TextArg([]byte("database")), TextArg([]byte("high performance database engine"))}
	assertZeroAllocs("pg_trgm.word_similarity", func() {
		var err error
		dst, _, _, err = m.EvalScalar("word_similarity", dst[:0], wordTrgmArgs)
		if err != nil {
			t.Fatal(err)
		}
	})
	showTrgmArgs := []Arg{TextArg([]byte("postgresql"))}
	assertZeroAllocs("pg_trgm.show_trgm", func() {
		var err error
		dst, _, _, err = m.EvalScalar("show_trgm", dst[:0], showTrgmArgs)
		if err != nil {
			t.Fatal(err)
		}
	})

	// vector (1536-dim float32, float64, AND text literal).
	vA := make([]float32, 1536)
	vB := make([]float32, 1536)
	vA64 := make([]float64, 1536)
	vB64 := make([]float64, 1536)
	for i := range vA {
		vA[i] = float32(i%19) * 0.1
		vB[i] = float32((i+7)%19) * 0.1
		vA64[i] = float64(vA[i])
		vB64[i] = float64(vB[i])
	}
	vec32Args := []Arg{Vector32Arg(vA), Vector32Arg(vB)}
	vec64Args := []Arg{Vector64Arg(vA64), Vector64Arg(vB64)}
	vecTextArgs := []Arg{TextArg([]byte("[0.1, 0.2, 0.3, 0.4]")), TextArg([]byte("[0.4, 0.3, 0.2, 0.1]"))}

	assertZeroAllocs("vector.l2_distance(f32-1536)", func() {
		var err error
		dst, _, _, err = m.EvalScalar("l2_distance", dst[:0], vec32Args)
		if err != nil {
			t.Fatal(err)
		}
	})
	assertZeroAllocs("vector.cosine_distance(f32-1536)", func() {
		var err error
		dst, _, _, err = m.EvalScalar("cosine_distance", dst[:0], vec32Args)
		if err != nil {
			t.Fatal(err)
		}
	})
	assertZeroAllocs("vector.inner_product(f32-1536)", func() {
		var err error
		dst, _, _, err = m.EvalScalar("inner_product", dst[:0], vec32Args)
		if err != nil {
			t.Fatal(err)
		}
	})
	assertZeroAllocs("vector.l1_distance(f32-1536)", func() {
		var err error
		dst, _, _, err = m.EvalScalar("l1_distance", dst[:0], vec32Args)
		if err != nil {
			t.Fatal(err)
		}
	})
	assertZeroAllocs("vector.cosine_distance(f64-1536)", func() {
		var err error
		dst, _, _, err = m.EvalScalar("cosine_distance", dst[:0], vec64Args)
		if err != nil {
			t.Fatal(err)
		}
	})
	assertZeroAllocs("vector.l2_distance(text)", func() {
		var err error
		dst, _, _, err = m.EvalScalar("l2_distance", dst[:0], vecTextArgs)
		if err != nil {
			t.Fatal(err)
		}
	})
	vec1Arg := []Arg{Vector32Arg(vA)}
	assertZeroAllocs("vector.vector_dims", func() {
		var err error
		dst, _, _, err = m.EvalScalar("vector_dims", dst[:0], vec1Arg)
		if err != nil {
			t.Fatal(err)
		}
	})
	assertZeroAllocs("vector.vector_norm", func() {
		var err error
		dst, _, _, err = m.EvalScalar("vector_norm", dst[:0], vec1Arg)
		if err != nil {
			t.Fatal(err)
		}
	})

	// pg_stat_statements_reset.
	assertZeroAllocs("pg_stat_statements_reset", func() {
		var err error
		dst, _, _, err = m.EvalScalar("pg_stat_statements_reset", dst[:0], noArgs)
		if err != nil {
			t.Fatal(err)
		}
	})

	// Vectorized BatchFunc hot paths.
	const batchRows = 64
	const batchDims = 128
	packedA := make([]float32, batchRows*batchDims)
	queryVec := make([]float32, batchDims)
	for i := range packedA {
		packedA[i] = float32(i%13) * 0.1
	}
	for i := range queryVec {
		queryVec[i] = float32(i%7) * 0.2
	}
	batchVecInputs := []BatchColumn{
		{Kind: KindVector32, Float32: packedA, Dims: batchDims},
		{Kind: KindVector32, Float32: queryVec, Dims: batchDims, Broadcast: true},
	}
	var batchOut BatchOutput
	assertZeroAllocs("Batch.cosine_distance(64x128)", func() {
		if err := m.EvalBatch("cosine_distance", batchRows, batchVecInputs, &batchOut); err != nil {
			t.Fatal(err)
		}
	})
	assertZeroAllocs("Batch.uuid_generate_v4(64)", func() {
		if err := m.EvalBatch("uuid_generate_v4", batchRows, nil, &batchOut); err != nil {
			t.Fatal(err)
		}
	})

	// unaccent (ASCII fast path, UTF-8 Portuguese diacritics, 2-arg overload, and batch).
	unaccentASCII := []Arg{TextArg([]byte("Decreto-Lei n. 10/2024 - Codigo Civil"))}
	assertZeroAllocs("unaccent(ASCII)", func() {
		var err error
		dst, _, _, err = m.EvalScalar("unaccent", dst[:0], unaccentASCII)
		if err != nil {
			t.Fatal(err)
		}
	})
	unaccentPT := []Arg{TextArg([]byte("Constituição da República Portuguesa: execução específica, procuração, acórdão, revogação, œuvre, Straße"))}
	assertZeroAllocs("unaccent(PortugueseUTF8)", func() {
		var err error
		dst, _, _, err = m.EvalScalar("unaccent", dst[:0], unaccentPT)
		if err != nil {
			t.Fatal(err)
		}
	})
	unaccent2Arg := []Arg{TextArg([]byte("public.unaccent")), TextArg([]byte("Ação de execução específica"))}
	assertZeroAllocs("unaccent(2-arg)", func() {
		var err error
		dst, _, _, err = m.EvalScalar("unaccent", dst[:0], unaccent2Arg)
		if err != nil {
			t.Fatal(err)
		}
	})
	batchUnaccentInputs := []BatchColumn{buildTestTextBatchColumn([]string{
		"Constituição da República",
		"Execução específica",
		"Acórdão do STJ",
		"Revogação tácita",
	})}
	assertZeroAllocs("Batch.unaccent(4)", func() {
		if err := m.EvalBatch("unaccent", 4, batchUnaccentInputs, &batchOut); err != nil {
			t.Fatal(err)
		}
	})

	// fuzzystrmatch (levenshtein ASCII/UTF-8/long, levenshtein_less_equal, soundex, dmetaphone, batch).
	levASCII := []Arg{TextArg([]byte("procuracao")), TextArg([]byte("procurcao"))}
	assertZeroAllocs("levenshtein(ASCII)", func() {
		var err error
		dst, _, _, err = m.EvalScalar("levenshtein", dst[:0], levASCII)
		if err != nil {
			t.Fatal(err)
		}
	})
	levUTF8 := []Arg{TextArg([]byte("constituição")), TextArg([]byte("constituicao"))}
	assertZeroAllocs("levenshtein(UTF8)", func() {
		var err error
		dst, _, _, err = m.EvalScalar("levenshtein", dst[:0], levUTF8)
		if err != nil {
			t.Fatal(err)
		}
	})
	levLong := []Arg{TextArg(bytes.Repeat([]byte("abcde"), 60)), TextArg(bytes.Repeat([]byte("abxde"), 60))}
	assertZeroAllocs("levenshtein(long-pooled)", func() {
		var err error
		dst, _, _, err = m.EvalScalar("levenshtein", dst[:0], levLong)
		if err != nil {
			t.Fatal(err)
		}
	})
	levLE := []Arg{TextArg([]byte("procuracao")), TextArg([]byte("procurcao")), Int64Arg(2)}
	assertZeroAllocs("levenshtein_less_equal", func() {
		var err error
		dst, _, _, err = m.EvalScalar("levenshtein_less_equal", dst[:0], levLE)
		if err != nil {
			t.Fatal(err)
		}
	})
	soundexArgs := []Arg{TextArg([]byte("Ashcraft"))}
	assertZeroAllocs("soundex", func() {
		var err error
		dst, _, _, err = m.EvalScalar("soundex", dst[:0], soundexArgs)
		if err != nil {
			t.Fatal(err)
		}
	})
	dmArgs := []Arg{TextArg([]byte("Schmidt"))}
	assertZeroAllocs("dmetaphone", func() {
		var err error
		dst, _, _, err = m.EvalScalar("dmetaphone", dst[:0], dmArgs)
		if err != nil {
			t.Fatal(err)
		}
	})
	assertZeroAllocs("dmetaphone_alt", func() {
		var err error
		dst, _, _, err = m.EvalScalar("dmetaphone_alt", dst[:0], dmArgs)
		if err != nil {
			t.Fatal(err)
		}
	})
	batchLevInputs := []BatchColumn{
		buildTestTextBatchColumn([]string{"kitten", "procuracao", "constituicao", "acordao"}),
		buildTestTextBatchColumn([]string{"sitting", "procurcao", "constituicoes", "acordao"}),
	}
	assertZeroAllocs("Batch.levenshtein(4)", func() {
		if err := m.EvalBatch("levenshtein", 4, batchLevInputs, &batchOut); err != nil {
			t.Fatal(err)
		}
	})
	batchSoundexInputs := []BatchColumn{buildTestTextBatchColumn([]string{"Robert", "Rupert", "Ashcraft", "Anne"})}
	assertZeroAllocs("Batch.soundex(4)", func() {
		if err := m.EvalBatch("soundex", 4, batchSoundexInputs, &batchOut); err != nil {
			t.Fatal(err)
		}
	})

	// daterange (all 9 scalar functions + vectorized batch).
	drCtorArgs := []Arg{TextArg([]byte("2020-01-01")), TextArg([]byte("2024-12-31")), TextArg([]byte("[]"))}
	assertZeroAllocs("daterange(ctor)", func() {
		var err error
		dst, _, _, err = m.EvalScalar("daterange", dst[:0], drCtorArgs)
		if err != nil {
			t.Fatal(err)
		}
	})
	drSingle := []Arg{TextArg([]byte("[2020-01-01,2024-12-31)"))}
	for _, fn := range []string{"lower", "upper", "lower_inf", "upper_inf", "isempty"} {
		fn := fn
		assertZeroAllocs("daterange."+fn, func() {
			var err error
			dst, _, _, err = m.EvalScalar(fn, dst[:0], drSingle)
			if err != nil {
				t.Fatal(err)
			}
		})
	}
	drContainsDate := []Arg{TextArg([]byte("[2018-01-01,2025-01-01)")), TextArg([]byte("2020-06-15"))}
	assertZeroAllocs("daterange_contains_date", func() {
		var err error
		dst, _, _, err = m.EvalScalar("daterange_contains_date", dst[:0], drContainsDate)
		if err != nil {
			t.Fatal(err)
		}
	})
	drPair := []Arg{TextArg([]byte("[2018-01-01,2025-01-01)")), TextArg([]byte("[2020-01-01,2022-01-01)"))}
	assertZeroAllocs("daterange_overlaps", func() {
		var err error
		dst, _, _, err = m.EvalScalar("daterange_overlaps", dst[:0], drPair)
		if err != nil {
			t.Fatal(err)
		}
	})
	assertZeroAllocs("daterange_contains_range", func() {
		var err error
		dst, _, _, err = m.EvalScalar("daterange_contains_range", dst[:0], drPair)
		if err != nil {
			t.Fatal(err)
		}
	})
	batchDRCol := buildTestTextBatchColumn([]string{
		"[2010-01-01,2020-01-01)",
		"[2018-01-01,)",
		"[2022-01-01,2024-01-01)",
		"empty",
	})
	batchDRDateInputs := []BatchColumn{batchDRCol, {Kind: KindText, Bytes: []byte("2018-06-15"), Broadcast: true}}
	assertZeroAllocs("Batch.daterange_contains_date", func() {
		if err := m.EvalBatch("daterange_contains_date", 4, batchDRDateInputs, &batchOut); err != nil {
			t.Fatal(err)
		}
	})
	batchDROverlapInputs := []BatchColumn{batchDRCol, {Kind: KindText, Bytes: []byte("[2018-06-01,2019-01-01)"), Broadcast: true}}
	assertZeroAllocs("Batch.daterange_overlaps", func() {
		if err := m.EvalBatch("daterange_overlaps", 4, batchDROverlapInputs, &batchOut); err != nil {
			t.Fatal(err)
		}
	})

	// pg_compat_format (to_char scalar & batch).
	toCharDate := []Arg{TextArg([]byte("2024-03-15")), TextArg([]byte("YYYY-MM-DD"))}
	assertZeroAllocs("to_char(date)", func() {
		var err error
		dst, _, _, err = m.EvalScalar("to_char", dst[:0], toCharDate)
		if err != nil {
			t.Fatal(err)
		}
	})
	toCharTS := []Arg{TextArg([]byte("2026-12-12T15:04:05.123456Z")), TextArg([]byte("Dy, DD Mon YYYY HH24:MI:SS TZ"))}
	assertZeroAllocs("to_char(timestamp)", func() {
		var err error
		dst, _, _, err = m.EvalScalar("to_char", dst[:0], toCharTS)
		if err != nil {
			t.Fatal(err)
		}
	})
	batchToCharInputs := []BatchColumn{
		buildTestTextBatchColumn([]string{"2024-01-01", "2024-06-15", "2025-11-30", "2026-12-12"}),
		{Kind: KindText, Bytes: []byte("DD/MM/YYYY"), Broadcast: true},
	}
	assertZeroAllocs("Batch.to_char", func() {
		if err := m.EvalBatch("to_char", 4, batchToCharInputs, &batchOut); err != nil {
			t.Fatal(err)
		}
	})
}

func buildTestTextBatchColumn(vals []string) BatchColumn {
	var buf []byte
	offsets := make([]int32, len(vals)+1)
	for i, s := range vals {
		buf = append(buf, s...)
		offsets[i+1] = int32(len(buf))
	}
	return BatchColumn{
		Kind:    KindText,
		Bytes:   buf,
		Offsets: offsets,
	}
}
