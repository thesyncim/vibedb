package ext

import (
	"testing"
)

func setupBenchManager(b *testing.B) *Manager {
	b.Helper()
	m := NewManager()
	for _, name := range []string{
		"uuid-ossp", "pgcrypto", "citext", "pg_trgm", "vector", "pg_stat_statements",
		"unaccent", "fuzzystrmatch", "daterange", "pg_compat_format",
	} {
		if err := m.CreateExtension(name, CreateOptions{}); err != nil {
			b.Fatal(err)
		}
	}
	return m
}

func BenchmarkManagerLookupScalar(b *testing.B) {
	m := setupBenchManager(b)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, ok := m.LookupScalar("cosine_distance"); !ok {
			b.Fatal("missing")
		}
	}
}

func BenchmarkUUIDGenerateV4(b *testing.B) {
	m := setupBenchManager(b)
	def, _ := m.LookupScalar("uuid_generate_v4")
	dst := make([]byte, 0, 64)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		var err error
		dst, _, _, err = def.Func.EvalInto(dst[:0], nil)
		if err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkUUIDGenerateV5(b *testing.B) {
	m := setupBenchManager(b)
	def, _ := m.LookupScalar("uuid_generate_v5")
	dst := make([]byte, 0, 64)
	args := []Arg{UUIDArg(UUIDNamespaceDNS[:]), TextArg([]byte("www.vibedb.io"))}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		var err error
		dst, _, _, err = def.Func.EvalInto(dst[:0], args)
		if err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkPGCryptoDigestSHA256(b *testing.B) {
	m := setupBenchManager(b)
	def, _ := m.LookupScalar("digest")
	dst := make([]byte, 0, 64)
	args := []Arg{BytesArg([]byte("VibeDB zero-alloc cryptographic digest benchmark payload 1234567890")), TextArg([]byte("sha256"))}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		var err error
		dst, _, _, err = def.Func.EvalInto(dst[:0], args)
		if err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkPGCryptoHMACSHA256(b *testing.B) {
	m := setupBenchManager(b)
	def, _ := m.LookupScalar("hmac")
	dst := make([]byte, 0, 64)
	args := []Arg{
		BytesArg([]byte("VibeDB zero-alloc HMAC benchmark payload")),
		BytesArg([]byte("super-secret-signing-key-32bytes")),
		TextArg([]byte("sha256")),
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		var err error
		dst, _, _, err = def.Func.EvalInto(dst[:0], args)
		if err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkCitextCmpASCII(b *testing.B) {
	m := setupBenchManager(b)
	def, _ := m.LookupScalar("citext_cmp")
	dst := make([]byte, 0, 16)
	args := []Arg{TextArg([]byte("PostgreSQL_CaseInsensitive_String")), TextArg([]byte("postgresql_caseinsensitive_string"))}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		var err error
		dst, _, _, err = def.Func.EvalInto(dst[:0], args)
		if err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkCitextCmpUTF8(b *testing.B) {
	m := setupBenchManager(b)
	def, _ := m.LookupScalar("citext_cmp")
	dst := make([]byte, 0, 16)
	args := []Arg{TextArg([]byte("Café Über Μαΐου Datenbank")), TextArg([]byte("CAFÉ ÜBER μαΐου datenbank"))}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		var err error
		dst, _, _, err = def.Func.EvalInto(dst[:0], args)
		if err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkPGTrgmSimilarity(b *testing.B) {
	m := setupBenchManager(b)
	def, _ := m.LookupScalar("similarity")
	dst := make([]byte, 0, 16)
	args := []Arg{TextArg([]byte("distributed postgresql database engine")), TextArg([]byte("distributed postgres storage engine"))}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		var err error
		dst, _, _, err = def.Func.EvalInto(dst[:0], args)
		if err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkVectorCosine1536F32SIMD(b *testing.B) {
	m := setupBenchManager(b)
	def, _ := m.LookupScalar("cosine_distance")
	a := make([]float32, 1536)
	c := make([]float32, 1536)
	for i := range a {
		a[i] = float32(i%17) * 0.1
		c[i] = float32((i+3)%17) * 0.1
	}
	dst := make([]byte, 0, 16)
	args := []Arg{Vector32Arg(a), Vector32Arg(c)}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		var err error
		dst, _, _, err = def.Func.EvalInto(dst[:0], args)
		if err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkVectorCosine1536F32ScalarBaseline(b *testing.B) {
	a := make([]float32, 1536)
	c := make([]float32, 1536)
	for i := range a {
		a[i] = float32(i%17) * 0.1
		c[i] = float32((i+3)%17) * 0.1
	}
	var sink float64
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		sink = cosineDistF32Scalar(a, c)
	}
	_ = sink
}

func BenchmarkVectorL21536F32SIMD(b *testing.B) {
	m := setupBenchManager(b)
	def, _ := m.LookupScalar("l2_distance")
	a := make([]float32, 1536)
	c := make([]float32, 1536)
	for i := range a {
		a[i] = float32(i%17) * 0.1
		c[i] = float32((i+3)%17) * 0.1
	}
	dst := make([]byte, 0, 16)
	args := []Arg{Vector32Arg(a), Vector32Arg(c)}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		var err error
		dst, _, _, err = def.Func.EvalInto(dst[:0], args)
		if err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkVectorL21536F32ScalarBaseline(b *testing.B) {
	a := make([]float32, 1536)
	c := make([]float32, 1536)
	for i := range a {
		a[i] = float32(i%17) * 0.1
		c[i] = float32((i+3)%17) * 0.1
	}
	var sink float64
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		sink = l2DistSqF32Scalar(a, c)
	}
	_ = sink
}

func BenchmarkVectorBatchCosine256x384(b *testing.B) {
	m := setupBenchManager(b)
	const rows = 256
	const dims = 384
	packed := make([]float32, rows*dims)
	query := make([]float32, dims)
	for i := range packed {
		packed[i] = float32(i%19) * 0.1
	}
	for i := range query {
		query[i] = float32(i%11) * 0.2
	}
	inputs := []BatchColumn{
		{Kind: KindVector32, Float32: packed, Dims: dims},
		{Kind: KindVector32, Float32: query, Dims: dims, Broadcast: true},
	}
	var out BatchOutput
	// Warm once so BatchOutput owns backing capacity.
	_ = m.EvalBatch("cosine_distance", rows, inputs, &out)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := m.EvalBatch("cosine_distance", rows, inputs, &out); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkUnaccentASCII(b *testing.B) {
	m := setupBenchManager(b)
	def, _ := m.LookupScalar("unaccent")
	dst := make([]byte, 0, 256)
	args := []Arg{TextArg([]byte("Decreto-Lei n. 10/2024 - Codigo Civil Portugues - Artigo 830 execucao especifica"))}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		var err error
		dst, _, _, err = def.Func.EvalInto(dst[:0], args)
		if err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkUnaccentPortugueseUTF8(b *testing.B) {
	m := setupBenchManager(b)
	def, _ := m.LookupScalar("unaccent")
	dst := make([]byte, 0, 256)
	args := []Arg{TextArg([]byte("Constituição da República Portuguesa — Acórdão do STJ: execução específica, procuração, ação, revogação, férias judiciais"))}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		var err error
		dst, _, _, err = def.Func.EvalInto(dst[:0], args)
		if err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkUnaccentBatch256(b *testing.B) {
	m := setupBenchManager(b)
	const rows = 256
	vals := make([]string, rows)
	for i := range vals {
		vals[i] = "Acórdão do STJ: execução específica de contrato-promessa com sinal e procuração"
	}
	col := buildTestTextBatchColumn(vals)
	inputs := []BatchColumn{col}
	var out BatchOutput
	_ = m.EvalBatch("unaccent", rows, inputs, &out)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := m.EvalBatch("unaccent", rows, inputs, &out); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkLevenshteinASCII(b *testing.B) {
	m := setupBenchManager(b)
	def, _ := m.LookupScalar("levenshtein")
	dst := make([]byte, 0, 16)
	args := []Arg{TextArg([]byte("procuracao")), TextArg([]byte("procurcao"))}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		var err error
		dst, _, _, err = def.Func.EvalInto(dst[:0], args)
		if err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkLevenshteinUTF8(b *testing.B) {
	m := setupBenchManager(b)
	def, _ := m.LookupScalar("levenshtein")
	dst := make([]byte, 0, 16)
	args := []Arg{TextArg([]byte("constituição")), TextArg([]byte("constituicao"))}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		var err error
		dst, _, _, err = def.Func.EvalInto(dst[:0], args)
		if err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkLevenshteinLessEqual(b *testing.B) {
	m := setupBenchManager(b)
	def, _ := m.LookupScalar("levenshtein_less_equal")
	dst := make([]byte, 0, 16)
	args := []Arg{TextArg([]byte("responsabilidade")), TextArg([]byte("responsabilidde")), Int64Arg(2)}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		var err error
		dst, _, _, err = def.Func.EvalInto(dst[:0], args)
		if err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkLevenshteinSoundexAndDMetaphone(b *testing.B) {
	m := setupBenchManager(b)
	snd, _ := m.LookupScalar("soundex")
	dm, _ := m.LookupScalar("dmetaphone")
	dst := make([]byte, 0, 16)
	args := []Arg{TextArg([]byte("Constituição"))}
	b.Run("Soundex", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			var err error
			dst, _, _, err = snd.Func.EvalInto(dst[:0], args)
			if err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("DMetaphone", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			var err error
			dst, _, _, err = dm.Func.EvalInto(dst[:0], args)
			if err != nil {
				b.Fatal(err)
			}
		}
	})
}

func BenchmarkDateRangeContainsDate(b *testing.B) {
	m := setupBenchManager(b)
	def, _ := m.LookupScalar("daterange_contains_date")
	dst := make([]byte, 0, 16)
	args := []Arg{TextArg([]byte("[2018-01-01,2025-01-01)")), TextArg([]byte("2020-06-15"))}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		var err error
		dst, _, _, err = def.Func.EvalInto(dst[:0], args)
		if err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkDateRangeOverlaps(b *testing.B) {
	m := setupBenchManager(b)
	def, _ := m.LookupScalar("daterange_overlaps")
	dst := make([]byte, 0, 16)
	args := []Arg{TextArg([]byte("[2018-01-01,2025-01-01)")), TextArg([]byte("[2020-06-01,)"))}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		var err error
		dst, _, _, err = def.Func.EvalInto(dst[:0], args)
		if err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkDateRangeCanonicalize(b *testing.B) {
	m := setupBenchManager(b)
	def, _ := m.LookupScalar("daterange")
	dst := make([]byte, 0, 32)
	args := []Arg{TextArg([]byte("2020-01-01")), TextArg([]byte("2024-12-31")), TextArg([]byte("[]"))}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		var err error
		dst, _, _, err = def.Func.EvalInto(dst[:0], args)
		if err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkToCharISODate(b *testing.B) {
	m := setupBenchManager(b)
	def, _ := m.LookupScalar("to_char")
	dst := make([]byte, 0, 64)
	args := []Arg{TextArg([]byte("2024-03-15")), TextArg([]byte("YYYY-MM-DD"))}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		var err error
		dst, _, _, err = def.Func.EvalInto(dst[:0], args)
		if err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkToCharFullTimestamp(b *testing.B) {
	m := setupBenchManager(b)
	def, _ := m.LookupScalar("to_char")
	dst := make([]byte, 0, 64)
	args := []Arg{TextArg([]byte("2026-12-12T15:04:05.123456Z")), TextArg([]byte("Dy, DD Mon YYYY HH24:MI:SS TZ"))}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		var err error
		dst, _, _, err = def.Func.EvalInto(dst[:0], args)
		if err != nil {
			b.Fatal(err)
		}
	}
}
