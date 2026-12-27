package sqlfunc

import "testing"

var benchSink Value

func BenchmarkImmutableUnaccent(b *testing.B) {
	reg := NewRegistry()
	fn, err := reg.RegisterDDL(ddlImmutableUnaccent)
	if err != nil {
		b.Fatal(err)
	}
	args := []Value{TextValue([]byte("Acórdão n.º 42/2024 — Contratação Pública"))}
	s := NewEvalScratch()
	if _, err := fn.EvalInto(args, s); err != nil {
		b.Fatal(err)
	}

	var last Value
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		last, err = fn.EvalInto(args, s)
		if err != nil {
			b.Fatal(err)
		}
	}
	b.StopTimer()
	benchSink = last
	if sec := b.Elapsed().Seconds(); sec > 0 {
		b.ReportMetric(float64(b.N)/sec/1e6, "Mops/s")
	}
}

func BenchmarkImmutableUnaccentStrictNull(b *testing.B) {
	reg := NewRegistry()
	fn, err := reg.RegisterDDL(ddlImmutableUnaccent)
	if err != nil {
		b.Fatal(err)
	}
	args := []Value{NullValue()}
	s := NewEvalScratch()

	var last Value
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		last, err = fn.EvalInto(args, s)
		if err != nil {
			b.Fatal(err)
		}
	}
	b.StopTimer()
	benchSink = last
	if sec := b.Elapsed().Seconds(); sec > 0 {
		b.ReportMetric(float64(b.N)/sec/1e6, "Mops/s")
	}
}

func BenchmarkImmutableJoinArrJSON(b *testing.B) {
	reg := NewRegistry()
	fn, err := reg.RegisterDDL(ddlImmutableJoinArr)
	if err != nil {
		b.Fatal(err)
	}
	args := []Value{ArrayValue([]byte(`["Constituição","República","Portuguesa","Contratação","Pública"]`))}
	s := NewEvalScratch()
	if _, err := fn.EvalInto(args, s); err != nil {
		b.Fatal(err)
	}

	var last Value
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		last, err = fn.EvalInto(args, s)
		if err != nil {
			b.Fatal(err)
		}
	}
	b.StopTimer()
	benchSink = last
	if sec := b.Elapsed().Seconds(); sec > 0 {
		b.ReportMetric(float64(b.N)/sec/1e6, "Mops/s")
	}
}

func BenchmarkImmutableJoinArrPG(b *testing.B) {
	reg := NewRegistry()
	fn, err := reg.RegisterDDL(ddlImmutableJoinArr)
	if err != nil {
		b.Fatal(err)
	}
	args := []Value{TextValue([]byte(`{Constituição,República,Portuguesa,"Contratação Pública"}`))}
	s := NewEvalScratch()
	if _, err := fn.EvalInto(args, s); err != nil {
		b.Fatal(err)
	}

	var last Value
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		last, err = fn.EvalInto(args, s)
		if err != nil {
			b.Fatal(err)
		}
	}
	b.StopTimer()
	benchSink = last
	if sec := b.Elapsed().Seconds(); sec > 0 {
		b.ReportMetric(float64(b.N)/sec/1e6, "Mops/s")
	}
}

func BenchmarkCanonicalizePTDiplomaRef(b *testing.B) {
	reg := NewRegistry()
	fn, err := reg.RegisterDDL(ddlCanonicalizePTDiplomaRef)
	if err != nil {
		b.Fatal(err)
	}
	args := []Value{TextValue([]byte("  Decreto-Lei  ")), TextValue([]byte("  42-a/2024  "))}
	s := NewEvalScratch()
	if _, err := fn.EvalInto(args, s); err != nil {
		b.Fatal(err)
	}

	var last Value
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		last, err = fn.EvalInto(args, s)
		if err != nil {
			b.Fatal(err)
		}
	}
	b.StopTimer()
	benchSink = last
	if sec := b.Elapsed().Seconds(); sec > 0 {
		b.ReportMetric(float64(b.N)/sec/1e6, "Mops/s")
	}
}

func BenchmarkComplexPLpgSQLDiplomaRef(b *testing.B) {
	reg := NewRegistry()
	fn, err := reg.RegisterDDL(ddlComplexPTDiplomaRef)
	if err != nil {
		b.Fatal(err)
	}
	args := []Value{TextValue([]byte("  Decreto-Lei  ")), TextValue([]byte("  n.º 42-A / 2024  "))}
	s := NewEvalScratch()
	if _, err := fn.EvalInto(args, s); err != nil {
		b.Fatal(err)
	}

	var last Value
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		last, err = fn.EvalInto(args, s)
		if err != nil {
			b.Fatal(err)
		}
	}
	b.StopTimer()
	benchSink = last
	if sec := b.Elapsed().Seconds(); sec > 0 {
		b.ReportMetric(float64(b.N)/sec/1e6, "Mops/s")
	}
}
