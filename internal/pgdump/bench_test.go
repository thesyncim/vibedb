package pgdump

import (
	"bytes"
	"strings"
	"testing"
)

func buildBenchCopyRow(escaped bool) []byte {
	var b strings.Builder
	b.WriteString("12345678\t")
	b.WriteString("2026-12-22 10:20:30.123456+00\t")
	b.WriteString("aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee\t")
	b.WriteString("active\t")
	if escaped {
		b.WriteString("Long prose field with \\n escaped newlines \\t tabs and \\\\ backslashes repeated ")
		b.WriteString(strings.Repeat("clean ASCII payload segment without escapes; ", 12))
		b.WriteString("trailing \\r\\n end\t")
	} else {
		b.WriteString(strings.Repeat("clean ASCII payload segment without escapes; ", 14))
		b.WriteString("end\t")
	}
	b.WriteString("\\N\t42.99\n")
	return []byte(b.String())
}

func buildBenchPGArray(quoted bool) []byte {
	if quoted {
		return []byte(`{"` + strings.Repeat("direito civil e processo civil, ", 12) + `art. 1.º","` + strings.Repeat("jurisprudencia consolidada ", 12) + `\"caput\"","terceiro elemento longo sem escape"}`)
	}
	return []byte(`{` + strings.Repeat("alpha_beta_gamma_delta_", 10) + `,` + strings.Repeat("epsilon_zeta_eta_theta_", 10) + `,NULL,final}`)
}

func buildBenchSQLDump() []byte {
	var b strings.Builder
	b.WriteString("-- PostgreSQL database dump\n")
	b.WriteString("CREATE TABLE public.docs (id bigint PRIMARY KEY, body text, meta jsonb);\n")
	stmt := "INSERT INTO public.docs (id, body, meta) VALUES (1, '" +
		strings.Repeat("The quick brown fox jumps over the lazy dog. ", 24) +
		"', '{\"k\":\"" + strings.Repeat("value_", 32) + "\"}');\n"
	for range 64 {
		b.WriteString(stmt)
	}
	fn := "CREATE FUNCTION public.f() RETURNS void LANGUAGE plpgsql AS $$\n" +
		strings.Repeat("  PERFORM 1; -- comment inside dollar quote with text\n", 40) +
		"$$;\n"
	b.WriteString(fn)
	return []byte(b.String())
}

func BenchmarkDecodeCopyRowClean(b *testing.B) {
	line := buildBenchCopyRow(false)
	var scratch CopyRowScratch
	_ = DecodeCopyRow(line, &scratch)
	b.SetBytes(int64(len(line)))
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		if err := DecodeCopyRow(line, &scratch); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkDecodeCopyRowEscaped(b *testing.B) {
	line := buildBenchCopyRow(true)
	var scratch CopyRowScratch
	_ = DecodeCopyRow(line, &scratch)
	b.SetBytes(int64(len(line)))
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		if err := DecodeCopyRow(line, &scratch); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkAppendPGArrayToJSONQuoted(b *testing.B) {
	src := buildBenchPGArray(true)
	dst := make([]byte, 0, len(src)*2)
	b.SetBytes(int64(len(src)))
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		var err error
		dst, err = AppendPGArrayToJSON(dst[:0], src)
		if err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkAppendPGArrayToJSONUnquoted(b *testing.B) {
	src := buildBenchPGArray(false)
	dst := make([]byte, 0, len(src)*2)
	b.SetBytes(int64(len(src)))
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		var err error
		dst, err = AppendPGArrayToJSON(dst[:0], src)
		if err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkStreamReaderNextStatement(b *testing.B) {
	dump := buildBenchSQLDump()
	b.SetBytes(int64(len(dump)))
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		sr := NewStreamReader(bytes.NewReader(dump))
		for {
			_, _, _, err := sr.NextStatement()
			if err != nil {
				break
			}
		}
	}
}
