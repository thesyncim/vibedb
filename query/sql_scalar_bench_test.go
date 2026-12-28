package query

import (
	"fmt"
	"testing"
)

func benchmarkScalarFuncQuery(b *testing.B, rows int, sql string) {
	docs := make([]string, rows)
	for i := range docs {
		docs[i] = fmt.Sprintf(
			`{"id":%d,"name":"  Ada Lovelace %d  ","uname":"  Éclair Café %d  ","score":%d.75,"neg":-12.345,"csv":"a,b,c","tags":["alpha","beta","gamma"],"meta":{"nested":{"k":"v%d"},"drop":null}}`,
			i+1, i+1, i+1, i+1, i+1,
		)
	}
	benchmarkScalarFuncDocs(b, docs, sql)
}

func benchmarkScalarFuncDocs(b *testing.B, docs []string, sql string) {
	seg := FromSegment(mustSegment(b, docs...))
	stmt, err := PrepareStatement(sql)
	if err != nil {
		b.Fatalf("PrepareStatement: %v", err)
	}
	defer stmt.Release()

	var exec Exec
	exec.Options.Workers = 1
	for i := 0; i < 3; i++ {
		if _, err := stmt.RunInto(&exec, seg, nil); err != nil {
			b.Fatalf("warm RunInto: %v", err)
		}
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := stmt.RunInto(&exec, seg, nil); err != nil {
			b.Fatalf("RunInto: %v", err)
		}
	}
}

func BenchmarkScalarFuncStringASCII(b *testing.B) {
	benchmarkScalarFuncQuery(b, 256, `
		SELECT LOWER(TRIM(name)), UPPER(LEFT(TRIM(name), 3)),
		       SUBSTR(TRIM(name), 5, 4), REPLACE(TRIM(name), 'Ada', 'Grace'),
		       CONCAT_WS('-', 'u', id, 'ok'), LENGTH(TRIM(name))
		FROM docs
	`)
}

func BenchmarkScalarFuncStringUTF8(b *testing.B) {
	benchmarkScalarFuncQuery(b, 256, `
		SELECT LOWER(TRIM(uname)), UPPER(TRIM(uname)),
		       LENGTH(TRIM(uname)), SUBSTR(TRIM(uname), 1, 6), REVERSE(TRIM(uname))
		FROM docs
	`)
}

func BenchmarkScalarFuncMath(b *testing.B) {
	benchmarkScalarFuncQuery(b, 256, `
		SELECT ABS(neg), ROUND(neg, 2), FLOOR(score), CEIL(score), MOD(id, 7), SQRT(score)
		FROM docs
	`)
}

func BenchmarkScalarFuncJSON(b *testing.B) {
	benchmarkScalarFuncQuery(b, 256, `
		SELECT JSON_BUILD_OBJECT('id', id, 'name', TRIM(name)),
		       JSON_BUILD_ARRAY(id, TRIM(name)),
		       JSON_EXTRACT_PATH_TEXT(meta, 'nested', 'k'),
		       JSON_ARRAY_LENGTH(tags),
		       JSON_STRIP_NULLS(meta),
		       JSONB_SET(meta, '{nested,k}', '"x"')
		FROM docs
	`)
}

func BenchmarkScalarFuncConditionalCast(b *testing.B) {
	benchmarkScalarFuncQuery(b, 256, `
		SELECT COALESCE(NULL, TRIM(name), 'x'), NULLIF(id, 5),
		       GREATEST(id, 10), LEAST(id, 10), CAST(id AS TEXT)
		FROM docs
	`)
}
