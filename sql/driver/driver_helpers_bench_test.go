package driver

import "testing"

func BenchmarkParsePortalCommandMiss(b *testing.B) {
	stmts := []string{
		"SELECT id, name FROM orders WHERE id = $1",
		"INSERT INTO orders (id, amount) VALUES ($1, $2)",
		"UPDATE orders SET amount = $1 WHERE id = $2",
		"DELETE FROM orders WHERE id = $1",
	}
	b.ReportAllocs()
	b.ResetTimer()
	var ok bool
	for i := 0; i < b.N; i++ {
		_, ok, _ = ParsePortalCommand(stmts[i%len(stmts)])
	}
	if ok {
		b.Fatal("expected miss")
	}
}

func BenchmarkClassifyTypedSQLType(b *testing.B) {
	types := []string{"INTEGER", "bigint", "vector(1536)", "uuid", "bytea", "date", "text", "smallint", "timetz", "interval"}
	b.ReportAllocs()
	b.ResetTimer()
	var k typedColumnKind
	for i := 0; i < b.N; i++ {
		k, _ = classifyTypedSQLType(types[i%len(types)])
	}
	_ = k
}

func BenchmarkRoundJSONNumberToInteger(b *testing.B) {
	inputs := [][]byte{
		[]byte("12345.6789"),
		[]byte("-987654321.5"),
		[]byte("42.499999999"),
		[]byte("-0.4"),
		[]byte("-0.5"),
		[]byte("10000000000000.51"),
	}
	b.ReportAllocs()
	b.ResetTimer()
	var ok bool
	for i := 0; i < b.N; i++ {
		_, ok = roundJSONNumberToInteger(inputs[i%len(inputs)])
	}
	if !ok {
		b.Fatal("expected ok")
	}
}

func BenchmarkParseStaticDefaultLiteralJSON(b *testing.B) {
	inputs := []string{"NULL", "true", "FALSE", "'hello world'", "42"}
	b.ReportAllocs()
	b.ResetTimer()
	var ok bool
	for i := 0; i < b.N; i++ {
		_, ok = parseStaticDefaultLiteralJSON(inputs[i%len(inputs)])
	}
	if !ok {
		b.Fatal("expected ok")
	}
}

func BenchmarkPGCatalogPrefixCheck(b *testing.B) {
	names := []string{"orders", "pg_catalog.pg_class", "PG_CATALOG.pg_roles", "users", "public_items"}
	b.ReportAllocs()
	b.ResetTimer()
	var sink bool
	for i := 0; i < b.N; i++ {
		sink = hasPrefixFoldASCII(names[i%len(names)], "pg_catalog.")
	}
	_ = sink
}
