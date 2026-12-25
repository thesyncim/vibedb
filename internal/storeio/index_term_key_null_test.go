package storeio

import "testing"

func BenchmarkIndexTermKeyContainsNull(b *testing.B) {
	key, ok := AppendIndexTermKey(nil, []IndexTermComponent{{Kind: IndexTermNumber, Direction: IndexTermAscending, JSON: []byte("123456789")}})
	if !ok {
		b.Fatal("key")
	}
	b.ReportAllocs()
	for b.Loop() {
		if null, valid := IndexTermKeyContainsNull(key); null || !valid {
			b.Fatal(null, valid)
		}
	}
}
