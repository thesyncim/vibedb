package gateway

import (
	"testing"
)

func BenchmarkRewriteInfoSchemaSequencesSQLNoMatch(b *testing.B) {
	sql := "SELECT id, customer_id, total, status, created_at FROM orders WHERE customer_id = $1 AND status = 'paid' ORDER BY created_at DESC LIMIT 20"
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		out, changed := rewriteInfoSchemaSequencesSQL(sql)
		if changed || len(out) != len(sql) {
			b.Fatalf("unexpected rewrite: %v", changed)
		}
	}
}

func BenchmarkNormalizeClusterSequenceName(b *testing.B) {
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		got := normalizeClusterSequenceName("public.orders_id_seq")
		if got != "orders_id_seq" {
			b.Fatalf("got %q", got)
		}
	}
}

func BenchmarkAnchorTouchesGroupParallel(b *testing.B) {
	var touches anchorTouches
	anchors := []uint64{1, 2, 3, 4, 5, 6, 7, 8}
	for _, a := range anchors {
		_ = touches.group(a)
	}
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			t := touches.group(anchors[i&7])
			i++
			if t == nil {
				b.Fatal("nil touch")
			}
		}
	})
}
