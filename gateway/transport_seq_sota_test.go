package gateway

import (
	"sync"
	"testing"
)

func TestRewriteInfoSchemaSequencesSQLZeroAllocAndCases(t *testing.T) {
	noMatch := "SELECT id, customer_id, total, status, created_at FROM orders WHERE customer_id = $1 AND status = 'paid' ORDER BY created_at DESC LIMIT 20"
	if out, changed := rewriteInfoSchemaSequencesSQL(noMatch); changed || out != noMatch {
		t.Fatalf("unexpected rewrite: changed=%v out=%q", changed, out)
	}
	matchCases := []struct {
		in   string
		want string
	}{
		{"SELECT * FROM information_schema.sequences", "SELECT * FROM pg_catalog.information_schema_sequences"},
		{"SELECT * FROM INFORMATION_SCHEMA . SEQUENCES WHERE sequence_name = 'x'", "SELECT * FROM pg_catalog.information_schema_sequences WHERE sequence_name = 'x'"},
		{`SELECT * FROM "information_schema"."sequences"`, "SELECT * FROM pg_catalog.information_schema_sequences"},
		{"SELECT 'information_schema.sequences' AS s", "SELECT 'information_schema.sequences' AS s"},
	}
	for _, tc := range matchCases {
		got, _ := rewriteInfoSchemaSequencesSQL(tc.in)
		if got != tc.want {
			t.Errorf("rewrite(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}
	if got := normalizeClusterSequenceName("PUBLIC.my_seq"); got != "my_seq" {
		t.Fatalf("normalizeClusterSequenceName = %q, want my_seq", got)
	}
	if got := normalizeClusterSequenceName(`"public"."my""seq"`); got != `my"seq` {
		t.Fatalf("normalizeClusterSequenceName quoted = %q", got)
	}
	allocs := testing.AllocsPerRun(200, func() {
		out, changed := rewriteInfoSchemaSequencesSQL(noMatch)
		if changed || len(out) != len(noMatch) {
			t.Fatalf("unexpected rewrite")
		}
	})
	if allocs != 0 {
		t.Fatalf("rewriteInfoSchemaSequencesSQL no-match allocs=%v, want 0", allocs)
	}
	normAllocs := testing.AllocsPerRun(200, func() {
		if got := normalizeClusterSequenceName("public.orders_id_seq"); got != "orders_id_seq" {
			t.Fatalf("got %q", got)
		}
	})
	if normAllocs != 0 {
		t.Fatalf("normalizeClusterSequenceName allocs=%v, want 0", normAllocs)
	}
}

func TestAnchorTouchesRCUStressAndZeroAllocs(t *testing.T) {
	var touches anchorTouches
	for i := uint64(1); i <= 8; i++ {
		_ = touches.group(i)
	}
	allocs := testing.AllocsPerRun(200, func() {
		if touches.group(3) == nil {
			t.Fatal("nil touch")
		}
	})
	if allocs != 0 {
		t.Fatalf("anchorTouches.group allocs=%v, want 0", allocs)
	}
	var wg sync.WaitGroup
	for g := range 16 {
		wg.Go(func() {
			for i := range 1000 {
				id := uint64((g*13 + i) % 32)
				if touches.group(id) == nil {
					t.Errorf("nil touch for %d", id)
				}
			}
		})
	}
	wg.Wait()
	if got := touches.group(5); got != touches.group(5) {
		t.Fatal("anchorTouches returned inconsistent pointer")
	}
}
