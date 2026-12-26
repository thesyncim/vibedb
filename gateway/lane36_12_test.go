package gateway

import (
	"encoding/hex"
	"errors"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/pgwire"
)

func TestCatalogDecodePointZeroAllocAndBounds(t *testing.T) {
	var want distribution.KeyspacePoint
	for i := range want {
		want[i] = byte(i*17 + 3)
	}
	encoded := hex.EncodeToString(want[:])
	got, err := decodePoint(encoded)
	if err != nil {
		t.Fatalf("decodePoint valid: %v", err)
	}
	if got != want {
		t.Fatalf("decodePoint mismatch: got %x want %x", got, want)
	}
	upper, err := decodePoint(strings.ToUpper(encoded))
	if err != nil || upper != want {
		t.Fatalf("decodePoint uppercase: got %x err %v", upper, err)
	}
	if _, err := decodePoint("abc"); !errors.Is(err, hex.ErrLength) {
		t.Fatalf("odd length err = %v, want hex.ErrLength", err)
	}
	if _, err := decodePoint("aabb"); err == nil || !strings.Contains(err.Error(), "bytes, want") {
		t.Fatalf("short length err = %v", err)
	}
	bad := "zz" + encoded[2:]
	if _, err := decodePoint(bad); !errors.Is(err, hex.InvalidByteError('z')) {
		t.Fatalf("invalid byte err = %v, want InvalidByteError('z')", err)
	}
	allocs := testing.AllocsPerRun(100, func() {
		_, _ = decodePoint(encoded)
	})
	if allocs != 0 {
		t.Fatalf("decodePoint allocs = %v, want 0", allocs)
	}
}

func TestClusterCopyColumnarWriterRejectsShortSlabs(t *testing.T) {
	sess := &postgresSession{}
	writer := &clusterCopyColumnarWriter{
		session: sess,
		table:   "t",
		cols:    []string{"c"},
	}
	cases := []struct {
		name string
		slab pgwire.CopyColumnSlab
	}{
		{"int64", pgwire.CopyColumnSlab{Kind: pgwire.CopyStageInt64, Ints: make([]int64, 1)}},
		{"float64", pgwire.CopyColumnSlab{Kind: pgwire.CopyStageFloat64, Floats: make([]float64, 1)}},
		{"bool", pgwire.CopyColumnSlab{Kind: pgwire.CopyStageBool, Bools: make([]bool, 1)}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := writer.WriteBatch(t.Context(), []pgwire.CopyColumnSlab{tc.slab}, 2, 1)
			if err == nil || !strings.Contains(err.Error(), "short") {
				t.Fatalf("WriteBatch(%s) err = %v, want short slab error", tc.name, err)
			}
		})
	}
}

func TestPGWireInlineStmtDualOpenAndCloseOrder(t *testing.T) {
	session, _ := newTypedPostgreSQLSession(t)
	s := session.(*postgresSession)
	preparer := session.(pgwire.BackendSessionParameterPreparer)
	const sql = "SELECT id FROM messages WHERE id = ? ORDER BY id LIMIT 256"
	st1, err := preparer.PrepareWithParameterTypes(t.Context(), sql, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := st1.Close(); err != nil {
		t.Fatal(err)
	}
	// First cache hit should use inlineStmt (not map).
	hit1, err := preparer.PrepareWithParameterTypes(t.Context(), sql, nil)
	if err != nil {
		t.Fatal(err)
	}
	if hit1.(*postgresStatement) != &s.inlineStmt || !s.inlineStmtUsed {
		t.Fatalf("expected inlineStmt to be used for first cache hit")
	}
	// Warm a second cached entry and open both simultaneously.
	st2, err := preparer.PrepareWithParameterTypes(t.Context(), "SELECT id FROM messages WHERE id = ? LIMIT 10", nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := st2.Close(); err != nil {
		t.Fatal(err)
	}
	hit2, err := preparer.PrepareWithParameterTypes(t.Context(), "SELECT id FROM messages WHERE id = ? LIMIT 10", nil)
	if err != nil {
		t.Fatal(err)
	}
	if hit2.(*postgresStatement) == &s.inlineStmt {
		t.Fatalf("expected second concurrent cache hit to allocate outside inlineStmt")
	}
	if len(s.statements) != 1 {
		t.Fatalf("len(s.statements) = %d, want 1", len(s.statements))
	}
	// Close in reverse order and confirm clean release.
	if err := hit1.Close(); err != nil {
		t.Fatal(err)
	}
	if s.inlineStmtUsed {
		t.Fatalf("inlineStmtUsed should be false after close")
	}
	if err := hit2.Close(); err != nil {
		t.Fatal(err)
	}
	if len(s.statements) != 0 {
		t.Fatalf("len(s.statements) = %d, want 0", len(s.statements))
	}
}
