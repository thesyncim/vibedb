package driver

import (
	"strings"
	"testing"
	"time"
)

func TestFoldBuffer(t *testing.T) {
	var b foldBuffer
	for _, token := range []string{"", "User_ID", "INT4", "\x00A\x7fz", "iİẞΣσ", "µS", "\xffFoo", strings.Repeat("ABcd", len(b)/4), strings.Repeat("Xt", len(b))} {
		if got, want := b.lower(token), strings.ToLower(token); got != want {
			t.Errorf("lower(%q) = %q, want %q", token, got, want)
		}
		if got, want := b.upper(token), strings.ToUpper(token); got != want {
			t.Errorf("upper(%q) = %q, want %q", token, got, want)
		}
	}
	for _, s := range []string{"NEXTVAL('seq')", "not_nextval() + NextVal \t('x')", "(nExTvAl())"} {
		if !containsSQLFuncCallFold(s, "nextval") {
			t.Errorf("missed call in %q", s)
		}
	}
	for _, s := range []string{"_NEXTVAL()", "NEXTVALUE()", "XNextval()", "nextval", "not_nextval() + xNextval()"} {
		if containsSQLFuncCallFold(s, "nextval") {
			t.Errorf("unexpected call in %q", s)
		}
	}
}

func TestDriverTokenFoldingZeroAlloc(t *testing.T) {
	assertZeroAllocs(t, "driver tokens", 100, func() {
		if !isVirtualCatalogTextColumn("COLUMN_NAME") || !isVirtualCatalogBoolColumn("RolInHerit") ||
			fastIntBits("InTeGeR") != 32 || !isTemporalPartitionType("timestampTZ") || !isNumericPartitionType("double precision") {
			t.Fatal("mixed-case token rejected")
		}
		cmd, ok, err := ParsePortalCommand("FETCH RELATIVE -2 FROM c")
		if err != nil || !ok || cmd.direction != "relative" || cmd.count != -2 || cmd.Name != "c" {
			t.Fatal("mixed-case fetch rejected")
		}
		field := schemaFieldMeta{SQLType: "VaRChaR(64)"}
		if kind, ok := field.resolveCopyExportColKind(); !ok || kind != ceText {
			t.Fatal("COPY type rejected")
		}
		if n, err := parsePartitionDuration("1H30M"); err != nil || n != int64(90*time.Minute) {
			t.Fatal("compound duration rejected")
		}
		if n, err := parsePartitionDuration("2W"); err != nil || n != int64(14*24*time.Hour) {
			t.Fatal("week duration rejected")
		}
	})
}

func BenchmarkDriverTokenFolding(b *testing.B) {
	b.ReportAllocs()
	for b.Loop() {
		if !isVirtualCatalogTextColumn("COLUMN_NAME") || fastIntBits("InTeGeR") != 32 || !isTemporalPartitionType("timestampTZ") {
			b.Fatal("mixed-case token rejected")
		}
	}
}
