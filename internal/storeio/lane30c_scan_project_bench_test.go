package storeio

import (
	"fmt"
	"testing"
)

func TestLane30CSWARParseCompactPointRaw(t *testing.T) {
	// Clean strings across 0..48 bytes, including UTF-8 and 0x7f.
	for n := 0; n <= 48; n++ {
		raw := make([]byte, n+2)
		raw[0] = '"'
		for i := range n {
			raw[1+i] = 'a' + byte(i%26)
		}
		raw[n+1] = '"'
		v, ok := parseCompactPointRaw(raw)
		if !ok || v.Kind != CompactPointString || len(v.Text) != n {
			t.Fatalf("len=%d failed: ok=%v kind=%v", n, ok, v.Kind)
		}
	}
	// UTF-8 multi-byte characters and 0x7f must be accepted.
	for _, s := range []string{`"café"`, `"hello🚀world123456"`, "\"abc\x7fdefghij\""} {
		if v, ok := parseCompactPointRaw([]byte(s)); !ok || v.Kind != CompactPointString {
			t.Fatalf("expected valid string for %q", s)
		}
	}
	// Control bytes, embedded quote, and backslash at every byte lane 0..17 must be rejected.
	for pos := 0; pos <= 17; pos++ {
		for _, bad := range []byte{0x00, 0x09, 0x0a, 0x1f, '"', '\\'} {
			raw := make([]byte, 1+pos+1+10+1)
			raw[0] = '"'
			for i := range pos {
				raw[1+i] = 'x'
			}
			raw[1+pos] = bad
			for i := range 10 {
				raw[2+pos+i] = 'y'
			}
			raw[len(raw)-1] = '"'
			if _, ok := parseCompactPointRaw(raw); ok {
				t.Fatalf("accepted bad byte 0x%02x at pos=%d", bad, pos)
			}
		}
	}
}

func BenchmarkLane30CPointProject(b *testing.B) {
	const rows = 256
	keys := make([]string, rows)
	docs := make([]string, rows)
	for i := range rows {
		keys[i] = fmt.Sprintf("tenant-alpha/events/evt-%08d", i+1)
		docs[i] = fmt.Sprintf(
			`{"tenant_id":1,"event_id":"evt-%08d","entity_id":"ent-000020","account_id":"acct-%05d","kind":"note","body":"scheduled maintenance window completed for shard group %d with latency metrics nominal across primary and standby replicas","reply_count":%d,"pinned":%t,"created_at":%d,"updated_at":%d}`,
			i+1, i%32, i%32, i%5, i%9 == 0, 1700000000000+int64(i)*10, 1700000000004+int64(i)*10,
		)
	}
	view := buildTestCompactStripe(b, keys, docs)
	needles := make([][]byte, rows)
	for i := range rows {
		needles[i] = []byte(keys[i])
	}
	projKeys := []string{"event_id", "account_id", "kind", "created_at"}
	var dst [4]CompactPointValue
	var sc CompactPointScratch

	b.Run("FindKeyPointScratch", func(b *testing.B) {
		b.ReportAllocs()
		i := 0
		for b.Loop() {
			rank, found := view.FindKeyPointScratch(needles[i], &sc)
			if !found || rank != i {
				b.Fatalf("i=%d got rank=%d found=%v", i, rank, found)
			}
			i = (i + 1) & (rows - 1)
		}
	})
	b.Run("ProjectPointFields", func(b *testing.B) {
		b.ReportAllocs()
		i := 0
		var sink int64
		for b.Loop() {
			wv, found, supported := view.ProjectPointFields(i, "event_id", projKeys, dst[:], &sc)
			if !supported || !found || wv.Kind != CompactPointString {
				b.Fatalf("i=%d supported=%v found=%v kind=%v", i, supported, found, wv.Kind)
			}
			sink += dst[3].IntVal
			i = (i + 1) & (rows - 1)
		}
		_ = sink
	})
}

func BenchmarkLane30CPointParseRawString(b *testing.B) {
	raw := []byte(`"scheduled maintenance window completed for shard group 12 with latency metrics nominal"`)
	b.SetBytes(int64(len(raw)))
	b.ReportAllocs()
	var sink int
	for b.Loop() {
		v, ok := parseCompactPointRaw(raw)
		if !ok {
			b.Fatal("parse failed")
		}
		sink += len(v.Text)
	}
	_ = sink
}
