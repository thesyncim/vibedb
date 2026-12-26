package snapshotmodel

import (
	"fmt"
	"testing"

	"github.com/thesyncim/vibedb/internal/hlc"
)

func TestStrTableLifecycleAndClone(t *testing.T) {
	var tbl strTable[string]
	if _, ok := tbl.get("k0"); ok {
		t.Fatal("zero-value strTable should be empty")
	}

	const n = 32
	for i := range n {
		tbl.set(fmt.Sprintf("k%02d", i), fmt.Sprintf("v%02d", i))
	}
	for i := range n / 2 {
		tbl.del(fmt.Sprintf("k%02d", i))
	}
	for i := range n / 2 {
		tbl.set(fmt.Sprintf("n%02d", i), fmt.Sprintf("nv%02d", i))
	}
	if len(tbl.entries) != n {
		t.Fatalf("entries len = %d, want %d after free-slot reuse", len(tbl.entries), n)
	}

	cp := tbl.clone()
	tbl.set("k31", "mutated")
	if v, ok := cp.get("k31"); !ok || v != "v31" {
		t.Fatalf("clone mutated: got (%q, %v), want (%q, true)", v, ok, "v31")
	}
	if v, ok := cp.get("k00"); ok {
		t.Fatalf("deleted key present in clone: %q", v)
	}
	if v, ok := cp.get("n00"); !ok || v != "nv00" {
		t.Fatalf("cloned n00 = (%q, %v), want (%q, true)", v, ok, "nv00")
	}
}

func TestReadAtIntoReusesCallerBuffer(t *testing.T) {
	s := &sim{cfg: DefaultConfig(1)}
	r := &replica{}
	ts := hlc.Timestamp{WallTime: 100}
	s.version(r, mutation{key: "a", value: "1"}, ts)
	s.version(r, mutation{key: "b", value: "2"}, ts)
	r.commitClock = ts

	dst := make([]kvReadResult, 0, 4)
	status, got := s.readAtInto(r, ts, []string{"a", "missing", "b"}, true, dst[:0])
	if status != readOK || len(got) != 2 {
		t.Fatalf("readAtInto = (%v, %+v), want OK with 2 entries", status, got)
	}
	if got[0].key != "a" || got[0].value != "1" || got[1].key != "b" || got[1].value != "2" {
		t.Fatalf("unexpected readAtInto values: %+v", got)
	}
}

func BenchmarkSnapshotModelStrTable(b *testing.B) {
	const count = 128
	keys := make([]string, count)
	vals := make([]string, count)
	for i := range count {
		keys[i] = fmt.Sprintf("g0:k%03d", i)
		vals[i] = fmt.Sprintf("val-%03d", i)
	}

	b.Run("strTable_set_get", func(b *testing.B) {
		var tbl strTable[string]
		b.ReportAllocs()
		for b.Loop() {
			for i := range count {
				tbl.set(keys[i], vals[i])
			}
			for i := range count {
				if v, ok := tbl.get(keys[i]); !ok || v != vals[i] {
					b.Fatal("mismatch")
				}
			}
		}
	})
	b.Run("gomap_set_get", func(b *testing.B) {
		m := make(map[string]string)
		b.ReportAllocs()
		for b.Loop() {
			for i := range count {
				m[keys[i]] = vals[i]
			}
			for i := range count {
				if v, ok := m[keys[i]]; !ok || v != vals[i] {
					b.Fatal("mismatch")
				}
			}
		}
	})
}
