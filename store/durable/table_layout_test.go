package durable

import (
	"reflect"
	"testing"
)

func TestTableLayoutCacheLineIsolation(t *testing.T) {
	typ := reflect.TypeOf(Table{})
	field := func(name string) reflect.StructField {
		f, ok := typ.FieldByName(name)
		if !ok {
			t.Fatalf("Table missing expected field %q", name)
		}
		return f
	}

	hot := field("tableHotRead")
	write := field("tableWriteLane")
	idx := field("tableIndexes")
	tel := field("tableTelemetry")
	enc := field("exactPackEncoder")

	// Find the last hot-lane field (including literal fields declared before pad 1).
	hotEnd := uintptr(0)
	for i := range typ.NumField() {
		f := typ.Field(i)
		if f.Offset >= write.Offset {
			break
		}
		if f.Name == "_" {
			break
		}
		end := f.Offset + f.Type.Size()
		if end > hotEnd {
			hotEnd = end
		}
	}
	writeEnd := uintptr(0)
	for i := range typ.NumField() {
		f := typ.Field(i)
		if f.Offset < write.Offset {
			continue
		}
		if f.Offset >= idx.Offset || f.Name == "_" {
			break
		}
		end := f.Offset + f.Type.Size()
		if end > writeEnd {
			writeEnd = end
		}
	}
	idxEnd := uintptr(0)
	for i := range typ.NumField() {
		f := typ.Field(i)
		if f.Offset < idx.Offset {
			continue
		}
		if f.Offset >= tel.Offset || f.Name == "_" {
			break
		}
		end := f.Offset + f.Type.Size()
		if end > idxEnd {
			idxEnd = end
		}
	}

	if got := write.Offset - hotEnd; got < 64 {
		t.Fatalf("hot/write pad = %d B, want >= 64 B (hotEnd=%d writeStart=%d)", got, hotEnd, write.Offset)
	}
	if got := idx.Offset - writeEnd; got < 64 {
		t.Fatalf("write/indexes pad = %d B, want >= 64 B (writeEnd=%d idxStart=%d)", got, writeEnd, idx.Offset)
	}
	if got := tel.Offset - idxEnd; got < 64 {
		t.Fatalf("indexes/telemetry pad = %d B, want >= 64 B (idxEnd=%d telStart=%d)", got, idxEnd, tel.Offset)
	}
	if hot.Offset != 0 {
		t.Fatalf("tableHotRead offset = %d, want 0", hot.Offset)
	}
	if enc.Offset < tel.Offset+tel.Type.Size() {
		t.Fatalf("exactPackEncoder offset = %d, want >= %d", enc.Offset, tel.Offset+tel.Type.Size())
	}

	// Verify 8-byte alignment for atomic.Uint64-bearing regions (32-bit safety).
	for _, region := range []struct {
		name string
		f    reflect.StructField
	}{
		{"tableHotRead", hot},
		{"tableWriteLane", write},
		{"tableIndexes", idx},
		{"tableTelemetry", tel},
	} {
		if region.f.Offset%8 != 0 {
			t.Fatalf("%s offset %d is not 8-byte aligned", region.name, region.f.Offset)
		}
	}

	// Verify hot and write lanes share zero 64-byte cache lines.
	if (hotEnd-1)/64 >= write.Offset/64 {
		t.Fatalf("hotEnd %d and writeStart %d share a 64-byte cache line", hotEnd-1, write.Offset)
	}

	t.Logf("Table size=%d B | hot=%d..%d (sub=%d B) | write=%d..%d (sub=%d B) | indexes=%d..%d (sub=%d B) | telemetry=%d..%d (sub=%d B) | tail=%d..%d",
		typ.Size(),
		hot.Offset, hotEnd, hot.Type.Size(),
		write.Offset, writeEnd, write.Type.Size(),
		idx.Offset, idxEnd, idx.Type.Size(),
		tel.Offset, tel.Offset+tel.Type.Size(), tel.Type.Size(),
		enc.Offset, enc.Offset+enc.Type.Size(),
	)
}
