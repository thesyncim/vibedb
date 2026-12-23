package dbjob

import (
	"fmt"
	"testing"
)

func codecBenchDirectory() directory {
	d := directory{Revision: 42}
	for i := range 4 {
		d.Active = append(d.Active, Record{
			Info: Info{
				ID:        uint64(i + 1),
				Kind:      Schema,
				Table:     fmt.Sprintf("table_%d", i),
				Operation: "CREATE INDEX",
				State:     "running",
				Progress:  uint64(i * 100),
			},
			Owner:       "alice",
			Coordinator: "node-1",
			Checkpoint:  "cp-token-0123456789",
			Pulse:       40,
			Attempt:     2,
			Plan:        "plan-digest-0123456789abcdef",
		})
	}
	for i := range historyLimit {
		d.History = append(d.History, Record{
			Info: Info{
				ID:        uint64(100 + i),
				Kind:      Schema,
				Table:     fmt.Sprintf("orders_%d", i%8),
				Operation: "ALTER TABLE",
				State:     "succeeded",
				Progress:  uint64(i * 10),
			},
			Owner:       "alice",
			Coordinator: "node-1",
			Pulse:       uint64(i),
		})
	}
	return d
}

func BenchmarkEncodeIntoWarm(b *testing.B) {
	d := codecBenchDirectory()
	buf, err := encodeInto(nil, &d)
	if err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	for b.Loop() {
		out, err := encodeInto(buf, &d)
		if err != nil || len(out) == 0 {
			b.Fatal(err)
		}
		buf = out
	}
}

func BenchmarkDecodeIntoWarm(b *testing.B) {
	d := codecBenchDirectory()
	raw, err := encode(&d)
	if err != nil {
		b.Fatal(err)
	}
	rows := make([]Record, len(d.Active)+len(d.History)+2)
	var got directory
	b.ReportAllocs()
	for b.Loop() {
		if err := decodeInto(raw, &got, rows); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkFileStorePrepareWarm(b *testing.B) {
	d := codecBenchDirectory()
	raw, err := encode(&d)
	if err != nil {
		b.Fatal(err)
	}
	f := &FileStore{current: raw}
	// Warm up scratch and rows buffers.
	if _, err := f.prepare(func(dir *directory) (bool, error) {
		dir.Active[0].Progress++
		return true, nil
	}); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	for b.Loop() {
		buf, err := f.prepare(func(dir *directory) (bool, error) {
			dir.Active[0].Progress++
			return true, nil
		})
		if err != nil || len(buf) == 0 {
			b.Fatal(err)
		}
	}
}
