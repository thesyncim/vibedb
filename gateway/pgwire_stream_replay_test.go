package gateway

import (
	"context"
	"errors"
	"os"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/store"
)

func TestJoinReplaySpill(t *testing.T) {
	var r joinReplay
	defer r.close()
	var b store.ScanBatch
	s := distributedRowStream{batch: &b, ctx: t.Context()}
	for i := range 5 {
		b.Reset()
		for range 3 {
			if _, err := b.Append([]byte(`{"n":"` + strings.Repeat("x", 100+i*2000) + `"}`)); err != nil {
				t.Fatal(err)
			}
		}
		if err := r.save(&b); err != nil {
			t.Fatal(err)
		}
		if err := r.record(1 << (i % 3)); err != nil {
			t.Fatal(err)
		}
	}
	if r.file == nil {
		t.Fatal("expected spill")
	}
	path := r.file.Name()
	r.exhausted = true
	for pass := range 2 {
		r.rewind()
		r.anti = pass == 1
		for i := range 5 {
			ok, err := r.read(&s, 3)
			if err != nil || !ok || r.done() != (i == 4) {
				t.Fatalf("page %d: %v %v", i, ok, err)
			}
			want := uint64(1 << (i % 3))
			if pass == 1 {
				want |= 1
			}
			if r.matched != want {
				t.Fatalf("mask %b want %b", r.matched, want)
			}
			n := 3
			if pass == 1 {
				n = 1
				if want == 1 {
					n = 2
				}
			}
			if got := b.Snapshot().Len(); got != n {
				t.Fatalf("got %d want %d", got, n)
			}
			if err = r.record(1); err != nil {
				t.Fatal(err)
			}
		}
	}
	r.rewind()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	s.ctx = ctx
	if _, err := r.read(&s, 3); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	s.ctx = t.Context()
	if err := r.file.Truncate(100); err != nil {
		t.Fatal(err)
	}
	if _, err := r.read(&s, 3); err == nil {
		t.Fatal("accepted truncated data")
	}
	r.close()
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatalf("spill path: %v", err)
	}
}

func BenchmarkJoinReplay(b *testing.B) {
	for _, tc := range []struct {
		name string
		size int
	}{{"memory", 32}, {"spill", 1024}} {
		b.Run(tc.name, func(b *testing.B) {
			var batch store.ScanBatch
			doc := []byte(`{"n":"` + strings.Repeat("x", tc.size) + `"}`)
			for range readPageRows {
				if _, err := batch.Append(doc); err != nil {
					b.Fatal(err)
				}
			}
			var r joinReplay
			defer r.close()
			for range 4 {
				if err := r.save(&batch); err != nil {
					b.Fatal(err)
				}
			}
			r.exhausted = true
			s := distributedRowStream{batch: &batch, ctx: b.Context()}
			b.ReportAllocs()
			b.SetBytes(r.end)
			for b.Loop() {
				r.rewind()
				for !r.done() {
					if ok, err := r.read(&s, readPageRows); err != nil || !ok {
						b.Fatalf("read: %v %v", ok, err)
					}
				}
			}
		})
	}
}
