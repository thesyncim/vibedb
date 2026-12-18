package distributedtxn

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/thesyncim/vibedb/internal/hlc"
)

func TestScanPrefixPageShadowAndGC(t *testing.T) {
	ctx := t.Context()
	coord, _, part, clock := newTestCoordinator(t, nil, 0, IsolationSerializable)
	ts := clock.Now()
	part.DirectDelete(1, []byte("ab"), ts)
	for _, k := range []string{"ac", "ad", "ae", "zz"} {
		part.DirectPut(1, []byte(k), []byte(k), ts)
	}
	tx, err := coord.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	if err := tx.Put(ctx, 1, []byte("ac"), []byte("new")); err != nil {
		t.Fatal(err)
	}
	if err := tx.Delete(ctx, 1, []byte("ad")); err != nil {
		t.Fatal(err)
	}
	if err := tx.Put(ctx, 1, []byte("af"), []byte("own")); err != nil {
		t.Fatal(err)
	}
	var scratch ScanScratch
	var c ScanCursor
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if _, _, err := tx.ScanPrefixPage(canceled, 1, []byte("a"), &c, 1, &scratch); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	seen := map[string]bool{}
	live := map[string]string{}
	for page := 0; ; page++ {
		keys, done, err := tx.ScanPrefixPage(ctx, 1, []byte("a"), &c, 1, &scratch)
		if err != nil || len(keys) > 1 || page > 12 {
			t.Fatalf("page %d: %q, %v", page, keys, err)
		}
		if len(keys) > 0 {
			k := string(keys[0])
			if seen[k] {
				t.Fatal("duplicate", k)
			}
			seen[k] = true
			vals, ok, err := tx.ReadBatchInto(ctx, 1, keys, &scratch)
			if err != nil {
				t.Fatal(err)
			}
			if ok[0] {
				live[k] = string(vals[0])
			}
			keys[0][0] = 'x'
		}
		if page == 0 {
			part.GC(1, ts)
			part.DirectPut(1, []byte("az"), []byte("late"), clock.Now())
		}
		if done {
			break
		}
	}
	if len(seen) != 5 || !seen["ab"] || !seen["ad"] || len(live) != 3 || live["ac"] != "new" || live["ae"] != "ae" || live["af"] != "own" {
		t.Fatalf("seen %v live %v", seen, live)
	}
}

func TestScanPrefixPageSparse(t *testing.T) {
	ctx := t.Context()
	coord, _, part, clock := newTestCoordinator(t, nil, 0, IsolationSerializable)
	ts := clock.Now()
	for i := range 1100 {
		part.DirectPut(1, []byte(fmt.Sprintf("a%d", i)), nil, ts)
	}
	part.DirectPut(1, []byte("b"), nil, ts)
	tx, err := coord.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	var scratch ScanScratch
	var c ScanCursor
	for range 2 {
		c.Reset()
		keys, done, err := tx.ScanPrefixPage(ctx, 1, []byte("b"), &c, 8, &scratch)
		if err != nil || done || len(keys) != 0 {
			t.Fatal(keys, done, err)
		}
		keys, done, err = tx.ScanPrefixPage(ctx, 1, []byte("b"), &c, 8, &scratch)
		if err != nil || !done || len(keys) != 1 || string(keys[0]) != "b" {
			t.Fatal(keys, done, err)
		}
	}
}

func BenchmarkScanPrefixPage(b *testing.B) {
	ctx := b.Context()
	part := NewMemoryParticipantStore()
	clock := hlc.NewClock(nil, 0)
	coord, err := NewInteractiveCoordinator(InteractiveConfig{Clock: clock, Decisions: NewMemoryDecisionStore(), Participants: part, Isolation: IsolationSerializable})
	if err != nil {
		b.Fatal(err)
	}
	ts := clock.Now()
	const n = 4096
	for i := range n {
		part.DirectPut(1, []byte(fmt.Sprintf("a%04d", i)), nil, ts)
	}
	tx, err := coord.Begin(ctx)
	if err != nil {
		b.Fatal(err)
	}
	defer tx.Rollback(ctx)
	var scratch ScanScratch
	var c ScanCursor
	prefix := []byte("a")
	for _, name := range []string{"whole", "paged", "first"} {
		b.Run(name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				if name == "whole" {
					keys, err := tx.ScanPrefixKeysInto(ctx, 1, prefix, &scratch)
					if err != nil || len(keys) != n {
						b.Fatal(len(keys), err)
					}
					continue
				}
				c.Reset()
				count := 0
				for {
					keys, done, err := tx.ScanPrefixPage(ctx, 1, prefix, &c, 32, &scratch)
					if err != nil {
						b.Fatal(err)
					}
					count += len(keys)
					if done || name == "first" {
						break
					}
				}
				if name == "first" && count != 32 || name == "paged" && count != n {
					b.Fatal(count)
				}
			}
		})
	}
}
