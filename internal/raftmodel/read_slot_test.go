package raftmodel

import (
	"errors"
	"testing"
)

func TestPipelinedReadSlotLifetime(t *testing.T) {
	n, _, _ := newTestNode(t, 1, []uint64{1})
	driveCampaign(t, n)
	// A single voter needs no storage messages for a read. Use the
	// pipelined capture path after the synchronous campaign fixture.
	n.async = true
	read := func(key string) []ReadOutcome {
		t.Helper()
		buf := []byte(key)
		if err := n.ReadIndex(buf); err != nil {
			t.Fatal(err)
		}
		clear(buf)
		ready, ok, err := n.CapturePipelinedReady()
		if err != nil || !ok || len(ready.ReadOutcomes) != 1 || ready.ReadOutcomes[0].Err != nil || string(ready.ReadOutcomes[0].Barrier.Context) != key || n.PendingReads() != 0 || n.PendingReadBytes() != 0 {
			t.Fatalf("read %q: %+v %v", key, ready, err)
		}
		return ready.ReadOutcomes
	}
	a := read("0123456789abcdef")
	slot := a[0].slot
	b := read("123456789abcdef0")
	if slot == nil || b[0].slot != nil || string(a[0].Barrier.Context) != "0123456789abcdef" {
		t.Fatal("reused a retained result")
	}
	ReleaseReadOutcomes(a)
	c := read("23456789abcdef01")
	if c[0].slot != slot {
		t.Fatal("released slot not reused")
	}
	ReleaseReadOutcomes(c)
	key := []byte("3456789abcdef012")
	if err := n.ReadIndex(key); err != nil {
		t.Fatal(err)
	}
	if err := n.ReadIndex(key); !errors.Is(err, ErrDuplicateReadContext) {
		t.Fatalf("duplicate: %v", err)
	}
	if n.PendingReads() != 1 || n.PendingReadBytes() != 16 {
		t.Fatal("overlap lost read accounting")
	}
	ready, ok, err := n.CapturePipelinedReady()
	if err != nil || !ok || len(ready.ReadOutcomes) != 1 || string(ready.ReadOutcomes[0].Barrier.Context) != string(key) || n.PendingReads() != 0 {
		t.Fatalf("overlap: %+v %v", ready, err)
	}
}
