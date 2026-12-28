package query

import (
	"fmt"
	"os"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/internal/memlife"
	"github.com/thesyncim/vibedb/store"
)

type countingPortalDisk struct {
	inner  portalDisk
	writes int
	reads  int
}

func (d *countingPortalDisk) Write(p []byte) (int, error) {
	d.writes++
	return d.inner.Write(p)
}

func (d *countingPortalDisk) ReadAt(p []byte, off int64) (int, error) {
	d.reads++
	return d.inner.ReadAt(p, off)
}

func (d *countingPortalDisk) Seek(off int64, whence int) (int64, error) {
	return d.inner.Seek(off, whence)
}

func (d *countingPortalDisk) Truncate(n int64) error { return d.inner.Truncate(n) }
func (d *countingPortalDisk) Close() error           { return d.inner.Close() }

func TestGroupBatchCoalescedDiskSpill(t *testing.T) {
	// Pad group keys so the batch spills well past the 256 KiB write buffer
	// into disk-backed runs and exercises coalesced ReadAt refills.
	pad := strings.Repeat("x", 180)
	const n = 2200

	s, err := PrepareStatement("SELECT g, COUNT(*), SUM(n) FROM docs GROUP BY g")
	if err != nil {
		t.Fatal(err)
	}
	defer s.Release()

	dir := t.TempDir()
	var e Exec
	defer e.Release()
	e.Options.IntermediateBytes = 256 << 10
	e.Options.SpillDirectory = dir

	var a AggregatePages
	a.EnableGroupSpill()
	defer a.Close()

	var seg store.Segment
	for i := range n {
		doc := fmt.Sprintf(`{"g":"%05d-%s","n":%d}`, (i*37)%n, pad, i)
		if _, err := seg.Append([]byte(doc)); err != nil {
			t.Fatal(err)
		}
		if seg.Len() == 64 {
			if err := a.Add(s, &e, &seg, nil); err != nil {
				t.Fatal(err)
			}
			seg.Reset()
		}
	}
	if seg.Len() > 0 {
		if err := a.Add(s, &e, &seg, nil); err != nil {
			t.Fatal(err)
		}
		seg.Reset()
	}

	// Wrap the underlying disk handle of the phase-0 batch if it spilled, and
	// verify the full disk-backed write + read path produces exact results.
	if err := a.reader.flush(a.grouped, nil); err != nil {
		t.Fatal(err)
	}
	b0 := a.reader.manager.batch[0]
	if b0 == nil {
		t.Fatal("expected phase-0 groupBatch")
	}
	var target *groupBatch
	for b := b0; b != nil; b = b.next {
		if err := b.stopWriting(); err != nil {
			t.Fatal(err)
		}
		if b.file.f != nil && b.flushed > groupWriteBufBytes {
			target = b
			break
		}
	}
	if target == nil {
		t.Fatalf("expected at least one disk-backed batch > %d bytes", groupWriteBufBytes)
	}
	flushed := target.flushed
	cd := &countingPortalDisk{inner: target.file.f}
	target.file.f = cd

	seen := 0
	for {
		c, ok, err := a.Next(s, &e, &seg, nil, 64)
		if err != nil {
			t.Fatal(err)
		}
		if !ok {
			break
		}
		for c.Next() {
			seen++
		}
	}
	if seen != n {
		t.Fatalf("got %d groups, want %d", seen, n)
	}
	if cd.reads == 0 || cd.reads > 64 {
		t.Fatalf("expected coalesced ReadAt calls in [1..64] for %d bytes, got %d", flushed, cd.reads)
	}
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	if entries, err := os.ReadDir(dir); err != nil || len(entries) != 0 {
		t.Fatalf("leftover spill files: %v %v", entries, err)
	}
}

func TestHashJoinPartitionedSpillZeroLeak(t *testing.T) {
	before := memlife.Snapshot()
	docs := make([][]byte, 2000)
	for i := range docs {
		docs[i] = fmt.Appendf(nil, `{"id":%d,"k":%d}`, i, i%1000)
	}
	s, err := PrepareStatement("SELECT x.id,y.id FROM a x JOIN a y ON x.k=y.id")
	if err != nil {
		t.Fatal(err)
	}
	defer s.Release()
	dir := t.TempDir()
	e := Exec{Options: ExecOptions{IntermediateBytes: 64 << 10, SpillDirectory: dir}}
	defer e.Release()

	for range 3 {
		src := bytePages{docs: docs}
		var d PageDriver
		if err := d.Open(s, &e, nil, PageLimits{Input: 512, Output: 32, Retain: 256 << 10}); err != nil {
			t.Fatal(err)
		}
		count := 0
		for {
			c, ok, err := d.Next(&src)
			if err != nil {
				t.Fatal(err)
			}
			if !ok {
				break
			}
			for c.Next() {
				count++
			}
		}
		if err := d.Close(); err != nil {
			t.Fatal(err)
		}
		if count != len(docs) {
			t.Fatalf("got %d rows, want %d", count, len(docs))
		}
	}
	if entries, err := os.ReadDir(dir); err != nil || len(entries) != 0 {
		t.Fatalf("leftover spill files: %v %v", entries, err)
	}
	memlife.AssertDeltaZero(t, before, memlife.TagSpill)
}
