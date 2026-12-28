package durable

import (
	"testing"

	"github.com/thesyncim/vibedb/internal/tin"
)

// TinBuildStateForTest reports, for snap's cached generation build, whether
// tin index name is served by a streaming sidecar reader and whether its
// postings were hydrated into an in-memory index. cached is false when no
// build exists for the generation yet.
func (c *Table) TinBuildStateForTest(snap *Snapshot, name string) (streaming, hydrated, cached bool) {
	c.tinMu.Lock()
	build := c.tinBuilds[snap.Generation()]
	c.tinMu.Unlock()
	if build == nil {
		return false, false, false
	}
	build.materializeMu.Lock()
	defer build.materializeMu.Unlock()
	return build.readerAt(name) != nil || build.layerAt(name) != nil, build.indexAt(name) != nil, true
}

// retainTinBuild returns snap's build with a reference the test owns until
// cleanup, for tests that drive saves or compactions with a build after its
// snapshot closed.
func retainTinBuild(t testing.TB, c *Table, snap *Snapshot) *tinSnapshotBuild {
	t.Helper()
	build, err := c.tinBuild(snap)
	if err != nil {
		t.Fatal(err)
	}
	if !build.acquire() {
		t.Fatal("retain a released tin build")
	}
	t.Cleanup(build.release)
	return build
}

// tinBaseFileStats reports c's open base files and their bytes, and how
// many closed by their last release or were force-closed by Close.
func (c *Table) tinBaseFileStats() (open int, bytes int64, closes, forced uint64) {
	return c.tinBases.stats()
}

func tinKeySlabFromSlices(keys ...[]byte) tinKeySlab {
	total := 0
	for _, k := range keys {
		total += len(k)
	}
	s := makeTinKeySlab(len(keys), total)
	for _, k := range keys {
		s.appendKey(k)
	}
	return s
}

func (b *tinSnapshotBuild) readerAt(name string) *tin.SealedReader {
	if idx, ok := b.pathSlotIndex(name); ok {
		return b.pathSlots[idx].reader
	}
	return nil
}

// tinBuild returns the build snap exposes, valid until the snapshot closes.
func (c *Table) tinBuild(snap *Snapshot) (*tinSnapshotBuild, error) {
	pin, err := c.tinPin(snap)
	if err != nil {
		return nil, err
	}
	return pin.build, nil
}
