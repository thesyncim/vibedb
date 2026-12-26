package durable

import (
	"os"
	"path/filepath"
	"testing"
)

// Each tablet that split in memory reaches the file in its own root. A crash
// after any of them must keep every acknowledged row, also those of leaves that
// no such root holds yet.
func TestRAMSplitCrashBetweenTablets(t *testing.T) {
	kind := indexedSplitKinds[0]
	options := indexedSplitOptions(kind)
	options.Durability, options.CheckpointStrength = DurabilitySync, CheckpointPowerSafe
	table, file := createIndexedSplitTable(t, options)
	ref := map[string]string{}
	put := func(id int) {
		t.Helper()
		doc := indexedSplitDoc(id)
		if _, err := table.PutWithTypedColumns(indexedSplitKey(id), doc,
			[]ExactTypedColumn{{Name: "tag", Kind: ExactTypedText, Text: indexedSplitTag(id)}}); err != nil {
			t.Fatal(err)
		}
		ref[string(indexedSplitKey(id))] = string(doc)
	}
	for id := range 3000 {
		put(2 * id)
	}
	if err := table.Flush(); err != nil {
		t.Fatal(err)
	}
	var copies []string
	ramSplitTabletFlushedHook = func() {
		dir := t.TempDir()
		entries, err := os.ReadDir(filepath.Dir(file.Name()))
		if err != nil {
			t.Fatal(err)
		}
		for _, entry := range entries {
			if !entry.IsDir() {
				copyFileForCrash(t, filepath.Join(filepath.Dir(file.Name()), entry.Name()), filepath.Join(dir, entry.Name()))
			}
		}
		copies = append(copies, filepath.Join(dir, filepath.Base(file.Name())))
	}
	for id := 0; id < 3000; id += 50 {
		put(2*id + 1) // waits in its leaf
	}
	for id := 6000; id < 9000 && !table.overlay().ramSplitActive.Load(); id++ {
		put(id) // fills the last leaf until it splits
	}
	if !table.overlay().ramSplitActive.Load() {
		t.Fatal("no leaf split in memory")
	}
	if err := table.Flush(); err != nil {
		t.Fatal(err)
	}
	ramSplitTabletFlushedHook = nil
	if len(copies) == 0 {
		t.Fatal("no crash point")
	}
	for i, path := range copies {
		f, err := os.OpenFile(path, os.O_RDWR, 0)
		if err != nil {
			t.Fatal(err)
		}
		reopened, err := Open(f, options)
		if err != nil {
			t.Fatalf("crash %d: %v", i, err)
		}
		assertIndexedSplitState(t, reopened, kind, ref, "after a crash")
		if err := reopened.Close(); err != nil {
			t.Error(err)
		}
	}
	if err := table.Close(); err != nil {
		t.Fatal(err)
	}
}

// Leaves split in memory also while Open applies the journal. Each split in the
// file would need a commit of its own.
func TestRAMSplitWhileOpenReplaysJournal(t *testing.T) {
	kind := indexedSplitKinds[0]
	options := indexedSplitOptions(kind)
	options.Durability, options.CheckpointStrength = DurabilitySync, CheckpointPowerSafe
	table, file := createIndexedSplitTable(t, options)
	ref := map[string]string{}
	put := func(id int) {
		t.Helper()
		doc := indexedSplitDoc(id)
		if _, err := table.Put(indexedSplitKey(id), doc); err != nil {
			t.Fatal(err)
		}
		ref[string(indexedSplitKey(id))] = string(doc)
	}
	for id := range 6000 {
		put(4 * id)
	}
	if err := table.Flush(); err != nil {
		t.Fatal(err)
	}
	leaves, generation := table.primaryRouter.Load().Len(), table.primaryCheckpointBaseState().root.Generation
	for id := range 6000 {
		put(4*(id*7919%6000) + 1)
	}
	if got := table.primaryRouter.Load().Len(); got < 2*leaves-1 {
		t.Fatalf("%d leaves became %d", leaves, got)
	}
	if got := table.primaryCheckpointBaseState().root.Generation; got != generation {
		t.Fatalf("the splits wrote generation %d after %d", got, generation)
	}
	dir := t.TempDir()
	entries, err := os.ReadDir(filepath.Dir(file.Name()))
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		if !entry.IsDir() {
			copyFileForCrash(t, filepath.Join(filepath.Dir(file.Name()), entry.Name()), filepath.Join(dir, entry.Name()))
		}
	}
	f, err := os.OpenFile(filepath.Join(dir, filepath.Base(file.Name())), os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	flushed := 0
	ramSplitTabletFlushedHook = func() { flushed++ }
	defer func() { ramSplitTabletFlushedHook = nil }()
	reopened, err := Open(f, options)
	if err != nil {
		t.Fatal(err)
	}
	ramSplitTabletFlushedHook = nil
	if flushed != 1 {
		t.Fatalf("Open wrote %d tablets that split in memory", flushed)
	}
	assertIndexedSplitState(t, reopened, kind, ref, "after a crash")
	if err := reopened.Close(); err != nil {
		t.Error(err)
	}
	if err := table.Close(); err != nil {
		t.Fatal(err)
	}
}
