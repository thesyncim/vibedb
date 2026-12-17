package main

import (
	"errors"
	"io"
	"os"
	"testing"

	"github.com/thesyncim/vibedb/internal/raftmember"
)

func TestRF3SplitReceiptArchiveAtomicReplacement(t *testing.T) {
	dir := t.TempDir()
	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	inv := &rf3AdoptedGroupInventory{root: root}
	group := raftmember.GroupKey{GroupID: [16]byte{1}, ShardIncarnation: [16]byte{2}, TopologyRecoveryEpoch: 3}
	publish := func(value string, fail bool) error {
		return inv.archiveSplitReceipts(group, func(w io.Writer) error {
			if _, err := io.WriteString(w, value); err != nil {
				return err
			}
			if fail {
				return io.ErrUnexpectedEOF
			}
			return nil
		})
	}
	verify := func(want string) {
		t.Helper()
		f, err := os.OpenRoot(dir)
		if err != nil {
			t.Fatal(err)
		}
		defer f.Close()
		got, err := f.ReadFile(splitReceiptName(group))
		if err != nil || string(got) != want {
			t.Fatalf("reopened archive %q err=%v", got, err)
		}
		if _, err := f.Stat(splitReceiptName(group) + ".tmp"); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("temporary archive retained %v", err)
		}
	}
	if err := publish("first", false); err != nil {
		t.Fatal(err)
	}
	verify("first")
	if err := publish("partial", true); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatal(err)
	}
	verify("first")
	if err := publish("next", false); err != nil {
		t.Fatal(err)
	}
	verify("next")
}
