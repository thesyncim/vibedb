package driver

import (
	"encoding/binary"
	"os"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibedb/internal/imageblock"
	"github.com/thesyncim/vibedb/internal/storeio"
)

func TestPublisherRetentionFloor(t *testing.T) {
	dir := t.TempDir()
	c := JournalCursor{db: &database{dataDir: dir}}
	member := &resumeMember{PrefixProof: [32]byte{1}}
	member.Source.Header = storeio.RecoveryJournalHeader{SectorSize: 512, JournalID: [16]byte{1}, BaseGeneration: 2}
	p := JournalResume{Tables: map[string]*resumeMember{"table": member}}
	path := filepath.Join(dir, retentionName)
	seed := [32]byte{7}
	pin := func(off, want uint64) os.FileInfo {
		t.Helper()
		member.Source.Offset = off
		if err := c.PinResume(&p, seed); err != nil {
			t.Fatal(err)
		}
		raw, err := os.ReadFile(path)
		if err != nil || len(raw) != 64+retentionEntry || binary.LittleEndian.Uint64(raw[64:]) != want {
			t.Fatal("wrong lower bound", off, err)
		}
		info, err := os.Stat(path)
		if err != nil {
			t.Fatal(err)
		}
		return info
	}
	first := pin(512, 0)
	if !os.SameFile(first, pin(imageblock.Size-512, 0)) {
		t.Fatal("rewrote index in same block")
	}
	next := pin(imageblock.Size, imageblock.Size)
	if os.SameFile(first, next) {
		t.Fatal("missed block change")
	}
	member.Source.Header.BaseGeneration++
	if os.SameFile(next, pin(imageblock.Size, imageblock.Size)) {
		t.Fatal("missed journal rotation")
	}
}
