//go:build !norepl

package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/internal/dbimage"
	"github.com/thesyncim/vibedb/snapshot"
)

func journalJob(t testing.TB) dbimage.Job {
	t.Helper()
	root := t.TempDir()
	if err := os.Mkdir(filepath.Join(root, dbimage.Directory), 0700); err != nil {
		t.Fatal(err)
	}
	return dbimage.Job{ID: strings.Repeat("b", 64), Online: strings.Repeat("a", 64), Root: root}
}

func TestVoterJournalRestart(t *testing.T) {
	job := journalJob(t)
	manifest := [32]byte{3}
	if j, e := openVoterJournal(job, manifest, 2, "move", true); e == nil {
		j.file.Close()
		t.Fatal("created missing journal")
	}
	j, e := openVoterJournal(job, manifest, 2, "move", false)
	if e != nil {
		t.Fatal(e)
	}
	pos := j.last
	for i := 1; i <= 128; i++ {
		pos.End = int64(i)
		pos.Digest[0] = byte(i)
		if err := j.save(pos); err != nil {
			t.Fatal(err)
		}
	}
	if err := j.file.Close(); err != nil {
		t.Fatal(err)
	}
	for _, bad := range []struct {
		m    [32]byte
		n    int
		name string
	}{{[32]byte{2}, 2, "move"}, {manifest, 3, "move"}, {manifest, 2, "wrong"}} {
		if j, e := openVoterJournal(job, bad.m, bad.n, bad.name, true); e == nil {
			j.file.Close()
			t.Fatal("accepted wrong identity")
		}
	}
	j, e = openVoterJournal(job, manifest, 2, "move", true)
	if e != nil || j.last != pos {
		t.Fatal(j, e)
	}
	if st, e := j.file.Stat(); e != nil || st.Size() != voterSlotStride+72 {
		t.Fatal(st, e)
	}
	if e := j.save(snapshot.Position{Base: pos.Base, End: pos.End}); e == nil {
		t.Fatal("accepted conflicting digest")
	}
	if _, e := j.file.WriteAt([]byte{0xff}, j.slot); e != nil {
		t.Fatal(e)
	}
	j.file.Close()
	j, e = openVoterJournal(job, manifest, 2, "move", true)
	if e != nil || j.last.End != pos.End-1 {
		t.Fatal(j, e)
	}
	if _, e := j.file.WriteAt([]byte{0xff}, j.slot); e != nil {
		t.Fatal(e)
	}
	j.file.Close()
	if j, e := openVoterJournal(job, manifest, 2, "move", true); e == nil {
		j.file.Close()
		t.Fatal("accepted two damaged slots")
	}
}
func BenchmarkVoterJournal(b *testing.B) {
	job := journalJob(b)
	j, e := openVoterJournal(job, [32]byte{1}, 2, "move", false)
	if e != nil {
		b.Fatal(e)
	}
	defer j.file.Close()
	pos := j.last
	b.ReportAllocs()
	for b.Loop() {
		pos.End++
		if e := j.save(pos); e != nil {
			b.Fatal(e)
		}
	}
}
