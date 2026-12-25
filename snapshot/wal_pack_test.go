package snapshot

import (
	"bytes"
	"io"
	"math/rand/v2"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/internal/storeio"
)

func TestPackedMultiJournalCut(t *testing.T) {
	t.Run("both-random", func(t *testing.T) {
		checkPackedCut(t, 2)
	})
	t.Run("repeated", func(t *testing.T) { checkPackedCut(t, -1) })
	t.Run("random-first", func(t *testing.T) { checkPackedCut(t, 0) })
	t.Run("random-last", func(t *testing.T) { checkPackedCut(t, 1) })
}

func checkPackedCut(t *testing.T, random int) {
	root, dir := t.TempDir(), t.TempDir()
	rng := rand.New(rand.NewPCG(1234, 5678))
	last := make(map[string][]byte)
	var w walLog
	if err := w.open(root, strings.Repeat("c", 64)); err != nil {
		t.Fatal(err)
	}
	defer w.f.Close()
	base := w.pos
	c := JournalChanges{root: root, headers: make(map[string]journalSource)}
	c.log.pos = base
	c.log.f = w.f
	manifest := snapshotManifest{Version: 2, Files: make(map[string][32]byte)}
	var d storeio.ImageDelta
	var marker storeio.TxnMarkerHeader
	if random == 2 {
		m, err := storeio.CreateTxnMarker(filepath.Join(root, "txn.vtm"), storeio.TxnMarkerOptions{})
		if err != nil {
			t.Fatal(err)
		}
		defer m.Close()
		var refs [2]storeio.TxnTableRef
		for i := range refs {
			refs[i] = storeio.TxnTableRef{StoreID: [16]byte{byte(i + 1)}, JournalID: [16]byte{byte(i + 3)}, PreparedGeneration: 257}
		}
		if _, err = m.AppendDecision(1, refs[:]); err != nil {
			t.Fatal(err)
		}
		if err = m.Sync(); err != nil {
			t.Fatal(err)
		}
		marker = m.ImagePosition().Header
		if err = m.AppendImage(&d, storeio.MarkerPosition{}); err != nil {
			t.Fatal(err)
		}
	}
	// Each journal holds just over half the hard ceiling, so the pair crosses
	// it whatever its current value is.
	const batches = 256
	valueBytes := int(storeio.RecoveryJournalMaxCapacityBytes)/(2*batches) + 2<<10
	capacity := (uint64(valueBytes)*batches*21/20 + 1<<20 - 1) &^ (1<<20 - 1)
	sources := make(map[string]*os.File)
	var total uint64
	for i, name := range []string{"a.vjc.rjournal", "b.vjc.rjournal"} {
		f, err := os.CreateTemp(root, "raw")
		if err != nil {
			t.Fatal(err)
		}
		defer f.Close()
		sources[name] = f
		h := storeio.RecoveryJournalHeader{StoreID: [16]byte{byte(i + 1)}, JournalID: [16]byte{byte(i + 3)}, PageSize: 4096, SectorSize: storeio.RecoveryJournalMinSectorSize, BaseGeneration: 1, Capacity: capacity}
		r, err := storeio.CreateRecoveryJournal(f, h)
		if err != nil {
			t.Fatal(err)
		}
		defer r.Close()
		p := r.Position()
		c.headers[name] = journalSource{name, p.Header}
		manifest.Files[name] = [32]byte{}
		dst, err := os.Create(filepath.Join(dir, name))
		if err != nil {
			t.Fatal(err)
		}
		defer dst.Close()
		if _, err = io.Copy(dst, io.NewSectionReader(f, 0, 1<<30)); err != nil {
			t.Fatal(err)
		}
		if err = dst.Close(); err != nil {
			t.Fatal(err)
		}
		entry := []storeio.RecoveryBatchEntry{{Kind: storeio.RecoveryRecordKindPut, Key: []byte("key"), Value: bytes.Repeat([]byte{name[0]}, valueBytes)}}
		for j := range batches {
			if i == random || random == 2 {
				for j := range entry[0].Value {
					entry[0].Value[j] = byte(rng.Uint32())
				}
			}
			if random == 2 && j == batches-1 {
				_, err = r.AppendConditionalBatch(r.LiveEndGeneration()+1, marker.MarkerID, marker.Epoch, 1, entry)
			} else {
				_, err = r.AppendBatch(r.LiveEndGeneration()+1, entry)
			}
			if err != nil {
				t.Fatal(err)
			}
		}
		if err = r.Sync(false); err != nil {
			t.Fatal(err)
		}
		last[name] = bytes.Clone(entry[0].Value)
		total += r.Position().Offset
		if err = r.AppendImage(&d, name, p); err != nil {
			if random != 2 || i != 1 || err != storeio.ErrImageOverflow {
				t.Fatal(err)
			}
			var suffix storeio.ImageDelta
			if err = r.AppendImage(&suffix, name, p); err != nil {
				t.Fatal(err)
			}
			d = append(d, suffix...)
		}
	}
	// Only random values keep their size in the journals: a repeated byte packs.
	if (total > storeio.RecoveryJournalMaxCapacityBytes) != (random == 2) || (len(d) > storeio.MaxImageDelta) != (random == 2) {
		t.Fatal("fixture did not cross limit", total, len(d))
	}
	if err := d.Finish(); err != nil || random < 0 && len(d) > 1<<20 {
		t.Fatal("final packing", len(d), err)
	}
	if random == 2 {
		rest := d
		name, _, _, _, err := rest.Take()
		if err != nil || string(name) != "txn.vtm" {
			t.Fatal(name, err)
		}
		if err = w.BeginGroup(len(d), d[:len(d)-len(rest)]); err != nil {
			t.Fatal(err)
		}
		for len(rest) > 0 {
			entry := rest
			if _, _, _, _, err = rest.Take(); err != nil {
				t.Fatal(err)
			}
			if err = w.WriteGroup(entry[:len(entry)-len(rest)]); err != nil {
				t.Fatal(err)
			}
		}
		d = nil
	}
	if err := w.appendRecord("", 0, d); err != nil {
		t.Fatal(err)
	}
	if random == 2 {
		pub := &Cursor{root: root, pos: w.pos}
		server := httptest.NewTLSServer(pub.Handler("token"))
		defer server.Close()
		peer, err := (Source{URL: server.URL, Token: "token", Client: server.Client()}).peer()
		if err != nil {
			t.Fatal(err)
		}
		mirror := &Cursor{root: t.TempDir(), peer: peer, unlock: func() {}}
		if err = mirror.log.open(mirror.root, base.Base); err != nil {
			t.Fatal(err)
		}
		defer mirror.Close()
		if ok, err := mirror.CatchUp(t.Context()); err != nil || !ok || mirror.Position() != w.pos || mirror.log.blocks != nil {
			t.Fatal(ok, err, mirror.Position())
		}
		root = mirror.root
		c.root = root
		c.log.f = mirror.log.f
		t.Setenv("TMPDIR", filepath.Join(root, "missing"))
	}
	// A fresh reader resuming at the end must recover the same marker
	// without materializing either of the already applied journal bodies.
	cold := JournalChanges{log: walLog{f: c.log.f, pos: base}}
	if err := cold.visit(w.pos, w.pos, func(string, []storeio.RecoveryBatchEntry) error { return errWAL }); err != nil {
		t.Fatal(err)
	}
	if cold.marker != marker || cap(cold.log.buf) > walBlockSize || cold.log.blocks != nil && cap(cold.log.blocks.entry) != 0 {
		t.Fatal("wrong marker or retained historical payload", cold.marker, marker, cap(cold.log.buf))
	}
	visits := 0
	if err := c.Visit(root, base, w.pos, func(name string, rows []storeio.RecoveryBatchEntry) error {
		visits++
		if len(rows) != 1 || !bytes.Equal(rows[0].Value, last[name]) {
			t.Fatal("incorrect changes", name)
		}
		return nil
	}); err != nil || visits != 2 {
		t.Fatal(visits, err)
	}
	if err := replayWAL(root, dir, manifest, w.pos, false); err != nil {
		t.Fatal(err)
	}
	for name, f := range sources {
		got, err := os.Open(filepath.Join(dir, name))
		if err != nil {
			t.Fatal(err)
		}
		defer got.Close()
		a, b := make([]byte, 64<<10), make([]byte, 64<<10)
		for at := int64(0); ; {
			n, e := f.ReadAt(a, at)
			m, e2 := got.ReadAt(b, at)
			if n != m || e != e2 || !bytes.Equal(a[:n], b[:m]) {
				t.Fatal(name, at, n, m, e, e2)
			}
			if e == io.EOF {
				break
			}
			if e != nil {
				t.Fatal(e)
			}
			at += int64(n)
		}
	}
	t.Logf("%d journal bytes in one %d-byte frame", total, w.pos.End)
}
