package durable

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
	"github.com/thesyncim/vibedb/internal/imageblock"
	"github.com/thesyncim/vibedb/internal/storeio"
)

func exactRootVectorTestMember(t testing.TB, rank byte, generation uint64) RootVectorMember {
	t.Helper()
	storeID := [16]byte{rank, 0x10, 0x20, 0x30, 0x40, 0x50, 0x60, 0x70}
	journalID := [16]byte{rank, 0xa0, 0xb0, 0xc0, 0xd0, 0xe0, 0xf0, 0x01}
	layout, err := storeio.MutableStoreLayout(4096)
	if err != nil {
		t.Fatal(err)
	}
	state := storeio.StateRoot{
		StoreID:       storeID,
		Generation:    generation,
		PageSize:      4096,
		MaxPageSize:   64 << 10,
		NextLogicalID: 1,
		JournalID:     journalID,
	}
	root := storeio.InlineSuperblock{
		StoreID:    storeID,
		Generation: generation,
		FileEnd:    layout.DataStart,
		PageSize:   4096,
		State:      state,
	}
	return RootVectorMember{
		NameDigest: sha256.Sum256([]byte{rank}),
		StoreID:    storeID,
		JournalID:  journalID,
		Root:       root,
	}
}

func exactRootVectorTestVector(t testing.TB, generation uint64) RootVector {
	t.Helper()
	return RootVector{
		Cut: RootVectorCut{
			Applied:     9,
			Term:        4,
			EntryDigest: [32]byte{0x11},
			Lineage:     [32]byte{0x22},
			GroupID:     [32]byte{0x33},
		},
		Members: []RootVectorMember{
			exactRootVectorTestMember(t, 1, generation),
			exactRootVectorTestMember(t, 2, generation+1),
		},
	}
}

func TestExactRootVectorCheckpointPublishesConsecutiveBanks(t *testing.T) {
	path := filepath.Join(t.TempDir(), ExactRootVectorFilename)
	checkpoint, err := OpenExactRootVectorCheckpoint(path, 0)
	if err != nil {
		t.Fatal(err)
	}
	vector := exactRootVectorTestVector(t, 4)
	if err := checkpoint.Publish(vector); err != nil {
		t.Fatal(err)
	}
	selected, floors, err := checkpoint.Read()
	if err != nil {
		t.Fatal(err)
	}
	if selected.Sequence != 2 || len(floors) != 2 {
		t.Fatalf("initial selected sequence=%d floors=%d", selected.Sequence, len(floors))
	}
	firstBytes, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := checkpoint.Publish(exactRootVectorTestVector(t, 8)); err != nil {
		t.Fatal(err)
	}
	secondBytes, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Equal(firstBytes, secondBytes) {
		t.Fatal("changed vector did not advance sidecar")
	}
	bankBytes := checkpoint.bankBytes
	left, leftErr := storeio.DecodeRootVectorBank(secondBytes[:bankBytes])
	right, rightErr := storeio.DecodeRootVectorBank(secondBytes[bankBytes:])
	if leftErr != nil || rightErr != nil {
		t.Fatalf("published banks left=%v right=%v", leftErr, rightErr)
	}
	if left.Sequence != 3 || right.Sequence != 4 {
		t.Fatalf("published sequences=%d,%d want 3,4", left.Sequence, right.Sequence)
	}
	if _, _, err := storeio.SelectRootVectorBanks(
		secondBytes[:bankBytes], secondBytes[bankBytes:],
	); err != nil {
		t.Fatal(err)
	}
	if err := checkpoint.Close(); err != nil {
		t.Fatal(err)
	}

	// A torn newest bank leaves the older complete bank selectable.
	secondBytes[bankBytes+storeio.RootVectorBankHeaderBytes+
		2*storeio.RootVectorMemberBytes] ^= 0x40
	if err := os.WriteFile(path, secondBytes, 0o600); err != nil {
		t.Fatal(err)
	}
	reopened, err := OpenExactRootVectorCheckpoint(path, 2)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	selected, floors, err = reopened.Read()
	if err != nil {
		t.Fatal(err)
	}
	if selected.Sequence != 3 || selected.Members[0].Root.Generation != 8 {
		t.Fatalf("torn fallback sequence=%d generation=%d", selected.Sequence, selected.Members[0].Root.Generation)
	}
	if floors[0].Generation != 8 || floors[1].Generation != 9 {
		t.Fatalf("torn fallback floors=%+v", floors)
	}
}

// The owning checkpoint group keeps the sidecar's writer lock for its whole
// life. Validation in the same process must read the selected vector without
// that lock; a second writer open is refused.
func TestReadExactRootVectorDoesNotClaimWriterLock(t *testing.T) {
	path := filepath.Join(t.TempDir(), ExactRootVectorFilename)
	if _, err := ReadExactRootVector(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("missing sidecar: %v", err)
	}
	owner, err := OpenExactRootVectorCheckpoint(path, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer owner.Close()
	if _, err := ReadExactRootVector(path); !errors.Is(err, storeio.ErrRootVectorMissing) {
		t.Fatalf("empty sidecar: %v", err)
	}
	for _, generation := range []uint64{4, 8} {
		if err := owner.Publish(exactRootVectorTestVector(t, generation)); err != nil {
			t.Fatal(err)
		}
		want, _, err := owner.Read()
		if err != nil {
			t.Fatal(err)
		}
		got, err := ReadExactRootVector(path)
		if err != nil {
			t.Fatalf("read beside the owning writer: %v", err)
		}
		if got.Sequence != want.Sequence || !storeio.RootVectorSameContent(got, want) {
			t.Fatalf("read sequence=%d, owner selected %d", got.Sequence, want.Sequence)
		}
	}
	if second, err := OpenExactRootVectorCheckpoint(path, 0); err == nil {
		second.Close()
		t.Fatal("second writer open succeeded beside the owner")
	}
}

func BenchmarkRootVectorMembershipReplacement(b *testing.B) {
	dir := b.TempDir()
	log, err := NewTxnLog(dir, TxnLogOptions{})
	if err != nil {
		b.Fatal(err)
	}
	defer log.Close()
	path := filepath.Join(dir, ExactRootVectorFilename)
	rv, err := OpenExactRootVectorCheckpoint(path, 0)
	if err != nil {
		b.Fatal(err)
	}
	defer func() {
		if rv != nil {
			rv.Close()
		}
	}()
	v := exactRootVectorTestVector(b, 4)
	if err := rv.Publish(v); err != nil {
		b.Fatal(err)
	}
	v.Sequence = 3
	b.ReportAllocs()
	for b.Loop() {
		rv, err = replaceExactRootVectorAtomic(log, rv, path, v)
		if err != nil {
			b.Fatal(err)
		}
		v.Sequence += 2
	}
}

func TestRootVectorReplacementAfterTornSecondBank(t *testing.T) {
	dir := t.TempDir()
	log, err := NewTxnLog(dir, TxnLogOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer log.Close()
	path := filepath.Join(dir, ExactRootVectorFilename)
	rv, err := OpenExactRootVectorCheckpoint(path, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if rv != nil {
			rv.Close()
		}
	}()
	v := exactRootVectorTestVector(t, 4)
	if err := rv.Publish(v); err != nil {
		t.Fatal(err)
	}
	if _, err := rv.file.WriteAt([]byte{0}, int64(rv.bankBytes)); err != nil {
		t.Fatal(err)
	}
	old, _, err := rv.Read()
	if err != nil || old.Sequence != 1 {
		t.Fatalf("fallback: %d %v", old.Sequence, err)
	}
	if err := os.WriteFile(filepath.Join(dir, walBackedMembershipTempFilename), []byte("abandoned"), 0600); err != nil {
		t.Fatal(err)
	}
	v.Sequence = old.Sequence + 1
	rv, err = replaceExactRootVectorAtomic(log, rv, path, v)
	if err != nil {
		t.Fatal(err)
	}
	if other, err := OpenExactRootVectorCheckpoint(path, 0); err == nil {
		other.Close()
		t.Fatal("replacement lost writer lease")
	}
	if err := rv.Close(); err != nil {
		t.Fatal(err)
	}
	rv, err = OpenExactRootVectorCheckpoint(path, 0)
	if err != nil {
		t.Fatal(err)
	}
	got, _, err := rv.Read()
	if err != nil || got.Sequence != 3 {
		t.Fatalf("selected sequence %d: %v", got.Sequence, err)
	}
}

func BenchmarkReadExactRootVector(b *testing.B) {
	path := filepath.Join(b.TempDir(), ExactRootVectorFilename)
	owner, err := OpenExactRootVectorCheckpoint(path, 0)
	if err != nil {
		b.Fatal(err)
	}
	defer owner.Close()
	for _, generation := range []uint64{4, 8} {
		if err := owner.Publish(exactRootVectorTestVector(b, generation)); err != nil {
			b.Fatal(err)
		}
	}
	b.Run("reuse", func(b *testing.B) {
		var scratch ExactRootVectorScratch
		if _, _, err := owner.ReadInto(&scratch); err != nil {
			b.Fatal(err)
		}
		b.ReportAllocs()
		for b.Loop() {
			got, floors, err := owner.ReadInto(&scratch)
			if err != nil || len(floors) != 2 || got.Sequence != 4 {
				b.Fatalf("sequence=%d err=%v", got.Sequence, err)
			}
		}
	})
	b.Run("unchanged", func(b *testing.B) {
		v := exactRootVectorTestVector(b, 8)
		if err := owner.Publish(v); err != nil {
			b.Fatal(err)
		}
		b.ReportAllocs()
		for b.Loop() {
			if err := owner.Publish(v); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("owner", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			got, floors, err := owner.Read()
			if err != nil || len(floors) != 2 || got.Sequence != 4 {
				b.Fatalf("sequence=%d err=%v", got.Sequence, err)
			}
		}
	})
	b.Run("observer", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			got, err := ReadExactRootVector(path)
			if err != nil || got.Sequence != 4 {
				b.Fatalf("sequence=%d err=%v", got.Sequence, err)
			}
		}
	})
}

func TestExactRootVectorScratchOwnership(t *testing.T) {
	path := filepath.Join(t.TempDir(), ExactRootVectorFilename)
	c, err := OpenExactRootVectorCheckpoint(path, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	var scratch ExactRootVectorScratch
	if _, _, err := c.ReadInto(nil); err == nil {
		t.Fatal("nil scratch accepted")
	}
	if _, _, err := c.ReadInto(&scratch); !errors.Is(err, storeio.ErrRootVectorMissing) {
		t.Fatal(err)
	}
	first := exactRootVectorTestVector(t, 4)
	if err := c.Publish(first); err != nil {
		t.Fatal(err)
	}
	owned, floors, err := c.Read()
	if err != nil {
		t.Fatal(err)
	}
	observer, err := ReadExactRootVector(path)
	if err != nil {
		t.Fatal(err)
	}
	for _, g := range []uint64{8, 12, 16} {
		want := exactRootVectorTestVector(t, g)
		if err := c.Publish(want); err != nil {
			t.Fatal(err)
		}
		got, f, err := c.ReadInto(&scratch)
		if err != nil || !storeio.RootVectorSameContent(want, got) || len(f) != 2 || f[0].Generation != g {
			t.Fatalf("generation %d: %v", g, err)
		}
	}
	if !storeio.RootVectorSameContent(first, owned) || !storeio.RootVectorSameContent(first, observer) || floors[0].Generation != 4 {
		t.Fatal("owned results changed after reuse")
	}
	original := path + ".original"
	if err := os.Rename(path, original); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte("replacement"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, _, err := c.ReadInto(&scratch); !errors.Is(err, storeio.ErrRootVectorCorrupt) {
		t.Fatalf("replacement accepted: %v", err)
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(original, path); err == nil {
		if _, _, err := c.ReadInto(&scratch); !errors.Is(err, storeio.ErrRootVectorCorrupt) {
			t.Fatalf("symlink accepted: %v", err)
		}
	}
}

func BenchmarkPublishExactRootVector(b *testing.B) {
	c, err := OpenExactRootVectorCheckpoint(filepath.Join(b.TempDir(), ExactRootVectorFilename), 0)
	if err != nil {
		b.Fatal(err)
	}
	defer c.Close()
	v := exactRootVectorTestVector(b, 4)
	var scratch ExactRootVectorScratch
	publish := func() {
		for i := range v.Members {
			m := &v.Members[i]
			m.Root.Generation++
			m.Root.State.Generation = m.Root.Generation
		}
		if err := c.Publish(v); err != nil {
			b.Fatal(err)
		}
		selected, floors, err := c.ReadInto(&scratch)
		if err != nil || len(floors) != 2 || floors[0].Generation != v.Members[0].Root.Generation || !storeio.RootVectorSameContent(selected, v) {
			b.Fatalf("publish readback: %v", err)
		}
	}
	publish()
	publish()
	b.ReportAllocs()
	for b.Loop() {
		publish()
	}
}

// Publishing a vector whose bank exceeds an image block reuses the
// checkpoint's own encode and readback buffers: steady-state checkpoints of a
// large group allocate nothing.
func TestPublishExactRootVectorLargeBankAllocatesNothing(t *testing.T) {
	c, err := OpenExactRootVectorCheckpoint(filepath.Join(t.TempDir(), ExactRootVectorFilename), 0)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	v := exactRootVectorTestVector(t, 4)
	v.Members = v.Members[:0]
	for rank := range 24 {
		v.Members = append(v.Members, exactRootVectorTestMember(t, byte(rank+1), 4))
	}
	slices.SortFunc(v.Members, func(left, right RootVectorMember) int {
		return bytes.Compare(left.NameDigest[:], right.NameDigest[:])
	})
	if bank, err := storeio.RootVectorBankBytes(len(v.Members)); err != nil || bank <= imageblock.Size {
		t.Fatalf("bank %d bytes (%v), want more than an image block", bank, err)
	}
	var scratch ExactRootVectorScratch
	publish := func() {
		for i := range v.Members {
			m := &v.Members[i]
			m.Root.Generation++
			m.Root.State.Generation = m.Root.Generation
		}
		if err := c.Publish(v); err != nil {
			t.Fatal(err)
		}
		if _, _, err := c.ReadInto(&scratch); err != nil {
			t.Fatal(err)
		}
	}
	publish()
	publish()
	if allocs := alloctest.PerRun(20, publish); allocs != 0 {
		t.Fatalf("publish allocated %.1f times per checkpoint, want 0", allocs)
	}
}
