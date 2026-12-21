package storeio

import (
	"crypto/sha256"
	"os"
	"runtime"
	"testing"

	"github.com/thesyncim/vibedb/internal/spill"
)

// Use one sector per extension to exercise the frame reader across many
// transfer blocks. Payload checks here concern the archive envelope only.
func smallFrameArchive(t testing.TB, count int) (*os.File, int, RecoveryJournalHeader, [32]byte) {
	t.Helper()
	if runtime.GOOS == "windows" {
		t.Skip("requires unlink of open files")
	}
	f, err := os.CreateTemp(t.TempDir(), "frames")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { f.Close() })
	s := ImageSplit{parked: [32]byte{7}}
	h := RecoveryJournalHeader{SectorSize: 512, BaseGeneration: 1, ImageProof: [32]byte{1}}
	var buf [archiveHeader + 48 + 512 + sha256.Size]byte
	for i := range count {
		w := splitWindow{base: h.BaseGeneration, generation: h.BaseGeneration + 1, sequence: h.BaseSequence + 2, end: 512}
		h.BaseGeneration += 2
		h.BaseSequence++
		frame := s.archivePrefix(buf[:0], h, []splitWindow{w})
		buf[len(frame)] = byte(i)
		sum := sha256.Sum256(buf[:len(buf)-sha256.Size])
		copy(buf[len(buf)-sha256.Size:], sum[:])
		if _, err = f.Write(buf[:]); err != nil {
			t.Fatal(err)
		}
	}
	return f, count * len(buf), h, s.parked
}

func BenchmarkSmallFrameArchive(b *testing.B) {
	f, size, h, key := smallFrameArchive(b, 2048)
	r := &RecoveryJournal{header: h}
	b.Run("hint", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if base, seq, ok := SplitArchiveFileBase(f, size, h); !ok || base != 1 || seq != 0 {
				b.Fatal(base, seq, ok)
			}
		}
	})
	b.Run("restore", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			var s ImageSplit
			ok, current := s.RestoreArchiveChain(f, nil, size, r, key, 1, 0)
			s.Close()
			if !ok || !current {
				b.Fatal(ok, current)
			}
		}
	})
}

func TestSmallFrameArchiveShortRead(t *testing.T) {
	const count = 2048
	f, size, h, key := smallFrameArchive(t, count)
	const frame = archiveHeader + 48 + 512 + sha256.Size
	for _, cut := range []int{0, 1, sha256.Size, frame - 1, size - 65537, size - 65536, size - 65535} {
		if err := f.Truncate(int64(size - cut)); err != nil {
			t.Fatal(err)
		}
		complete := (size - cut) / frame
		header := h
		header.BaseGeneration = 1 + 2*uint64(complete)
		header.BaseSequence = uint64(complete)
		r := &RecoveryJournal{header: header}
		// Keep the original file size to simulate truncation after stat.
		var s ImageSplit
		ok, current := s.RestoreArchiveChain(f, nil, size, r, key, 1, 0)
		if !ok || current != (cut == 0) || len(s.windows) != complete || s.tail != complete*512 {
			s.Close()
			t.Fatalf("cut %d ok %v current %v expected %d complete frames", cut, ok, current, complete)
		}
		var sector [512]byte
		for i := range complete {
			if _, err := s.file.ReadAt(sector[:], int64(i*512)); err != nil || sector[0] != byte(i) {
				s.Close()
				t.Fatalf("cut %d sector %d got %d err %v", cut, i, sector[0], err)
			}
		}
		s.Close()
		if _, _, ok := SplitArchiveFileBase(f, size, h); ok != (cut == 0) {
			t.Fatalf("incorrect hint at cut %d", cut)
		}
	}
}

func TestArchiveChainBadFinalChecksum(t *testing.T) {
	const count = 257
	f, size, h, key := smallFrameArchive(t, count)
	var last [1]byte
	if _, err := f.ReadAt(last[:], int64(size-1)); err != nil {
		t.Fatal(err)
	}
	last[0] ^= 1
	if _, err := f.WriteAt(last[:], int64(size-1)); err != nil {
		t.Fatal(err)
	}
	if _, _, ok := SplitArchiveFileBase(f, size, h); ok {
		t.Fatal("corrupt hint")
	}
	h.BaseGeneration -= 2
	h.BaseSequence--
	var s ImageSplit
	defer s.Close()
	ok, current := s.RestoreArchiveChain(f, nil, size, &RecoveryJournal{header: h}, key, 1, 0)
	if !ok || current || len(s.windows) != count-1 || s.tail != (count-1)*512 {
		t.Fatal("corrupt tail exposed", ok, current, s.tail)
	}
	var data [1]byte
	if _, err := s.file.ReadAt(data[:], int64(s.tail-512)); err != nil || data[0] != 255 {
		t.Fatal("lost preceding frame", data, err)
	}
}

func TestArchiveChainFailedFlush(t *testing.T) {
	f, size, _, _ := smallFrameArchive(t, 3)
	var windows archiveWindows
	defer windows.release()
	var closed spill.Scratch
	_, n, valid := (archiveReader{file: f, size: size}).scan(&closed, &windows)
	if valid != 0 || n != 0 {
		t.Fatal("published unwritten scratch", n, valid)
	}
}
