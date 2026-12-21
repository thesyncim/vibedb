//go:build linux || darwin

package storeio

import (
	"crypto/sha256"

	"github.com/thesyncim/vibedb/internal/imageblock"
	"golang.org/x/sys/unix"
)

// Keep the checked descriptor private to one append.
func openArchiveAppend(path, suffix string, size int) (FDWriter, bool) {
	if path == "" {
		return -1, false
	}
	const flags = unix.O_RDWR | unix.O_APPEND | unix.O_NOFOLLOW | unix.O_NONBLOCK
	fd, err := OpenAt(unix.AT_FDCWD, path, suffix, flags, 0)
	if err != nil {
		return -1, false
	}
	var st unix.Stat_t
	if unix.Fstat(fd, &st) != nil || st.Mode&unix.S_IFMT != unix.S_IFREG || st.Nlink != 1 || st.Size != int64(size) {
		unix.Close(fd)
		return -1, false
	}
	return FDWriter(fd), true
}

// AppendArchiveWindow runs under the table writer gate. A failed append
// or sync leaves the caller responsible for replacing the archive.
func (s *ImageSplit) AppendArchiveWindow(path, suffix string, h RecoveryJournalHeader) bool {
	size := s.ArchiveSize()
	if size <= 1 {
		return false
	}
	fd, ok := openArchiveAppend(path, suffix, size)
	if !ok {
		return false
	}
	next := s.writeArchiveWindow(fd, h, size)
	synced := next > size && syncDataFD(int(fd)) == nil
	if unix.Close(int(fd)) != nil || !synced {
		return false
	}
	s.RecordArchive(next)
	return true
}

func (s *ImageSplit) writeArchiveWindow(fd FDWriter, h RecoveryJournalHeader, size int) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.archiveReady(h) || len(s.windows) < 2 {
		return 0
	}
	w := s.windows[len(s.windows)-1]
	n := int(w.end - w.start)
	next := size + archiveHeader + 48 + n + sha256.Size
	if w.start != 0 || n <= 0 || next > SplitArchiveFileLimit {
		return 0
	}
	var id [72]byte
	if got, err := unix.Pread(int(fd), id[:], 0); err != nil || got != len(id) ||
		string(id[:4]) != "VSP1" || [32]byte(id[8:40]) != s.parked ||
		[16]byte(id[40:56]) != h.StoreID || [16]byte(id[56:]) != h.JournalID {
		return 0
	}
	block := imageblock.Borrow()
	defer block.Release()
	prefix := s.archivePrefix(block[:0], h, s.windows[len(s.windows)-1:])
	// Short rotations fit in the transfer block. Submit the prefix,
	// records and checksum together, including when reading from spill.
	if next-size <= len(block) {
		data := block[len(prefix) : len(prefix)+n]
		if s.file == nil {
			if n > len(s.raw) {
				return 0
			}
			copy(data, s.raw[len(s.raw)-n:])
		} else if n > s.tail-s.head || readImageSpill(s.file, data, int64(s.tail-n)) != nil {
			return 0
		}
		end := len(prefix) + n
		sum := sha256.Sum256(block[:end])
		copy(block[end:], sum[:])
		if _, err := fd.Write(block[:next-size]); err != nil {
			return 0
		}
	} else if writeArchiveRange(s, fd, prefix, block[:], n, nil) != nil {
		return 0
	}
	return next
}
