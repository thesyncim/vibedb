package storeio

import (
	"crypto/sha256"
	"encoding/binary"
	"os"

	"github.com/thesyncim/vibedb/internal/imageblock"
	"github.com/thesyncim/vibedb/internal/spill"
)

// A chain consists of one complete VSP1 image and zero or more single
// window VSP1 extensions. Only the last verified header may authorize it.
type archiveReader struct {
	file *os.File
	raw  []byte
	size int
}

func (a archiveReader) read(dst []byte, off int) bool {
	if off < 0 || len(dst) > a.size-off {
		return false
	}
	if a.file == nil {
		copy(dst, a.raw[off:])
		return true
	}
	_, err := a.file.ReadAt(dst, int64(off))
	return err == nil
}

// scan keeps the first binding and descriptors, advancing the proof only
// after the entire next window verifies. A partial tail is never published.
func (a archiveReader) scan(dst *spill.Scratch, windows *archiveWindows) (prefix [archiveHeader + 48]byte, total, valid int) {
	var accepted int
	if a.size > SplitArchiveFileLimit {
		return
	}
	block := imageblock.Borrow()
	defer block.Release()
	var hdr [archiveHeader]byte
	var sum [sha256.Size]byte
	digest := sha256.New()
	for valid < a.size {
		if !a.read(hdr[:], valid) || string(hdr[:4]) != "VSP1" {
			return
		}
		count := binary.LittleEndian.Uint32(hdr[4:])
		if count == 0 || count > maxArchiveWindows {
			return
		}
		if int(count) > maxArchiveWindows-accepted || valid != 0 && (count != 1 || [64]byte(hdr[8:72]) != [64]byte(prefix[8:72])) {
			return
		}
		start := valid + archiveHeader
		end := start + int(count)*48
		if end > a.size-sha256.Size {
			return
		}
		// The tentative slice can grow without exposing another boundary
		// to the caller until the complete frame checksum matches.
		var tentative archiveWindows
		if windows != nil {
			windows.reserve(accepted + int(count))
			tentative = *windows
		}
		digest.Reset()
		digest.Write(hdr[:])
		n := 0
		// Hash exact wire bytes before reusing the transfer block. A hint
		// needs only the initial boundary and the latest verified header.
		for at := start; at < end; {
			chunk := block[:min(end-at, len(block)/48*48)]
			if !a.read(chunk, at) {
				return
			}
			digest.Write(chunk)
			if at == start {
				if valid == 0 {
					copy(prefix[archiveHeader:], chunk[:48])
				} else if [16]byte(chunk[:16]) != [16]byte(prefix[72:88]) || binary.LittleEndian.Uint64(chunk[16:]) != 0 {
					return
				}
			}
			for d := chunk; len(d) > 0; d = d[48:] {
				w, ok := archiveWindow(d)
				if !ok || int(w.end-w.start) > splitSpillBytes-total-n {
					return
				}
				n += int(w.end - w.start)
				if windows != nil {
					tentative = append(tentative, w)
				}
			}
			at += len(chunk)
		}
		if n > a.size-end-sha256.Size {
			return
		}
		for pos := 0; pos < n; {
			chunk := block[:min(n-pos, len(block))]
			if !a.read(chunk, end+pos) {
				return
			}
			digest.Write(chunk)
			if dst != nil {
				if _, err := dst.WriteAt(chunk, int64(total+pos)); err != nil {
					return prefix, 0, 0
				}
			} else if windows != nil {
				copy(a.raw[total+pos:], chunk)
			}
			pos += len(chunk)
		}
		if !a.read(sum[:], end+n) || sum != [32]byte(digest.Sum(block[:0])) {
			return
		}
		accepted += int(count)
		if windows != nil {
			*windows = tentative
		}
		copy(prefix[:], hdr[:])
		total += n
		valid = end + n + sha256.Size
	}
	return
}

func SplitArchiveFileBase(f *os.File, size int, h RecoveryJournalHeader) (uint64, uint64, bool) {
	return archiveReader{file: f, size: size}.base(h)
}
func (a archiveReader) base(h RecoveryJournalHeader) (uint64, uint64, bool) {
	prefix, _, valid := a.scan(nil, nil)
	if valid == 0 || valid != a.size {
		return 0, 0, false
	}
	return archiveBase(prefix[:], h)
}

// RestoreArchiveChain consumes raw for small archives or streams f to
// private scratch for large ones. The second result reports whether the
// existing file can be extended without replacing it first.
func (s *ImageSplit) RestoreArchiveChain(f *os.File, raw []byte, size int, r *RecoveryJournal, key [32]byte, base, seq uint64) (bool, bool) {
	if key == [32]byte{} || size <= 0 || size > SplitArchiveFileLimit || r == nil {
		return false, false
	}
	var tmp spill.Scratch
	var dst *spill.Scratch
	if f != nil {
		var err error
		tmp, err = spill.OpenScratch("")
		if err != nil {
			return false, false
		}
		dst = &tmp
		defer func() {
			if dst != nil {
				tmp.Close()
			}
		}()
	} else if size != len(raw) || size > SplitArchiveLimit {
		return false, false
	}
	var windows archiveWindows
	defer windows.release()
	prefix, n, valid := (archiveReader{file: f, raw: raw, size: size}).scan(dst, &windows)
	if valid == 0 || [32]byte(prefix[8:40]) != key {
		return false, false
	}
	h := r.Header()
	b, q, current := archiveBase(prefix[:], h)
	if !current {
		if r.cursor != 0 {
			return false, false
		}
		prior, ok := r.PreviousImageWindow()
		if !ok {
			return false, false
		}
		h = prior
		b, q, ok = archiveBase(prefix[:], h)
		if !ok {
			return false, false
		}
	}
	if b != base || q != seq || h.SectorSize == 0 || !s.installWindows(&windows, h, n) {
		return false, false
	}
	if dst != nil {
		s.scratch = tmp
		s.file = &s.scratch
		s.tail = n
		dst = nil
	} else {
		s.raw = raw[:n:n]
	}
	if !current {
		return s.extendArchive(r, h), false
	}
	if valid != size {
		return true, false
	}
	s.RecordArchive(size)
	return true, true
}
