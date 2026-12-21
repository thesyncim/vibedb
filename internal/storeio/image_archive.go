package storeio

import (
	"crypto/sha256"
	"encoding/binary"

	"github.com/thesyncim/vibedb/internal/imageblock"
)

// SplitArchiveLimit is the largest archive decoded entirely in memory.
// Larger files use the same format and stream the record payload.
const SplitArchiveLimit = splitRetentionBytes + archiveHeader + sha256.Size

// SplitArchiveFileLimit also accommodates a complete scratch ring.
const maxArchiveWindows = (splitRetentionBytes - imageblock.Size) / splitWindowBytes
const SplitArchiveFileLimit = splitSpillBytes + maxArchiveWindows*(archiveHeader+48+sha256.Size)
const archiveHeader = 120

// AppendSplitArchive runs under the table writer gate. Only a parked
// startup tracker has a seed binding and no active publisher.
func (s *ImageSplit) AppendSplitArchive(dst []byte, h RecoveryJournalHeader) []byte {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.file != nil || !s.archiveReady(h) {
		return nil
	}
	size := archiveHeader + len(s.windows)*48 + len(s.raw) + sha256.Size
	if size > SplitArchiveLimit {
		return nil
	}
	if cap(dst) < size {
		dst = make([]byte, 0, size)
	}
	dst = s.archivePrefix(dst, h, s.windows)
	dst = append(dst, s.raw...)
	sum := sha256.Sum256(dst)
	return append(dst, sum[:]...)
}

func (s *ImageSplit) archiveReady(h RecoveryJournalHeader) bool {
	return !s.closed && s.startup && s.parked != [32]byte{} && len(s.windows) > 0 &&
		s.confirmed == h.BaseGeneration && h.ImageProof != [32]byte{} && s.anchor.proof == h.ImageProof
}

func (s *ImageSplit) archivePrefix(dst []byte, h RecoveryJournalHeader, windows []splitWindow) []byte {
	return appendArchiveWindows(s.archiveHeader(dst, h, len(windows)), windows)
}

func (s *ImageSplit) archiveHeader(dst []byte, h RecoveryJournalHeader, count int) []byte {
	s.archive.Store(1)
	dst = append(dst[:0], "VSP1"...)
	dst = binary.LittleEndian.AppendUint32(dst, uint32(count))
	dst = append(dst, s.parked[:]...)
	dst = append(dst, h.StoreID[:]...)
	dst = append(dst, h.JournalID[:]...)
	dst = binary.LittleEndian.AppendUint64(dst, h.BaseGeneration)
	dst = binary.LittleEndian.AppendUint64(dst, h.BaseSequence)
	dst = append(dst, h.ImageProof[:]...)
	return dst
}

func appendArchiveWindows(dst []byte, windows []splitWindow) []byte {
	for _, w := range windows {
		for _, v := range [...]uint64{w.base, w.baseSequence(), uint64(w.start), uint64(w.end), w.generation, w.sequence} {
			dst = binary.LittleEndian.AppendUint64(dst, v)
		}
	}
	return dst
}

// SplitArchiveBase is a retention hint only. The caller must still
// perform normal journal recovery, including all transaction decisions.
func SplitArchiveBase(raw []byte, h RecoveryJournalHeader) (uint64, uint64, bool) {
	if b, q, ok := singleArchiveBase(raw, h); ok {
		return b, q, true
	}
	return archiveReader{raw: raw, size: len(raw)}.base(h)
}

func singleArchiveBase(raw []byte, h RecoveryJournalHeader) (uint64, uint64, bool) {
	if len(raw) < archiveHeader+48+sha256.Size || len(raw) > SplitArchiveLimit {
		return 0, 0, false
	}
	n := len(raw) - 32
	count := binary.LittleEndian.Uint32(raw[4:])
	if count == 0 || count > uint32((n-archiveHeader)/48) {
		return 0, 0, false
	}
	if sha256.Sum256(raw[:n]) != [32]byte(raw[n:]) {
		return 0, 0, false
	}
	return archiveBase(raw, h)
}

func archiveBase(raw []byte, h RecoveryJournalHeader) (uint64, uint64, bool) {
	if len(raw) < archiveHeader+48 || string(raw[:4]) != "VSP1" ||
		[16]byte(raw[40:56]) != h.StoreID || [16]byte(raw[56:72]) != h.JournalID ||
		binary.LittleEndian.Uint64(raw[72:]) != h.BaseGeneration || binary.LittleEndian.Uint64(raw[80:]) != h.BaseSequence ||
		h.ImageProof == [32]byte{} || [32]byte(raw[88:120]) != h.ImageProof {
		return 0, 0, false
	}
	return binary.LittleEndian.Uint64(raw[archiveHeader:]), binary.LittleEndian.Uint64(raw[archiveHeader+8:]), true
}

// RestoreSplitArchive initializes a private tracker before admitting writers.
// RecoverRotation verifies the chain from the exact publisher checkpoint.
func (s *ImageSplit) RestoreSplitArchive(raw []byte, h RecoveryJournalHeader, key [32]byte, base, seq uint64) bool {
	b, q, ok := singleArchiveBase(raw, h)
	if !ok || b != base || q != seq || key == [32]byte{} || [32]byte(raw[8:40]) != key || h.SectorSize == 0 {
		return false
	}
	count := int(binary.LittleEndian.Uint32(raw[4:]))
	payload := raw[archiveHeader+count*48 : len(raw)-32]
	if !s.restoreWindows(raw, h, count, len(payload)) {
		return false
	}
	s.raw = payload[:len(payload):len(payload)]
	s.RecordArchive(len(raw))
	return true
}

// archiveWindows owns tentative descriptors until the last complete frame
// has been checked against the journal header.
type archiveWindows []splitWindow

func (w *archiveWindows) release() {
	if cap(*w) == len(firstWindows{}) {
		smallWindows.Release((*firstWindows)((*w)[:cap(*w)]))
	}
	*w = nil
}

func (w *archiveWindows) reserve(n int) {
	if n <= cap(*w) {
		return
	}
	if n <= len(firstWindows{}) {
		*w = smallWindows.Acquire()[:0]
		return
	}
	next := make(archiveWindows, len(*w), min(maxArchiveWindows, max(n, 2*cap(*w))))
	copy(next, *w)
	w.release()
	*w = next
}

func archiveWindow(p []byte) (splitWindow, bool) {
	u := binary.LittleEndian.Uint64
	return splitBoundary(u(p), u(p[8:]), u(p[16:]), u(p[24:]), u(p[32:]), u(p[40:]))
}

func (s *ImageSplit) restoreWindows(raw []byte, h RecoveryJournalHeader, count, size int) bool {
	if count <= 0 || count > maxArchiveWindows {
		return false
	}
	var windows archiveWindows
	defer windows.release()
	windows.reserve(count)
	for i := range count {
		w, ok := archiveWindow(raw[archiveHeader+i*48:])
		if !ok {
			return false
		}
		windows = append(windows, w)
	}
	return s.installWindows(&windows, h, size)
}

func (s *ImageSplit) installWindows(src *archiveWindows, h RecoveryJournalHeader, size int) bool {
	windows := *src
	if len(windows) == 0 || h.SectorSize == 0 {
		return false
	}
	left := uint64(size)
	for _, w := range windows {
		if uint64(w.end-w.start) > left || w.start%h.SectorSize != 0 || w.end%h.SectorSize != 0 ||
			w.base == 0 || w.base >= h.BaseGeneration || w.sequence-1 > h.BaseSequence || w.generation > h.BaseGeneration {
			return false
		}
		left -= uint64(w.end - w.start)
	}
	if left != 0 || windows[len(windows)-1].sequence-1 != h.BaseSequence {
		return false
	}
	*src = nil
	s.windows = windows
	s.confirmed = h.BaseGeneration
	s.through = h.BaseGeneration
	s.anchor = imageAnchor{position: h.windowStart(), proof: h.ImageProof}
	s.startup = true
	s.archive.Store(1)
	s.Acknowledge(RecoveryPosition{Header: RecoveryJournalHeader{BaseGeneration: windows[0].base}, Offset: uint64(windows[0].start)})
	s.reclaimable.Store(true)
	return true
}

// TakeArchive permits cleanup only after a durable publisher checkpoint
// covers the last saved rotation.
func (s *ImageSplit) TakeArchive(base uint64) bool {
	if s.archive.Load() == 0 {
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return !s.startup && s.through <= base && s.archive.Swap(0) != 0
}

// A crash can leave the journal exactly one rotation ahead of the
// last complete archive frame. Verify the untouched window before use.
func (s *ImageSplit) extendArchive(r *RecoveryJournal, prior RecoveryJournalHeader) bool {
	block := imageblock.Borrow()
	defer block.Release()
	return s.retainRotation(r, prior.windowStart(), prior.ImageProof, block[:])
}
