package durable

import (
	"encoding/binary"
	"errors"
	"hash/crc32"
	"io"
	"math"
	"math/bits"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"sync/atomic"
)

// ExtentReclaimStore (VER1) is a zero-VACUUM, inline extent allocator with
// MVCC epoch quarantine, tail-relocation compaction, and immediate ftruncate
// file shrinking.
//
// Invariants:
//   - Zero background goroutines: reclamation and tail-shrink execute strictly
//     inline and synchronously inside caller-driven calls.
//   - Zero table-wide read locks: readers resolve logical extent IDs from an
//     immutable atomic snapshot pointer and never observe overwritten pages
//     because freed or relocated pages remain quarantined in liveBits until
//     minActiveReaderTx > freedAtTx.
//   - Every extent payload and the persisted VER1 manifest carry Castagnoli
//     CRC32C checksums; OpenExtentReclaimStore and ReadInto fail closed on any
//     magic, version, bounds, overlap, or checksum violation.
//   - Tail shrinks persist MANIFEST.ver1 before calling ftruncate so a crash
//     can never leave the committed manifest pointing past EOF.
//   - Zero unsafe; warm ReadInto and no-op reclaim/shrink paths allocate 0 B/op.

const (
	verMagic0         = 'V'
	verMagic1         = 'E'
	verMagic2         = 'R'
	verMagic3         = '1'
	verVersion        = 1
	verHdrLen         = 32
	verEntryLen       = 24 // ID(8) + OffsetPages(4) + LenPages(4) + ByteLen(4) + DataCRC(4)
	verCRCLen         = 4
	verMaxEntries     = 0x00FFFFFF
	verManifestName   = "MANIFEST.ver1"
	verDataName       = "extents.vdb"
	defaultExtentSize = 4096
	defaultShrinkFrac = 0.15
)

var (
	// ErrExtentInvalid is returned for invalid dimensions, sizes, or arguments.
	ErrExtentInvalid = errors.New("durable: ver1 invalid extent argument")
	// ErrExtentNotFound is returned when reading or freeing an unknown extent.
	ErrExtentNotFound = errors.New("durable: ver1 extent not found")
	// ErrExtentCorrupt is returned when a manifest or extent fails validation.
	ErrExtentCorrupt = errors.New("durable: ver1 corrupt extent store")
	// ErrExtentClosed is returned on operations after Close.
	ErrExtentClosed = errors.New("durable: ver1 extent store closed")

	verCRCTable = crc32.MakeTable(crc32.Castagnoli)
)

// ExtentReclaimOptions configures an ExtentReclaimStore.
type ExtentReclaimOptions struct {
	Dir             string
	ExtentSize      int     // bytes per allocation page (default 4096)
	ShrinkThreshold float64 // tail hole fraction triggering shrink (default 0.15)
}

// ExtentEntry describes one live extent in the logical directory.
type ExtentEntry struct {
	ID          uint64
	OffsetPages uint32
	LenPages    uint32
	ByteLen     uint32
	DataCRC     uint32
}

type quarantinedExtent struct {
	offsetPages uint32
	lenPages    uint32
	freedAtTx   uint64
}

type extentSnapshot struct {
	file *os.File
	byID map[uint64]ExtentEntry
}

// ExtentReclaimStats summarizes space usage, quarantine backlog, and shrink activity.
type ExtentReclaimStats struct {
	FileBytes       int64
	ExtentSize      int
	TotalPages      uint32
	LivePages       uint32
	QuarantinePages uint32
	LiveExtents     int
	TailHoleRatio   float64
	RelocatedTotal  uint64
	TruncatedBytes  int64
	ReclaimedTotal  uint64
}

// ExtentReclaimStore manages page-aligned extents inside extents.vdb with
// CRC32C-authenticated metadata in MANIFEST.ver1. Safe for concurrent use.
//
// Put and Delete update the in-memory directory and atomic reader snapshot
// immediately; Checkpoint, mutating StepTailShrink, and Close fsync and
// atomically persist MANIFEST.ver1.
type ExtentReclaimStore struct {
	dir        string
	dataPath   string
	maniPath   string
	extentSize int
	shrinkFrac float64

	snap atomic.Pointer[extentSnapshot]

	mu             sync.Mutex
	file           *os.File
	closed         bool
	nextID         uint64
	lastTx         uint64
	totalPages     uint32
	livePages      uint32
	quarPages      uint32
	freeHint       uint32   // word index; all words < freeHint are full
	liveBits       []uint64 // pointer-free bitmap: 1 = live or quarantined, 0 = free
	entries        []ExtentEntry
	entryIdx       map[uint64]int
	quarantine     []quarantinedExtent
	orderBuf       []int
	copyScratch    []byte
	maniBuf        []byte
	relocatedTotal uint64
	truncatedBytes int64
	reclaimedTotal uint64
}

// OpenExtentReclaimStore opens or creates an ExtentReclaimStore inside opts.Dir.
func OpenExtentReclaimStore(opts ExtentReclaimOptions) (*ExtentReclaimStore, error) {
	if opts.Dir == "" {
		return nil, ErrExtentInvalid
	}
	extSize := opts.ExtentSize
	if extSize <= 0 {
		extSize = defaultExtentSize
	}
	shrinkFrac := opts.ShrinkThreshold
	if shrinkFrac <= 0 || shrinkFrac >= 1 {
		shrinkFrac = defaultShrinkFrac
	}
	if err := os.MkdirAll(opts.Dir, 0o755); err != nil {
		return nil, err
	}
	s := &ExtentReclaimStore{
		dir:        opts.Dir,
		dataPath:   filepath.Join(opts.Dir, verDataName),
		maniPath:   filepath.Join(opts.Dir, verManifestName),
		extentSize: extSize,
		shrinkFrac: shrinkFrac,
		nextID:     1,
		entryIdx:   make(map[uint64]int),
	}
	f, err := os.OpenFile(s.dataPath, os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		return nil, err
	}
	s.file = f

	if raw, err := os.ReadFile(s.maniPath); err == nil {
		if err := s.loadManifestLocked(raw); err != nil {
			_ = f.Close()
			return nil, err
		}
	} else if !os.IsNotExist(err) {
		_ = f.Close()
		return nil, err
	} else {
		s.publishSnapshotLocked()
	}
	return s, nil
}

func (s *ExtentReclaimStore) loadManifestLocked(raw []byte) error {
	if len(raw) < verHdrLen+verCRCLen {
		return ErrExtentCorrupt
	}
	if raw[0] != verMagic0 || raw[1] != verMagic1 || raw[2] != verMagic2 || raw[3] != verMagic3 || raw[4] != verVersion {
		return ErrExtentCorrupt
	}
	bodyEnd := len(raw) - verCRCLen
	if crc32.Checksum(raw[:bodyEnd], verCRCTable) != binary.LittleEndian.Uint32(raw[bodyEnd:]) {
		return ErrExtentCorrupt
	}
	extSize := int(binary.LittleEndian.Uint32(raw[8:12]))
	totalPages := binary.LittleEndian.Uint32(raw[12:16])
	lastTx := binary.LittleEndian.Uint64(raw[16:24])
	nextID := binary.LittleEndian.Uint64(raw[24:32])
	count := int(binary.LittleEndian.Uint32(raw[4:8]) >> 8)
	if extSize != s.extentSize || count < 0 || uint64(verHdrLen)+uint64(count)*verEntryLen != uint64(bodyEnd) {
		return ErrExtentCorrupt
	}
	fi, err := s.file.Stat()
	if err != nil {
		return err
	}
	fileSize := fi.Size()

	s.totalPages = totalPages
	s.lastTx = lastTx
	s.nextID = max(nextID, 1)
	s.freeHint = 0
	s.ensureBitmapLocked(totalPages)
	clear(s.liveBits)
	s.entries = s.entries[:0]
	clear(s.entryIdx)
	s.quarantine = s.quarantine[:0]
	s.livePages = 0
	s.quarPages = 0

	p := verHdrLen
	for range count {
		e := ExtentEntry{
			ID:          binary.LittleEndian.Uint64(raw[p : p+8]),
			OffsetPages: binary.LittleEndian.Uint32(raw[p+8 : p+12]),
			LenPages:    binary.LittleEndian.Uint32(raw[p+12 : p+16]),
			ByteLen:     binary.LittleEndian.Uint32(raw[p+16 : p+20]),
			DataCRC:     binary.LittleEndian.Uint32(raw[p+20 : p+24]),
		}
		p += verEntryLen
		if e.ID == 0 || e.LenPages == 0 || uint64(e.ByteLen) > uint64(e.LenPages)*uint64(extSize) ||
			uint64(e.OffsetPages)+uint64(e.LenPages) > uint64(totalPages) ||
			int64(e.OffsetPages)*int64(extSize)+int64(e.ByteLen) > fileSize {
			return ErrExtentCorrupt
		}
		if _, dup := s.entryIdx[e.ID]; dup || !s.isRangeFreeLocked(e.OffsetPages, e.LenPages) {
			return ErrExtentCorrupt
		}
		s.setRangeBitsLocked(e.OffsetPages, e.LenPages)
		s.entryIdx[e.ID] = len(s.entries)
		s.entries = append(s.entries, e)
		s.livePages += e.LenPages
		if e.ID >= s.nextID {
			s.nextID = e.ID + 1
		}
	}
	s.publishSnapshotLocked()
	return nil
}

func (s *ExtentReclaimStore) persistManifestLocked() error {
	count := len(s.entries)
	if count > verMaxEntries {
		return ErrExtentInvalid
	}
	need := verHdrLen + count*verEntryLen + verCRCLen
	if cap(s.maniBuf) < need {
		s.maniBuf = make([]byte, need)
	}
	buf := s.maniBuf[:need]
	buf[0], buf[1], buf[2], buf[3] = verMagic0, verMagic1, verMagic2, verMagic3
	binary.LittleEndian.PutUint32(buf[4:8], uint32(verVersion)|(uint32(count)<<8))
	binary.LittleEndian.PutUint32(buf[8:12], uint32(s.extentSize))
	binary.LittleEndian.PutUint32(buf[12:16], s.totalPages)
	binary.LittleEndian.PutUint64(buf[16:24], s.lastTx)
	binary.LittleEndian.PutUint64(buf[24:32], s.nextID)
	p := verHdrLen
	for _, e := range s.entries {
		binary.LittleEndian.PutUint64(buf[p:p+8], e.ID)
		binary.LittleEndian.PutUint32(buf[p+8:p+12], e.OffsetPages)
		binary.LittleEndian.PutUint32(buf[p+12:p+16], e.LenPages)
		binary.LittleEndian.PutUint32(buf[p+16:p+20], e.ByteLen)
		binary.LittleEndian.PutUint32(buf[p+20:p+24], e.DataCRC)
		p += verEntryLen
	}
	binary.LittleEndian.PutUint32(buf[p:p+4], crc32.Checksum(buf[:p], verCRCTable))

	tmp := s.maniPath + ".tmp"
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	if _, err := f.Write(buf); err != nil {
		_ = f.Close()
		_ = os.Remove(tmp)
		return err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		_ = os.Remove(tmp)
		return err
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	if err := os.Rename(tmp, s.maniPath); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	return syncDir(s.dir)
}

func (s *ExtentReclaimStore) publishSnapshotLocked() {
	m := make(map[uint64]ExtentEntry, len(s.entries))
	for _, e := range s.entries {
		m[e.ID] = e
	}
	s.snap.Store(&extentSnapshot{file: s.file, byID: m})
}

func (s *ExtentReclaimStore) ensureBitmapLocked(pages uint32) {
	needWords := int((uint64(pages) + 63) / 64)
	if len(s.liveBits) >= needWords {
		return
	}
	if cap(s.liveBits) >= needWords {
		old := len(s.liveBits)
		s.liveBits = s.liveBits[:needWords]
		clear(s.liveBits[old:])
		return
	}
	grown := make([]uint64, needWords, max(cap(s.liveBits)*2, needWords))
	copy(grown, s.liveBits)
	s.liveBits = grown
}

func (s *ExtentReclaimStore) isRangeFreeLocked(start, length uint32) bool {
	for p := start; p < start+length; p++ {
		if (s.liveBits[p>>6] & (uint64(1) << (p & 63))) != 0 {
			return false
		}
	}
	return true
}

func (s *ExtentReclaimStore) setRangeBitsLocked(start, length uint32) {
	for p := start; p < start+length; p++ {
		s.liveBits[p>>6] |= uint64(1) << (p & 63)
	}
}

func (s *ExtentReclaimStore) clearRangeBitsLocked(start, length uint32) {
	if wi := start >> 6; wi < s.freeHint {
		s.freeHint = wi
	}
	for p := start; p < start+length; p++ {
		s.liveBits[p>>6] &^= uint64(1) << (p & 63)
	}
}

// findLowestFreeLocked returns the lowest page offset strictly < limit holding
// length contiguous free pages, or (0, false) if none exists.
func (s *ExtentReclaimStore) findLowestFreeLocked(length, limit uint32) (uint32, bool) {
	startPage := s.freeHint << 6
	if length == 0 || limit < length || startPage >= limit {
		return 0, false
	}
	var run, start uint32
	for p := startPage; p < limit; {
		wi := p >> 6
		w := s.liveBits[wi]
		if w == ^uint64(0) {
			if wi == s.freeHint {
				s.freeHint = wi + 1
			}
			run = 0
			p = (wi + 1) << 6
			continue
		}
		if run == 0 && (p&63) == 0 && w == 0 {
			avail := min(uint32(64), limit-p)
			if avail >= length {
				return p, true
			}
			start, run = p, avail
			p += avail
			continue
		}
		if (w & (uint64(1) << (p & 63))) == 0 {
			if run == 0 {
				start = p
			}
			if run++; run == length {
				return start, true
			}
		} else {
			run = 0
		}
		p++
	}
	return 0, false
}

func (s *ExtentReclaimStore) highestOccupiedPageLocked() uint32 {
	for i := len(s.liveBits) - 1; i >= 0; i-- {
		if w := s.liveBits[i]; w != 0 {
			return uint32(i<<6) + uint32(64-bits.LeadingZeros64(w))
		}
	}
	return 0
}

func (s *ExtentReclaimStore) pagesForBytes(n int) uint32 {
	if n == 0 {
		return 1
	}
	return uint32((uint64(n) + uint64(s.extentSize) - 1) / uint64(s.extentSize))
}

func (s *ExtentReclaimStore) reclaimQuarantinedLocked(minActiveReaderTx uint64) int {
	if len(s.quarantine) == 0 {
		return 0
	}
	kept := s.quarantine[:0]
	reclaimed := 0
	for _, q := range s.quarantine {
		if q.freedAtTx < minActiveReaderTx {
			s.clearRangeBitsLocked(q.offsetPages, q.lenPages)
			s.quarPages -= q.lenPages
			s.reclaimedTotal++
			reclaimed++
		} else {
			kept = append(kept, q)
		}
	}
	s.quarantine = kept
	return reclaimed
}

// ReclaimQuarantined synchronously frees all quarantined extents with
// freedAtTx < minActiveReaderTx. Zero background goroutines.
func (s *ExtentReclaimStore) ReclaimQuarantined(minActiveReaderTx uint64) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return 0
	}
	return s.reclaimQuarantinedLocked(minActiveReaderTx)
}

// Put writes payload as a new CRC32C-authenticated extent, reclaiming expired
// holes first so freed space is reused inline immediately.
func (s *ExtentReclaimStore) Put(payload []byte, txID, minActiveReaderTx uint64) (uint64, error) {
	if uint64(len(payload)) > math.MaxUint32 {
		return 0, ErrExtentInvalid
	}
	crc := crc32.Checksum(payload, verCRCTable)

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return 0, ErrExtentClosed
	}
	s.reclaimQuarantinedLocked(minActiveReaderTx)

	lenPages := s.pagesForBytes(len(payload))
	off, ok := s.findLowestFreeLocked(lenPages, s.totalPages)
	if !ok {
		off = s.totalPages
		s.totalPages += lenPages
		s.ensureBitmapLocked(s.totalPages)
	}
	if _, err := s.file.WriteAt(payload, int64(off)*int64(s.extentSize)); err != nil {
		return 0, err
	}
	s.setRangeBitsLocked(off, lenPages)
	id := s.nextID
	s.nextID++
	s.lastTx = max(s.lastTx, txID)
	s.entryIdx[id] = len(s.entries)
	s.entries = append(s.entries, ExtentEntry{
		ID:          id,
		OffsetPages: off,
		LenPages:    lenPages,
		ByteLen:     uint32(len(payload)),
		DataCRC:     crc,
	})
	s.livePages += lenPages
	s.publishSnapshotLocked()
	return id, nil
}

// ReadInto reads extent id into caller-owned dst with lock-free snapshot lookup
// and Castagnoli CRC32C verification (0 B/op, 0 allocs/op warm).
func (s *ExtentReclaimStore) ReadInto(id uint64, dst []byte) ([]byte, error) {
	snap := s.snap.Load()
	if snap == nil || snap.file == nil {
		return dst[:0], ErrExtentNotFound
	}
	e, ok := snap.byID[id]
	if !ok {
		return dst[:0], ErrExtentNotFound
	}
	n := int(e.ByteLen)
	if cap(dst) < n {
		dst = make([]byte, n)
	} else {
		dst = dst[:n]
	}
	if n > 0 {
		if _, err := snap.file.ReadAt(dst, int64(e.OffsetPages)*int64(s.extentSize)); err != nil && !errors.Is(err, io.EOF) {
			return dst[:0], err
		}
		if crc32.Checksum(dst, verCRCTable) != e.DataCRC {
			return dst[:0], ErrExtentCorrupt
		}
	}
	return dst, nil
}

// Delete removes extent id from the logical directory and quarantines its pages
// until minActiveReaderTx > freedAtTx.
func (s *ExtentReclaimStore) Delete(id uint64, freedAtTx, minActiveReaderTx uint64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return ErrExtentClosed
	}
	idx, ok := s.entryIdx[id]
	if !ok {
		return ErrExtentNotFound
	}
	e := s.entries[idx]
	last := len(s.entries) - 1
	if idx != last {
		moved := s.entries[last]
		s.entries[idx] = moved
		s.entryIdx[moved.ID] = idx
	}
	s.entries = s.entries[:last]
	delete(s.entryIdx, id)
	s.livePages -= e.LenPages
	s.lastTx = max(s.lastTx, freedAtTx)
	s.quarantine = append(s.quarantine, quarantinedExtent{
		offsetPages: e.OffsetPages,
		lenPages:    e.LenPages,
		freedAtTx:   freedAtTx,
	})
	s.quarPages += e.LenPages
	s.reclaimQuarantinedLocked(minActiveReaderTx)
	s.publishSnapshotLocked()
	return nil
}

// StepTailShrink executes inline, synchronous tail-relocation and ftruncate
// shrinking whenever tail or trailing holes reach or exceed ShrinkThreshold.
// It relocates up to maxMoves highest-offset live extents into the lowest-offset
// free holes, verifies each copied payload's CRC32C, swaps the atomic snapshot,
// persists MANIFEST.ver1, and only then truncates the file tail.
// Relocated source pages are quarantined at txID and reclaimed only when
// minActiveReaderTx > txID. Zero background goroutines.
func (s *ExtentReclaimStore) StepTailShrink(maxMoves int, txID, minActiveReaderTx uint64) (moved int, truncatedBytes int64, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return 0, 0, ErrExtentClosed
	}
	s.reclaimQuarantinedLocked(minActiveReaderTx)
	tail := s.highestOccupiedPageLocked()
	used := s.livePages + s.quarPages
	ref := max(s.totalPages, tail)
	if ref == 0 || used >= ref || float64(ref-used)/float64(ref) < s.shrinkFrac {
		return 0, 0, nil
	}

	changed := false
	if tail > used && float64(tail-used)/float64(tail) >= s.shrinkFrac {
		if maxMoves <= 0 {
			maxMoves = len(s.entries)
		}
		moved, changed, err = s.relocateTailLocked(maxMoves, txID)
		if err != nil {
			return moved, 0, err
		}
		if changed {
			s.lastTx = max(s.lastTx, txID)
			if err := s.file.Sync(); err != nil {
				return moved, 0, err
			}
			s.publishSnapshotLocked()
			s.reclaimQuarantinedLocked(minActiveReaderTx)
		}
	}

	newTail := s.highestOccupiedPageLocked()
	oldPages := s.totalPages
	truncating := newTail < oldPages
	if truncating {
		s.totalPages = newTail
		changed = true
	}
	if changed {
		// Persist manifest before Truncate so a crash cannot point past EOF.
		if err := s.persistManifestLocked(); err != nil {
			if truncating {
				s.totalPages = oldPages
			}
			return moved, 0, err
		}
	}
	if truncating {
		newSize := int64(newTail) * int64(s.extentSize)
		if err := s.file.Truncate(newSize); err != nil {
			return moved, 0, err
		}
		if err := s.file.Sync(); err != nil {
			return moved, 0, err
		}
		truncatedBytes = int64(oldPages-newTail) * int64(s.extentSize)
		s.truncatedBytes += truncatedBytes
	}
	return moved, truncatedBytes, nil
}

func (s *ExtentReclaimStore) relocateTailLocked(maxMoves int, txID uint64) (moved int, changed bool, err error) {
	n := len(s.entries)
	if cap(s.orderBuf) < n {
		s.orderBuf = make([]int, n)
	}
	order := s.orderBuf[:n]
	for i := range order {
		order[i] = i
	}
	sort.Slice(order, func(i, j int) bool {
		return s.entries[order[i]].OffsetPages > s.entries[order[j]].OffsetPages
	})
	for _, idx := range order {
		if moved >= maxMoves {
			break
		}
		e := s.entries[idx]
		dstOff, ok := s.findLowestFreeLocked(e.LenPages, e.OffsetPages)
		if !ok {
			continue
		}
		nBytes := int(e.LenPages) * s.extentSize
		if cap(s.copyScratch) < nBytes {
			s.copyScratch = make([]byte, nBytes)
		}
		buf := s.copyScratch[:nBytes]
		if _, err := s.file.ReadAt(buf, int64(e.OffsetPages)*int64(s.extentSize)); err != nil && !errors.Is(err, io.EOF) {
			return moved, changed, err
		}
		if e.ByteLen > 0 && crc32.Checksum(buf[:e.ByteLen], verCRCTable) != e.DataCRC {
			return moved, changed, ErrExtentCorrupt
		}
		if _, err := s.file.WriteAt(buf, int64(dstOff)*int64(s.extentSize)); err != nil {
			return moved, changed, err
		}
		s.setRangeBitsLocked(dstOff, e.LenPages)
		s.entries[idx].OffsetPages = dstOff
		s.quarantine = append(s.quarantine, quarantinedExtent{
			offsetPages: e.OffsetPages,
			lenPages:    e.LenPages,
			freedAtTx:   txID,
		})
		s.quarPages += e.LenPages
		moved++
		s.relocatedTotal++
		changed = true
	}
	return moved, changed, nil
}

// Checkpoint flushes data and writes the CRC32C-authenticated VER1 manifest.
func (s *ExtentReclaimStore) Checkpoint() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return ErrExtentClosed
	}
	if err := s.file.Sync(); err != nil {
		return err
	}
	return s.persistManifestLocked()
}

// Stats returns exact physical file size and allocation telemetry.
func (s *ExtentReclaimStore) Stats() ExtentReclaimStats {
	s.mu.Lock()
	defer s.mu.Unlock()
	var sz int64
	if s.file != nil {
		if fi, err := s.file.Stat(); err == nil {
			sz = fi.Size()
		}
	}
	tail := s.highestOccupiedPageLocked()
	used := s.livePages + s.quarPages
	ref := max(s.totalPages, tail)
	var ratio float64
	if ref > 0 && used < ref {
		ratio = float64(ref-used) / float64(ref)
	}
	return ExtentReclaimStats{
		FileBytes:       sz,
		ExtentSize:      s.extentSize,
		TotalPages:      s.totalPages,
		LivePages:       s.livePages,
		QuarantinePages: s.quarPages,
		LiveExtents:     len(s.entries),
		TailHoleRatio:   ratio,
		RelocatedTotal:  s.relocatedTotal,
		TruncatedBytes:  s.truncatedBytes,
		ReclaimedTotal:  s.reclaimedTotal,
	}
}

// Close syncs, checkpoints, clears the reader snapshot, and closes the file.
func (s *ExtentReclaimStore) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	s.closed = true
	s.snap.Store(nil)
	if s.file == nil {
		return nil
	}
	_ = s.file.Sync()
	_ = s.persistManifestLocked()
	err := s.file.Close()
	s.file = nil
	return err
}
