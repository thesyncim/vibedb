package trgm

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"math/bits"
	"os"
	"path/filepath"
)

const (
	vtrgmFormatVersion uint32 = 1
	vtrgmHeaderSize           = 64
	vtrgmFooterSize           = 24
	vtrgmIOBufSize            = 256 << 10

	flagCaseSensitive uint32 = 1 << 0
	flagUnaccent      uint32 = 1 << 1
	flagDocIDsSorted  uint32 = 1 << 2
	knownVTRGMFlags          = flagCaseSensitive | flagUnaccent | flagDocIDsSorted

	// Fail-closed sanity caps for untrusted streams without known file size.
	maxStreamAllocBytes = 1 << 30 // 1 GiB (safe on 32-bit platforms as uint64 check)
)

var (
	vtrgmHeaderMagic = [8]byte{'V', 'T', 'R', 'G', 'M', '0', '0', '1'}
	vtrgmFooterMagic = [8]byte{'V', 'T', 'R', 'G', 'M', 'E', 'N', 'D'}
	crc32cTable      = crc32.MakeTable(crc32.Castagnoli)
)

type countingCRCWriter struct {
	w      io.Writer
	crcSum uint32
	n      int64
}

func (cw *countingCRCWriter) Write(p []byte) (int, error) {
	n, err := cw.w.Write(p)
	if n > 0 {
		cw.n += int64(n)
		cw.crcSum = crc32.Update(cw.crcSum, crc32cTable, p[:n])
	}
	return n, err
}

type countingCRCReader struct {
	r      *bufio.Reader
	crcSum uint32
	n      int64
	one    [1]byte
}

func (cr *countingCRCReader) Read(p []byte) (int, error) {
	n, err := cr.r.Read(p)
	if n > 0 {
		cr.n += int64(n)
		cr.crcSum = crc32.Update(cr.crcSum, crc32cTable, p[:n])
	}
	return n, err
}

func (cr *countingCRCReader) ReadByte() (byte, error) {
	b, err := cr.r.ReadByte()
	if err != nil {
		return 0, err
	}
	cr.n++
	cr.one[0] = b
	cr.crcSum = crc32.Update(cr.crcSum, crc32cTable, cr.one[:])
	return b, nil
}

func (cr *countingCRCReader) readFull(buf []byte) error {
	_, err := io.ReadFull(cr, buf)
	return err
}

func (cr *countingCRCReader) readUvarint64() (uint64, error) {
	v, err := binary.ReadUvarint(cr)
	if err != nil {
		return 0, fmt.Errorf("%w: uvarint64: %v", ErrCorruptFile, err)
	}
	return v, nil
}

func (cr *countingCRCReader) readVarint64() (int64, error) {
	v, err := binary.ReadVarint(cr)
	if err != nil {
		return 0, fmt.Errorf("%w: varint64: %v", ErrCorruptFile, err)
	}
	return v, nil
}

func (cr *countingCRCReader) readUvarint32() (uint32, error) {
	v, err := binary.ReadUvarint(cr)
	if err != nil {
		return 0, fmt.Errorf("%w: uvarint32: %v", ErrCorruptFile, err)
	}
	if v > 0xFFFFFFFF {
		return 0, fmt.Errorf("%w: uvarint32 overflow", ErrCorruptFile)
	}
	return uint32(v), nil
}

// Save atomically persists the TrigramIndex to path in the compact, CRC32C-verified
// .vtrgm binary format (temp file -> chmod 0600 -> fsync -> close -> atomic rename -> dir fsync).
func (idx *TrigramIndex) Save(path string) error {
	dir := filepath.Dir(path)
	tmp, err := os.CreateTemp(dir, ".vtrgm-*.tmp")
	if err != nil {
		return fmt.Errorf("trgm: create temp file: %w", err)
	}
	tmpPath := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()

	if err := tmp.Chmod(0o600); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("trgm: chmod temp file: %w", err)
	}

	bw := bufio.NewWriterSize(tmp, vtrgmIOBufSize)
	if _, err := idx.WriteTo(bw); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := bw.Flush(); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("trgm: flush temp file: %w", err)
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("trgm: fsync temp file: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("trgm: close temp file: %w", err)
	}
	if err := os.Rename(tmpPath, path); err != nil {
		return fmt.Errorf("trgm: atomic rename: %w", err)
	}
	cleanup = false

	if err := syncDir(dir); err != nil {
		return fmt.Errorf("trgm: fsync dir: %w", err)
	}
	return nil
}

func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	syncErr := d.Sync()
	closeErr := d.Close()
	if syncErr != nil {
		return syncErr
	}
	return closeErr
}

// WriteTo serializes the TrigramIndex in canonical .vtrgm format to w.
func (idx *TrigramIndex) WriteTo(w io.Writer) (int64, error) {
	idx.mu.RLock()
	defer idx.mu.RUnlock()

	// Collect non-empty posting lists sorted by ascending trigram key.
	type entry struct {
		key       uint32
		listIdx   uint32
		tailBytes []byte
	}
	entries := make([]entry, 0, len(idx.postings))
	for i := range idx.postings {
		if idx.postings[i].totalDocs > 0 {
			entries = append(entries, entry{key: idx.postings[i].trigram, listIdx: uint32(i)})
		}
	}
	// Sort entries by ascending trigram key.
	sortPersistEntries := func(s []entry) {
		var qs func([]entry)
		qs = func(a []entry) {
			for len(a) > 16 {
				mid := len(a) >> 1
				last := len(a) - 1
				if a[mid].key < a[0].key {
					a[0], a[mid] = a[mid], a[0]
				}
				if a[last].key < a[0].key {
					a[0], a[last] = a[last], a[0]
				}
				if a[last].key < a[mid].key {
					a[mid], a[last] = a[last], a[mid]
				}
				pivot := a[mid].key
				i, j := 0, last
				for {
					for a[i].key < pivot {
						i++
					}
					for a[j].key > pivot {
						j--
					}
					if i >= j {
						break
					}
					a[i], a[j] = a[j], a[i]
					i++
					j--
				}
				if j+1 < len(a)-(j+1) {
					qs(a[:j+1])
					a = a[j+1:]
				} else {
					qs(a[j+1:])
					a = a[:j+1]
				}
			}
			for i := 1; i < len(a); i++ {
				v := a[i]
				j := i - 1
				for j >= 0 && a[j].key > v.key {
					a[j+1] = a[j]
					j--
				}
				a[j+1] = v
			}
		}
		qs(s)
	}
	sortPersistEntries(entries)

	// Precompute exact block count, packedBytes, and encoded tails into a contiguous staging slice.
	var (
		totalBlocks uint32
		packedBytes uint64
		tailStage   []byte
		tailTmp     [BP128BlockSize * 5]byte
	)
	for i := range entries {
		p := &idx.postings[entries[i].listIdx]
		totalBlocks += uint32(len(p.blocks))
		for _, blk := range p.blocks {
			packedBytes += uint64(blk.bitWidth) * 16
		}
		if p.tailCount > 0 {
			if len(p.tailBytes) > 0 {
				entries[i].tailBytes = p.tailBytes
			} else {
				enc := EncodePostingDeltaVarint(tailTmp[:0], p.tail)
				start := len(tailStage)
				tailStage = append(tailStage, enc...)
				entries[i].tailBytes = tailStage[start:len(tailStage):len(tailStage)]
			}
		}
	}
	var tailBytes uint64
	for i := range entries {
		tailBytes += uint64(len(entries[i].tailBytes))
	}

	var flags uint32
	if idx.cfg.CaseSensitive {
		flags |= flagCaseSensitive
	}
	if idx.cfg.Unaccent {
		flags |= flagUnaccent
	}
	if idx.docIDsSorted {
		flags |= flagDocIDsSorted
	}

	cw := &countingCRCWriter{w: w}

	// Write 64-byte header.
	var hdr [vtrgmHeaderSize]byte
	copy(hdr[0:8], vtrgmHeaderMagic[:])
	binary.LittleEndian.PutUint32(hdr[8:12], vtrgmFormatVersion)
	binary.LittleEndian.PutUint32(hdr[12:16], flags)
	binary.LittleEndian.PutUint32(hdr[16:20], uint32(len(idx.slotToDoc)))
	binary.LittleEndian.PutUint32(hdr[20:24], uint32(idx.liveCount))
	binary.LittleEndian.PutUint32(hdr[24:28], uint32(len(entries)))
	binary.LittleEndian.PutUint32(hdr[28:32], totalBlocks)
	binary.LittleEndian.PutUint64(hdr[32:40], packedBytes)
	binary.LittleEndian.PutUint64(hdr[40:48], tailBytes)
	binary.LittleEndian.PutUint64(hdr[48:56], 0)
	hdrCRC := crc32.Checksum(hdr[0:56], crc32cTable)
	binary.LittleEndian.PutUint32(hdr[56:60], hdrCRC)
	binary.LittleEndian.PutUint32(hdr[60:64], 0)

	if _, err := cw.Write(hdr[:]); err != nil {
		return cw.n, err
	}

	buf := make([]byte, 0, 64<<10)
	flushBuf := func() error {
		if len(buf) == 0 {
			return nil
		}
		_, err := cw.Write(buf)
		buf = buf[:0]
		return err
	}
	ensureRoom := func(n int) error {
		if cap(buf)-len(buf) < n {
			return flushBuf()
		}
		return nil
	}

	// Section 1: slotToDoc (delta-varint).
	slotCount := len(idx.slotToDoc)
	if slotCount > 0 {
		if err := ensureRoom(binary.MaxVarintLen64); err != nil {
			return cw.n, err
		}
		prevDoc := idx.slotToDoc[0]
		buf = binary.AppendUvarint(buf, prevDoc)
		if idx.docIDsSorted {
			for i := 1; i < slotCount; i++ {
				if err := ensureRoom(binary.MaxVarintLen64); err != nil {
					return cw.n, err
				}
				cur := idx.slotToDoc[i]
				buf = binary.AppendUvarint(buf, cur-prevDoc-1)
				prevDoc = cur
			}
		} else {
			for i := 1; i < slotCount; i++ {
				if err := ensureRoom(binary.MaxVarintLen64); err != nil {
					return cw.n, err
				}
				cur := idx.slotToDoc[i]
				buf = binary.AppendVarint(buf, int64(cur-prevDoc))
				prevDoc = cur
			}
		}
		if err := flushBuf(); err != nil {
			return cw.n, err
		}
	}

	// Section 2: tombstones bitset (omitted when deletedCount == 0).
	if idx.liveCount < slotCount {
		words := (slotCount + 63) / 64
		for i := 0; i < words; i++ {
			if err := ensureRoom(8); err != nil {
				return cw.n, err
			}
			var word uint64
			if i < len(idx.deleted) {
				word = idx.deleted[i]
			}
			buf = binary.LittleEndian.AppendUint64(buf, word)
		}
		if err := flushBuf(); err != nil {
			return cw.n, err
		}
	}

	// Section 3: slotTrgmLen (uvarint32 per slot).
	for i := 0; i < slotCount; i++ {
		if err := ensureRoom(binary.MaxVarintLen32); err != nil {
			return cw.n, err
		}
		buf = appendUvarint32(buf, idx.slotTrgmLen[i])
	}
	if err := flushBuf(); err != nil {
		return cw.n, err
	}

	// Section 4: dictionary + BP128 block directory.
	var prevKey uint32
	for i, e := range entries {
		p := &idx.postings[e.listIdx]
		if err := ensureRoom(binary.MaxVarintLen32 * 3); err != nil {
			return cw.n, err
		}
		if i == 0 {
			buf = appendUvarint32(buf, e.key)
		} else {
			buf = appendUvarint32(buf, e.key-prevKey-1)
		}
		prevKey = e.key
		buf = appendUvarint32(buf, p.totalDocs)

		var prevMax uint32
		for bi, blk := range p.blocks {
			if err := ensureRoom(binary.MaxVarintLen32*2 + 1); err != nil {
				return cw.n, err
			}
			if bi == 0 {
				buf = appendUvarint32(buf, blk.firstSlot)
			} else {
				buf = appendUvarint32(buf, blk.firstSlot-prevMax-1)
			}
			spanDelta := blk.maxSlot - blk.firstSlot - (BP128BlockSize - 1)
			buf = appendUvarint32(buf, spanDelta)
			buf = append(buf, blk.bitWidth)
			prevMax = blk.maxSlot
		}
		if p.tailCount > 0 {
			if err := ensureRoom(binary.MaxVarintLen32); err != nil {
				return cw.n, err
			}
			buf = appendUvarint32(buf, uint32(len(e.tailBytes)))
		}
	}
	if err := flushBuf(); err != nil {
		return cw.n, err
	}

	// Section 5: PackedArena (contiguous BP128 block payloads).
	for _, e := range entries {
		p := &idx.postings[e.listIdx]
		for _, blk := range p.blocks {
			sz := uint32(blk.bitWidth) * 16
			if sz == 0 {
				continue
			}
			if _, err := cw.Write(p.packed[blk.offset : blk.offset+sz]); err != nil {
				return cw.n, err
			}
		}
	}

	// Section 6: TailArena (contiguous delta-varint tails).
	for _, e := range entries {
		if len(e.tailBytes) > 0 {
			if _, err := cw.Write(e.tailBytes); err != nil {
				return cw.n, err
			}
		}
	}

	// Write 24-byte footer (NOT hashed into body CRC).
	totalFileBytes := uint64(cw.n) + vtrgmFooterSize
	var footer [vtrgmFooterSize]byte
	binary.LittleEndian.PutUint32(footer[0:4], cw.crcSum)
	binary.LittleEndian.PutUint64(footer[4:12], totalFileBytes)
	binary.LittleEndian.PutUint32(footer[12:16], 0)
	copy(footer[16:24], vtrgmFooterMagic[:])

	n, err := w.Write(footer[:])
	return cw.n + int64(n), err
}

// Open loads and CRC32C-verifies a TrigramIndex from a .vtrgm file on disk.
// Fails closed on any header, checksum, truncation, trailing-byte, or structural error.
func Open(path string) (*TrigramIndex, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer func() { _ = f.Close() }()

	info, err := f.Stat()
	if err != nil {
		return nil, err
	}
	return readVTRGM(f, info.Size(), false)
}

// ReadFrom loads and CRC32C-verifies a TrigramIndex from r.
func ReadFrom(r io.Reader) (*TrigramIndex, error) {
	return readVTRGM(r, -1, false)
}

// Verify performs full fail-closed integrity and structural verification of a .vtrgm
// file on disk, including header CRC32C, full-file CRC32C, footer bounds, every BP128
// block decode consistency check, and every delta-varint tail check.
func Verify(path string) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer func() { _ = f.Close() }()

	info, err := f.Stat()
	if err != nil {
		return err
	}
	_, err = readVTRGM(f, info.Size(), true)
	return err
}

// VerifyReader performs full fail-closed integrity and structural verification on r.
// If expectedSize >= 0, verifies the stream length matches expectedSize exactly.
func VerifyReader(r io.Reader, expectedSize int64) error {
	_, err := readVTRGM(r, expectedSize, true)
	return err
}

func readVTRGM(r io.Reader, expectedSize int64, strictVerify bool) (*TrigramIndex, error) {
	if expectedSize >= 0 && expectedSize < vtrgmHeaderSize+vtrgmFooterSize {
		return nil, fmt.Errorf("%w: file too small (%d bytes)", ErrCorruptFile, expectedSize)
	}

	br := bufio.NewReaderSize(r, vtrgmIOBufSize)
	cr := &countingCRCReader{r: br}

	// Read & verify 64-byte header.
	var hdr [vtrgmHeaderSize]byte
	if err := cr.readFull(hdr[:]); err != nil {
		return nil, fmt.Errorf("%w: read header: %v", ErrCorruptFile, err)
	}
	if [8]byte(hdr[0:8]) != vtrgmHeaderMagic {
		return nil, fmt.Errorf("%w: bad header magic", ErrCorruptFile)
	}
	version := binary.LittleEndian.Uint32(hdr[8:12])
	if version != vtrgmFormatVersion {
		return nil, fmt.Errorf("%w: version %d", ErrUnsupportedVersion, version)
	}
	flags := binary.LittleEndian.Uint32(hdr[12:16])
	if flags&^knownVTRGMFlags != 0 {
		return nil, fmt.Errorf("%w: flags %#x", ErrUnsupportedFlags, flags)
	}
	if binary.LittleEndian.Uint64(hdr[48:56]) != 0 || binary.LittleEndian.Uint32(hdr[60:64]) != 0 {
		return nil, fmt.Errorf("%w: non-zero reserved header fields", ErrCorruptFile)
	}
	wantHdrCRC := binary.LittleEndian.Uint32(hdr[56:60])
	if gotHdrCRC := crc32.Checksum(hdr[0:56], crc32cTable); gotHdrCRC != wantHdrCRC {
		return nil, fmt.Errorf("%w: header crc32c mismatch (%#x != %#x)", ErrCorruptFile, gotHdrCRC, wantHdrCRC)
	}

	slotCount := binary.LittleEndian.Uint32(hdr[16:20])
	liveCount := binary.LittleEndian.Uint32(hdr[20:24])
	dictCount := binary.LittleEndian.Uint32(hdr[24:28])
	blockCount := binary.LittleEndian.Uint32(hdr[28:32])
	packedBytes := binary.LittleEndian.Uint64(hdr[32:40])
	tailBytes := binary.LittleEndian.Uint64(hdr[40:48])

	if liveCount > slotCount {
		return nil, fmt.Errorf("%w: liveCount %d > slotCount %d", ErrCorruptFile, liveCount, slotCount)
	}

	// Fail-closed allocation bounds check against file size (or stream cap).
	maxAllowed := uint64(maxStreamAllocBytes)
	if expectedSize >= 0 {
		maxAllowed = uint64(expectedSize)
	}
	minBodyBytes := packedBytes + tailBytes
	if minBodyBytes < packedBytes || minBodyBytes+vtrgmHeaderSize+vtrgmFooterSize > maxAllowed {
		return nil, fmt.Errorf("%w: declared payload exceeds file bounds", ErrCorruptFile)
	}
	// Each slot uses at least 2 bytes (docID + trgmLen); each dict entry uses at least 2 bytes; each block uses at least 3 bytes.
	if uint64(slotCount)*2 > maxAllowed || uint64(dictCount)*2 > maxAllowed || uint64(blockCount)*3 > maxAllowed {
		return nil, fmt.Errorf("%w: declared counts exceed file bounds", ErrCorruptFile)
	}
	if packedBytes > uint64(int(^uint(0)>>1)) || tailBytes > uint64(int(^uint(0)>>1)) {
		return nil, fmt.Errorf("%w: arena exceeds address space", ErrCorruptFile)
	}

	docIDsSorted := flags&flagDocIDsSorted != 0

	// Section 1: slotToDoc.
	slotToDoc := make([]uint64, slotCount)
	if slotCount > 0 {
		firstDoc, err := cr.readUvarint64()
		if err != nil {
			return nil, err
		}
		slotToDoc[0] = firstDoc
		prevDoc := firstDoc
		if docIDsSorted {
			for i := uint32(1); i < slotCount; i++ {
				d, err := cr.readUvarint64()
				if err != nil {
					return nil, err
				}
				next := prevDoc + d + 1
				if next <= prevDoc {
					return nil, fmt.Errorf("%w: sorted docID overflow", ErrCorruptFile)
				}
				slotToDoc[i] = next
				prevDoc = next
			}
		} else {
			for i := uint32(1); i < slotCount; i++ {
				d, err := cr.readVarint64()
				if err != nil {
					return nil, err
				}
				next := prevDoc + uint64(d)
				slotToDoc[i] = next
				prevDoc = next
			}
		}
	}

	// Section 2: tombstones.
	var deleted []uint64
	deletedCount := int(slotCount - liveCount)
	if deletedCount > 0 {
		words := int((uint64(slotCount) + 63) / 64)
		deleted = make([]uint64, words)
		var rawWord [8]byte
		var setBits uint32
		for i := 0; i < words; i++ {
			if err := cr.readFull(rawWord[:]); err != nil {
				return nil, fmt.Errorf("%w: read tombstones: %v", ErrCorruptFile, err)
			}
			w := binary.LittleEndian.Uint64(rawWord[:])
			if i == words-1 {
				remBits := slotCount & 63
				if remBits != 0 && (w>>remBits) != 0 {
					return nil, fmt.Errorf("%w: non-zero padding bits in tombstone word", ErrCorruptFile)
				}
			}
			deleted[i] = w
			setBits += uint32(bits.OnesCount64(w))
		}
		if int(setBits) != deletedCount {
			return nil, fmt.Errorf("%w: tombstone popcount %d != expected %d", ErrCorruptFile, setBits, deletedCount)
		}
	}

	// Build docToSlot map for live docs and verify no duplicate live DocIDs.
	docToSlot := make(map[uint64]uint32, liveCount)
	for s := uint32(0); s < slotCount; s++ {
		if deletedCount > 0 && (deleted[s>>6]>>(s&63))&1 != 0 {
			continue
		}
		id := slotToDoc[s]
		if _, dup := docToSlot[id]; dup {
			return nil, fmt.Errorf("%w: duplicate live docID %d", ErrCorruptFile, id)
		}
		docToSlot[id] = s
	}

	// Section 3: slotTrgmLen.
	slotTrgmLen := make([]uint32, slotCount)
	var minNZ uint32
	for i := uint32(0); i < slotCount; i++ {
		v, err := cr.readUvarint32()
		if err != nil {
			return nil, err
		}
		slotTrgmLen[i] = v
		if v > 0 && (deletedCount == 0 || (deleted[i>>6]>>(i&63))&1 == 0) {
			if minNZ == 0 || v < minNZ {
				minNZ = v
			}
		}
	}

	// Section 4: dictionary + block directory.
	blockArena := make([]bp128Block, blockCount)
	postings := make([]postingList, dictCount)
	dict := make(map[uint32]uint32, dictCount)

	type tailRange struct {
		start uint64
		end   uint64
	}
	tailRanges := make([]tailRange, dictCount)
	blockRanges := make([]struct{ start, end uint32 }, dictCount)

	var (
		prevKey      uint32
		blockCursor  uint32
		packedCursor uint64
		tailCursor   uint64
	)

	for i := uint32(0); i < dictCount; i++ {
		kd, err := cr.readUvarint32()
		if err != nil {
			return nil, err
		}
		var key uint32
		if i == 0 {
			key = kd
		} else {
			key = prevKey + kd + 1
			if key <= prevKey {
				return nil, fmt.Errorf("%w: dictionary key overflow", ErrCorruptFile)
			}
		}
		prevKey = key

		totalDocs, err := cr.readUvarint32()
		if err != nil {
			return nil, err
		}
		if totalDocs == 0 || totalDocs > slotCount {
			return nil, fmt.Errorf("%w: invalid posting doc count %d (slotCount=%d)", ErrCorruptFile, totalDocs, slotCount)
		}

		numBlocks := totalDocs / BP128BlockSize
		tailCount := uint8(totalDocs % BP128BlockSize)
		if uint64(blockCursor)+uint64(numBlocks) > uint64(blockCount) {
			return nil, fmt.Errorf("%w: block count exceeds header blockCount", ErrCorruptFile)
		}

		bStart := blockCursor
		var prevMax uint32
		for bi := uint32(0); bi < numBlocks; bi++ {
			fd, err := cr.readUvarint32()
			if err != nil {
				return nil, err
			}
			var firstSlot uint32
			if bi == 0 {
				firstSlot = fd
			} else {
				firstSlot = prevMax + fd + 1
				if firstSlot <= prevMax {
					return nil, fmt.Errorf("%w: block firstSlot overflow", ErrCorruptFile)
				}
			}
			spanDelta, err := cr.readUvarint32()
			if err != nil {
				return nil, err
			}
			maxSlot64 := uint64(firstSlot) + uint64(BP128BlockSize-1) + uint64(spanDelta)
			if maxSlot64 >= uint64(slotCount) {
				return nil, fmt.Errorf("%w: block maxSlot %d >= slotCount %d", ErrCorruptFile, maxSlot64, slotCount)
			}
			maxSlot := uint32(maxSlot64)

			bw, err := cr.ReadByte()
			if err != nil {
				return nil, fmt.Errorf("%w: read bitWidth: %v", ErrCorruptFile, err)
			}
			if bw > 32 {
				return nil, fmt.Errorf("%w: bitWidth %d", ErrInvalidBitWidth, bw)
			}
			blkBytes := uint64(bw) * 16
			if packedCursor+blkBytes > packedBytes || packedCursor > 0xFFFFFFFF {
				return nil, fmt.Errorf("%w: packedBytes overflow", ErrCorruptFile)
			}
			blockArena[blockCursor] = bp128Block{
				firstSlot: firstSlot,
				maxSlot:   maxSlot,
				offset:    uint32(packedCursor),
				bitWidth:  bw,
			}
			blockCursor++
			packedCursor += blkBytes
			prevMax = maxSlot
		}
		blockRanges[i] = struct{ start, end uint32 }{start: bStart, end: blockCursor}

		if tailCount > 0 {
			tl, err := cr.readUvarint32()
			if err != nil {
				return nil, err
			}
			if tl == 0 || tailCursor+uint64(tl) > tailBytes {
				return nil, fmt.Errorf("%w: invalid tail byte length %d", ErrCorruptFile, tl)
			}
			tailRanges[i] = tailRange{start: tailCursor, end: tailCursor + uint64(tl)}
			tailCursor += uint64(tl)
		}

		dict[key] = i
		postings[i] = postingList{
			trigram:   key,
			totalDocs: totalDocs,
			ownPacked: false,
			tailCount: tailCount,
		}
	}

	if blockCursor != blockCount {
		return nil, fmt.Errorf("%w: block count mismatch (%d != %d)", ErrCorruptFile, blockCursor, blockCount)
	}
	if packedCursor != packedBytes {
		return nil, fmt.Errorf("%w: packedBytes mismatch (%d != %d)", ErrCorruptFile, packedCursor, packedBytes)
	}
	if tailCursor != tailBytes {
		return nil, fmt.Errorf("%w: tailBytes mismatch (%d != %d)", ErrCorruptFile, tailCursor, tailBytes)
	}

	// Section 5: PackedArena.
	var packedArena []byte
	if packedBytes > 0 {
		packedArena = make([]byte, packedBytes)
		if err := cr.readFull(packedArena); err != nil {
			return nil, fmt.Errorf("%w: read packed arena: %v", ErrCorruptFile, err)
		}
	}

	// Section 6: TailArena.
	var tailArena []byte
	if tailBytes > 0 {
		tailArena = make([]byte, tailBytes)
		if err := cr.readFull(tailArena); err != nil {
			return nil, fmt.Errorf("%w: read tail arena: %v", ErrCorruptFile, err)
		}
	}

	// Read & verify 24-byte footer (bypassing body CRC hash!).
	gotBodyCRC := cr.crcSum
	bodyAndHeaderBytes := uint64(cr.n)
	var footer [vtrgmFooterSize]byte
	if _, err := io.ReadFull(br, footer[:]); err != nil {
		return nil, fmt.Errorf("%w: read footer: %v", ErrCorruptFile, err)
	}
	if [8]byte(footer[16:24]) != vtrgmFooterMagic {
		return nil, fmt.Errorf("%w: bad footer magic", ErrCorruptFile)
	}
	if binary.LittleEndian.Uint32(footer[12:16]) != 0 {
		return nil, fmt.Errorf("%w: non-zero reserved footer field", ErrCorruptFile)
	}
	wantBodyCRC := binary.LittleEndian.Uint32(footer[0:4])
	if gotBodyCRC != wantBodyCRC {
		return nil, fmt.Errorf("%w: file crc32c mismatch (%#x != %#x)", ErrCorruptFile, gotBodyCRC, wantBodyCRC)
	}
	wantTotalBytes := binary.LittleEndian.Uint64(footer[4:12])
	gotTotalBytes := bodyAndHeaderBytes + vtrgmFooterSize
	if wantTotalBytes != gotTotalBytes {
		return nil, fmt.Errorf("%w: total bytes mismatch (%d != %d)", ErrCorruptFile, gotTotalBytes, wantTotalBytes)
	}
	if expectedSize >= 0 && uint64(expectedSize) != gotTotalBytes {
		return nil, fmt.Errorf("%w: file size mismatch (%d != %d)", ErrCorruptFile, expectedSize, gotTotalBytes)
	}
	// Reject any trailing bytes past the footer.
	var trailing [1]byte
	if n, err := br.Read(trailing[:]); n != 0 || !errors.Is(err, io.EOF) {
		return nil, fmt.Errorf("%w: unexpected trailing bytes after footer", ErrCorruptFile)
	}

	// Attach arenas and validate tails (and full BP128 blocks in strict Verify mode).
	var tailDecBuf [BP128BlockSize]uint32
	var blkDecBuf [BP128BlockSize]uint32
	for i := uint32(0); i < dictCount; i++ {
		p := &postings[i]
		brng := blockRanges[i]
		if brng.end > brng.start {
			p.blocks = blockArena[brng.start:brng.end:brng.end]
			p.packed = packedArena
			if strictVerify {
				for _, blk := range p.blocks {
					sz := uint32(blk.bitWidth) * 16
					if err := DecodeBP128Block(&blkDecBuf, packedArena[blk.offset:blk.offset+sz], blk.firstSlot, blk.bitWidth); err != nil {
						return nil, err
					}
					if blkDecBuf[0] != blk.firstSlot || blkDecBuf[BP128BlockSize-1] != blk.maxSlot {
						return nil, fmt.Errorf("%w: BP128 decoded endpoints mismatch metadata", ErrCorruptFile)
					}
					for k := 1; k < BP128BlockSize; k++ {
						if blkDecBuf[k] <= blkDecBuf[k-1] {
							return nil, fmt.Errorf("%w: BP128 decoded slots not strictly increasing", ErrCorruptFile)
						}
					}
				}
			}
		}
		if p.tailCount > 0 {
			tr := tailRanges[i]
			tb := tailArena[tr.start:tr.end:tr.end]
			decoded, err := DecodePostingDeltaVarint(tailDecBuf[:0], tb, int(p.tailCount))
			if err != nil {
				return nil, fmt.Errorf("%w: invalid tail encoding: %v", ErrCorruptFile, err)
			}
			// Verify exact consumption of tail bytes by re-checking encoded length or scanning.
			if len(decoded) != int(p.tailCount) {
				return nil, fmt.Errorf("%w: tail decoded count mismatch", ErrCorruptFile)
			}
			if len(p.blocks) > 0 && decoded[0] <= p.blocks[len(p.blocks)-1].maxSlot {
				return nil, fmt.Errorf("%w: tail overlaps preceding BP128 block", ErrCorruptFile)
			}
			if decoded[len(decoded)-1] >= slotCount {
				return nil, fmt.Errorf("%w: tail slot %d >= slotCount %d", ErrCorruptFile, decoded[len(decoded)-1], slotCount)
			}
			if strictVerify {
				var reenc [BP128BlockSize * 5]byte
				if len(EncodePostingDeltaVarint(reenc[:0], decoded)) != len(tb) {
					return nil, fmt.Errorf("%w: non-canonical or trailing bytes in tail", ErrCorruptFile)
				}
			}
			p.tailBytes = tb
			p.tailFirst = decoded[0]
			p.tailMax = decoded[len(decoded)-1]
		}
	}

	idx := &TrigramIndex{
		cfg: Config{
			CaseSensitive: flags&flagCaseSensitive != 0,
			Unaccent:      flags&flagUnaccent != 0,
		},
		slotToDoc:     slotToDoc,
		slotTrgmLen:   slotTrgmLen,
		docToSlot:     docToSlot,
		deleted:       deleted,
		liveCount:     int(liveCount),
		deletedCount:  deletedCount,
		docIDsSorted:  docIDsSorted,
		minNonZeroLen: minNZ,
		dict:          dict,
		postings:      postings,
		blockArena:    blockArena,
		packedArena:   packedArena,
		tailArena:     tailArena,
		insertTrgms:   make([]uint32, 0, 128),
	}
	return idx, nil
}
