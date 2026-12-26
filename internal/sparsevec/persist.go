package sparsevec

import (
	"bufio"
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"github.com/thesyncim/vibedb/internal/crc32c"
	"hash"
	"hash/crc32"
	"io"
	"math"
	"math/bits"
	"os"
	"path/filepath"
	"sort"
)

const (
	vspvFormatVersion uint32 = 1
	vspvHeaderSize           = 64
	vspvFooterSize           = 44

	vspvFlagHasNegative uint32 = 1 << 0
	vspvFlagBP128       uint32 = 1 << 1
	vspvKnownFlags             = vspvFlagHasNegative | vspvFlagBP128

	vspvIOBufSize = 256 << 10
)

var (
	vspvHeaderMagic = [8]byte{'V', 'S', 'P', 'V', '0', '0', '0', '1'}
	vspvFooterMagic = [8]byte{'V', 'S', 'P', 'V', 'E', 'N', 'D', '!'}
	crc32cTable     = crc32c.Table
)

// Save atomically persists idx to path in the crash-safe .vspv binary format
// (temp file -> chmod 0600 -> write -> flush -> fsync -> close -> rename -> dir fsync).
func (idx *SparseIndex) Save(path string) error {
	dir := filepath.Dir(path)
	tmp, err := os.CreateTemp(dir, ".vspv-*.tmp")
	if err != nil {
		return fmt.Errorf("sparsevec: create temp file: %w", err)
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
		return fmt.Errorf("sparsevec: chmod temp file: %w", err)
	}

	bw := bufio.NewWriterSize(tmp, vspvIOBufSize)
	if _, err := idx.WriteTo(bw); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := bw.Flush(); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("sparsevec: flush index file: %w", err)
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("sparsevec: fsync index file: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("sparsevec: close temp file: %w", err)
	}
	if err := os.Rename(tmpPath, path); err != nil {
		return fmt.Errorf("sparsevec: atomic rename: %w", err)
	}
	cleanup = false

	if err := syncDir(dir); err != nil {
		return fmt.Errorf("sparsevec: fsync directory: %w", err)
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

// Open loads and verifies a .vspv sidecar from path, returning a ready-to-query
// SparseIndex packed into contiguous flat arenas. Fail-closed on corruption.
func Open(path string) (*SparseIndex, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer func() { _ = f.Close() }()
	var maxFileSize int64 = -1
	if fi, err := f.Stat(); err == nil {
		maxFileSize = fi.Size()
	}
	br := bufio.NewReaderSize(f, vspvIOBufSize)
	return readFromWithMaxSize(br, maxFileSize)
}

// Verify checks the header, structural invariants, CRC32C, and SHA-256 integrity
// of a .vspv sidecar file fail-closed without retaining the index in memory.
func Verify(path string) error {
	_, err := Open(path)
	return err
}

// WriteTo serializes idx in the canonical compact .vspv format to w.
func (idx *SparseIndex) WriteTo(w io.Writer) (int64, error) {
	idx.mu.RLock()
	defer idx.mu.RUnlock()

	cw := &countingWriter{w: w}
	crcH := crc32.New(crc32cTable)
	shaH := sha256.New()
	hw := &hashedWriter{w: cw, crc: crcH, sha: shaH}

	flags := vspvFlagBP128
	if idx.hasNegative {
		flags |= vspvFlagHasNegative
	}

	var totalBlocks uint64
	for i := range idx.activeLists {
		totalBlocks += uint64(len(idx.activeLists[i].blockMaxDoc))
	}

	var hdr [vspvHeaderSize]byte
	copy(hdr[0:8], vspvHeaderMagic[:])
	binary.LittleEndian.PutUint32(hdr[8:12], vspvFormatVersion)
	binary.LittleEndian.PutUint32(hdr[12:16], flags)
	binary.LittleEndian.PutUint32(hdr[16:20], idx.cfg.Dim)
	hdr[20] = uint8(idx.quant)
	hdr[21] = uint8(BlockSize)
	binary.LittleEndian.PutUint16(hdr[22:24], 0)
	binary.LittleEndian.PutUint32(hdr[24:28], uint32(len(idx.docIDs)))
	binary.LittleEndian.PutUint32(hdr[28:32], uint32(idx.deletedCount))
	binary.LittleEndian.PutUint32(hdr[32:36], uint32(len(idx.activeLists)))
	binary.LittleEndian.PutUint32(hdr[36:40], 0)
	binary.LittleEndian.PutUint64(hdr[40:48], uint64(idx.totalPostings))
	binary.LittleEndian.PutUint64(hdr[48:56], totalBlocks)
	hdrCRC := crc32.Checksum(hdr[0:56], crc32cTable)
	binary.LittleEndian.PutUint32(hdr[56:60], hdrCRC)
	binary.LittleEndian.PutUint32(hdr[60:64], 0)

	if _, err := hw.Write(hdr[:]); err != nil {
		return cw.n, err
	}
	if err := idx.writeBodyLocked(hw); err != nil {
		return cw.n, err
	}

	var footer [vspvFooterSize]byte
	binary.LittleEndian.PutUint32(footer[0:4], crcH.Sum32())
	shaH.Sum(footer[4:4])
	copy(footer[36:44], vspvFooterMagic[:])
	if _, err := cw.Write(footer[:]); err != nil {
		return cw.n, err
	}
	return cw.n, nil
}

func (idx *SparseIndex) writeBodyLocked(w io.Writer) error {
	buf := make([]byte, 0, 64<<10)
	flush := func() error {
		if len(buf) == 0 {
			return nil
		}
		_, err := w.Write(buf)
		buf = buf[:0]
		return err
	}
	ensure := func(n int) error {
		if cap(buf)-len(buf) < n {
			return flush()
		}
		return nil
	}

	// Section 1: docIDs (numDocs * 8 bytes).
	for _, id := range idx.docIDs {
		if err := ensure(8); err != nil {
			return err
		}
		buf = binary.LittleEndian.AppendUint64(buf, id)
	}
	if err := flush(); err != nil {
		return err
	}

	// Section 2: tombstones (ceil(numDocs/64) uint64 words).
	words := (len(idx.docIDs) + 63) / 64
	for i := 0; i < words; i++ {
		if err := ensure(8); err != nil {
			return err
		}
		var word uint64
		if i < len(idx.deleted) {
			word = idx.deleted[i]
		}
		buf = binary.LittleEndian.AppendUint64(buf, word)
	}
	if err := flush(); err != nil {
		return err
	}

	// Section 3: active posting lists sorted by termID with delta-uvarint termIDs
	// and compact single-block encoding (eliminates redundant headers on short lists).
	order := make([]int, len(idx.activeLists))
	for i := range order {
		order[i] = i
	}
	sort.Slice(order, func(i, j int) bool {
		return idx.activeLists[order[i]].termID < idx.activeLists[order[j]].termID
	})

	var prevTerm uint32
	for oi, li := range order {
		pl := &idx.activeLists[li]
		signedBit := uint64(0)
		if pl.wF32 != nil {
			signedBit = 1
		}
		var termDelta uint64
		if oi == 0 {
			termDelta = uint64(pl.termID)
		} else {
			termDelta = uint64(pl.termID - prevTerm - 1)
		}
		prevTerm = pl.termID

		// Pack (listLen<<1 | signedBit) in one uvarint!
		listLen := len(pl.docIDs)
		if err := ensure(2*binary.MaxVarintLen64 + 4); err != nil {
			return err
		}
		buf = binary.AppendUvarint(buf, termDelta)
		buf = binary.AppendUvarint(buf, (uint64(listLen)<<1)|signedBit)

		numBlocks := len(pl.blockMaxDoc)
		for b := 0; b < numBlocks; b++ {
			start := b * BlockSize
			end := start + BlockSize
			if end > listLen {
				end = listLen
			}
			bLen := end - start
			if err := ensure(4 + bLen*binary.MaxVarintLen32 + bLen*4); err != nil {
				return err
			}
			buf = binary.LittleEndian.AppendUint32(buf, math.Float32bits(pl.blockMaxW[b]))

			// BP128 block-packed docIDs: firstDoc as uvarint, then 1-byte bit width
			// (when bLen > 1) followed by tightly packed (delta-1) values.
			firstDoc := pl.docIDs[start]
			buf = binary.AppendUvarint(buf, uint64(firstDoc))
			if bLen > 1 {
				var deltas [BlockSize - 1]uint32
				var maxDelta uint32
				prev := firstDoc
				for i := 0; i < bLen-1; i++ {
					d := pl.docIDs[start+1+i]
					gap := d - prev - 1
					deltas[i] = gap
					if gap > maxDelta {
						maxDelta = gap
					}
					prev = d
				}
				width := bits.Len32(maxDelta)
				buf = append(buf, uint8(width))
				buf = packBP32(buf, deltas[:bLen-1], width)
			}

			if signedBit != 0 {
				for p := start; p < end; p++ {
					buf = binary.LittleEndian.AppendUint32(buf, math.Float32bits(pl.wF32[p]))
				}
			} else if idx.quant == QuantU8 {
				buf = append(buf, pl.w8[start:end]...)
			} else {
				for p := start; p < end; p++ {
					buf = binary.LittleEndian.AppendUint16(buf, pl.w16[p])
				}
			}
		}
	}
	return flush()
}

// ReadFrom decodes and cryptographically/CRC-verifies a .vspv stream from r.
func ReadFrom(r io.Reader) (*SparseIndex, error) {
	return readFromWithMaxSize(r, -1)
}

func readFromWithMaxSize(r io.Reader, maxFileSize int64) (*SparseIndex, error) {
	br, ok := r.(*bufio.Reader)
	if !ok {
		br = bufio.NewReaderSize(r, vspvIOBufSize)
	}

	crcH := crc32.New(crc32cTable)
	shaH := sha256.New()
	hr := &hashedReader{r: br, crc: crcH, sha: shaH}

	var hdr [vspvHeaderSize]byte
	if _, err := io.ReadFull(hr, hdr[:]); err != nil {
		return nil, fmt.Errorf("%w: truncated header: %v", ErrCorruptFile, err)
	}
	if !bytes.Equal(hdr[0:8], vspvHeaderMagic[:]) {
		return nil, ErrBadMagic
	}
	if gotCRC := binary.LittleEndian.Uint32(hdr[56:60]); gotCRC != crc32.Checksum(hdr[0:56], crc32cTable) {
		return nil, fmt.Errorf("%w: header CRC32C mismatch", ErrChecksumMismatch)
	}
	if binary.LittleEndian.Uint32(hdr[60:64]) != 0 || binary.LittleEndian.Uint16(hdr[22:24]) != 0 || binary.LittleEndian.Uint32(hdr[36:40]) != 0 {
		return nil, fmt.Errorf("%w: non-zero reserved header fields", ErrCorruptFile)
	}

	version := binary.LittleEndian.Uint32(hdr[8:12])
	if version != vspvFormatVersion {
		return nil, fmt.Errorf("%w: got %d, want %d", ErrBadVersion, version, vspvFormatVersion)
	}
	flags := binary.LittleEndian.Uint32(hdr[12:16])
	if flags&^vspvKnownFlags != 0 || flags&vspvFlagBP128 == 0 {
		return nil, fmt.Errorf("%w: 0x%x", ErrUnsupportedFlags, flags)
	}

	dim := binary.LittleEndian.Uint32(hdr[16:20])
	quant := Quantization(hdr[20])
	blockSize := int(hdr[21])
	numDocs := binary.LittleEndian.Uint32(hdr[24:28])
	deletedCount := binary.LittleEndian.Uint32(hdr[28:32])
	numLists := binary.LittleEndian.Uint32(hdr[32:36])
	totalPostings := binary.LittleEndian.Uint64(hdr[40:48])
	totalBlocks := binary.LittleEndian.Uint64(hdr[48:56])

	if dim == 0 || dim > MaxDim || !quant.Valid() || blockSize != BlockSize {
		return nil, fmt.Errorf("%w: invalid header metadata", ErrCorruptFile)
	}
	if deletedCount > numDocs || numLists > dim {
		return nil, fmt.Errorf("%w: inconsistent counts in header", ErrCorruptFile)
	}
	if numDocs == math.MaxUint32 {
		return nil, fmt.Errorf("%w: numDocs exceeds maximum index capacity", ErrCorruptFile)
	}
	maxInt := uint64(^uint(0) >> 1)
	if uint64(numDocs) > maxInt/8 || uint64(numLists) > maxInt/176 || totalPostings > maxInt/4 || totalBlocks > maxInt/12 {
		return nil, fmt.Errorf("%w: header counts exceed addressable limit", ErrCorruptFile)
	}
	words := int((uint64(numDocs) + 63) / 64)
	if maxFileSize >= 0 {
		minBytes := uint64(vspvHeaderSize) + uint64(vspvFooterSize) + uint64(numDocs)*8 + uint64(words)*8
		wBytes := uint64(2)
		if quant == QuantU8 {
			wBytes = 1
		}
		if totalPostings > (math.MaxUint64-minBytes)/wBytes {
			return nil, fmt.Errorf("%w: header counts exceed file size", ErrCorruptFile)
		}
		minBytes += totalPostings * wBytes
		if totalBlocks > (math.MaxUint64-minBytes)/5 {
			return nil, fmt.Errorf("%w: header counts exceed file size", ErrCorruptFile)
		}
		minBytes += totalBlocks * 5
		if minBytes > uint64(maxFileSize) {
			return nil, fmt.Errorf("%w: header counts exceed file size %d", ErrCorruptFile, maxFileSize)
		}
	}

	idx, err := NewIndex(Config{
		Dim:             dim,
		Quantization:    quant,
		InitialCapacity: int(numDocs),
	})
	if err != nil {
		return nil, err
	}
	idx.hasNegative = (flags & vspvFlagHasNegative) != 0

	// Section 1: docIDs (bulk read in 64 KiB chunks).
	idx.docIDs = make([]uint64, numDocs)
	var chunkBuf [64 << 10]byte
	for i := 0; i < int(numDocs); {
		batch := int(numDocs) - i
		if maxBatch := len(chunkBuf) / 8; batch > maxBatch {
			batch = maxBatch
		}
		raw := chunkBuf[:batch*8]
		if _, err := io.ReadFull(hr, raw); err != nil {
			return nil, fmt.Errorf("%w: truncated docIDs: %v", ErrCorruptFile, err)
		}
		for j := 0; j < batch; j++ {
			idx.docIDs[i+j] = binary.LittleEndian.Uint64(raw[j*8:])
		}
		i += batch
	}

	// Section 2: tombstones (bulk read in 64 KiB chunks).
	idx.deleted = make([]uint64, words)
	var actualDeleted uint32
	for i := 0; i < words; {
		batch := words - i
		if maxBatch := len(chunkBuf) / 8; batch > maxBatch {
			batch = maxBatch
		}
		raw := chunkBuf[:batch*8]
		if _, err := io.ReadFull(hr, raw); err != nil {
			return nil, fmt.Errorf("%w: truncated tombstones: %v", ErrCorruptFile, err)
		}
		for j := 0; j < batch; j++ {
			w := binary.LittleEndian.Uint64(raw[j*8:])
			if i+j == words-1 && numDocs%64 != 0 {
				validMask := (uint64(1) << (numDocs % 64)) - 1
				if w&^validMask != 0 {
					return nil, fmt.Errorf("%w: out-of-range tombstone bits set", ErrCorruptFile)
				}
			}
			idx.deleted[i+j] = w
			actualDeleted += uint32(bits.OnesCount64(w))
		}
		i += batch
	}
	if actualDeleted != deletedCount {
		return nil, fmt.Errorf("%w: tombstone count %d != header %d", ErrCorruptFile, actualDeleted, deletedCount)
	}
	idx.deletedCount = int(deletedCount)

	for i := uint32(0); i < numDocs; i++ {
		if (idx.deleted[i>>6] & (uint64(1) << (i & 63))) == 0 {
			if _, dup := idx.docIDToInternal.get(idx.docIDs[i]); dup {
				return nil, fmt.Errorf("%w: duplicate live docID %d", ErrCorruptFile, idx.docIDs[i])
			}
			idx.docIDToInternal.set(idx.docIDs[i], i)
		}
	}

	idx.activeLists = make([]postingList, numLists)
	arenaDocIDs := make([]uint32, 0, totalPostings)
	var arenaW16 []uint16
	var arenaW8 []uint8
	if quant == QuantU8 {
		arenaW8 = make([]uint8, 0, totalPostings)
	} else {
		arenaW16 = make([]uint16, 0, totalPostings)
	}
	arenaBlkMaxDoc := make([]uint32, 0, totalBlocks)
	arenaBlkMaxW := make([]float32, 0, totalBlocks)
	arenaBlkScale := make([]float32, 0, totalBlocks)

	var b4 [4]byte
	var bpBuf [BlockSize * 4]byte
	var bpDeltas [BlockSize - 1]uint32
	var seenPostings, seenBlocks uint64
	var curTerm uint64

	for li := uint32(0); li < numLists; li++ {
		termDelta, err := readUvarint(hr)
		if err != nil {
			return nil, fmt.Errorf("%w: truncated term delta %d: %v", ErrCorruptFile, li, err)
		}
		if li == 0 {
			curTerm = termDelta
		} else {
			if termDelta >= uint64(dim) {
				return nil, fmt.Errorf("%w: term delta overflow", ErrCorruptFile)
			}
			curTerm += termDelta + 1
		}
		if curTerm >= uint64(dim) {
			return nil, fmt.Errorf("%w: termID %d >= dim %d", ErrCorruptFile, curTerm, dim)
		}
		termID := uint32(curTerm)

		lenAndFlag, err := readUvarint(hr)
		if err != nil {
			return nil, fmt.Errorf("%w: truncated list len %d: %v", ErrCorruptFile, li, err)
		}
		signedFlag := lenAndFlag & 1
		listLen64 := lenAndFlag >> 1
		if listLen64 == 0 || listLen64 > uint64(numDocs) {
			return nil, fmt.Errorf("%w: invalid list length %d for term %d", ErrCorruptFile, listLen64, termID)
		}
		if signedFlag == 1 && !idx.hasNegative {
			return nil, fmt.Errorf("%w: signed list without negative flag", ErrCorruptFile)
		}
		listLen := int(listLen64)

		numBlocks := (listLen + BlockSize - 1) / BlockSize
		seenPostings += uint64(listLen)
		seenBlocks += uint64(numBlocks)
		if seenPostings > totalPostings || seenBlocks > totalBlocks {
			return nil, fmt.Errorf("%w: posting/block count exceeds header", ErrCorruptFile)
		}

		docStart := len(arenaDocIDs)
		blkStart := len(arenaBlkMaxDoc)
		var wF32 []float32
		if signedFlag == 1 {
			wF32 = make([]float32, 0, listLen)
		}

		var listMaxW float32
		var prevDoc uint32
		remaining := listLen
		for b := 0; b < numBlocks; b++ {
			bLen := BlockSize
			if remaining < bLen {
				bLen = remaining
			}
			remaining -= bLen

			if _, err := io.ReadFull(hr, b4[:]); err != nil {
				return nil, fmt.Errorf("%w: truncated block maxWeight: %v", ErrCorruptFile, err)
			}
			bMaxW := math.Float32frombits(binary.LittleEndian.Uint32(b4[:]))
			if !isFiniteF32(bMaxW) || bMaxW < 0 {
				return nil, fmt.Errorf("%w: invalid block max weight", ErrCorruptFile)
			}
			if bMaxW > listMaxW {
				listMaxW = bMaxW
			}

			var blkLastDoc uint32
			firstDoc, err := readUvarint(hr)
			if err != nil {
				return nil, fmt.Errorf("%w: truncated block first docID: %v", ErrCorruptFile, err)
			}
			if b > 0 && firstDoc <= uint64(prevDoc) {
				return nil, fmt.Errorf("%w: non-monotonic block start docID", ErrCorruptFile)
			}
			if firstDoc >= uint64(numDocs) {
				return nil, fmt.Errorf("%w: docID %d >= numDocs %d", ErrCorruptFile, firstDoc, numDocs)
			}
			prevDoc = uint32(firstDoc)
			blkLastDoc = prevDoc
			arenaDocIDs = append(arenaDocIDs, prevDoc)
			if bLen > 1 {
				widthByte, err := hr.ReadByte()
				if err != nil {
					return nil, fmt.Errorf("%w: truncated BP128 width: %v", ErrCorruptFile, err)
				}
				width := int(widthByte)
				if width > 32 {
					return nil, fmt.Errorf("%w: invalid BP128 width %d", ErrCorruptFile, width)
				}
				nBytes := ((bLen-1)*width + 7) / 8
				if nBytes > 0 {
					if _, err := io.ReadFull(hr, bpBuf[:nBytes]); err != nil {
						return nil, fmt.Errorf("%w: truncated BP128 deltas: %v", ErrCorruptFile, err)
					}
				}
				if !unpackBP32(bpBuf[:nBytes], bpDeltas[:bLen-1], width) {
					return nil, fmt.Errorf("%w: non-zero BP128 padding bits", ErrCorruptFile)
				}
				for p := 0; p < bLen-1; p++ {
					d := uint64(prevDoc) + uint64(bpDeltas[p]) + 1
					if d >= uint64(numDocs) {
						return nil, fmt.Errorf("%w: docID %d >= numDocs %d", ErrCorruptFile, d, numDocs)
					}
					prevDoc = uint32(d)
					blkLastDoc = prevDoc
					arenaDocIDs = append(arenaDocIDs, prevDoc)
				}
			}

			var scale float32
			if signedFlag == 1 {
				scale = 1
				raw := bpBuf[:bLen*4]
				if _, err := io.ReadFull(hr, raw); err != nil {
					return nil, fmt.Errorf("%w: truncated f32 weights: %v", ErrCorruptFile, err)
				}
				for p := 0; p < bLen; p++ {
					v := math.Float32frombits(binary.LittleEndian.Uint32(raw[p*4:]))
					if !isFiniteF32(v) {
						return nil, fmt.Errorf("%w: non-finite weight", ErrCorruptFile)
					}
					if absW := float32(math.Abs(float64(v))); absW > bMaxW {
						return nil, fmt.Errorf("%w: signed weight |%v| exceeds blockMaxW %v", ErrCorruptFile, v, bMaxW)
					}
					wF32 = append(wF32, v)
				}
			} else if quant == QuantU8 {
				scale = float32(float64(bMaxW) / 255.0)
				off := len(arenaW8)
				arenaW8 = arenaW8[:off+bLen]
				if _, err := io.ReadFull(hr, arenaW8[off:off+bLen]); err != nil {
					return nil, fmt.Errorf("%w: truncated u8 weights: %v", ErrCorruptFile, err)
				}
			} else {
				scale = float32(float64(bMaxW) / 65535.0)
				raw := bpBuf[:bLen*2]
				if _, err := io.ReadFull(hr, raw); err != nil {
					return nil, fmt.Errorf("%w: truncated u16 weights: %v", ErrCorruptFile, err)
				}
				off := len(arenaW16)
				arenaW16 = arenaW16[:off+bLen]
				for p := 0; p < bLen; p++ {
					arenaW16[off+p] = binary.LittleEndian.Uint16(raw[p*2:])
				}
			}

			arenaBlkMaxDoc = append(arenaBlkMaxDoc, blkLastDoc)
			arenaBlkMaxW = append(arenaBlkMaxW, bMaxW)
			arenaBlkScale = append(arenaBlkScale, scale)
		}

		pl := &idx.activeLists[li]
		pl.termID = termID
		pl.maxWeight = listMaxW
		pl.docIDs = arenaDocIDs[docStart : docStart+listLen : docStart+listLen]
		if signedFlag == 1 {
			pl.wF32 = wF32
		} else if quant == QuantU8 {
			wEnd := len(arenaW8)
			pl.w8 = arenaW8[wEnd-listLen : wEnd : wEnd]
		} else {
			wEnd := len(arenaW16)
			pl.w16 = arenaW16[wEnd-listLen : wEnd : wEnd]
		}
		pl.blockMaxDoc = arenaBlkMaxDoc[blkStart : blkStart+numBlocks : blkStart+numBlocks]
		pl.blockMaxW = arenaBlkMaxW[blkStart : blkStart+numBlocks : blkStart+numBlocks]
		pl.blockScale = arenaBlkScale[blkStart : blkStart+numBlocks : blkStart+numBlocks]

		if idx.listIdx != nil {
			idx.listIdx[termID] = int32(li)
		} else {
			idx.listMap.set(termID, int32(li))
		}
	}

	if seenPostings != totalPostings || seenBlocks != totalBlocks {
		return nil, fmt.Errorf("%w: posting/block total mismatch", ErrCorruptFile)
	}

	idx.totalPostings = int64(totalPostings)
	idx.arenaDocIDs = arenaDocIDs
	idx.arenaW16 = arenaW16
	idx.arenaW8 = arenaW8
	idx.arenaBlkMaxDoc = arenaBlkMaxDoc
	idx.arenaBlkMaxW = arenaBlkMaxW
	idx.arenaBlkScale = arenaBlkScale

	// Verify footer (CRC32C + SHA-256 + footer magic + no trailing bytes).
	wantCRC := crcH.Sum32()
	var wantSHA [32]byte
	shaH.Sum(wantSHA[:0])

	var footer [vspvFooterSize]byte
	if _, err := io.ReadFull(br, footer[:]); err != nil {
		return nil, fmt.Errorf("%w: truncated footer: %v", ErrCorruptFile, err)
	}
	if !bytes.Equal(footer[36:44], vspvFooterMagic[:]) {
		return nil, fmt.Errorf("%w: invalid footer magic", ErrCorruptFile)
	}
	if gotCRC := binary.LittleEndian.Uint32(footer[0:4]); gotCRC != wantCRC {
		return nil, fmt.Errorf("%w: payload CRC32C mismatch", ErrChecksumMismatch)
	}
	if !bytes.Equal(footer[4:36], wantSHA[:]) {
		return nil, fmt.Errorf("%w: payload SHA-256 mismatch", ErrChecksumMismatch)
	}

	var extra [1]byte
	if n, err := br.Read(extra[:]); n > 0 || (err != nil && !errors.Is(err, io.EOF)) {
		return nil, fmt.Errorf("%w: trailing bytes after footer", ErrCorruptFile)
	}
	return idx, nil
}

func readUvarint(r io.ByteReader) (uint64, error) {
	return binary.ReadUvarint(r)
}

func packBP32(dst []byte, vals []uint32, width int) []byte {
	if width == 0 || len(vals) == 0 {
		return dst
	}
	var acc uint64
	var nbits uint
	for _, v := range vals {
		acc |= uint64(v) << nbits
		nbits += uint(width)
		for nbits >= 8 {
			dst = append(dst, byte(acc))
			acc >>= 8
			nbits -= 8
		}
	}
	if nbits > 0 {
		dst = append(dst, byte(acc))
	}
	return dst
}

func unpackBP32(src []byte, dst []uint32, width int) bool {
	n := len(dst)
	if n == 0 {
		return len(src) == 0
	}
	if width == 0 {
		if len(src) != 0 {
			return false
		}
		clear(dst)
		return true
	}
	mask := (uint64(1) << uint(width)) - 1
	var acc uint64
	var nbits uint
	si := 0
	for i := 0; i < n; i++ {
		for nbits < uint(width) {
			acc |= uint64(src[si]) << nbits
			si++
			nbits += 8
		}
		dst[i] = uint32(acc & mask)
		acc >>= uint(width)
		nbits -= uint(width)
	}
	return si == len(src) && acc == 0
}

type countingWriter struct {
	w io.Writer
	n int64
}

func (c *countingWriter) Write(p []byte) (int, error) {
	n, err := c.w.Write(p)
	c.n += int64(n)
	return n, err
}

type hashedWriter struct {
	w   io.Writer
	crc hash.Hash32
	sha hash.Hash
}

func (h *hashedWriter) Write(p []byte) (int, error) {
	n, err := h.w.Write(p)
	if n > 0 {
		_, _ = h.crc.Write(p[:n])
		_, _ = h.sha.Write(p[:n])
	}
	return n, err
}

type hashedReader struct {
	r   *bufio.Reader
	crc hash.Hash32
	sha hash.Hash
	b1  [1]byte
}

func (h *hashedReader) Read(p []byte) (int, error) {
	n, err := h.r.Read(p)
	if n > 0 {
		_, _ = h.crc.Write(p[:n])
		_, _ = h.sha.Write(p[:n])
	}
	return n, err
}

func (h *hashedReader) ReadByte() (byte, error) {
	b, err := h.r.ReadByte()
	if err != nil {
		return 0, err
	}
	h.b1[0] = b
	_, _ = h.crc.Write(h.b1[:])
	_, _ = h.sha.Write(h.b1[:])
	return b, nil
}
