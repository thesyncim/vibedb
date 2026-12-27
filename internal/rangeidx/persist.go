package rangeidx

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash"
	"hash/crc32"
	"io"
	"math"
	"os"

	"github.com/thesyncim/vibedb/internal/crc32c"
	"github.com/thesyncim/vibedb/internal/idxutil/indexfile"
	"github.com/thesyncim/vibedb/internal/indexio"
)

const (
	vrngVersion    uint32 = 1
	vrngHeaderSize        = 64
	vrngFooterSize        = 28

	vrngKindGlobal      uint32 = 1
	vrngKindPartitioned uint32 = 2

	vrngIOBufSize       = 256 << 10
	maxPartitionKeySize = 1 << 20 // 1 MiB fail-closed cap per partition key
	maxDecodedRows32    = math.MaxInt32 / 8
)

var (
	vrngHeaderMagic = [8]byte{'V', 'R', 'N', 'G', '0', '0', '0', '1'}
	vrngFooterMagic = [8]byte{'V', 'R', 'N', 'G', 'E', 'N', 'D', '1'}
	vrngCRC32CTable = crc32c.Table
)

// Persistence sentinel errors (fail-closed on any corruption or mismatch).
var (
	ErrCorruptFile    = errors.New("rangeidx: corrupt .vrng file")
	ErrUnsupportedVer = errors.New("rangeidx: unsupported .vrng format version")
	ErrWrongIndexKind = errors.New("rangeidx: .vrng index kind mismatch")
)

type vrngHeader struct {
	version       uint32
	kind          uint32
	flags         uint32
	rowCount      uint64
	nonEmptyCount uint64
	emptyCount    uint64
	partCount     uint64
}

// --- Public Persistence API: RangeIndex -------------------------------------

// SaveToFile atomically persists idx in the canonical crash-safe .vrng format
// (temp file -> chmod 0600 -> write -> flush -> fsync -> close -> rename -> dir fsync).
func (idx *RangeIndex) SaveToFile(path string) error {
	return rangeFileFormat().Save(path, idx.WriteTo)
}

// Save is an alias for SaveToFile.
func (idx *RangeIndex) Save(path string) error {
	return idx.SaveToFile(path)
}

// WriteTo serializes idx in canonical .vrng format to w.
func (idx *RangeIndex) WriteTo(w io.Writer) (int64, error) {
	idx.mu.Lock()
	idx.compactLocked()
	idx.mu.Unlock()

	idx.mu.RLock()
	defer idx.mu.RUnlock()

	cw := &indexfile.CountingWriter{W: w}
	crcH := crc32.New(vrngCRC32CTable)
	hw := &crcWriter{w: cw, crc: crcH}

	nonEmpty := uint64(len(idx.baseDocIDs))
	empty := uint64(len(idx.emptyDocIDs))
	hdr := vrngHeader{
		version:       vrngVersion,
		kind:          vrngKindGlobal,
		flags:         0,
		rowCount:      nonEmpty + empty,
		nonEmptyCount: nonEmpty,
		emptyCount:    empty,
		partCount:     0,
	}
	if err := writeVRNGHeader(hw, hdr); err != nil {
		return cw.N, err
	}

	bodyStart := cw.N
	if err := idx.writeBodyLocked(hw); err != nil {
		return cw.N, err
	}
	bodyBytes := uint64(cw.N - bodyStart)
	totalCRC := crcH.Sum32()

	if err := writeVRNGFooter(cw, bodyBytes, totalCRC); err != nil {
		return cw.N, err
	}
	return cw.N, nil
}

func (idx *RangeIndex) writeBodyLocked(w io.Writer) error {
	bw := newChunkBuf(w)
	n := len(idx.baseDocIDs)

	// 1. Delta-varint sorted lowers.
	for i := 0; i < n; i++ {
		if i == 0 {
			if err := bw.putUvarint(zigzagEncode64(int64(idx.baseLowers[0]))); err != nil {
				return err
			}
		} else {
			delta := uint64(int64(idx.baseLowers[i]) - int64(idx.baseLowers[i-1]))
			if err := bw.putUvarint(delta); err != nil {
				return err
			}
		}
	}

	// 2. Span/infinity-encoded uppers.
	for i := 0; i < n; i++ {
		if err := bw.putUvarint(encodeUpper(idx.baseLowers[i], idx.baseUppers[i])); err != nil {
			return err
		}
	}

	// 3. Mod-2^64 zigzag-delta uvarint docIDs.
	var prevDoc uint64
	for i := 0; i < n; i++ {
		d := idx.baseDocIDs[i]
		if err := bw.putUvarint(zigzagDeltaEncodeU64(d, prevDoc)); err != nil {
			return err
		}
		prevDoc = d
	}

	// 4. Empty docIDs.
	var prevEmpty uint64
	for _, d := range idx.emptyDocIDs {
		if err := bw.putUvarint(zigzagDeltaEncodeU64(d, prevEmpty)); err != nil {
			return err
		}
		prevEmpty = d
	}

	return bw.flush()
}

func statVRNGFile(f *os.File) (int64, error) {
	st, err := f.Stat()
	if err != nil {
		return 0, err
	}
	if st.Size() < vrngHeaderSize+vrngFooterSize {
		return 0, fmt.Errorf("%w: file too short (%d bytes)", ErrCorruptFile, st.Size())
	}
	return st.Size(), nil
}

// OpenRangeIndex loads and strictly verifies a global RangeIndex from a .vrng file.
// Fails closed on any truncation, bitflip, checksum mismatch, or structural corruption.
func OpenRangeIndex(path string) (*RangeIndex, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()

	size, err := statVRNGFile(f)
	if err != nil {
		return nil, err
	}

	return readRangeIndex(bufio.NewReaderSize(f, vrngIOBufSize), size)
}

// ReadRangeIndex loads and strictly verifies a global RangeIndex from r.
func ReadRangeIndex(r io.Reader) (*RangeIndex, error) {
	return readRangeIndex(bufio.NewReaderSize(r, vrngIOBufSize), -1)
}

func readRangeIndex(br *bufio.Reader, knownSize int64) (*RangeIndex, error) {
	reader := indexio.NewReader(br)
	cr := &reader

	hdr, err := readVRNGHeader(cr)
	if err != nil {
		return nil, err
	}
	if hdr.kind != vrngKindGlobal {
		return nil, fmt.Errorf("%w: got kind=%d, want global (%d)", ErrWrongIndexKind, hdr.kind, vrngKindGlobal)
	}
	if hdr.partCount != 0 {
		return nil, fmt.Errorf("%w: global index has non-zero partCount=%d", ErrCorruptFile, hdr.partCount)
	}
	if err := validateHeaderBounds(hdr, knownSize); err != nil {
		return nil, err
	}

	bodyStart := cr.Count()
	nonEmpty := int(hdr.nonEmptyCount)
	emptyCnt := int(hdr.emptyCount)

	idx := NewRangeIndexWithCapacity(nonEmpty + emptyCnt)
	if nonEmpty > 0 {
		idx.baseLowers = make([]int32, nonEmpty)
		idx.baseUppers = make([]int32, nonEmpty)
		idx.baseDocIDs = make([]uint64, nonEmpty)

		// 1. Lowers.
		var prevLower int32
		for i := 0; i < nonEmpty; i++ {
			v, err := binary.ReadUvarint(cr)
			if err != nil {
				return nil, fmt.Errorf("%w: read lower[%d]: %v", ErrCorruptFile, i, err)
			}
			var cur64 int64
			if i == 0 {
				cur64 = zigzagDecode64(v)
			} else {
				if v > math.MaxUint32 {
					return nil, fmt.Errorf("%w: lower delta overflow at %d", ErrCorruptFile, i)
				}
				cur64 = int64(prevLower) + int64(v)
			}
			if cur64 < int64(NegInfDay) || cur64 >= int64(PosInfDay) {
				return nil, fmt.Errorf("%w: lower out of bounds at %d", ErrCorruptFile, i)
			}
			cur := int32(cur64)
			if i > 0 && cur < prevLower {
				return nil, fmt.Errorf("%w: lowers out of sorted order at %d", ErrCorruptFile, i)
			}
			idx.baseLowers[i] = cur
			prevLower = cur
		}

		// 2. Uppers.
		for i := 0; i < nonEmpty; i++ {
			code, err := binary.ReadUvarint(cr)
			if err != nil {
				return nil, fmt.Errorf("%w: read upper[%d]: %v", ErrCorruptFile, i, err)
			}
			u, ok := decodeUpper(idx.baseLowers[i], code)
			if !ok {
				return nil, fmt.Errorf("%w: invalid upper encoding at %d", ErrCorruptFile, i)
			}
			idx.baseUppers[i] = u
		}

		// 3. DocIDs.
		var prevDoc uint64
		for i := 0; i < nonEmpty; i++ {
			zz, err := binary.ReadUvarint(cr)
			if err != nil {
				return nil, fmt.Errorf("%w: read docID[%d]: %v", ErrCorruptFile, i, err)
			}
			docID := zigzagDeltaDecodeU64(zz, prevDoc)
			prevDoc = docID
			idx.baseDocIDs[i] = docID
			if i > 0 && !intervalLess(
				idx.baseLowers[i-1], idx.baseUppers[i-1], idx.baseDocIDs[i-1],
				idx.baseLowers[i], idx.baseUppers[i], docID,
			) {
				return nil, fmt.Errorf("%w: intervals not strictly sorted at %d", ErrCorruptFile, i)
			}
			if _, dup := idx.docLoc.get(docID); dup {
				return nil, fmt.Errorf("%w: duplicate docID=%d", ErrCorruptFile, docID)
			}
			idx.docLoc.set(docID, packLoc(locKindBase, i))
		}

		words := (nonEmpty + 63) / 64
		idx.baseDeleted = make([]uint64, words)
		idx.rebuildBlocksLocked()
	}

	if emptyCnt > 0 {
		idx.emptyDocIDs = make([]uint64, emptyCnt)
		var prevEmpty uint64
		for i := 0; i < emptyCnt; i++ {
			zz, err := binary.ReadUvarint(cr)
			if err != nil {
				return nil, fmt.Errorf("%w: read emptyDocID[%d]: %v", ErrCorruptFile, i, err)
			}
			docID := zigzagDeltaDecodeU64(zz, prevEmpty)
			prevEmpty = docID
			if _, dup := idx.docLoc.get(docID); dup {
				return nil, fmt.Errorf("%w: duplicate empty docID=%d", ErrCorruptFile, docID)
			}
			idx.emptyDocIDs[i] = docID
			idx.docLoc.set(docID, packLoc(locKindEmpty, i))
		}
	}

	crcVal := cr.Sum32()
	bodyBytes := uint64(cr.Count() - bodyStart)

	if err := readAndVerifyVRNGFooter(br, bodyBytes, crcVal); err != nil {
		return nil, err
	}
	return idx, nil
}

// --- Fail-Closed Verification API -------------------------------------------

// VerifyFile performs full fail-closed verification of any .vrng sidecar file
// (global or partitioned): validates header magic/version/flags/CRC32C, decodes
// and validates every interval invariant, checks exact body length and EOF,
// and verifies total + footer CRC32C checksums.
func VerifyFile(path string) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()

	st, err := f.Stat()
	if err != nil {
		return err
	}
	if st.Size() < vrngHeaderSize+vrngFooterSize {
		return fmt.Errorf("%w: file too short (%d bytes)", ErrCorruptFile, st.Size())
	}

	br := bufio.NewReaderSize(f, vrngIOBufSize)
	return verifyStream(br, st.Size())
}

// Verify performs full fail-closed verification of a .vrng byte stream.
func Verify(r io.Reader) error {
	return verifyStream(bufio.NewReaderSize(r, vrngIOBufSize), -1)
}

func verifyStream(br *bufio.Reader, knownSize int64) error {
	peek, err := br.Peek(vrngHeaderSize)
	if err != nil {
		return fmt.Errorf("%w: truncated header: %v", ErrCorruptFile, err)
	}
	kind := binary.LittleEndian.Uint32(peek[12:16])
	switch kind {
	case vrngKindGlobal:
		_, err = readRangeIndex(br, knownSize)
		return err
	case vrngKindPartitioned:
		_, err = readPartitionedRangeIndex(br, knownSize)
		return err
	default:
		// Let header reader report magic/version/CRC errors cleanly if header is corrupt.
		reader := indexio.NewReader(br)
		cr := &reader
		if _, hdrErr := readVRNGHeader(cr); hdrErr != nil {
			return hdrErr
		}
		return fmt.Errorf("%w: unknown index kind %d", ErrCorruptFile, kind)
	}
}

// --- Header, Footer, Atomic I/O, and Codec Helpers --------------------------

func writeVRNGHeader(w io.Writer, h vrngHeader) error {
	var buf [vrngHeaderSize]byte
	copy(buf[0:8], vrngHeaderMagic[:])
	binary.LittleEndian.PutUint32(buf[8:12], h.version)
	binary.LittleEndian.PutUint32(buf[12:16], h.kind)
	binary.LittleEndian.PutUint32(buf[16:20], h.flags)
	binary.LittleEndian.PutUint32(buf[20:24], 0)
	binary.LittleEndian.PutUint64(buf[24:32], h.rowCount)
	binary.LittleEndian.PutUint64(buf[32:40], h.nonEmptyCount)
	binary.LittleEndian.PutUint64(buf[40:48], h.emptyCount)
	binary.LittleEndian.PutUint64(buf[48:56], h.partCount)
	hdrCRC := crc32.Checksum(buf[0:56], vrngCRC32CTable)
	binary.LittleEndian.PutUint32(buf[56:60], hdrCRC)
	binary.LittleEndian.PutUint32(buf[60:64], 0)
	_, err := w.Write(buf[:])
	return err
}

func readVRNGHeader(r io.Reader) (vrngHeader, error) {
	var buf [vrngHeaderSize]byte
	if _, err := io.ReadFull(r, buf[:]); err != nil {
		return vrngHeader{}, fmt.Errorf("%w: read header: %v", ErrCorruptFile, err)
	}
	if !bytes.Equal(buf[0:8], vrngHeaderMagic[:]) {
		return vrngHeader{}, fmt.Errorf("%w: bad header magic", ErrCorruptFile)
	}
	wantCRC := binary.LittleEndian.Uint32(buf[56:60])
	gotCRC := crc32.Checksum(buf[0:56], vrngCRC32CTable)
	if gotCRC != wantCRC {
		return vrngHeader{}, fmt.Errorf("%w: header CRC32C mismatch (got %08x want %08x)", ErrCorruptFile, gotCRC, wantCRC)
	}
	if binary.LittleEndian.Uint32(buf[60:64]) != 0 || binary.LittleEndian.Uint32(buf[20:24]) != 0 {
		return vrngHeader{}, fmt.Errorf("%w: non-zero reserved header bytes", ErrCorruptFile)
	}
	ver := binary.LittleEndian.Uint32(buf[8:12])
	if ver != vrngVersion {
		return vrngHeader{}, fmt.Errorf("%w: version=%d", ErrUnsupportedVer, ver)
	}
	flags := binary.LittleEndian.Uint32(buf[16:20])
	if flags != 0 {
		return vrngHeader{}, fmt.Errorf("%w: unknown header flags 0x%x", ErrCorruptFile, flags)
	}
	h := vrngHeader{
		version:       ver,
		kind:          binary.LittleEndian.Uint32(buf[12:16]),
		flags:         flags,
		rowCount:      binary.LittleEndian.Uint64(buf[24:32]),
		nonEmptyCount: binary.LittleEndian.Uint64(buf[32:40]),
		emptyCount:    binary.LittleEndian.Uint64(buf[40:48]),
		partCount:     binary.LittleEndian.Uint64(buf[48:56]),
	}
	if h.nonEmptyCount > h.rowCount || h.rowCount-h.nonEmptyCount != h.emptyCount {
		return vrngHeader{}, fmt.Errorf("%w: rowCount != nonEmptyCount + emptyCount", ErrCorruptFile)
	}
	return h, nil
}

func validateHeaderBounds(h vrngHeader, knownSize int64) error {
	if h.nonEmptyCount > maxDecodedRows32 || h.emptyCount > maxDecodedRows32 || h.partCount > maxDecodedRows32 {
		return fmt.Errorf("%w: entry count exceeds implementation limit", ErrCorruptFile)
	}
	if knownSize >= 0 {
		bodyCap := uint64(knownSize - vrngHeaderSize - vrngFooterSize)
		// Each non-empty row encodes at least 3 varints (3 bytes); each empty row >= 1 byte; each partition >= 3 bytes.
		if h.nonEmptyCount > bodyCap/3 || h.emptyCount > bodyCap || h.partCount > bodyCap/3 {
			return fmt.Errorf("%w: header counts exceed file size (%d bytes)", ErrCorruptFile, knownSize)
		}
	}
	return nil
}

func writeVRNGFooter(w io.Writer, bodyBytes uint64, totalCRC uint32) error {
	var buf [vrngFooterSize]byte
	binary.LittleEndian.PutUint64(buf[0:8], bodyBytes)
	binary.LittleEndian.PutUint32(buf[8:12], totalCRC)
	copy(buf[16:24], vrngFooterMagic[:])
	binary.LittleEndian.PutUint32(buf[24:28], 0)

	fCRC := crc32.New(vrngCRC32CTable)
	_, _ = fCRC.Write(buf[0:12])
	_, _ = fCRC.Write(buf[16:28])
	binary.LittleEndian.PutUint32(buf[12:16], fCRC.Sum32())

	_, err := w.Write(buf[:])
	return err
}

func readAndVerifyVRNGFooter(br *bufio.Reader, gotBodyBytes uint64, gotTotalCRC uint32) error {
	var buf [vrngFooterSize]byte
	if _, err := io.ReadFull(br, buf[:]); err != nil {
		return fmt.Errorf("%w: truncated footer: %v", ErrCorruptFile, err)
	}
	if !bytes.Equal(buf[16:24], vrngFooterMagic[:]) {
		return fmt.Errorf("%w: bad footer magic", ErrCorruptFile)
	}
	if binary.LittleEndian.Uint32(buf[24:28]) != 0 {
		return fmt.Errorf("%w: non-zero reserved footer bytes", ErrCorruptFile)
	}
	fCRC := crc32.New(vrngCRC32CTable)
	_, _ = fCRC.Write(buf[0:12])
	_, _ = fCRC.Write(buf[16:28])
	wantFooterCRC := binary.LittleEndian.Uint32(buf[12:16])
	if fCRC.Sum32() != wantFooterCRC {
		return fmt.Errorf("%w: footer CRC32C mismatch", ErrCorruptFile)
	}
	wantBodyBytes := binary.LittleEndian.Uint64(buf[0:8])
	if gotBodyBytes != wantBodyBytes {
		return fmt.Errorf("%w: body byte length mismatch (got %d want %d)", ErrCorruptFile, gotBodyBytes, wantBodyBytes)
	}
	wantTotalCRC := binary.LittleEndian.Uint32(buf[8:12])
	if gotTotalCRC != wantTotalCRC {
		return fmt.Errorf("%w: body CRC32C mismatch (got %08x want %08x)", ErrCorruptFile, gotTotalCRC, wantTotalCRC)
	}
	// Fail closed on trailing garbage bytes after footer.
	var extra [1]byte
	n, err := br.Read(extra[:])
	if n > 0 || (err != nil && !errors.Is(err, io.EOF)) {
		return fmt.Errorf("%w: unexpected trailing bytes after footer", ErrCorruptFile)
	}
	return nil
}

func rangeFileFormat() indexfile.Format {
	return indexfile.Format{Name: "rangeidx", TempPattern: ".vrng-*.tmp", BufferSize: vrngIOBufSize, FileLabel: "temp file"}
}

// --- Lossless Varint & Span Codecs ------------------------------------------

func encodeUpper(lower, upper int32) uint64 {
	if upper == PosInfDay {
		return 0
	}
	if lower == NegInfDay {
		return zigzagEncode32(upper) + 1
	}
	return uint64(int64(upper) - int64(lower))
}

func decodeUpper(lower int32, code uint64) (int32, bool) {
	if code == 0 {
		return PosInfDay, true
	}
	if lower == NegInfDay {
		u, ok := zigzagDecode32(code - 1)
		if !ok || u <= NegInfDay || u >= PosInfDay {
			return 0, false
		}
		return u, true
	}
	if code > math.MaxUint32 {
		return 0, false
	}
	u64 := int64(lower) + int64(code)
	if u64 <= int64(lower) || u64 >= int64(PosInfDay) {
		return 0, false
	}
	return int32(u64), true
}

func zigzagEncode64(v int64) uint64 {
	return (uint64(v) << 1) ^ uint64(v>>63)
}

func zigzagDecode64(u uint64) int64 {
	return int64((u >> 1) ^ -(u & 1))
}

func zigzagEncode32(v int32) uint64 {
	return uint64((uint32(v) << 1) ^ uint32(v>>31))
}

func zigzagDecode32(u uint64) (int32, bool) {
	if u > math.MaxUint32 {
		return 0, false
	}
	v := uint32(u)
	return int32((v >> 1) ^ -(v & 1)), true
}

func zigzagDeltaEncodeU64(cur, prev uint64) uint64 {
	return zigzagEncode64(int64(cur - prev))
}

func zigzagDeltaDecodeU64(zz, prev uint64) uint64 {
	return prev + uint64(zigzagDecode64(zz))
}

func commonPrefixLen(a, b []byte) int {
	n := len(a)
	if len(b) < n {
		n = len(b)
	}
	i := 0
	for i < n && a[i] == b[i] {
		i++
	}
	return i
}

// --- Buffered Streaming Helpers ---------------------------------------------

type crcWriter struct {
	w   io.Writer
	crc hash.Hash32
}

func (c *crcWriter) Write(p []byte) (int, error) {
	n, err := c.w.Write(p)
	if n > 0 {
		_, _ = c.crc.Write(p[:n])
	}
	return n, err
}

type chunkBuf struct {
	w   io.Writer
	buf []byte
}

func newChunkBuf(w io.Writer) *chunkBuf {
	return &chunkBuf{w: w, buf: make([]byte, 0, 64<<10)}
}

func (b *chunkBuf) putUvarint(v uint64) error {
	if cap(b.buf)-len(b.buf) < binary.MaxVarintLen64 {
		if err := b.flush(); err != nil {
			return err
		}
	}
	b.buf = binary.AppendUvarint(b.buf, v)
	return nil
}

func (b *chunkBuf) putBytes(p []byte) error {
	if len(p) == 0 {
		return nil
	}
	if len(p) > cap(b.buf)-len(b.buf) {
		if err := b.flush(); err != nil {
			return err
		}
		if len(p) >= cap(b.buf) {
			_, err := b.w.Write(p)
			return err
		}
	}
	b.buf = append(b.buf, p...)
	return nil
}

func (b *chunkBuf) flush() error {
	if len(b.buf) == 0 {
		return nil
	}
	_, err := b.w.Write(b.buf)
	b.buf = b.buf[:0]
	return err
}
