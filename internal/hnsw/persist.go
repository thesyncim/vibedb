package hnsw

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

	"github.com/pierrec/lz4/v4"
)

const (
	fileFormatVersion uint32 = 1
	fileHeaderSize           = 72
	fileFooterSize           = 44

	flagLZ4        uint32 = 1 << 0
	flagHasFloat32 uint32 = 1 << 1
	flagHasSQ8     uint32 = 1 << 2
	flagHasSQ4     uint32 = 1 << 3
	knownFileFlags        = flagLZ4 | flagHasFloat32 | flagHasSQ8 | flagHasSQ4

	lz4ChunkSize    = 1 << 20 // 1 MiB uncompressed chunk size for streaming LZ4
	maxLZ4ChunkSize = 4 << 20 // 4 MiB fail-closed upper bound on decoded chunk size
	ioBufSize       = 256 << 10
)

var (
	fileHeaderMagic = [8]byte{'V', 'H', 'N', 'S', 'W', '0', '0', '1'}
	fileFooterMagic = [8]byte{'V', 'H', 'N', 'S', 'W', 'E', 'N', 'D'}
	crc32cTable     = crc32c.Table
)

// SaveToFile atomically persists the index to path in the compact .vhnsw binary
// format (temp file -> chmod 0600 -> fsync -> close -> rename -> dir fsync).
func (idx *Index) SaveToFile(path string) error {
	return idx.SaveToFileWithOptions(path, SaveOptions{})
}

// SaveToFileWithOptions atomically persists the index to path using opts.
func (idx *Index) SaveToFileWithOptions(path string, opts SaveOptions) error {
	dir := filepath.Dir(path)
	tmp, err := os.CreateTemp(dir, ".vhnsw-*.tmp")
	if err != nil {
		return fmt.Errorf("hnsw: create temp file: %w", err)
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
		return fmt.Errorf("hnsw: chmod temp file: %w", err)
	}

	bw := bufio.NewWriterSize(tmp, ioBufSize)
	if _, err := idx.WriteToWithOptions(bw, opts); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := bw.Flush(); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("hnsw: flush index file: %w", err)
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("hnsw: fsync index file: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("hnsw: close temp file: %w", err)
	}
	if err := os.Rename(tmpPath, path); err != nil {
		return fmt.Errorf("hnsw: atomic rename: %w", err)
	}
	cleanup = false

	if err := syncDir(dir); err != nil {
		return fmt.Errorf("hnsw: fsync directory: %w", err)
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

// WriteTo serializes the index in raw .vhnsw format to w.
func (idx *Index) WriteTo(w io.Writer) (int64, error) {
	return idx.WriteToWithOptions(w, SaveOptions{})
}

// WriteToWithOptions serializes the index to w using opts.
func (idx *Index) WriteToWithOptions(w io.Writer, opts SaveOptions) (int64, error) {
	idx.mu.RLock()
	defer idx.mu.RUnlock()

	cw := &countingWriter{w: w}
	crcH := crc32.New(crc32cTable)
	shaH := sha256.New()
	hw := &hashedWriter{w: cw, crc: crcH, sha: shaH}

	var flags uint32
	if opts.CompressLZ4 {
		flags |= flagLZ4
	}
	if idx.store.keepF32 {
		flags |= flagHasFloat32
	}
	if idx.store.quant == QuantSQ8 {
		flags |= flagHasSQ8
	}
	if idx.store.quant == QuantSQ4 {
		flags |= flagHasSQ4
	}

	var hdr [fileHeaderSize]byte
	copy(hdr[0:8], fileHeaderMagic[:])
	binary.LittleEndian.PutUint32(hdr[8:12], fileFormatVersion)
	binary.LittleEndian.PutUint32(hdr[12:16], flags)
	binary.LittleEndian.PutUint32(hdr[16:20], uint32(idx.dim))
	hdr[20] = uint8(idx.cfg.Metric)
	hdr[21] = uint8(idx.cfg.Quantization)
	binary.LittleEndian.PutUint16(hdr[22:24], 0)
	binary.LittleEndian.PutUint32(hdr[24:28], uint32(idx.maxM))
	binary.LittleEndian.PutUint32(hdr[28:32], uint32(idx.maxM0))
	binary.LittleEndian.PutUint32(hdr[32:36], uint32(idx.cfg.EfConstruction))
	binary.LittleEndian.PutUint32(hdr[36:40], uint32(idx.cfg.EfSearch))
	binary.LittleEndian.PutUint32(hdr[40:44], uint32(idx.cfg.RerankFactor))
	binary.LittleEndian.PutUint32(hdr[44:48], uint32(idx.store.count))
	binary.LittleEndian.PutUint32(hdr[48:52], uint32(idx.entryPoint))
	binary.LittleEndian.PutUint32(hdr[52:56], uint32(idx.maxLevel))
	binary.LittleEndian.PutUint64(hdr[56:64], idx.rngState)
	hdrCRC := crc32.Checksum(hdr[0:64], crc32cTable)
	binary.LittleEndian.PutUint32(hdr[64:68], hdrCRC)
	binary.LittleEndian.PutUint32(hdr[68:72], 0)

	if _, err := hw.Write(hdr[:]); err != nil {
		return cw.n, err
	}

	var bodyWriter io.Writer = hw
	var lz4W *lz4ChunkWriter
	if opts.CompressLZ4 {
		lz4W = newLZ4ChunkWriter(hw)
		bodyWriter = lz4W
	}

	if err := idx.writeBodyLocked(bodyWriter); err != nil {
		return cw.n, err
	}
	if lz4W != nil {
		if err := lz4W.Close(); err != nil {
			return cw.n, err
		}
	}

	var footer [fileFooterSize]byte
	binary.LittleEndian.PutUint32(footer[0:4], crcH.Sum32())
	shaH.Sum(footer[4:4])
	copy(footer[36:44], fileFooterMagic[:])

	if _, err := cw.Write(footer[:]); err != nil {
		return cw.n, err
	}
	return cw.n, nil
}

func (idx *Index) writeBodyLocked(w io.Writer) error {
	nodeCount := idx.store.count
	buf := make([]byte, 0, 64<<10)
	flushBuf := func() error {
		if len(buf) == 0 {
			return nil
		}
		_, err := w.Write(buf)
		buf = buf[:0]
		return err
	}
	ensureRoom := func(n int) error {
		if cap(buf)-len(buf) < n {
			return flushBuf()
		}
		return nil
	}

	// Section 1: docIDs (NodeCount * 8 bytes).
	for i := 0; i < nodeCount; i++ {
		if err := ensureRoom(8); err != nil {
			return err
		}
		buf = binary.LittleEndian.AppendUint64(buf, idx.docIDs[i])
	}
	if err := flushBuf(); err != nil {
		return err
	}

	// Section 2: tombstones (DeletedCount uint32 + ceil(NodeCount/64) uint64 words).
	words := int((uint64(nodeCount) + 63) / 64)
	if err := ensureRoom(4); err != nil {
		return err
	}
	buf = binary.LittleEndian.AppendUint32(buf, uint32(idx.deletedCount))
	for i := 0; i < words; i++ {
		if err := ensureRoom(8); err != nil {
			return err
		}
		var word uint64
		if i < len(idx.deleted) {
			word = idx.deleted[i]
		}
		buf = binary.LittleEndian.AppendUint64(buf, word)
	}
	if err := flushBuf(); err != nil {
		return err
	}

	// Section 3: nodeLevels (NodeCount bytes).
	if nodeCount > 0 {
		if _, err := w.Write(idx.nodeLevels[:nodeCount]); err != nil {
			return err
		}
	}

	// Section 4: Layer-0 adjacency lists (sorted delta-uvarint).
	sortScratch := make([]uint32, 0, idx.maxM0)
	var vbuf [binary.MaxVarintLen64]byte
	for u := 0; u < nodeCount; u++ {
		base := u * idx.maxM0
		deg := int(idx.l0Count[u])
		sortScratch = append(sortScratch[:0], idx.l0Neighbors[base:base+deg]...)
		sortUint32s(sortScratch)

		if err := ensureRoom((deg + 1) * binary.MaxVarintLen32); err != nil {
			return err
		}
		n := binary.PutUvarint(vbuf[:], uint64(deg))
		buf = append(buf, vbuf[:n]...)
		var prev uint32
		for j, nb := range sortScratch {
			delta := nb
			if j > 0 {
				delta = nb - prev - 1
			}
			n = binary.PutUvarint(vbuf[:], uint64(delta))
			buf = append(buf, vbuf[:n]...)
			prev = nb
		}
	}
	if err := flushBuf(); err != nil {
		return err
	}

	// Section 5: Upper-layer adjacency lists (sorted delta-uvarint).
	for u := 0; u < nodeCount; u++ {
		lv := int(idx.nodeLevels[u])
		if lv == 0 {
			continue
		}
		slotStart := int(idx.upperOffset[u])
		for l := 0; l < lv; l++ {
			slot := slotStart + l
			base := slot * idx.maxM
			deg := int(idx.upperCounts[slot])
			sortScratch = append(sortScratch[:0], idx.upperNeighbors[base:base+deg]...)
			sortUint32s(sortScratch)

			if err := ensureRoom((deg + 1) * binary.MaxVarintLen32); err != nil {
				return err
			}
			n := binary.PutUvarint(vbuf[:], uint64(deg))
			buf = append(buf, vbuf[:n]...)
			var prev uint32
			for j, nb := range sortScratch {
				delta := nb
				if j > 0 {
					delta = nb - prev - 1
				}
				n = binary.PutUvarint(vbuf[:], uint64(delta))
				buf = append(buf, vbuf[:n]...)
				prev = nb
			}
		}
	}
	if err := flushBuf(); err != nil {
		return err
	}

	// Section 6: Float32 vectors (little-endian IEEE-754 uint32).
	if idx.store.keepF32 {
		f32 := idx.store.f32
		for i := 0; i < len(f32); i++ {
			if err := ensureRoom(4); err != nil {
				return err
			}
			buf = binary.LittleEndian.AppendUint32(buf, math.Float32bits(f32[i]))
		}
		if err := flushBuf(); err != nil {
			return err
		}
	}

	// Section 7: SQ8 metadata + raw quantized codes.
	if idx.store.quant == QuantSQ8 {
		for i := 0; i < nodeCount; i++ {
			if err := ensureRoom(sq8MetaBytes); err != nil {
				return err
			}
			m := idx.store.meta[i]
			buf = binary.LittleEndian.AppendUint32(buf, math.Float32bits(m.offset))
			buf = binary.LittleEndian.AppendUint32(buf, math.Float32bits(m.scale))
			buf = binary.LittleEndian.AppendUint32(buf, math.Float32bits(m.sumR))
			buf = binary.LittleEndian.AppendUint32(buf, math.Float32bits(m.normSqR))
		}
		if err := flushBuf(); err != nil {
			return err
		}
		if len(idx.store.sq8) > 0 {
			if _, err := w.Write(idx.store.sq8); err != nil {
				return err
			}
		}
	}

	// Section 8: SQ4 metadata (8 bytes/vec: minVal, scale) + packed 4-bit codes.
	if idx.store.quant == QuantSQ4 {
		for i := 0; i < nodeCount; i++ {
			if err := ensureRoom(sq4MetaBytes); err != nil {
				return err
			}
			m := idx.store.sq4Meta[i]
			buf = binary.LittleEndian.AppendUint32(buf, math.Float32bits(m.minVal))
			buf = binary.LittleEndian.AppendUint32(buf, math.Float32bits(m.scale))
		}
		if err := flushBuf(); err != nil {
			return err
		}
		if len(idx.store.sq4) > 0 {
			if _, err := w.Write(idx.store.sq4); err != nil {
				return err
			}
		}
	}

	return nil
}

// LoadFromFile loads and strictly validates a .vhnsw index file from path.
// Fails closed on any bitflip, truncation, checksum mismatch, corrupt neighbor ID,
// out-of-bounds dimension, or unknown format flag.
func LoadFromFile(path string) (*Index, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()

	br := bufio.NewReaderSize(f, ioBufSize)
	return ReadFrom(br)
}

// VerifyFile validates the integrity, checksums (Header CRC32C, full CRC32C,
// full SHA-256), and complete graph structure of a .vhnsw file at path.
func VerifyFile(path string) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()

	br := bufio.NewReaderSize(f, ioBufSize)
	_, err = ReadFrom(br)
	return err
}

// ReadFrom deserializes and strictly validates a .vhnsw stream from r.
func ReadFrom(r io.Reader) (*Index, error) {
	baseBR, ok := r.(*bufio.Reader)
	if !ok {
		baseBR = bufio.NewReaderSize(r, ioBufSize)
	}

	crcH := crc32.New(crc32cTable)
	shaH := sha256.New()
	hr := &hashedReader{br: baseBR, crc: crcH, sha: shaH}

	// Read and validate 72-byte header (protected by HeaderCRC32C against bitflips
	// BEFORE performing any nodeCount/dim-sized allocations!).
	var hdr [fileHeaderSize]byte
	if _, err := io.ReadFull(hr, hdr[:]); err != nil {
		return nil, fmt.Errorf("%w: truncated header: %v", ErrCorruptFile, err)
	}
	if !bytes.Equal(hdr[0:8], fileHeaderMagic[:]) {
		return nil, ErrBadMagic
	}
	version := binary.LittleEndian.Uint32(hdr[8:12])
	if version != fileFormatVersion {
		return nil, fmt.Errorf("%w: got %d, want %d", ErrBadVersion, version, fileFormatVersion)
	}
	wantHdrCRC := binary.LittleEndian.Uint32(hdr[64:68])
	gotHdrCRC := crc32.Checksum(hdr[0:64], crc32cTable)
	if wantHdrCRC != gotHdrCRC {
		return nil, fmt.Errorf("%w: header CRC32C mismatch", ErrChecksumMismatch)
	}
	if binary.LittleEndian.Uint16(hdr[22:24]) != 0 || binary.LittleEndian.Uint32(hdr[68:72]) != 0 {
		return nil, fmt.Errorf("%w: non-zero reserved header fields", ErrCorruptFile)
	}

	flags := binary.LittleEndian.Uint32(hdr[12:16])
	if flags&^knownFileFlags != 0 {
		return nil, fmt.Errorf("%w: 0x%x", ErrUnsupportedFlags, flags)
	}

	dimU32 := binary.LittleEndian.Uint32(hdr[16:20])
	if dimU32 == 0 || dimU32 > maxAllowedDim {
		return nil, fmt.Errorf("%w: dim %d out of range", ErrCorruptFile, dimU32)
	}
	metric := Metric(hdr[20])
	if !metric.Valid() {
		return nil, fmt.Errorf("%w: invalid metric %d", ErrCorruptFile, metric)
	}
	quant := Quantization(hdr[21])
	if !quant.Valid() {
		return nil, fmt.Errorf("%w: invalid quantization %d", ErrCorruptFile, quant)
	}

	hasF32 := (flags & flagHasFloat32) != 0
	hasSQ8 := (flags & flagHasSQ8) != 0
	hasSQ4 := (flags & flagHasSQ4) != 0
	if quant == QuantNone && (!hasF32 || hasSQ8 || hasSQ4) {
		return nil, fmt.Errorf("%w: inconsistent vector flags 0x%x for QuantNone", ErrCorruptFile, flags)
	}
	if quant == QuantSQ8 && (!hasSQ8 || hasSQ4) {
		return nil, fmt.Errorf("%w: inconsistent vector flags 0x%x for QuantSQ8", ErrCorruptFile, flags)
	}
	if quant == QuantSQ4 && (!hasSQ4 || hasSQ8) {
		return nil, fmt.Errorf("%w: inconsistent vector flags 0x%x for QuantSQ4", ErrCorruptFile, flags)
	}

	mVal := binary.LittleEndian.Uint32(hdr[24:28])
	maxM0Val := binary.LittleEndian.Uint32(hdr[28:32])
	if mVal < minM || mVal > maxM || maxM0Val != mVal*2 {
		return nil, fmt.Errorf("%w: invalid M=%d MaxM0=%d", ErrCorruptFile, mVal, maxM0Val)
	}
	efC := binary.LittleEndian.Uint32(hdr[32:36])
	efS := binary.LittleEndian.Uint32(hdr[36:40])
	rerankFactor := binary.LittleEndian.Uint32(hdr[40:44])
	if efC < mVal || efC > maxAllowedEf || efS < 1 || efS > maxAllowedEf || rerankFactor > maxAllowedRerankFactor {
		return nil, fmt.Errorf("%w: invalid efConstruction=%d efSearch=%d rerankFactor=%d", ErrCorruptFile, efC, efS, rerankFactor)
	}

	nodeCountU32 := binary.LittleEndian.Uint32(hdr[44:48])
	entryPoint := int32(binary.LittleEndian.Uint32(hdr[48:52]))
	maxLevel := int32(binary.LittleEndian.Uint32(hdr[52:56]))
	seedState := binary.LittleEndian.Uint64(hdr[56:64])

	if nodeCountU32 == 0 {
		if entryPoint != -1 || maxLevel != -1 {
			return nil, fmt.Errorf("%w: empty index has entryPoint=%d maxLevel=%d", ErrCorruptFile, entryPoint, maxLevel)
		}
	} else {
		if nodeCountU32 > math.MaxInt32 {
			return nil, fmt.Errorf("%w: nodeCount %d exceeds limit", ErrCorruptFile, nodeCountU32)
		}
		if entryPoint < 0 || uint32(entryPoint) >= nodeCountU32 {
			return nil, fmt.Errorf("%w: entryPoint %d out of range [0, %d)", ErrCorruptFile, entryPoint, nodeCountU32)
		}
		if maxLevel < 0 || maxLevel > maxAllowedLevel {
			return nil, fmt.Errorf("%w: maxLevel %d out of range", ErrCorruptFile, maxLevel)
		}
	}

	nodeCount := int(nodeCountU32)
	dim := int(dimU32)
	if int64(nodeCount)*int64(dim) > math.MaxInt || int64(nodeCount)*int64(maxM0Val) > math.MaxInt {
		return nil, fmt.Errorf("%w: index dimensions overflow platform int", ErrCorruptFile)
	}

	cfg := Config{
		Dim:            dim,
		Metric:         metric,
		Quantization:   quant,
		KeepFloat32:    hasF32,
		RerankFactor:   int(rerankFactor),
		M:              int(mVal),
		EfConstruction: int(efC),
		EfSearch:       int(efS),
		Seed:           seedState,
	}
	if cfg.Seed == 0 {
		cfg.Seed = DefaultSeed
	}
	normCfg, err := cfg.normalize()
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrCorruptFile, err)
	}

	var bodyR bodyReader = hr
	var lz4R *lz4ChunkReader
	if flags&flagLZ4 != 0 {
		lz4R = newLZ4ChunkReader(hr)
		bodyR = lz4R
	}

	idx, err := readBody(bodyR, normCfg, nodeCount, entryPoint, maxLevel, seedState)
	if err != nil {
		return nil, err
	}

	if lz4R != nil {
		if err := lz4R.expectEOF(); err != nil {
			return nil, err
		}
	}

	hr.flushHash()

	// Read unhashed 44-byte footer directly from baseBR.
	var footer [fileFooterSize]byte
	if _, err := io.ReadFull(baseBR, footer[:]); err != nil {
		return nil, fmt.Errorf("%w: truncated footer: %v", ErrCorruptFile, err)
	}
	if !bytes.Equal(footer[36:44], fileFooterMagic[:]) {
		return nil, fmt.Errorf("%w: invalid footer magic", ErrCorruptFile)
	}
	// Reject any trailing garbage after footer.
	if _, err := baseBR.ReadByte(); !errors.Is(err, io.EOF) {
		return nil, fmt.Errorf("%w: unexpected trailing data after footer", ErrCorruptFile)
	}

	wantCRC := binary.LittleEndian.Uint32(footer[0:4])
	if gotCRC := crcH.Sum32(); gotCRC != wantCRC {
		return nil, fmt.Errorf("%w: payload CRC32C mismatch (got 0x%08x, want 0x%08x)", ErrChecksumMismatch, gotCRC, wantCRC)
	}
	var gotSHA [sha256.Size]byte
	shaH.Sum(gotSHA[:0])
	if !bytes.Equal(gotSHA[:], footer[4:36]) {
		return nil, fmt.Errorf("%w: payload SHA-256 mismatch", ErrChecksumMismatch)
	}

	return idx, nil
}

type bodyReader interface {
	io.Reader
	io.ByteReader
}

func readBody(r bodyReader, cfg Config, nodeCount int, entryPoint, maxLevel int32, seedState uint64) (*Index, error) {
	dim := cfg.Dim
	maxMVal := cfg.M
	maxM0Val := cfg.M * 2

	buf := make([]byte, 64<<10)

	// Section 1: docIDs.
	docIDs := make([]uint64, nodeCount)
	for i := 0; i < nodeCount; {
		batch := len(buf) / 8
		if rem := nodeCount - i; rem < batch {
			batch = rem
		}
		if _, err := io.ReadFull(r, buf[:batch*8]); err != nil {
			return nil, fmt.Errorf("%w: truncated docIDs: %v", ErrCorruptFile, err)
		}
		for j := 0; j < batch; j++ {
			docIDs[i+j] = binary.LittleEndian.Uint64(buf[j*8 : j*8+8])
		}
		i += batch
	}

	// Section 2: tombstones.
	if _, err := io.ReadFull(r, buf[:4]); err != nil {
		return nil, fmt.Errorf("%w: truncated deletedCount: %v", ErrCorruptFile, err)
	}
	deletedCount := int(binary.LittleEndian.Uint32(buf[:4]))
	if deletedCount < 0 || deletedCount > nodeCount {
		return nil, fmt.Errorf("%w: deletedCount %d out of range [0, %d]", ErrCorruptFile, deletedCount, nodeCount)
	}
	words := int((uint64(nodeCount) + 63) / 64)
	deleted := make([]uint64, words)
	actualDeleted := 0
	for i := 0; i < words; {
		batch := len(buf) / 8
		if rem := words - i; rem < batch {
			batch = rem
		}
		if _, err := io.ReadFull(r, buf[:batch*8]); err != nil {
			return nil, fmt.Errorf("%w: truncated tombstone bitmap: %v", ErrCorruptFile, err)
		}
		for j := 0; j < batch; j++ {
			w := binary.LittleEndian.Uint64(buf[j*8 : j*8+8])
			deleted[i+j] = w
			actualDeleted += bits.OnesCount64(w)
		}
		i += batch
	}
	// Reject non-zero padding bits past nodeCount.
	if words > 0 && nodeCount%64 != 0 {
		validMask := (uint64(1) << uint(nodeCount%64)) - 1
		if deleted[words-1]&^validMask != 0 {
			return nil, fmt.Errorf("%w: non-zero padding bits in tombstone bitmap", ErrCorruptFile)
		}
	}
	if actualDeleted != deletedCount {
		return nil, fmt.Errorf("%w: tombstone bit count %d != deletedCount %d", ErrCorruptFile, actualDeleted, deletedCount)
	}

	// Reconstruct idToNode and reject duplicate live docIDs.
	liveCount := nodeCount - deletedCount
	var idToNode u64ToU32Table
	idToNode.init(liveCount)
	for u := 0; u < nodeCount; u++ {
		if (deleted[u>>6] & (uint64(1) << (u & 63))) != 0 {
			continue
		}
		did := docIDs[u]
		if _, dup := idToNode.set(did, uint32(u)); dup {
			return nil, fmt.Errorf("%w: duplicate live docID %d", ErrCorruptFile, did)
		}
	}

	// Section 3: nodeLevels.
	nodeLevels := make([]uint8, nodeCount)
	if nodeCount > 0 {
		if _, err := io.ReadFull(r, nodeLevels); err != nil {
			return nil, fmt.Errorf("%w: truncated nodeLevels: %v", ErrCorruptFile, err)
		}
	}
	var totalUpperSlots int64
	var observedMaxLevel int32 = -1
	for u := 0; u < nodeCount; u++ {
		lv := int32(nodeLevels[u])
		if lv > maxAllowedLevel {
			return nil, fmt.Errorf("%w: node %d level %d exceeds limit %d", ErrCorruptFile, u, lv, maxAllowedLevel)
		}
		if lv > observedMaxLevel {
			observedMaxLevel = lv
		}
		totalUpperSlots += int64(lv)
	}
	if nodeCount > 0 {
		if observedMaxLevel != maxLevel {
			return nil, fmt.Errorf("%w: header maxLevel %d != observed %d", ErrCorruptFile, maxLevel, observedMaxLevel)
		}
		if int32(nodeLevels[entryPoint]) != maxLevel {
			return nil, fmt.Errorf("%w: entryPoint %d level %d != maxLevel %d", ErrCorruptFile, entryPoint, nodeLevels[entryPoint], maxLevel)
		}
	}
	if totalUpperSlots > math.MaxUint32 || totalUpperSlots*int64(maxMVal) > math.MaxInt {
		return nil, fmt.Errorf("%w: upper graph slots %d overflow", ErrCorruptFile, totalUpperSlots)
	}

	// Section 4: Layer-0 adjacency lists.
	l0Neighbors := make([]uint32, nodeCount*maxM0Val)
	l0Count := make([]uint16, nodeCount)
	for u := 0; u < nodeCount; u++ {
		degU64, err := binary.ReadUvarint(r)
		if err != nil {
			return nil, fmt.Errorf("%w: layer-0 degree for node %d: %v", ErrCorruptFile, u, err)
		}
		if degU64 > uint64(maxM0Val) {
			return nil, fmt.Errorf("%w: node %d layer-0 degree %d > maxM0 %d", ErrCorruptFile, u, degU64, maxM0Val)
		}
		deg := int(degU64)
		l0Count[u] = uint16(deg)
		base := u * maxM0Val
		var prev uint64
		for j := 0; j < deg; j++ {
			delta, err := binary.ReadUvarint(r)
			if err != nil {
				return nil, fmt.Errorf("%w: layer-0 neighbor for node %d: %v", ErrCorruptFile, u, err)
			}
			var nb uint64
			if j == 0 {
				nb = delta
			} else {
				if delta > math.MaxUint32 || prev+1+delta > math.MaxUint32 {
					return nil, fmt.Errorf("%w: layer-0 neighbor overflow for node %d", ErrCorruptFile, u)
				}
				nb = prev + 1 + delta
			}
			if nb >= uint64(nodeCount) || int(nb) == u {
				return nil, fmt.Errorf("%w: invalid layer-0 neighbor %d for node %d (nodeCount=%d)", ErrCorruptFile, nb, u, nodeCount)
			}
			l0Neighbors[base+j] = uint32(nb)
			prev = nb
		}
	}

	// Section 5: Upper-layer adjacency lists.
	upperOffset := make([]uint32, nodeCount)
	upperCounts := make([]uint16, int(totalUpperSlots))
	upperNeighbors := make([]uint32, int(totalUpperSlots)*maxMVal)
	var nextSlot uint32
	for u := 0; u < nodeCount; u++ {
		lv := int(nodeLevels[u])
		if lv == 0 {
			continue
		}
		upperOffset[u] = nextSlot
		for l := 1; l <= lv; l++ {
			slot := int(nextSlot)
			nextSlot++
			degU64, err := binary.ReadUvarint(r)
			if err != nil {
				return nil, fmt.Errorf("%w: layer-%d degree for node %d: %v", ErrCorruptFile, l, u, err)
			}
			if degU64 > uint64(maxMVal) {
				return nil, fmt.Errorf("%w: node %d layer-%d degree %d > M %d", ErrCorruptFile, u, l, degU64, maxMVal)
			}
			deg := int(degU64)
			upperCounts[slot] = uint16(deg)
			base := slot * maxMVal
			var prev uint64
			for j := 0; j < deg; j++ {
				delta, err := binary.ReadUvarint(r)
				if err != nil {
					return nil, fmt.Errorf("%w: layer-%d neighbor for node %d: %v", ErrCorruptFile, l, u, err)
				}
				var nb uint64
				if j == 0 {
					nb = delta
				} else {
					if delta > math.MaxUint32 || prev+1+delta > math.MaxUint32 {
						return nil, fmt.Errorf("%w: layer-%d neighbor overflow for node %d", ErrCorruptFile, l, u)
					}
					nb = prev + 1 + delta
				}
				if nb >= uint64(nodeCount) || int(nb) == u {
					return nil, fmt.Errorf("%w: invalid layer-%d neighbor %d for node %d", ErrCorruptFile, l, nb, u)
				}
				if int(nodeLevels[nb]) < l {
					return nil, fmt.Errorf("%w: layer-%d neighbor %d has level %d", ErrCorruptFile, l, nb, nodeLevels[nb])
				}
				upperNeighbors[base+j] = uint32(nb)
				prev = nb
			}
		}
	}

	// Section 6: Float32 vectors.
	var f32 []float32
	if cfg.KeepFloat32 {
		totalF32 := nodeCount * dim
		f32 = make([]float32, totalF32)
		for i := 0; i < totalF32; {
			batch := len(buf) / 4
			if rem := totalF32 - i; rem < batch {
				batch = rem
			}
			if _, err := io.ReadFull(r, buf[:batch*4]); err != nil {
				return nil, fmt.Errorf("%w: truncated float32 vectors: %v", ErrCorruptFile, err)
			}
			for j := 0; j < batch; j++ {
				u32 := binary.LittleEndian.Uint32(buf[j*4 : j*4+4])
				if (u32 & 0x7f800000) == 0x7f800000 {
					return nil, fmt.Errorf("%w: non-finite float32 value in vector payload", ErrCorruptFile)
				}
				f32[i+j] = math.Float32frombits(u32)
			}
			i += batch
		}
	}

	// Section 7: SQ8 metadata + raw codes.
	var sq8 []byte
	var meta []sq8Meta
	if cfg.Quantization == QuantSQ8 {
		meta = make([]sq8Meta, nodeCount)
		for i := 0; i < nodeCount; {
			batch := len(buf) / sq8MetaBytes
			if rem := nodeCount - i; rem < batch {
				batch = rem
			}
			if _, err := io.ReadFull(r, buf[:batch*sq8MetaBytes]); err != nil {
				return nil, fmt.Errorf("%w: truncated SQ8 metadata: %v", ErrCorruptFile, err)
			}
			for j := 0; j < batch; j++ {
				off := j * sq8MetaBytes
				m := sq8Meta{
					offset:  math.Float32frombits(binary.LittleEndian.Uint32(buf[off : off+4])),
					scale:   math.Float32frombits(binary.LittleEndian.Uint32(buf[off+4 : off+8])),
					sumR:    math.Float32frombits(binary.LittleEndian.Uint32(buf[off+8 : off+12])),
					normSqR: math.Float32frombits(binary.LittleEndian.Uint32(buf[off+12 : off+16])),
				}
				if !isFiniteF32(m.offset) || !isFiniteF32(m.scale) || !isFiniteF32(m.sumR) || !isFiniteF32(m.normSqR) ||
					m.scale < 0 || m.normSqR < 0 {
					return nil, fmt.Errorf("%w: invalid SQ8 metadata for node %d", ErrCorruptFile, i+j)
				}
				meta[i+j] = m
			}
			i += batch
		}

		sq8 = make([]byte, nodeCount*dim)
		if len(sq8) > 0 {
			if _, err := io.ReadFull(r, sq8); err != nil {
				return nil, fmt.Errorf("%w: truncated SQ8 vector payload: %v", ErrCorruptFile, err)
			}
			for i, b := range sq8 {
				if int8(b) == -128 {
					return nil, fmt.Errorf("%w: out-of-range SQ8 code -128 at byte %d", ErrCorruptFile, i)
				}
			}
		}
	}

	// Section 8: SQ4 metadata + packed 4-bit codes.
	sq4Stride := sq4PackedLen(dim)
	var sq4 []byte
	var sq4MetaSlice []sq4Meta
	if cfg.Quantization == QuantSQ4 {
		if int64(nodeCount)*int64(sq4Stride) > math.MaxInt {
			return nil, fmt.Errorf("%w: SQ4 payload overflows platform int", ErrCorruptFile)
		}
		sq4MetaSlice = make([]sq4Meta, nodeCount)
		for i := 0; i < nodeCount; {
			batch := len(buf) / sq4MetaBytes
			if rem := nodeCount - i; rem < batch {
				batch = rem
			}
			if _, err := io.ReadFull(r, buf[:batch*sq4MetaBytes]); err != nil {
				return nil, fmt.Errorf("%w: truncated SQ4 metadata: %v", ErrCorruptFile, err)
			}
			for j := 0; j < batch; j++ {
				off := j * sq4MetaBytes
				m := sq4Meta{
					minVal: math.Float32frombits(binary.LittleEndian.Uint32(buf[off : off+4])),
					scale:  math.Float32frombits(binary.LittleEndian.Uint32(buf[off+4 : off+8])),
				}
				if !isFiniteF32(m.minVal) || !isFiniteF32(m.scale) || m.scale < 0 {
					return nil, fmt.Errorf("%w: invalid SQ4 metadata for node %d", ErrCorruptFile, i+j)
				}
				sq4MetaSlice[i+j] = m
			}
			i += batch
		}

		sq4 = make([]byte, nodeCount*sq4Stride)
		if len(sq4) > 0 {
			if _, err := io.ReadFull(r, sq4); err != nil {
				return nil, fmt.Errorf("%w: truncated SQ4 vector payload: %v", ErrCorruptFile, err)
			}
			if dim%2 == 1 {
				for u := 0; u < nodeCount; u++ {
					if sq4[u*sq4Stride+sq4Stride-1]&0xF0 != 0 {
						return nil, fmt.Errorf("%w: non-zero padding nibble in SQ4 vector %d", ErrCorruptFile, u)
					}
				}
			}
		}
	}

	return &Index{
		cfg:   cfg,
		dim:   dim,
		maxM:  maxMVal,
		maxM0: maxM0Val,
		mL:    1.0 / math.Log(float64(maxMVal)),
		store: vectorStore{
			dim:       dim,
			dimF:      float32(dim),
			sq4Stride: sq4Stride,
			metric:    cfg.Metric,
			quant:     cfg.Quantization,
			keepF32:   cfg.KeepFloat32,
			count:     nodeCount,
			f32:       f32,
			sq8:       sq8,
			meta:      meta,
			sq4:       sq4,
			sq4Meta:   sq4MetaSlice,
		},
		l0Neighbors:    l0Neighbors,
		l0Count:        l0Count,
		nodeLevels:     nodeLevels,
		upperOffset:    upperOffset,
		upperNeighbors: upperNeighbors,
		upperCounts:    upperCounts,
		entryPoint:     entryPoint,
		maxLevel:       maxLevel,
		docIDs:         docIDs,
		idToNode:       idToNode,
		deleted:        deleted,
		deletedCount:   deletedCount,
		rngState:       seedState,
		ins:            newInsertScratch(dim, cfg.Quantization, nodeCount),
	}, nil
}

// --- Streaming hashing & chunked LZ4 helpers ---------------------------------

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
	br   *bufio.Reader
	crc  hash.Hash32
	sha  hash.Hash
	hbuf [4096]byte
	hn   int
}

func (h *hashedReader) flushHash() {
	if h.hn > 0 {
		_, _ = h.crc.Write(h.hbuf[:h.hn])
		_, _ = h.sha.Write(h.hbuf[:h.hn])
		h.hn = 0
	}
}

func (h *hashedReader) Read(p []byte) (int, error) {
	if h.hn > 0 {
		h.flushHash()
	}
	n, err := h.br.Read(p)
	if n > 0 {
		_, _ = h.crc.Write(p[:n])
		_, _ = h.sha.Write(p[:n])
	}
	return n, err
}

func (h *hashedReader) ReadByte() (byte, error) {
	b, err := h.br.ReadByte()
	if err != nil {
		return 0, err
	}
	h.hbuf[h.hn] = b
	h.hn++
	if h.hn == len(h.hbuf) {
		h.flushHash()
	}
	return b, nil
}

type lz4ChunkWriter struct {
	w    io.Writer
	comp lz4.Compressor
	raw  []byte
	dst  []byte
}

func newLZ4ChunkWriter(w io.Writer) *lz4ChunkWriter {
	return &lz4ChunkWriter{
		w:   w,
		raw: make([]byte, 0, lz4ChunkSize),
		dst: make([]byte, lz4.CompressBlockBound(lz4ChunkSize)),
	}
}

func (l *lz4ChunkWriter) Write(p []byte) (int, error) {
	total := len(p)
	for len(p) > 0 {
		avail := cap(l.raw) - len(l.raw)
		if avail == 0 {
			if err := l.flushChunk(); err != nil {
				return total - len(p), err
			}
			avail = cap(l.raw)
		}
		take := len(p)
		if take > avail {
			take = avail
		}
		l.raw = append(l.raw, p[:take]...)
		p = p[take:]
	}
	return total, nil
}

func (l *lz4ChunkWriter) flushChunk() error {
	if len(l.raw) == 0 {
		return nil
	}
	var hdr [8]byte
	binary.LittleEndian.PutUint32(hdr[0:4], uint32(len(l.raw)))

	n, err := l.comp.CompressBlock(l.raw, l.dst)
	if err != nil || n == 0 || n >= len(l.raw) {
		// Incompressible chunk: store raw with compLen == 0.
		binary.LittleEndian.PutUint32(hdr[4:8], 0)
		if _, err := l.w.Write(hdr[:]); err != nil {
			return err
		}
		if _, err := l.w.Write(l.raw); err != nil {
			return err
		}
	} else {
		binary.LittleEndian.PutUint32(hdr[4:8], uint32(n))
		if _, err := l.w.Write(hdr[:]); err != nil {
			return err
		}
		if _, err := l.w.Write(l.dst[:n]); err != nil {
			return err
		}
	}
	l.raw = l.raw[:0]
	return nil
}

func (l *lz4ChunkWriter) Close() error {
	if err := l.flushChunk(); err != nil {
		return err
	}
	// Explicit 8-byte end-of-stream terminator (rawLen=0, compLen=0).
	var term [8]byte
	_, err := l.w.Write(term[:])
	return err
}

type lz4ChunkReader struct {
	r    io.Reader
	raw  []byte
	pos  int
	comp []byte
	eof  bool
}

func newLZ4ChunkReader(r io.Reader) *lz4ChunkReader {
	return &lz4ChunkReader{r: r}
}

func (l *lz4ChunkReader) fill() error {
	if l.eof {
		return io.EOF
	}
	var hdr [8]byte
	if _, err := io.ReadFull(l.r, hdr[:]); err != nil {
		return fmt.Errorf("%w: truncated LZ4 chunk header: %v", ErrCorruptFile, err)
	}
	rawLen := binary.LittleEndian.Uint32(hdr[0:4])
	compLen := binary.LittleEndian.Uint32(hdr[4:8])
	if rawLen == 0 {
		if compLen != 0 {
			return fmt.Errorf("%w: invalid LZ4 terminator compLen=%d", ErrCorruptFile, compLen)
		}
		l.eof = true
		l.raw = l.raw[:0]
		l.pos = 0
		return io.EOF
	}
	if rawLen > maxLZ4ChunkSize {
		return fmt.Errorf("%w: LZ4 chunk rawLen %d exceeds limit %d", ErrCorruptFile, rawLen, maxLZ4ChunkSize)
	}
	if cap(l.raw) < int(rawLen) {
		l.raw = make([]byte, int(rawLen))
	} else {
		l.raw = l.raw[:int(rawLen)]
	}
	if compLen == 0 {
		if _, err := io.ReadFull(l.r, l.raw); err != nil {
			return fmt.Errorf("%w: truncated raw LZ4 chunk: %v", ErrCorruptFile, err)
		}
		l.pos = 0
		return nil
	}
	maxComp := lz4.CompressBlockBound(int(rawLen))
	if uint64(compLen) > uint64(maxComp) {
		return fmt.Errorf("%w: LZ4 chunk compLen %d exceeds bound %d", ErrCorruptFile, compLen, maxComp)
	}
	if cap(l.comp) < int(compLen) {
		l.comp = make([]byte, int(compLen))
	} else {
		l.comp = l.comp[:int(compLen)]
	}
	if _, err := io.ReadFull(l.r, l.comp); err != nil {
		return fmt.Errorf("%w: truncated compressed LZ4 chunk: %v", ErrCorruptFile, err)
	}
	n, err := lz4.UncompressBlock(l.comp, l.raw)
	if err != nil || n != int(rawLen) {
		return fmt.Errorf("%w: LZ4 decompress failed (n=%d want=%d err=%v)", ErrCorruptFile, n, rawLen, err)
	}
	l.pos = 0
	return nil
}

func (l *lz4ChunkReader) Read(p []byte) (int, error) {
	if l.pos >= len(l.raw) {
		if err := l.fill(); err != nil {
			return 0, err
		}
	}
	n := copy(p, l.raw[l.pos:])
	l.pos += n
	return n, nil
}

func (l *lz4ChunkReader) ReadByte() (byte, error) {
	if l.pos >= len(l.raw) {
		if err := l.fill(); err != nil {
			return 0, err
		}
	}
	b := l.raw[l.pos]
	l.pos++
	return b, nil
}

func (l *lz4ChunkReader) expectEOF() error {
	if l.pos < len(l.raw) {
		return fmt.Errorf("%w: unread bytes remaining in LZ4 stream", ErrCorruptFile)
	}
	if l.eof {
		return nil
	}
	err := l.fill()
	if errors.Is(err, io.EOF) {
		return nil
	}
	if err != nil {
		return err
	}
	return fmt.Errorf("%w: unexpected extra LZ4 chunk after body", ErrCorruptFile)
}

// sortUint32s sorts small neighbor slices ascending in place (0 allocs).
func sortUint32s(a []uint32) {
	for i := 1; i < len(a); i++ {
		v := a[i]
		j := i - 1
		for j >= 0 && a[j] > v {
			a[j+1] = a[j]
			j--
		}
		a[j+1] = v
	}
}
