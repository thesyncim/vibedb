package colbert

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
)

const (
	vcolbFormatVersion uint32 = 1
	vcolbHeaderSize           = 64
	vcolbFooterSize           = 44

	vcolbFlagAsymmetricQuery uint32 = 1 << 0
	vcolbKnownFlags                 = vcolbFlagAsymmetricQuery

	vcolbIOBufSize = 256 << 10
)

var (
	vcolbHeaderMagic = [8]byte{'V', 'C', 'O', 'L', 'B', '0', '0', '1'}
	vcolbFooterMagic = [8]byte{'V', 'C', 'O', 'L', 'B', 'E', 'N', 'D'}
	crc32cTable      = crc32c.Table
)

// Save atomically persists idx to path in the crash-safe .vcolb binary format
// (temp file -> chmod 0600 -> write -> flush -> fsync -> close -> rename -> dir fsync).
func (idx *Index) Save(path string) error {
	dir := filepath.Dir(path)
	tmp, err := os.CreateTemp(dir, ".vcolb-*.tmp")
	if err != nil {
		return fmt.Errorf("colbert: create temp file: %w", err)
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
		return fmt.Errorf("colbert: chmod temp file: %w", err)
	}

	bw := bufio.NewWriterSize(tmp, vcolbIOBufSize)
	if _, err := idx.WriteTo(bw); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := bw.Flush(); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("colbert: flush index file: %w", err)
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("colbert: fsync index file: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("colbert: close temp file: %w", err)
	}
	if err := os.Rename(tmpPath, path); err != nil {
		return fmt.Errorf("colbert: atomic rename: %w", err)
	}
	cleanup = false

	if err := syncDir(dir); err != nil {
		return fmt.Errorf("colbert: fsync directory: %w", err)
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

// Open loads and cryptographically/CRC-verifies a .vcolb sidecar from path.
func Open(path string) (*Index, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer func() { _ = f.Close() }()
	var maxFileSize int64 = -1
	if fi, err := f.Stat(); err == nil {
		maxFileSize = fi.Size()
	}
	br := bufio.NewReaderSize(f, vcolbIOBufSize)
	return readFromWithMaxSize(br, maxFileSize)
}

// Verify checks header, payload structure, CRC32C, and SHA-256 integrity of a
// .vcolb sidecar fail-closed without retaining the index.
func Verify(path string) error {
	_, err := Open(path)
	return err
}

// WriteTo serializes idx in the canonical compact .vcolb format to w.
func (idx *Index) WriteTo(w io.Writer) (int64, error) {
	idx.mu.RLock()
	defer idx.mu.RUnlock()

	cw := &countingWriter{w: w}
	crcH := crc32.New(crc32cTable)
	shaH := sha256.New()
	hw := &hashedWriter{w: cw, crc: crcH, sha: shaH}

	var flags uint32
	if idx.cfg.AsymmetricQuery {
		flags |= vcolbFlagAsymmetricQuery
	}

	var hdr [vcolbHeaderSize]byte
	copy(hdr[0:8], vcolbHeaderMagic[:])
	binary.LittleEndian.PutUint32(hdr[8:12], vcolbFormatVersion)
	binary.LittleEndian.PutUint32(hdr[12:16], flags)
	binary.LittleEndian.PutUint32(hdr[16:20], uint32(idx.dim))
	hdr[20] = uint8(idx.quant)
	hdr[21] = 0
	binary.LittleEndian.PutUint16(hdr[22:24], 0)
	binary.LittleEndian.PutUint32(hdr[24:28], uint32(len(idx.docIDs)))
	binary.LittleEndian.PutUint32(hdr[28:32], uint32(idx.deletedCount))
	binary.LittleEndian.PutUint64(hdr[32:40], uint64(idx.totalTokens))
	binary.LittleEndian.PutUint64(hdr[40:48], 0)
	binary.LittleEndian.PutUint64(hdr[48:56], 0)
	hdrCRC := crc32.Checksum(hdr[0:56], crc32cTable)
	binary.LittleEndian.PutUint32(hdr[56:60], hdrCRC)
	binary.LittleEndian.PutUint32(hdr[60:64], 0)

	if _, err := hw.Write(hdr[:]); err != nil {
		return cw.n, err
	}
	if err := idx.writeBodyLocked(hw); err != nil {
		return cw.n, err
	}

	var footer [vcolbFooterSize]byte
	binary.LittleEndian.PutUint32(footer[0:4], crcH.Sum32())
	shaH.Sum(footer[4:4])
	copy(footer[36:44], vcolbFooterMagic[:])
	if _, err := cw.Write(footer[:]); err != nil {
		return cw.n, err
	}
	return cw.n, nil
}

func (idx *Index) writeBodyLocked(w io.Writer) error {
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

	numDocs := len(idx.docIDs)
	// Section 1: docIDs (numDocs * 8B).
	for i := 0; i < numDocs; i++ {
		if err := ensure(8); err != nil {
			return err
		}
		buf = binary.LittleEndian.AppendUint64(buf, idx.docIDs[i])
	}
	if err := flush(); err != nil {
		return err
	}

	// Section 2: tombstones (ceil(numDocs/64) * 8B).
	words := (numDocs + 63) / 64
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

	// Section 3: per-doc token counts (uvarint) to reconstruct docOffsets compactly.
	for i := 0; i < numDocs; i++ {
		if err := ensure(binary.MaxVarintLen32); err != nil {
			return err
		}
		cnt := idx.docOffsets[i+1] - idx.docOffsets[i]
		buf = binary.AppendUvarint(buf, uint64(cnt))
	}
	if err := flush(); err != nil {
		return err
	}

	// Section 4: unpadded compact token payload + minimal per-token metadata.
	nTok := int(idx.totalTokens)
	dim := idx.dim
	rawPlaneBytes := (dim + 7) / 8

	switch idx.quant {
	case QuantF32:
		stride := idx.f32Stride
		for t := 0; t < nTok; t++ {
			if err := ensure(dim * 4); err != nil {
				return err
			}
			row := idx.f32Tokens[t*stride : t*stride+dim]
			for _, v := range row {
				buf = binary.LittleEndian.AppendUint32(buf, math.Float32bits(v))
			}
		}
	case QuantSQ8:
		// Store ONLY (offset, scale) = 8 bytes + dim bytes of int8 codes per token;
		// SumR is deterministically recomputed on Open.
		stride := idx.sq8Stride
		for t := 0; t < nTok; t++ {
			if err := ensure(8); err != nil {
				return err
			}
			m := idx.sq8Meta[t]
			buf = binary.LittleEndian.AppendUint32(buf, math.Float32bits(m.Offset))
			buf = binary.LittleEndian.AppendUint32(buf, math.Float32bits(m.Scale))
		}
		if err := flush(); err != nil {
			return err
		}
		if stride == dim {
			if _, err := w.Write(idx.sq8Codes[:nTok*dim]); err != nil {
				return err
			}
		} else {
			for t := 0; t < nTok; t++ {
				if err := ensure(dim); err != nil {
					return err
				}
				buf = append(buf, idx.sq8Codes[t*stride:t*stride+dim]...)
			}
		}
	case Quant2Bit:
		// Store (offset, scale) = 8 bytes + 2*rawPlaneBytes per token;
		// SumCode is deterministically recomputed on Open via popcount.
		pb := idx.planeBytes
		tokBytes := 2 * pb
		for t := 0; t < nTok; t++ {
			if err := ensure(8); err != nil {
				return err
			}
			m := idx.q2Meta[t]
			buf = binary.LittleEndian.AppendUint32(buf, math.Float32bits(m.Offset))
			buf = binary.LittleEndian.AppendUint32(buf, math.Float32bits(m.Scale))
		}
		if err := flush(); err != nil {
			return err
		}
		if pb == rawPlaneBytes {
			if _, err := w.Write(idx.q2Planes[:nTok*tokBytes]); err != nil {
				return err
			}
		} else {
			for t := 0; t < nTok; t++ {
				if err := ensure(2 * rawPlaneBytes); err != nil {
					return err
				}
				off := t * tokBytes
				buf = append(buf, idx.q2Planes[off:off+rawPlaneBytes]...)
				buf = append(buf, idx.q2Planes[off+pb:off+pb+rawPlaneBytes]...)
			}
		}
	case QuantBinary:
		// Store scale (4B) + rawPlaneBytes per token.
		pb := idx.planeBytes
		for t := 0; t < nTok; t++ {
			if err := ensure(4); err != nil {
				return err
			}
			buf = binary.LittleEndian.AppendUint32(buf, math.Float32bits(idx.binScale[t]))
		}
		if err := flush(); err != nil {
			return err
		}
		if pb == rawPlaneBytes {
			if _, err := w.Write(idx.binPlanes[:nTok*pb]); err != nil {
				return err
			}
		} else {
			for t := 0; t < nTok; t++ {
				if err := ensure(rawPlaneBytes); err != nil {
					return err
				}
				off := t * pb
				buf = append(buf, idx.binPlanes[off:off+rawPlaneBytes]...)
			}
		}
	}
	return flush()
}

// ReadFrom decodes and verifies a .vcolb stream from r fail-closed.
func ReadFrom(r io.Reader) (*Index, error) {
	return readFromWithMaxSize(r, -1)
}

func readFromWithMaxSize(r io.Reader, maxFileSize int64) (*Index, error) {
	br, ok := r.(*bufio.Reader)
	if !ok {
		br = bufio.NewReaderSize(r, vcolbIOBufSize)
	}

	crcH := crc32.New(crc32cTable)
	shaH := sha256.New()
	hr := &hashedReader{r: br, crc: crcH, sha: shaH}

	var hdr [vcolbHeaderSize]byte
	if _, err := io.ReadFull(hr, hdr[:]); err != nil {
		return nil, fmt.Errorf("%w: truncated header: %v", ErrCorruptFile, err)
	}
	if !bytes.Equal(hdr[0:8], vcolbHeaderMagic[:]) {
		return nil, ErrBadMagic
	}
	if gotCRC := binary.LittleEndian.Uint32(hdr[56:60]); gotCRC != crc32.Checksum(hdr[0:56], crc32cTable) {
		return nil, fmt.Errorf("%w: header CRC32C mismatch", ErrChecksumMismatch)
	}
	if hdr[21] != 0 || binary.LittleEndian.Uint16(hdr[22:24]) != 0 ||
		binary.LittleEndian.Uint64(hdr[40:48]) != 0 ||
		binary.LittleEndian.Uint64(hdr[48:56]) != 0 ||
		binary.LittleEndian.Uint32(hdr[60:64]) != 0 {
		return nil, fmt.Errorf("%w: non-zero reserved header fields", ErrCorruptFile)
	}

	version := binary.LittleEndian.Uint32(hdr[8:12])
	if version != vcolbFormatVersion {
		return nil, fmt.Errorf("%w: got %d, want %d", ErrBadVersion, version, vcolbFormatVersion)
	}
	flags := binary.LittleEndian.Uint32(hdr[12:16])
	if flags&^vcolbKnownFlags != 0 {
		return nil, fmt.Errorf("%w: 0x%x", ErrUnsupportedFlags, flags)
	}

	dim := int(binary.LittleEndian.Uint32(hdr[16:20]))
	quant := Quantization(hdr[20])
	numDocs := binary.LittleEndian.Uint32(hdr[24:28])
	deletedCount := binary.LittleEndian.Uint32(hdr[28:32])
	totalTokens := binary.LittleEndian.Uint64(hdr[32:40])

	if dim <= 0 || dim > maxAllowedDim || !quant.Valid() {
		return nil, fmt.Errorf("%w: invalid header metadata", ErrCorruptFile)
	}
	if deletedCount > numDocs {
		return nil, fmt.Errorf("%w: deletedCount > numDocs", ErrCorruptFile)
	}
	maxInt := uint64(^uint(0) >> 1)
	if uint64(numDocs) > maxInt/8 || totalTokens > uint64(math.MaxUint32) || totalTokens*uint64(align16(dim))*4 > maxInt {
		return nil, fmt.Errorf("%w: header counts exceed addressable limit", ErrCorruptFile)
	}
	words := int((uint64(numDocs) + 63) / 64)
	if maxFileSize >= 0 {
		rawPlane := uint64((dim + 7) / 8)
		var minTokBytes uint64
		switch quant {
		case QuantF32:
			minTokBytes = uint64(dim) * 4
		case QuantSQ8:
			minTokBytes = 8 + uint64(dim)
		case Quant2Bit:
			minTokBytes = 8 + 2*rawPlane
		case QuantBinary:
			minTokBytes = 4 + rawPlane
		}
		// Header + docIDs + tombstones + at least 1 byte/doc uvarint + token payloads + footer.
		minBytes := uint64(vcolbHeaderSize) + uint64(vcolbFooterSize) + uint64(numDocs)*9 + uint64(words)*8
		if totalTokens > 0 && minTokBytes > 0 {
			if totalTokens > (math.MaxUint64-minBytes)/minTokBytes {
				return nil, fmt.Errorf("%w: header counts exceed file size", ErrCorruptFile)
			}
			minBytes += totalTokens * minTokBytes
		}
		if minBytes > uint64(maxFileSize) {
			return nil, fmt.Errorf("%w: header counts exceed file size %d", ErrCorruptFile, maxFileSize)
		}
	}

	idx, err := New(Config{
		Dim:             dim,
		Quantization:    quant,
		AsymmetricQuery: (flags & vcolbFlagAsymmetricQuery) != 0,
	})
	if err != nil {
		return nil, err
	}

	// Section 1: docIDs.
	idx.docIDs = make([]uint64, numDocs)
	var b8 [8]byte
	for i := uint32(0); i < numDocs; i++ {
		if _, err := io.ReadFull(hr, b8[:]); err != nil {
			return nil, fmt.Errorf("%w: truncated docIDs: %v", ErrCorruptFile, err)
		}
		idx.docIDs[i] = binary.LittleEndian.Uint64(b8[:])
	}

	// Section 2: tombstones.
	idx.deleted = make([]uint64, words)
	var actualDeleted uint32
	for i := 0; i < words; i++ {
		if _, err := io.ReadFull(hr, b8[:]); err != nil {
			return nil, fmt.Errorf("%w: truncated tombstones: %v", ErrCorruptFile, err)
		}
		w := binary.LittleEndian.Uint64(b8[:])
		if i == words-1 && numDocs%64 != 0 {
			validMask := (uint64(1) << (numDocs % 64)) - 1
			if w&^validMask != 0 {
				return nil, fmt.Errorf("%w: out-of-range tombstone bits set", ErrCorruptFile)
			}
		}
		idx.deleted[i] = w
		actualDeleted += uint32(bits.OnesCount64(w))
	}
	if actualDeleted != deletedCount {
		return nil, fmt.Errorf("%w: tombstone count %d != header %d", ErrCorruptFile, actualDeleted, deletedCount)
	}
	idx.deletedCount = int(deletedCount)

	idx.docIDToInternal.init(int(numDocs - deletedCount))
	for i := uint32(0); i < numDocs; i++ {
		if (idx.deleted[i>>6] & (uint64(1) << (i & 63))) == 0 {
			if _, dup := idx.docIDToInternal.set(idx.docIDs[i], i); dup {
				return nil, fmt.Errorf("%w: duplicate live docID %d", ErrCorruptFile, idx.docIDs[i])
			}
		}
	}

	// Section 3: per-doc token counts -> docOffsets.
	idx.docOffsets = make([]uint32, int(numDocs)+1)
	var running uint64
	for i := 0; i < int(numDocs); i++ {
		cnt, err := binary.ReadUvarint(hr)
		if err != nil {
			return nil, fmt.Errorf("%w: truncated doc token count: %v", ErrCorruptFile, err)
		}
		if cnt > totalTokens-running {
			return nil, fmt.Errorf("%w: doc token offsets exceed totalTokens", ErrCorruptFile)
		}
		running += cnt
		idx.docOffsets[i+1] = uint32(running)
	}
	if running != totalTokens {
		return nil, fmt.Errorf("%w: doc token total %d != header %d", ErrCorruptFile, running, totalTokens)
	}
	idx.totalTokens = int64(totalTokens)

	// Section 4: token payload & metadata.
	nTok := int(totalTokens)
	rawPlaneBytes := (dim + 7) / 8
	var b4 [4]byte

	switch quant {
	case QuantF32:
		stride := idx.f32Stride
		idx.f32Tokens = make([]float32, nTok*stride)
		for t := 0; t < nTok; t++ {
			base := t * stride
			for k := 0; k < dim; k++ {
				if _, err := io.ReadFull(hr, b4[:]); err != nil {
					return nil, fmt.Errorf("%w: truncated f32 tokens: %v", ErrCorruptFile, err)
				}
				v := math.Float32frombits(binary.LittleEndian.Uint32(b4[:]))
				if !isFiniteF32(v) {
					return nil, fmt.Errorf("%w: non-finite token value", ErrCorruptFile)
				}
				idx.f32Tokens[base+k] = v
			}
		}
	case QuantSQ8:
		stride := idx.sq8Stride
		idx.sq8Meta = make([]SQ8Meta, nTok)
		idx.sq8Codes = make([]byte, nTok*stride)
		for t := 0; t < nTok; t++ {
			if _, err := io.ReadFull(hr, b8[:]); err != nil {
				return nil, fmt.Errorf("%w: truncated sq8 meta: %v", ErrCorruptFile, err)
			}
			off := math.Float32frombits(binary.LittleEndian.Uint32(b8[0:4]))
			sc := math.Float32frombits(binary.LittleEndian.Uint32(b8[4:8]))
			if !isFiniteF32(off) || !isFiniteF32(sc) || sc < 0 {
				return nil, fmt.Errorf("%w: invalid sq8 meta", ErrCorruptFile)
			}
			idx.sq8Meta[t] = SQ8Meta{Offset: off, Scale: sc}
		}
		if stride == dim {
			if _, err := io.ReadFull(hr, idx.sq8Codes); err != nil {
				return nil, fmt.Errorf("%w: truncated sq8 codes: %v", ErrCorruptFile, err)
			}
		} else {
			for t := 0; t < nTok; t++ {
				if _, err := io.ReadFull(hr, idx.sq8Codes[t*stride:t*stride+dim]); err != nil {
					return nil, fmt.Errorf("%w: truncated sq8 codes: %v", ErrCorruptFile, err)
				}
			}
		}
		// Recompute exact SumR and validate signed byte range [-127, 127].
		for t := 0; t < nTok; t++ {
			row := idx.sq8Codes[t*stride : t*stride+dim]
			var sumQ int64
			for _, b := range row {
				q := int8(b)
				if q == -128 {
					return nil, fmt.Errorf("%w: out-of-range sq8 code -128", ErrCorruptFile)
				}
				sumQ += int64(q)
			}
			sumR := float32(float64(idx.sq8Meta[t].Scale) * float64(sumQ))
			if !isFiniteF32(sumR) {
				return nil, fmt.Errorf("%w: non-finite sq8 sumR", ErrCorruptFile)
			}
			idx.sq8Meta[t].SumR = sumR
		}
	case Quant2Bit:
		pb := idx.planeBytes
		tokBytes := 2 * pb
		idx.q2Meta = make([]Q2Meta, nTok)
		idx.q2Planes = make([]byte, nTok*tokBytes)
		for t := 0; t < nTok; t++ {
			if _, err := io.ReadFull(hr, b8[:]); err != nil {
				return nil, fmt.Errorf("%w: truncated 2bit meta: %v", ErrCorruptFile, err)
			}
			off := math.Float32frombits(binary.LittleEndian.Uint32(b8[0:4]))
			sc := math.Float32frombits(binary.LittleEndian.Uint32(b8[4:8]))
			if !isFiniteF32(off) || !isFiniteF32(sc) || sc < 0 {
				return nil, fmt.Errorf("%w: invalid 2bit meta", ErrCorruptFile)
			}
			idx.q2Meta[t] = Q2Meta{Offset: off, Scale: sc}
		}
		if pb == rawPlaneBytes {
			if _, err := io.ReadFull(hr, idx.q2Planes); err != nil {
				return nil, fmt.Errorf("%w: truncated 2bit planes: %v", ErrCorruptFile, err)
			}
		} else {
			for t := 0; t < nTok; t++ {
				off := t * tokBytes
				if _, err := io.ReadFull(hr, idx.q2Planes[off:off+rawPlaneBytes]); err != nil {
					return nil, fmt.Errorf("%w: truncated 2bit hi plane: %v", ErrCorruptFile, err)
				}
				if _, err := io.ReadFull(hr, idx.q2Planes[off+pb:off+pb+rawPlaneBytes]); err != nil {
					return nil, fmt.Errorf("%w: truncated 2bit lo plane: %v", ErrCorruptFile, err)
				}
			}
		}
		// Validate trailing bits are zero and recompute exact SumCode via popcount.
		tailMask := byte(0)
		if rem := dim & 7; rem != 0 {
			tailMask = ^((byte(1) << uint(rem)) - 1)
		}
		for t := 0; t < nTok; t++ {
			off := t * tokBytes
			hi := idx.q2Planes[off : off+rawPlaneBytes]
			lo := idx.q2Planes[off+pb : off+pb+rawPlaneBytes]
			if tailMask != 0 && ((hi[rawPlaneBytes-1]&tailMask) != 0 || (lo[rawPlaneBytes-1]&tailMask) != 0) {
				return nil, fmt.Errorf("%w: non-zero padding bits in 2bit plane", ErrCorruptFile)
			}
			var hiPop, loPop int
			for i := 0; i < rawPlaneBytes; i++ {
				hiPop += bits.OnesCount8(hi[i])
				loPop += bits.OnesCount8(lo[i])
			}
			idx.q2Meta[t].SumCode = float32(2*hiPop + loPop)
		}
	case QuantBinary:
		pb := idx.planeBytes
		idx.binScale = make([]float32, nTok)
		idx.binPlanes = make([]byte, nTok*pb)
		for t := 0; t < nTok; t++ {
			if _, err := io.ReadFull(hr, b4[:]); err != nil {
				return nil, fmt.Errorf("%w: truncated binary scales: %v", ErrCorruptFile, err)
			}
			sc := math.Float32frombits(binary.LittleEndian.Uint32(b4[:]))
			if !isFiniteF32(sc) || sc < 0 {
				return nil, fmt.Errorf("%w: invalid binary scale", ErrCorruptFile)
			}
			idx.binScale[t] = sc
		}
		if pb == rawPlaneBytes {
			if _, err := io.ReadFull(hr, idx.binPlanes); err != nil {
				return nil, fmt.Errorf("%w: truncated binary planes: %v", ErrCorruptFile, err)
			}
		} else {
			for t := 0; t < nTok; t++ {
				off := t * pb
				if _, err := io.ReadFull(hr, idx.binPlanes[off:off+rawPlaneBytes]); err != nil {
					return nil, fmt.Errorf("%w: truncated binary planes: %v", ErrCorruptFile, err)
				}
			}
		}
		if rem := dim & 7; rem != 0 {
			tailMask := ^((byte(1) << uint(rem)) - 1)
			for t := 0; t < nTok; t++ {
				if (idx.binPlanes[t*pb+rawPlaneBytes-1] & tailMask) != 0 {
					return nil, fmt.Errorf("%w: non-zero padding bits in binary plane", ErrCorruptFile)
				}
			}
		}
	}

	// Verify footer (CRC32C + SHA-256 + footer magic + no trailing bytes).
	wantCRC := crcH.Sum32()
	var wantSHA [32]byte
	shaH.Sum(wantSHA[:0])

	var footer [vcolbFooterSize]byte
	if _, err := io.ReadFull(br, footer[:]); err != nil {
		return nil, fmt.Errorf("%w: truncated footer: %v", ErrCorruptFile, err)
	}
	if !bytes.Equal(footer[36:44], vcolbFooterMagic[:]) {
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
