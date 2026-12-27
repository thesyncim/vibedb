package hnsw

import (
	"bufio"
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"hash"
	"hash/crc32"
	"io"
	"math"
	"math/bits"
	"os"

	"github.com/thesyncim/vibedb/internal/idxutil"
)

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
	var idToNode idxutil.IDMap
	idToNode.Init(liveCount)
	for u := 0; u < nodeCount; u++ {
		if (deleted[u>>6] & (uint64(1) << (u & 63))) != 0 {
			continue
		}
		did := docIDs[u]
		if _, dup := idToNode.Set(did, uint32(u)); dup {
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
		searchGraph: searchGraph{
			cfg:   cfg,
			dim:   dim,
			maxM:  maxMVal,
			maxM0: maxM0Val,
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
			deleted:        deleted,
			deletedCount:   deletedCount,
		},
		mL:       1.0 / math.Log(float64(maxMVal)),
		docIDs:   docIDs,
		idToNode: idToNode,
		rngState: seedState,
		ins:      newInsertScratch(dim, cfg.Quantization, nodeCount),
	}, nil
}

// --- Streaming hashing helpers ---------------------------------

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
