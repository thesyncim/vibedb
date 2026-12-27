package hnsw

import (
	"crypto/sha256"
	"encoding/binary"
	"hash/crc32"
	"io"
	"math"

	"github.com/thesyncim/vibedb/internal/crc32c"
	"github.com/thesyncim/vibedb/internal/idxutil/indexfile"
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
	format := indexfile.Format{Name: "hnsw", TempPattern: ".vhnsw-*.tmp", BufferSize: ioBufSize}
	return format.Save(path, func(w io.Writer) (int64, error) {
		return idx.WriteToWithOptions(w, opts)
	})
}

// WriteTo serializes the index in raw .vhnsw format to w.
func (idx *Index) WriteTo(w io.Writer) (int64, error) {
	return idx.WriteToWithOptions(w, SaveOptions{})
}

// WriteToWithOptions serializes the index to w using opts.
func (idx *Index) WriteToWithOptions(w io.Writer, opts SaveOptions) (int64, error) {
	idx.mu.RLock()
	defer idx.mu.RUnlock()

	crcH := crc32.New(crc32cTable)
	shaH := sha256.New()
	hw := &indexfile.HashedWriter{
		CountingWriter: indexfile.CountingWriter{W: w},
		CRC:            crcH,
		SHA:            shaH,
	}
	cw := &hw.CountingWriter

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
		return cw.N, err
	}

	var bodyWriter io.Writer = hw
	var lz4W *lz4ChunkWriter
	if opts.CompressLZ4 {
		lz4W = newLZ4ChunkWriter(hw)
		bodyWriter = lz4W
	}

	if err := idx.writeBodyLocked(bodyWriter); err != nil {
		return cw.N, err
	}
	if lz4W != nil {
		if err := lz4W.Close(); err != nil {
			return cw.N, err
		}
	}

	var footer [fileFooterSize]byte
	binary.LittleEndian.PutUint32(footer[0:4], crcH.Sum32())
	shaH.Sum(footer[4:4])
	copy(footer[36:44], fileFooterMagic[:])

	if _, err := cw.Write(footer[:]); err != nil {
		return cw.N, err
	}
	return cw.N, nil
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
