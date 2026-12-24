package paxblock

import (
	"encoding/binary"
	"io"
	"math"

	"github.com/thesyncim/vibedb/internal/crc32c"
)

// WriteRawSealedBlock copies the sealed immutable PAX1 byte image verbatim into
// dst[:0] with zero decompression and zero re-encoding (0 B/op, 0 allocs/op
// when cap(dst) >= len(sealed)).
func (b *Block) WriteRawSealedBlock(dst []byte) ([]byte, error) {
	if !b.sealed || len(b.sealedRaw) == 0 {
		return dst[:0], ErrInvalidSchema
	}
	n := len(b.sealedRaw)
	if cap(dst) < n {
		dst = make([]byte, n)
	} else {
		dst = dst[:n]
	}
	copy(dst, b.sealedRaw)
	return dst, nil
}

// WriteRawSealedTo streams the sealed PAX1 bytes verbatim to w with zero
// decompression and zero re-encoding.
func (b *Block) WriteRawSealedTo(w io.Writer) (int64, error) {
	if w == nil || !b.sealed || len(b.sealedRaw) == 0 {
		return 0, ErrInvalidSchema
	}
	n, err := w.Write(b.sealedRaw)
	return int64(n), err
}

// VerifyRawSealedBlock strictly validates a PAX1 frame's magic, version, flags,
// dual Castagnoli CRC32C checksums, exact length, column directory, zone-map
// invariants, and section bounds with 0 B/op, 0 allocs/op.
func VerifyRawSealedBlock(src []byte) error {
	_, err := parsePAXHeaderAndBounds(src)
	return err
}

type paxParsedHeader struct {
	flags    uint8
	nCols    int
	rows     int
	pkCol    int
	uctStart int
	uctLen   int
	bffStart int
	bffLen   int
	pstStart int
	pstLen   int
}

func parsePAXHeaderAndBounds(src []byte) (paxParsedHeader, error) {
	var h paxParsedHeader
	if len(src) < paxHeaderLen+paxTrailerLen {
		return h, ErrCorrupt
	}
	if string(src[0:4]) != paxMagic || src[4] != paxVersion {
		return h, ErrCorrupt
	}
	flags := src[5]
	if flags&^paxKnownFlags != 0 {
		return h, ErrCorrupt
	}
	if crc32c.Checksum(src[0:28]) != binary.LittleEndian.Uint32(src[28:32]) {
		return h, ErrCorrupt
	}
	nCols := int(binary.LittleEndian.Uint16(src[6:8]))
	rowsU := binary.LittleEndian.Uint32(src[8:12])
	pkCol := int(int32(binary.LittleEndian.Uint32(src[12:16])))
	uctLenU := uint64(binary.LittleEndian.Uint32(src[16:20]))
	bffLenU := uint64(binary.LittleEndian.Uint32(src[20:24]))
	pstLenU := uint64(binary.LittleEndian.Uint32(src[24:28]))

	if nCols <= 0 || nCols > MaxCols || rowsU > MaxRows {
		return h, ErrCorrupt
	}
	if pkCol < -1 || pkCol >= nCols {
		return h, ErrCorrupt
	}
	if (flags&paxFlagPKFilter != 0) != (bffLenU > 0) {
		return h, ErrCorrupt
	}
	if (flags&paxFlagPostings != 0) != (pstLenU > 0) {
		return h, ErrCorrupt
	}

	metaBytes := uint64(nCols) * paxColMetaLen
	wantTotal := uint64(paxHeaderLen) + metaBytes + uctLenU + bffLenU + pstLenU + uint64(paxTrailerLen)
	if wantTotal != uint64(len(src)) {
		return h, ErrCorrupt
	}
	bodyEnd := int(wantTotal) - paxTrailerLen
	if crc32c.Checksum(src[paxHeaderLen:bodyEnd]) != binary.LittleEndian.Uint32(src[bodyEnd:]) {
		return h, ErrCorrupt
	}

	// Validate per-column schema and zone-map invariants.
	pos := paxHeaderLen
	for c := range nCols {
		kind := ColKind(src[pos])
		nullable := src[pos+1]
		zf := src[pos+2]
		rsv := src[pos+3]
		if !kind.valid() || nullable > 1 || zf&^zmKnownFlags != 0 || rsv != 0 {
			return h, ErrCorrupt
		}
		if c == pkCol && kind != ColInt64 {
			return h, ErrCorrupt
		}
		if zf&zmFlagValid != 0 {
			if zf&zmFlagAllNull != 0 {
				return h, ErrCorrupt
			}
			if kind == ColFloat64 {
				lo := math.Float64frombits(binary.LittleEndian.Uint64(src[pos+4 : pos+12]))
				hi := math.Float64frombits(binary.LittleEndian.Uint64(src[pos+12 : pos+20]))
				if math.IsNaN(lo) || math.IsNaN(hi) || lo > hi {
					return h, ErrCorrupt
				}
			} else {
				lo := int64(binary.LittleEndian.Uint64(src[pos+4 : pos+12]))
				hi := int64(binary.LittleEndian.Uint64(src[pos+12 : pos+20]))
				if lo > hi {
					return h, ErrCorrupt
				}
			}
		}
		pos += paxColMetaLen
	}

	uctStart := pos
	bffStart := uctStart + int(uctLenU)
	pstStart := bffStart + int(bffLenU)
	if pstLenU > 0 {
		pst := src[pstStart : pstStart+int(pstLenU)]
		pCnt := int(pst[0])
		pPos := 1
		for range pCnt {
			if pPos+3 > len(pst) {
				return h, ErrCorrupt
			}
			pc := int(pst[pPos])
			cnt := int(binary.LittleEndian.Uint16(pst[pPos+1 : pPos+3]))
			pPos += 3
			if pc >= nCols || ColKind(src[paxHeaderLen+pc*paxColMetaLen]) != ColBool {
				return h, ErrCorrupt
			}
			if pPos+cnt*2 > len(pst) {
				return h, ErrCorrupt
			}
			for j := range cnt {
				rv := binary.LittleEndian.Uint16(pst[pPos+j*2 : pPos+j*2+2])
				if uint32(rv) >= rowsU {
					return h, ErrCorrupt
				}
			}
			pPos += cnt * 2
		}
		if pPos != len(pst) {
			return h, ErrCorrupt
		}
	}

	return paxParsedHeader{
		flags:    flags,
		nCols:    nCols,
		rows:     int(rowsU),
		pkCol:    pkCol,
		uctStart: uctStart,
		uctLen:   int(uctLenU),
		bffStart: bffStart,
		bffLen:   int(bffLenU),
		pstStart: pstStart,
		pstLen:   int(pstLenU),
	}, nil
}

// LoadRawSealedBlock validates src fail-closed (dual Castagnoli CRC32C, bounds,
// zone maps, postings, and BinaryFuse8 header/checksum) and loads the sealed
// bytes verbatim into dst with zero decompression and zero re-encoding.
// Warm calls reusing dst allocate 0 B/op, 0 allocs/op.
func LoadRawSealedBlock(src []byte, dst *Block) error {
	if dst == nil {
		return ErrCorrupt
	}
	h, err := parsePAXHeaderAndBounds(src)
	if err != nil {
		return err
	}

	// Verify BinaryFuse8 before mutating dst.
	if h.bffLen > 0 {
		if err := dst.pkFilter.UnmarshalInto(src[h.bffStart : h.bffStart+h.bffLen]); err != nil {
			return err
		}
		dst.hasPKFilter = true
	} else {
		dst.hasPKFilter = false
	}

	// Copy raw sealed bytes verbatim (zero decompress / zero re-encode).
	if cap(dst.sealedRaw) < len(src) {
		dst.sealedRaw = make([]byte, len(src))
	} else {
		dst.sealedRaw = dst.sealedRaw[:len(src)]
	}
	copy(dst.sealedRaw, src)

	if cap(dst.schema) < h.nCols {
		dst.schema = make([]ColSchema, h.nCols)
	} else {
		dst.schema = dst.schema[:h.nCols]
	}
	pos := paxHeaderLen
	for c := range h.nCols {
		kind := ColKind(dst.sealedRaw[pos])
		nullable := dst.sealedRaw[pos+1] == 1
		zf := dst.sealedRaw[pos+2]
		dst.schema[c] = ColSchema{Kind: kind, Nullable: nullable}
		zm := ZoneMap{
			Valid:   zf&zmFlagValid != 0,
			HasNull: zf&zmFlagHasNull != 0,
			AllNull: zf&zmFlagAllNull != 0,
		}
		if kind == ColFloat64 {
			zm.MinF64 = math.Float64frombits(binary.LittleEndian.Uint64(dst.sealedRaw[pos+4 : pos+12]))
			zm.MaxF64 = math.Float64frombits(binary.LittleEndian.Uint64(dst.sealedRaw[pos+12 : pos+20]))
		} else {
			zm.MinI64 = int64(binary.LittleEndian.Uint64(dst.sealedRaw[pos+4 : pos+12]))
			zm.MaxI64 = int64(binary.LittleEndian.Uint64(dst.sealedRaw[pos+12 : pos+20]))
		}
		dst.zones[c] = zm
		pos += paxColMetaLen
	}

	dst.rows = h.rows
	dst.maxRows = max(dst.maxRows, h.rows)
	dst.pkCol = h.pkCol
	dst.sealed = true
	dst.uctSlice = dst.sealedRaw[h.uctStart : h.uctStart+h.uctLen]
	dst.postSlice = dst.sealedRaw[h.pstStart : h.pstStart+h.pstLen]
	dst.nullByteLens = (h.rows + 7) >> 3
	dst.parsePostingsView(dst.postSlice)
	return nil
}
