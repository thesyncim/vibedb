package paxblock

import (
	"encoding/binary"
	"math"
	"slices"

	"github.com/thesyncim/vibedb/internal/codec"
	"github.com/thesyncim/vibedb/internal/crc32c"
	"github.com/thesyncim/vibedb/internal/index"
)

const (
	paxMagic      = "PAX1"
	paxVersion    = uint8(1)
	paxHeaderLen  = 32
	paxColMetaLen = 20 // kind:1, nullable:1, zmFlags:1, rsv:1, min:8, max:8
	paxTrailerLen = 4

	paxFlagPKFilter uint8 = 1 << 0
	paxFlagPostings uint8 = 1 << 1
	paxKnownFlags         = paxFlagPKFilter | paxFlagPostings

	zmFlagValid   uint8 = 1 << 0
	zmFlagHasNull uint8 = 1 << 1
	zmFlagAllNull uint8 = 1 << 2
	zmKnownFlags        = zmFlagValid | zmFlagHasNull | zmFlagAllNull
)

// SealStats reports compression ratio and section sizes produced by Seal.
type SealStats struct {
	RawBytes      int
	SealedBytes   int
	UCTBytes      int
	PKFilterBytes int
	PostingsBytes int
	Backend       codec.UnifiedBackend
}

// Ratio returns RawBytes / SealedBytes (0 if SealedBytes == 0).
func (st SealStats) Ratio() float64 {
	if st.SealedBytes <= 0 {
		return 0
	}
	return float64(st.RawBytes) / float64(st.SealedBytes)
}

// SealScratch owns reusable buffers for synchronous zero-goroutine sealing and
// fail-closed loading of raw PAX1 frames.
type SealScratch struct {
	uctScratch codec.UnifiedTableScratch
	uctCols    []codec.UnifiedColumn
	uctBuf     []byte
	boolInts   [][]int64
	strSlices  [][][]byte
	nullBufs   [][]byte
	pkKeys     []uint64
	bffScratch index.BinaryFuseScratch
	bffBuf     []byte
	postBuf    []byte
	postRows   []uint16
}

// Seal synchronously converts hot mutable block b into an immutable PAX1 frame
// wrapping a UCT1-compressed columnar body (internal/codec), per-column min/max
// zone maps, an optional BinaryFuse8 PK membership filter (internal/index),
// optional boolean mini posting lists, and dual Castagnoli CRC32C checksums
// (internal/crc32c). Zero background goroutines are spawned.
func (b *Block) Seal(sc *SealScratch) ([]byte, SealStats, error) {
	if b.sealed {
		return b.sealedRaw, SealStats{SealedBytes: len(b.sealedRaw)}, nil
	}
	if sc == nil {
		sc = &SealScratch{}
	}
	nCols := len(b.schema)
	rows := b.rows
	rawBytes := b.HotRawBytes()

	// Recompute exact zone maps across all live rows before sealing.
	b.recomputeZones()

	// Build UnifiedColumns for UCT1 MDL racing.
	if cap(sc.uctCols) < nCols {
		sc.uctCols = make([]codec.UnifiedColumn, nCols)
		sc.boolInts = make([][]int64, nCols)
		sc.strSlices = make([][][]byte, nCols)
		sc.nullBufs = make([][]byte, nCols)
	} else {
		sc.uctCols = sc.uctCols[:nCols]
	}

	var hasPostings bool
	sc.postBuf = sc.postBuf[:0]
	var postingColCount uint8
	for c, cs := range b.schema {
		var nullBytes []byte
		if b.zones[c].HasNull {
			sc.nullBufs[c] = encodeNullBytes(sc.nullBufs[c], b.nulls[c], rows)
			nullBytes = sc.nullBufs[c]
		}
		switch cs.Kind {
		case ColInt64:
			sc.uctCols[c] = codec.UnifiedColumn{
				Kind:  codec.UnifiedInt64,
				Ints:  b.ints[c][:rows],
				Nulls: nullBytes,
			}
		case ColFloat64:
			sc.uctCols[c] = codec.UnifiedColumn{
				Kind:   codec.UnifiedFloat64,
				Floats: b.floats[c][:rows],
				Nulls:  nullBytes,
			}
		case ColBool:
			bi := sc.boolInts[c]
			if cap(bi) < rows {
				bi = make([]int64, rows)
			} else {
				bi = bi[:rows]
			}
			sc.postRows = sc.postRows[:0]
			for r := range rows {
				if !b.isNullHot(c, r) && b.bools[c][r] {
					bi[r] = 1
					sc.postRows = append(sc.postRows, uint16(r))
				} else {
					bi[r] = 0
				}
			}
			sc.boolInts[c] = bi
			sc.uctCols[c] = codec.UnifiedColumn{
				Kind:  codec.UnifiedInt64,
				Ints:  bi,
				Nulls: nullBytes,
			}
			// Store compact mini posting list for true values of bool column.
			hasPostings = true
			postingColCount++
			sc.postBuf = append(sc.postBuf, byte(c))
			sc.postBuf = binary.LittleEndian.AppendUint16(sc.postBuf, uint16(len(sc.postRows)))
			for _, rv := range sc.postRows {
				sc.postBuf = binary.LittleEndian.AppendUint16(sc.postBuf, rv)
			}
		case ColBytes:
			ss := sc.strSlices[c]
			if cap(ss) < rows {
				ss = make([][]byte, rows)
			} else {
				ss = ss[:rows]
			}
			bc := &b.bytes[c]
			for r := range rows {
				if b.isNullHot(c, r) {
					ss[r] = nil
				} else {
					ss[r] = bc.bytesAt(bc.codes[r])
				}
			}
			sc.strSlices[c] = ss
			sc.uctCols[c] = codec.UnifiedColumn{
				Kind:  codec.UnifiedBytes,
				Bytes: ss,
				Nulls: nullBytes,
			}
		}
	}

	var postSection []byte
	if hasPostings {
		postSection = make([]byte, 1+len(sc.postBuf))
		postSection[0] = postingColCount
		copy(postSection[1:], sc.postBuf)
	}

	uctFrame, uctSt, err := codec.EncodeUnifiedTableInto(sc.uctBuf[:0], sc.uctCols, &sc.uctScratch)
	if err != nil {
		return nil, SealStats{}, err
	}
	sc.uctBuf = uctFrame

	// Build BinaryFuse8 PK membership filter when pkCol is configured and rows > 0.
	var flags uint8
	var bffBytes []byte
	b.hasPKFilter = false
	if b.pkCol >= 0 && rows > 0 {
		sc.pkKeys = sc.pkKeys[:0]
		for r := range rows {
			if !b.isNullHot(b.pkCol, r) {
				sc.pkKeys = append(sc.pkKeys, uint64(b.ints[b.pkCol][r]))
			}
		}
		if len(sc.pkKeys) > 0 {
			if err := b.pkFilter.BuildInto(sc.pkKeys, &sc.bffScratch); err != nil {
				return nil, SealStats{}, err
			}
			bffBytes, err = b.pkFilter.MarshalInto(sc.bffBuf[:0])
			if err != nil {
				return nil, SealStats{}, err
			}
			sc.bffBuf = bffBytes
			flags |= paxFlagPKFilter
			b.hasPKFilter = true
		}
	}
	if len(postSection) > 0 {
		flags |= paxFlagPostings
	}

	metaBytes := nCols * paxColMetaLen
	total := paxHeaderLen + metaBytes + len(uctFrame) + len(bffBytes) + len(postSection) + paxTrailerLen
	b.sealedRaw = slices.Grow(b.sealedRaw[:0], total)[:total]
	buf := b.sealedRaw

	copy(buf[0:4], paxMagic)
	buf[4] = paxVersion
	buf[5] = flags
	binary.LittleEndian.PutUint16(buf[6:8], uint16(nCols))
	binary.LittleEndian.PutUint32(buf[8:12], uint32(rows))
	binary.LittleEndian.PutUint32(buf[12:16], uint32(int32(b.pkCol)))
	binary.LittleEndian.PutUint32(buf[16:20], uint32(len(uctFrame)))
	binary.LittleEndian.PutUint32(buf[20:24], uint32(len(bffBytes)))
	binary.LittleEndian.PutUint32(buf[24:28], uint32(len(postSection)))
	binary.LittleEndian.PutUint32(buf[28:32], crc32c.Checksum(buf[0:28]))

	pos := paxHeaderLen
	for c, cs := range b.schema {
		zm := b.zones[c]
		var zf uint8
		if zm.Valid {
			zf |= zmFlagValid
		}
		if zm.HasNull {
			zf |= zmFlagHasNull
		}
		if zm.AllNull {
			zf |= zmFlagAllNull
		}
		buf[pos] = byte(cs.Kind)
		if cs.Nullable {
			buf[pos+1] = 1
		} else {
			buf[pos+1] = 0
		}
		buf[pos+2] = zf
		buf[pos+3] = 0
		if cs.Kind == ColFloat64 {
			binary.LittleEndian.PutUint64(buf[pos+4:pos+12], math.Float64bits(zm.MinF64))
			binary.LittleEndian.PutUint64(buf[pos+12:pos+20], math.Float64bits(zm.MaxF64))
		} else {
			binary.LittleEndian.PutUint64(buf[pos+4:pos+12], uint64(zm.MinI64))
			binary.LittleEndian.PutUint64(buf[pos+12:pos+20], uint64(zm.MaxI64))
		}
		pos += paxColMetaLen
	}
	uctStart := pos
	copy(buf[pos:], uctFrame)
	pos += len(uctFrame)
	copy(buf[pos:], bffBytes)
	pos += len(bffBytes)
	postStart := pos
	copy(buf[pos:], postSection)
	pos += len(postSection)
	binary.LittleEndian.PutUint32(buf[pos:pos+4], crc32c.Checksum(buf[paxHeaderLen:pos]))

	b.uctSlice = buf[uctStart : uctStart+len(uctFrame)]
	b.postSlice = buf[postStart : postStart+len(postSection)]
	b.parsePostingsView(b.postSlice)
	b.sealed = true
	b.nullByteLens = (rows + 7) >> 3

	return b.sealedRaw, SealStats{
		RawBytes:      rawBytes,
		SealedBytes:   len(buf),
		UCTBytes:      len(uctFrame),
		PKFilterBytes: len(bffBytes),
		PostingsBytes: len(postSection),
		Backend:       uctSt.Backend,
	}, nil
}

func (b *Block) recomputeZones() {
	rows := b.rows
	for c, cs := range b.schema {
		zm := ZoneMap{AllNull: true}
		for r := range rows {
			if b.isNullHot(c, r) {
				zm.HasNull = true
				continue
			}
			zm.AllNull = false
			switch cs.Kind {
			case ColInt64:
				v := b.ints[c][r]
				if !zm.Valid {
					zm.MinI64, zm.MaxI64, zm.Valid = v, v, true
				} else {
					if v < zm.MinI64 {
						zm.MinI64 = v
					}
					if v > zm.MaxI64 {
						zm.MaxI64 = v
					}
				}
			case ColFloat64:
				v := b.floats[c][r]
				if !math.IsNaN(v) {
					if !zm.Valid {
						zm.MinF64, zm.MaxF64, zm.Valid = v, v, true
					} else {
						if v < zm.MinF64 {
							zm.MinF64 = v
						}
						if v > zm.MaxF64 {
							zm.MaxF64 = v
						}
					}
				}
			case ColBool:
				v := int64(0)
				if b.bools[c][r] {
					v = 1
				}
				if !zm.Valid {
					zm.MinI64, zm.MaxI64, zm.Valid = v, v, true
				} else {
					if v < zm.MinI64 {
						zm.MinI64 = v
					}
					if v > zm.MaxI64 {
						zm.MaxI64 = v
					}
				}
			}
		}
		b.zones[c] = zm
	}
}

func (b *Block) parsePostingsView(src []byte) {
	b.hasPostings = false
	b.postingCols = b.postingCols[:0]
	b.postingOffs = b.postingOffs[:0]
	b.postingRows = b.postingRows[:0]
	if len(src) == 0 {
		return
	}
	n := int(src[0])
	pos := 1
	b.postingOffs = append(b.postingOffs, 0)
	for range n {
		if pos+3 > len(src) {
			return
		}
		col := src[pos]
		cnt := int(binary.LittleEndian.Uint16(src[pos+1 : pos+3]))
		pos += 3
		if pos+cnt*2 > len(src) {
			return
		}
		b.postingCols = append(b.postingCols, col)
		for range cnt {
			rv := binary.LittleEndian.Uint16(src[pos : pos+2])
			pos += 2
			b.postingRows = append(b.postingRows, rv)
		}
		b.postingOffs = append(b.postingOffs, uint32(len(b.postingRows)))
	}
	b.hasPostings = true
}
