package pgwirecluster

import (
	"encoding/binary"
	"github.com/thesyncim/vibedb/pgwire"
	"math/bits"

	"github.com/thesyncim/vibedb/internal/colwire"
	"github.com/thesyncim/vibedb/internal/storeio"
)

// CSBA wraps a standard CSB2 frame with column types and optional per-column
// NULL bitmaps so adaptive shard->gateway streams can mix zero-transcode CWPT
// frames and compact CSB2 frames on the same wire stream. Layout (LE):
//
//	magic("CSBA", 4B) | version(u8=1) | flags(u8) | cols(u16) |
//	rows(u32) | body_len(u32) | crc32c(u32)
//	body = colTypes[cols] | [nullColMask[(cols+7)/8] | nullRows...] | csb2Frame
const (
	csbaMagic0    = 'C'
	csbaMagic1    = 'S'
	csbaMagic2    = 'B'
	csbaMagic3    = 'A'
	csbaVersion   = 1
	csbaHdrLen    = 20
	csbaFlagNulls = 0x01
)

// IsCSBA reports whether src starts with a CSBA adaptive frame magic.
func IsCSBA(src []byte) bool {
	return len(src) >= 4 &&
		src[0] == csbaMagic0 && src[1] == csbaMagic1 &&
		src[2] == csbaMagic2 && src[3] == csbaMagic3
}

// ParseCSBAFrame strictly validates a CSBA frame header, CRC32C checksum,
// column types, optional NULL bitmaps, and inner CSB2 boundary.
func ParseCSBAFrame(src []byte, maxCols, maxRows int) (colTypes []byte, nullColMask []byte, nullRows []byte, csb2Frame []byte, rest []byte, err error) {
	if len(src) < csbaHdrLen || !IsCSBA(src) || src[4] != csbaVersion {
		return nil, nil, nil, nil, nil, colwire.ErrStreamBatchCorrupt
	}
	flags := src[5]
	if flags&^csbaFlagNulls != 0 {
		return nil, nil, nil, nil, nil, colwire.ErrStreamBatchCorrupt
	}
	ncols := int(binary.LittleEndian.Uint16(src[6:8]))
	nrows := binary.LittleEndian.Uint32(src[8:12])
	bodyLen := binary.LittleEndian.Uint32(src[12:16])
	wantSum := binary.LittleEndian.Uint32(src[16:20])
	if ncols <= 0 || (maxCols > 0 && ncols > maxCols) ||
		(maxRows > 0 && uint64(nrows) > uint64(maxRows)) ||
		uint64(bodyLen) > uint64(len(src)-csbaHdrLen) {
		return nil, nil, nil, nil, nil, colwire.ErrStreamBatchCorrupt
	}
	body := src[csbaHdrLen : csbaHdrLen+int(bodyLen) : csbaHdrLen+int(bodyLen)]
	if storeio.PageChecksum(body) != wantSum {
		return nil, nil, nil, nil, nil, colwire.ErrStreamBatchCorrupt
	}
	if len(body) < ncols {
		return nil, nil, nil, nil, nil, colwire.ErrStreamBatchCorrupt
	}
	colTypes = body[:ncols]
	for _, ct := range colTypes {
		if colwire.StreamColType(ct) > colwire.StreamColStructural {
			return nil, nil, nil, nil, nil, colwire.ErrStreamBatchCorrupt
		}
	}
	pos := ncols
	if flags&csbaFlagNulls != 0 {
		colMaskBytes := (ncols + 7) / 8
		if uint64(colMaskBytes) > uint64(len(body)-pos) {
			return nil, nil, nil, nil, nil, colwire.ErrStreamBatchCorrupt
		}
		nullColMask = body[pos : pos+colMaskBytes]
		pos += colMaskBytes
		if tail := uint(ncols & 7); tail != 0 && nullColMask[colMaskBytes-1]>>tail != 0 {
			return nil, nil, nil, nil, nil, colwire.ErrStreamBatchCorrupt
		}
		nullCols := 0
		for _, b := range nullColMask {
			nullCols += bits.OnesCount8(b)
		}
		rowMaskBytes := (int(nrows) + 7) / 8
		totalNullBytes := uint64(nullCols) * uint64(rowMaskBytes)
		if totalNullBytes > uint64(len(body)-pos) {
			return nil, nil, nil, nil, nil, colwire.ErrStreamBatchCorrupt
		}
		nullRows = body[pos : pos+int(totalNullBytes)]
		pos += int(totalNullBytes)
	}
	csb2Frame = body[pos:len(body):len(body)]
	if len(csb2Frame) < 20 || string(csb2Frame[:4]) != "CSB2" {
		return nil, nil, nil, nil, nil, colwire.ErrStreamBatchCorrupt
	}
	return colTypes, nullColMask, nullRows, csb2Frame, src[csbaHdrLen+int(bodyLen):], nil
}

type csbaStreamState struct {
	writer   CSB2DataRowWriter
	dec      *colwire.StreamBatchDecoder
	spec     []colwire.StreamColSpec
	nullBits [][]uint64
	nullPool []uint64
	rendered []byte
	rows     int
}

func (s *csbaStreamState) release() {
	s.rendered = s.rendered[:0]
	s.rows = 0
}

func (s *csbaStreamState) ensureDecoder(colTypes []byte) {
	same := s.dec != nil && len(s.spec) == len(colTypes)
	if same {
		for i, ct := range colTypes {
			if s.spec[i].Type != colwire.StreamColType(ct) {
				same = false
				break
			}
		}
	}
	if same {
		s.dec.Reset()
		return
	}
	if cap(s.spec) < len(colTypes) {
		s.spec = make([]colwire.StreamColSpec, len(colTypes))
	} else {
		s.spec = s.spec[:len(colTypes)]
	}
	for i, ct := range colTypes {
		s.spec[i] = colwire.StreamColSpec{
			Type:           colwire.StreamColType(ct),
			MaxDictEntries: 65536,
		}
	}
	s.dec = colwire.NewStreamBatchDecoder(s.spec)
}

func (s *csbaStreamState) begin(src []byte, cols []pgwire.DirectColumn, formats []int16) (rest []byte, rows int, err error) {
	colTypes, nullColMask, nullRows, csb2Frame, rest, err := ParseCSBAFrame(src, pgwire.MaxResultColumns, 1<<24)
	if err != nil {
		return nil, 0, err
	}
	ncols := len(cols)
	if len(colTypes) != ncols {
		return nil, 0, pgwire.RowWidthMismatch()
	}
	nrows := int(binary.LittleEndian.Uint32(src[8:12]))
	if nrows == 0 {
		s.rendered = s.rendered[:0]
		s.rows = 0
		return rest, 0, nil
	}
	s.ensureDecoder(colTypes)
	var nulls [][]uint64
	if nullColMask != nil {
		if cap(s.nullBits) < ncols {
			s.nullBits = make([][]uint64, ncols)
		} else {
			s.nullBits = s.nullBits[:ncols]
		}
		words := (nrows + 63) / 64
		rowMaskBytes := (nrows + 7) / 8
		nullCols := 0
		for _, b := range nullColMask {
			nullCols += bits.OnesCount8(b)
		}
		needWords := nullCols * words
		if cap(s.nullPool) < needWords {
			s.nullPool = make([]uint64, needWords)
		} else {
			s.nullPool = s.nullPool[:needWords]
		}
		off := 0
		poolOff := 0
		for c := range ncols {
			if (nullColMask[c>>3]>>(c&7))&1 == 0 {
				s.nullBits[c] = nil
				continue
			}
			bm := s.nullPool[poolOff : poolOff+words]
			poolOff += words
			srcBM := nullRows[off : off+rowMaskBytes]
			off += rowMaskBytes
			for w := range words {
				var v uint64
				bo := w * 8
				if bo+8 <= len(srcBM) {
					v = binary.LittleEndian.Uint64(srcBM[bo:])
				} else {
					for k := bo; k < len(srcBM); k++ {
						v |= uint64(srcBM[k]) << uint((k-bo)*8)
					}
				}
				bm[w] = v
			}
			s.nullBits[c] = bm
		}
		nulls = s.nullBits
	}
	out, n, err := s.writer.AppendCSB2Batch(s.rendered[:0], s.dec, csb2Frame, cols, formats, nulls)
	if err != nil {
		return nil, 0, err
	}
	s.rendered = out
	s.rows = n
	return rest, n, nil
}

func (s *csbaStreamState) appendRange(dst []byte, from, to, limit int, largest *int) ([]byte, int, error) {
	if from >= to || from >= s.rows {
		return dst, to, nil
	}
	// Fast path: whole rendered frame fits inside dst limit in one blit.
	if from == 0 && to == s.rows && len(dst)+len(s.rendered) <= limit {
		dst = append(dst, s.rendered...)
		return dst, to, nil
	}
	off := 0
	row := 0
	for off+5 <= len(s.rendered) && row < to {
		msgLen := int(binary.BigEndian.Uint32(s.rendered[off+1:off+5])) + 1
		if off+msgLen > len(s.rendered) {
			return dst, row, colwire.ErrStreamBatchCorrupt
		}
		if row >= from {
			if len(dst)+msgLen > limit && len(dst) != 0 {
				return dst, row, nil
			}
			dst = append(dst, s.rendered[off:off+msgLen]...)
			*largest = max(*largest, msgLen)
		}
		off += msgLen
		row++
	}
	return dst, row, nil
}
