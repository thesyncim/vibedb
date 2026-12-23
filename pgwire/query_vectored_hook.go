package pgwire

import (
	"errors"
	"io"

	"github.com/thesyncim/vibedb/internal/codec"
	"github.com/thesyncim/vibedb/internal/wire"
)

// ErrQueryVectoredInvalid reports a malformed column shape or nil writer/callback
// passed to QueryVectoredStreamer.
var ErrQueryVectoredInvalid = errors.New("pgwire: invalid query vectored stream input")

// QueryVectoredStreamer unifies live standard PostgreSQL v3 DataRow streaming
// (VectoredRowBatchEncoder, 128 KiB coalesced buffers, 0 B/0 warm) with
// snapshot XCR1/FRL1 decoding and stateful VWS1/VWF1 remote framing.
// Single-consumer; zero background goroutines; zero unsafe.
type QueryVectoredStreamer struct {
	enc       *VectoredRowBatchEncoder
	xcrSc     codec.XCR1Scratch
	xcrDec    codec.XCR1Decoded
	frlSc     codec.FormulaScratch
	cols      []VectoredColumn
	nullWords [][]uint64
	intCols   [][]int64
	dataBufs  [][]byte
	offBufs   [][]uint32
	tmpByte   []byte
}

// NewQueryVectoredStreamer constructs a reusable live PG v3 vectored streamer.
func NewQueryVectoredStreamer() *QueryVectoredStreamer {
	return &QueryVectoredStreamer{
		enc: NewVectoredRowBatchEncoder(),
	}
}

// Reset clears cumulative encoder counters while retaining all capacities.
func (s *QueryVectoredStreamer) Reset() {
	if s == nil {
		return
	}
	s.enc.Reset()
}

// RowsEmitted returns total DataRow messages emitted through the streamer.
func (s *QueryVectoredStreamer) RowsEmitted() int64 {
	if s == nil {
		return 0
	}
	return s.enc.RowsEmitted()
}

// FramesFlushed returns total coalesced 128 KiB wire chunks flushed.
func (s *QueryVectoredStreamer) FramesFlushed() int64 {
	if s == nil {
		return 0
	}
	return s.enc.FramesFlushed()
}

// StreamPGv3 encodes cols directly into coalesced 128 KiB standard PG v3
// DataRow frames (psql/pgx/libpq compatible). Warm calls perform 0 allocs.
func (s *QueryVectoredStreamer) StreamPGv3(
	cols []VectoredColumn,
	rows int,
	colFormats []int16,
	flush func(wire []byte) error,
) error {
	if s == nil || s.enc == nil || flush == nil {
		return ErrQueryVectoredInvalid
	}
	return s.enc.EncodeBatchFormats(cols, rows, colFormats, flush)
}

// StreamPGv3ToWriter streams cols into w using standard PG v3 DataRow framing.
func (s *QueryVectoredStreamer) StreamPGv3ToWriter(
	w io.Writer,
	cols []VectoredColumn,
	rows int,
	colFormats []int16,
) error {
	if w == nil {
		return ErrQueryVectoredInvalid
	}
	return s.StreamPGv3(cols, rows, colFormats, func(chunk []byte) error {
		_, err := w.Write(chunk)
		return err
	})
}

// StreamWireFrame delegates a wire.Frame to rw (RemoteModeVWS1, RemoteModeVWF1,
// or RemoteModePGv3).
func (s *QueryVectoredStreamer) StreamWireFrame(rw *RemoteStreamWriter, f *wire.Frame) error {
	if s == nil || rw == nil || f == nil {
		return ErrQueryVectoredInvalid
	}
	return rw.WriteFrame(f)
}

func (s *QueryVectoredStreamer) ensureColScratch(nCols, rows int) {
	if cap(s.cols) < nCols {
		s.cols = make([]VectoredColumn, nCols)
	} else {
		s.cols = s.cols[:nCols]
	}
	if cap(s.nullWords) < nCols {
		s.nullWords = make([][]uint64, nCols)
	} else {
		s.nullWords = s.nullWords[:nCols]
	}
	if cap(s.intCols) < nCols {
		s.intCols = make([][]int64, nCols)
	} else {
		s.intCols = s.intCols[:nCols]
	}
	if cap(s.dataBufs) < nCols {
		s.dataBufs = make([][]byte, nCols)
	} else {
		s.dataBufs = s.dataBufs[:nCols]
	}
	if cap(s.offBufs) < nCols {
		s.offBufs = make([][]uint32, nCols)
	} else {
		s.offBufs = s.offBufs[:nCols]
	}
	_ = rows
}

func (s *QueryVectoredStreamer) convertByteNulls(colIdx, rows int, hasNulls bool, nullBytes []byte) []uint64 {
	if !hasNulls || len(nullBytes) == 0 {
		return nil
	}
	words := (rows + 63) / 64
	if cap(s.nullWords[colIdx]) < words {
		s.nullWords[colIdx] = make([]uint64, words)
	}
	nw := s.nullWords[colIdx][:words]
	clear(nw)
	for r := range rows {
		bi := r >> 3
		if bi < len(nullBytes) && (nullBytes[bi]&(1<<uint(r&7))) != 0 {
			nw[r>>6] |= uint64(1) << uint(r&63)
		}
	}
	return nw
}

// WriteXCR1AsPGv3 decodes a compressed XCR1 snapshot frame into reusable scratch
// and streams standard PG v3 DataRow messages via VectoredRowBatchEncoder.
// Warm calls perform 0 heap allocations.
func (s *QueryVectoredStreamer) WriteXCR1AsPGv3(
	rawXCR1 []byte,
	colFormats []int16,
	flush func(wire []byte) error,
) error {
	if s == nil || s.enc == nil || flush == nil {
		return ErrQueryVectoredInvalid
	}
	if err := codec.DecodeXCR1Into(&s.xcrDec, rawXCR1, &s.xcrSc); err != nil {
		return ErrRemoteStreamCorrupt
	}
	rows := s.xcrDec.Rows
	nCols := s.xcrDec.Cols
	if rows == 0 || nCols == 0 {
		return nil
	}
	s.ensureColScratch(nCols, rows)
	for c := range nCols {
		nulls := s.convertByteNulls(c, rows, s.xcrDec.HasNulls[c], s.xcrDec.NullsData[c])
		switch s.xcrDec.Kinds[c] {
		case codec.XCR1Int64:
			s.cols[c] = VectoredColumn{
				Kind:  VectoredInt64,
				Ints:  s.xcrDec.IntsData[c][:rows],
				Nulls: nulls,
			}
		case codec.XCR1Bytes:
			vals := s.xcrDec.BytesData[c][:rows]
			if cap(s.offBufs[c]) < rows+1 {
				s.offBufs[c] = make([]uint32, rows+1)
			}
			offs := s.offBufs[c][:rows+1]
			offs[0] = 0
			data := s.dataBufs[c][:0]
			for r := range rows {
				if nulls == nil || (nulls[r>>6]&(uint64(1)<<uint(r&63))) == 0 {
					data = append(data, vals[r]...)
				}
				offs[r+1] = uint32(len(data))
			}
			s.dataBufs[c] = data
			s.cols[c] = VectoredColumn{
				Kind:    VectoredBytes,
				Data:    data,
				Offsets: offs,
				Nulls:   nulls,
			}
		default:
			return ErrRemoteStreamCorrupt
		}
	}
	return s.enc.EncodeBatchFormats(s.cols, rows, colFormats, flush)
}

// WriteFRL1AsPGv3 opens a compressed FRL1 formula-synthesized snapshot frame,
// materializes each column into reusable scratch, and streams standard PG v3
// DataRow messages via VectoredRowBatchEncoder.
func (s *QueryVectoredStreamer) WriteFRL1AsPGv3(
	rawFRL1 []byte,
	colFormats []int16,
	flush func(wire []byte) error,
) error {
	if s == nil || s.enc == nil || flush == nil {
		return ErrQueryVectoredInvalid
	}
	ff, err := codec.OpenFormulaFrame(rawFRL1)
	if err != nil {
		return ErrRemoteStreamCorrupt
	}
	rows := ff.RowCount()
	nCols := ff.ColCount()
	if rows == 0 || nCols == 0 {
		return nil
	}
	s.ensureColScratch(nCols, rows)
	for c := range nCols {
		meta, ok := ff.ColumnMeta(c)
		if !ok {
			return ErrRemoteStreamCorrupt
		}
		switch meta.Kind {
		case codec.FormulaInt64:
			dst, err := ff.DecodeInt64ColumnInto(s.intCols[c][:0], c, &s.frlSc)
			if err != nil {
				return ErrRemoteStreamCorrupt
			}
			s.intCols[c] = dst
			s.cols[c] = VectoredColumn{
				Kind: VectoredInt64,
				Ints: dst[:rows],
			}
		case codec.FormulaBytes:
			if cap(s.offBufs[c]) < rows+1 {
				s.offBufs[c] = make([]uint32, rows+1)
			}
			offs := s.offBufs[c][:rows+1]
			offs[0] = 0
			data := s.dataBufs[c][:0]
			for r := range rows {
				s.tmpByte, err = ff.DecodeBytesAtInto(s.tmpByte[:0], c, r, &s.frlSc)
				if err != nil {
					return ErrRemoteStreamCorrupt
				}
				data = append(data, s.tmpByte...)
				offs[r+1] = uint32(len(data))
			}
			s.dataBufs[c] = data
			s.cols[c] = VectoredColumn{
				Kind:    VectoredBytes,
				Data:    data,
				Offsets: offs,
			}
		default:
			return ErrRemoteStreamCorrupt
		}
	}
	return s.enc.EncodeBatchFormats(s.cols, rows, colFormats, flush)
}
