package colwire

import (
	"errors"

	"github.com/thesyncim/vibedb/internal/codec"
)

// ErrUCT1WireCorrupt reports a malformed, unrecognized, or schema-mismatched
// UCT1/CSB2 columnar wire frame.
var ErrUCT1WireCorrupt = errors.New("colwire: corrupt UCT1 wire frame")

// UCT1WireScratch holds caller-owned reusable state for zero-allocation warm
// encoding and decoding of UCT1 columnar wire batches.
type UCT1WireScratch struct {
	codec codec.UnifiedTableScratch
	dec   codec.UnifiedDecoded
	cols  []codec.UnifiedColumn
}

// IsUCT1Frame reports whether frame begins with the explicit "UCT1" magic tag.
func IsUCT1Frame(frame []byte) bool {
	return len(frame) >= 4 &&
		frame[0] == codec.UnifiedTableMagic[0] &&
		frame[1] == codec.UnifiedTableMagic[1] &&
		frame[2] == codec.UnifiedTableMagic[2] &&
		frame[3] == codec.UnifiedTableMagic[3]
}

// IsCSB2Frame reports whether frame begins with the legacy "CSB2" magic tag.
func IsCSB2Frame(frame []byte) bool {
	return len(frame) >= 4 &&
		frame[0] == streamBatchMagic[0] &&
		frame[1] == streamBatchMagic[1] &&
		frame[2] == streamBatchMagic[2] &&
		frame[3] == streamBatchMagic[3]
}

// EncodeUCT1BatchInto encodes typed StreamColData columns matching spec into a
// CRC32C-verified UCT1 frame appended to dst[:0], racing CTR1, XCR1, and Raw.
// Zero allocations occur once dst, sc, and cols backing arrays are warm.
func EncodeUCT1BatchInto(
	dst []byte,
	spec []StreamColSpec,
	cols []StreamColData,
	sc *UCT1WireScratch,
) ([]byte, codec.UnifiedTableStats, error) {
	if len(spec) == 0 || len(spec) != len(cols) {
		return dst[:0], codec.UnifiedTableStats{}, ErrStreamBatchSchema
	}
	if sc == nil {
		sc = new(UCT1WireScratch)
	}
	if cap(sc.cols) < len(spec) {
		sc.cols = make([]codec.UnifiedColumn, len(spec))
	} else {
		sc.cols = sc.cols[:len(spec)]
	}
	for i, s := range spec {
		switch s.Type {
		case StreamColInt64:
			sc.cols[i] = codec.UnifiedColumn{Kind: codec.UnifiedInt64, Ints: cols[i].Ints}
		case StreamColFloat64:
			sc.cols[i] = codec.UnifiedColumn{Kind: codec.UnifiedFloat64, Floats: cols[i].Floats}
		case StreamColDecimal, StreamColDict, StreamColStructural:
			sc.cols[i] = codec.UnifiedColumn{Kind: codec.UnifiedBytes, Bytes: cols[i].Strings}
		default:
			return dst[:0], codec.UnifiedTableStats{}, ErrStreamBatchSchema
		}
	}
	out, st, err := codec.EncodeUnifiedTableInto(dst[:0], sc.cols, &sc.codec)
	if err != nil {
		return dst[:0], codec.UnifiedTableStats{}, err
	}
	return out, st, nil
}

// DecodeUCT1BatchInto validates a UCT1 wire frame and populates out directly
// with caller-owned reusable buffers (0 B/op, 0 allocs/op warm).
func DecodeUCT1BatchInto(
	out *StreamBatchOutput,
	frame []byte,
	spec []StreamColSpec,
	sc *UCT1WireScratch,
) error {
	if out == nil || len(spec) == 0 || !IsUCT1Frame(frame) {
		return ErrUCT1WireCorrupt
	}
	if sc == nil {
		sc = new(UCT1WireScratch)
	}
	if err := codec.DecodeUnifiedTableInto(&sc.dec, frame, &sc.codec); err != nil {
		return err
	}
	if sc.dec.Cols != len(spec) {
		return ErrStreamBatchSchema
	}
	out.Prepare(spec)
	out.RowCount = sc.dec.Rows
	for i, s := range spec {
		if sc.dec.HasNulls[i] {
			return ErrUCT1WireCorrupt
		}
		switch s.Type {
		case StreamColInt64:
			if sc.dec.Kinds[i] != codec.UnifiedInt64 {
				return ErrStreamBatchSchema
			}
			out.Cols[i].Ints = sc.dec.IntsData[i]
		case StreamColFloat64:
			if sc.dec.Kinds[i] != codec.UnifiedFloat64 {
				return ErrStreamBatchSchema
			}
			out.Cols[i].Floats = sc.dec.FltData[i]
		case StreamColDecimal, StreamColDict, StreamColStructural:
			if sc.dec.Kinds[i] != codec.UnifiedBytes {
				return ErrStreamBatchSchema
			}
			out.Cols[i].Strings = sc.dec.BytesData[i]
		default:
			return ErrStreamBatchSchema
		}
	}
	return nil
}

// DecodeColumnarFrameInto decodes either a UCT1 frame (magic "UCT1") or a
// legacy CSB2 frame (magic "CSB2") transparently into out with zero allocations
// once scratch and output buffers are warm.
func DecodeColumnarFrameInto(
	out *StreamBatchOutput,
	frame []byte,
	spec []StreamColSpec,
	uctSc *UCT1WireScratch,
	csbDec *StreamBatchDecoder,
) (usedUCT1 bool, err error) {
	if IsUCT1Frame(frame) {
		return true, DecodeUCT1BatchInto(out, frame, spec, uctSc)
	}
	if IsCSB2Frame(frame) {
		if csbDec == nil {
			return false, ErrUCT1WireCorrupt
		}
		return false, csbDec.DecodeBatchInto(out, frame)
	}
	return false, ErrUCT1WireCorrupt
}
