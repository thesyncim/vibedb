package replicatedstate

import (
	"encoding/binary"
	"fmt"

	"github.com/thesyncim/vibedb/internal/codec"
	"github.com/thesyncim/vibedb/internal/memlife"
)

const (
	snapshotArtifactChunkFlagUCT1 = uint8(2)
	snapshotUCT1Magic             = "UCT1"
)

// SnapshotUCT1Scratch holds caller-owned reusable scratch buffers for
// zero-allocation warm UCT1 snapshot chunk encoding and decoding.
type SnapshotUCT1Scratch struct {
	codec   codec.UnifiedTableScratch
	dec     codec.UnifiedDecoded
	cols    [2]codec.UnifiedColumn
	keys    [][]byte
	vals    [][]byte
	encoded []byte
}

const snapshotMaxPooledRows = 16 << 10

var snapshotUCT1Pool = memlife.NewPool(nil, (*SnapshotUCT1Scratch).reset)

func (sc *SnapshotUCT1Scratch) reset() bool {
	// Codec internals can borrow a frame even on error. Keep them within
	// one artifact, reusing their workspace across all of its chunks.
	*sc = SnapshotUCT1Scratch{
		keys:    memlife.ResetSlice(sc.keys[:cap(sc.keys)], snapshotMaxPooledRows),
		vals:    memlife.ResetSlice(sc.vals[:cap(sc.vals)], snapshotMaxPooledRows),
		encoded: memlife.ReuseBytes(sc.encoded, snapshotMaxPooledBytes),
	}
	return true
}

func isSnapshotUCT1Frame(frame []byte) bool {
	return len(frame) >= 4 &&
		frame[0] == snapshotUCT1Magic[0] &&
		frame[1] == snapshotUCT1Magic[1] &&
		frame[2] == snapshotUCT1Magic[2] &&
		frame[3] == snapshotUCT1Magic[3]
}

// EncodeSnapshotChunkUCT1 encodes a raw snapshot chunk payload consisting of
// rows packed as (u32 keyLen, u32 valLen, key, val) into a UCT1 frame appended
// to dst[:0]. Keys and values are encoded as a 2-column UnifiedBytes table so
// UCT1 races CTR1, XCR1, and Raw automatically with dual Castagnoli CRC32C.
func EncodeSnapshotChunkUCT1(dst, rawChunkPayload []byte, rows uint32, sc *SnapshotUCT1Scratch) ([]byte, error) {
	if rows == 0 || uint64(rows) > uint64(len(rawChunkPayload)/(snapshotArtifactRowHeaderBytes+2)) {
		return dst[:0], fmt.Errorf("%w: uct1 row count", ErrSnapshotArtifact)
	}
	if sc == nil {
		sc = new(SnapshotUCT1Scratch)
	}
	n := int(rows)
	if cap(sc.keys) < n {
		sc.keys = make([][]byte, n)
		sc.vals = make([][]byte, n)
	} else {
		sc.keys = sc.keys[:n]
		sc.vals = sc.vals[:n]
	}
	pos := 0
	for r := range n {
		if pos+snapshotArtifactRowHeaderBytes > len(rawChunkPayload) {
			return dst[:0], fmt.Errorf("%w: uct1 truncated row header", ErrSnapshotArtifact)
		}
		kLen := int(binary.LittleEndian.Uint32(rawChunkPayload[pos : pos+4]))
		vLen := int(binary.LittleEndian.Uint32(rawChunkPayload[pos+4 : pos+8]))
		pos += snapshotArtifactRowHeaderBytes
		if kLen <= 0 || vLen <= 0 || kLen > len(rawChunkPayload)-pos {
			return dst[:0], fmt.Errorf("%w: uct1 row key bounds", ErrSnapshotArtifact)
		}
		key := rawChunkPayload[pos : pos+kLen : pos+kLen]
		pos += kLen
		if vLen > len(rawChunkPayload)-pos {
			return dst[:0], fmt.Errorf("%w: uct1 row value bounds", ErrSnapshotArtifact)
		}
		val := rawChunkPayload[pos : pos+vLen : pos+vLen]
		pos += vLen
		sc.keys[r] = key
		sc.vals[r] = val
	}
	if pos != len(rawChunkPayload) {
		return dst[:0], fmt.Errorf("%w: uct1 trailing chunk bytes", ErrSnapshotArtifact)
	}
	sc.cols[0] = codec.UnifiedColumn{Kind: codec.UnifiedBytes, Bytes: sc.keys}
	sc.cols[1] = codec.UnifiedColumn{Kind: codec.UnifiedBytes, Bytes: sc.vals}
	out, _, err := codec.EncodeUnifiedTableInto(dst[:0], sc.cols[:], &sc.codec)
	if err != nil {
		return dst[:0], fmt.Errorf("%w: uct1 encode: %v", ErrSnapshotArtifact, err)
	}
	return out, nil
}

// DecodeSnapshotChunkUCT1Into validates a UCT1 snapshot chunk frame and
// reconstructs the exact raw (u32 keyLen, u32 valLen, key, val) payload into
// dst[:0], verifying row count and uncompressed byte length fail-closed.
func DecodeSnapshotChunkUCT1Into(
	dst []byte,
	frame []byte,
	expectedRows uint64,
	expectedRawBytes int,
	sc *SnapshotUCT1Scratch,
) ([]byte, error) {
	if !isSnapshotUCT1Frame(frame) {
		return dst[:0], fmt.Errorf("%w: chunk uct1 magic", ErrSnapshotArtifact)
	}
	if expectedRows == 0 || expectedRawBytes <= 0 {
		return dst[:0], fmt.Errorf("%w: chunk uct1 bounds", ErrSnapshotArtifact)
	}
	if sc == nil {
		sc = new(SnapshotUCT1Scratch)
	}
	if err := codec.DecodeUnifiedTableInto(&sc.dec, frame, &sc.codec); err != nil {
		return dst[:0], fmt.Errorf("%w: chunk uct1 payload: %v", ErrSnapshotArtifact, err)
	}
	if sc.dec.Cols != 2 ||
		uint64(sc.dec.Rows) != expectedRows ||
		sc.dec.Kinds[0] != codec.UnifiedBytes ||
		sc.dec.Kinds[1] != codec.UnifiedBytes ||
		sc.dec.HasNulls[0] || sc.dec.HasNulls[1] {
		return dst[:0], fmt.Errorf("%w: chunk uct1 schema", ErrSnapshotArtifact)
	}
	keys := sc.dec.BytesData[0]
	vals := sc.dec.BytesData[1]
	if len(keys) != sc.dec.Rows || len(vals) != sc.dec.Rows {
		return dst[:0], fmt.Errorf("%w: chunk uct1 row len", ErrSnapshotArtifact)
	}
	if cap(dst) < expectedRawBytes {
		dst = make([]byte, expectedRawBytes)
	} else {
		dst = dst[:expectedRawBytes]
	}
	pos := 0
	for r := range sc.dec.Rows {
		k := keys[r]
		v := vals[r]
		if len(k) == 0 || len(v) == 0 {
			return dst[:0], fmt.Errorf("%w: chunk uct1 empty row field", ErrSnapshotArtifact)
		}
		if pos+snapshotArtifactRowHeaderBytes > expectedRawBytes {
			return dst[:0], fmt.Errorf("%w: chunk uct1 overflow", ErrSnapshotArtifact)
		}
		binary.LittleEndian.PutUint32(dst[pos:pos+4], uint32(len(k)))
		binary.LittleEndian.PutUint32(dst[pos+4:pos+8], uint32(len(v)))
		pos += snapshotArtifactRowHeaderBytes
		if len(k) > expectedRawBytes-pos {
			return dst[:0], fmt.Errorf("%w: chunk uct1 key overflow", ErrSnapshotArtifact)
		}
		pos += copy(dst[pos:], k)
		if len(v) > expectedRawBytes-pos {
			return dst[:0], fmt.Errorf("%w: chunk uct1 value overflow", ErrSnapshotArtifact)
		}
		pos += copy(dst[pos:], v)
	}
	if pos != expectedRawBytes {
		return dst[:0], fmt.Errorf("%w: chunk uct1 decoded size mismatch", ErrSnapshotArtifact)
	}
	return dst, nil
}
