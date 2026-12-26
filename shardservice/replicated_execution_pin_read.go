package shardservice

import (
	"bytes"
	"encoding/binary"
	"slices"

	"github.com/thesyncim/vibedb/internal/executionpin"
	"github.com/thesyncim/vibedb/internal/hlc"
)

// The value is an 8-byte header, the fixed record slot, and the 16-byte
// commit clock of the read cut (wall, logical, 4 zero bytes).
const (
	replicatedExecutionPinReadClockAt    = 8 + executionpin.RecordBytes
	replicatedExecutionPinReadValueBytes = replicatedExecutionPinReadClockAt + 16
)

var replicatedExecutionPinReadValueMagic = [4]byte{'V', 'E', 'L', 'R'}

// ReplicatedExecutionPinReadValue is one pin read. CommitClock is the ledger-
// home group's replicated commit clock at the same cut as Record; it is never
// empty, since a ReadIndex read is served only after at least one entry.
type ReplicatedExecutionPinReadValue struct {
	Found       bool
	Record      executionpin.Record
	CommitClock hlc.Timestamp
}

func AppendReplicatedExecutionPinReadValue(
	dst []byte,
	value ReplicatedExecutionPinReadValue,
) ([]byte, error) {
	if value.Found != value.Record.Valid() || value.CommitClock.IsEmpty() ||
		value.CommitClock.WallTime < 0 || value.CommitClock.Logical < 0 {
		return dst, ErrReplicatedWire
	}
	start := len(dst)
	dst = appendZeroReplicatedBytes(dst, replicatedExecutionPinReadValueBytes)
	frame := dst[start:]
	copy(frame[:4], replicatedExecutionPinReadValueMagic[:])
	if value.Found {
		frame[4] = 1
		if _, err := executionpin.AppendRecord(frame[8:8], value.Record); err != nil {
			return dst[:start], err
		}
	}
	clock := frame[replicatedExecutionPinReadClockAt:]
	binary.LittleEndian.PutUint64(clock[0:8], uint64(value.CommitClock.WallTime))
	binary.LittleEndian.PutUint32(clock[8:12], uint32(value.CommitClock.Logical))
	return dst, nil
}

func OpenReplicatedExecutionPinReadValue(raw []byte) (ReplicatedExecutionPinReadValue, error) {
	if len(raw) != replicatedExecutionPinReadValueBytes ||
		!bytes.Equal(raw[:4], replicatedExecutionPinReadValueMagic[:]) || raw[4] > 1 ||
		!allZeroReplicatedBytes(raw[5:8]) ||
		!allZeroReplicatedBytes(raw[replicatedExecutionPinReadClockAt+12:]) {
		return ReplicatedExecutionPinReadValue{}, ErrReplicatedWire
	}
	clockRaw := raw[replicatedExecutionPinReadClockAt:]
	wall := binary.LittleEndian.Uint64(clockRaw[0:8])
	logical := binary.LittleEndian.Uint32(clockRaw[8:12])
	clock := hlc.Timestamp{WallTime: int64(wall), Logical: int32(logical)}
	if clock.IsEmpty() || clock.WallTime < 0 || clock.Logical < 0 {
		return ReplicatedExecutionPinReadValue{}, ErrReplicatedWire
	}
	if raw[4] == 0 {
		if !allZeroReplicatedBytes(raw[8:replicatedExecutionPinReadClockAt]) {
			return ReplicatedExecutionPinReadValue{}, ErrReplicatedWire
		}
		return ReplicatedExecutionPinReadValue{CommitClock: clock}, nil
	}
	record, err := executionpin.OpenRecord(raw[8:replicatedExecutionPinReadClockAt])
	if err != nil {
		return ReplicatedExecutionPinReadValue{}, ErrReplicatedWire
	}
	return ReplicatedExecutionPinReadValue{Found: true, Record: record, CommitClock: clock}, nil
}

func validReplicatedExecutionPinReadValue(raw []byte) bool {
	_, err := OpenReplicatedExecutionPinReadValue(raw)
	return err == nil
}

func appendZeroReplicatedBytes(dst []byte, n int) []byte {
	start := len(dst)
	dst = slices.Grow(dst, n)[:start+n]
	clear(dst[start:])
	return dst
}

func allZeroReplicatedBytes(raw []byte) bool {
	i := 0
	for ; i+8 <= len(raw); i += 8 {
		if binary.LittleEndian.Uint64(raw[i:]) != 0 {
			return false
		}
	}
	for ; i < len(raw); i++ {
		if raw[i] != 0 {
			return false
		}
	}
	return true
}
