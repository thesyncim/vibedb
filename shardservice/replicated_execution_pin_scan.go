package shardservice

import (
	"bytes"
	"encoding/binary"

	"github.com/thesyncim/vibedb/internal/executionpin"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
)

const (
	// MaxReplicatedExecutionPinScanRows is the server-side hard page cap.
	MaxReplicatedExecutionPinScanRows = replicatedstate.MaxExecutionPinActiveScanRows
	// ReplicatedExecutionPinScanValueHeaderBytes is magic (4), record count
	// (big-endian uint32), and the 32-byte next cursor.
	ReplicatedExecutionPinScanValueHeaderBytes = 4 + 4 + 32
	// Execution-pin scans carry the common 242-byte authenticated prefix, the
	// exclusive 32-byte PinID cursor, an applied floor, and a uint16 page
	// limit. The scanned group is the serving fence's group.
	replicatedExecutionPinScanRequestBodyBytes = 242 + 32 + 8 + 2
)

var replicatedExecutionPinScanValueMagic = [4]byte{'V', 'E', 'P', 'S'}

// ReplicatedExecutionPinScanRequest pages the active execution pins whose
// ledger home is the serving group. After is the exclusive cursor; zero
// starts the scan. Limit must be in [1, MaxReplicatedExecutionPinScanRows].
type ReplicatedExecutionPinScanRequest struct {
	After          executionpin.PinID
	MinimumApplied uint64
	Limit          uint16
}

func (request ReplicatedExecutionPinScanRequest) valid() bool {
	return request.MinimumApplied != 0 && request.Limit != 0 &&
		request.Limit <= MaxReplicatedExecutionPinScanRows
}

// ReplicatedExecutionPinScanValue is one detached canonical page. Next is the
// last record's PinID when more active pins follow, and zero when the page
// ends the scan.
type ReplicatedExecutionPinScanValue struct {
	Records []executionpin.Record
	Next    executionpin.PinID
}

func AppendReplicatedExecutionPinScanValue(
	dst []byte,
	value ReplicatedExecutionPinScanValue,
) ([]byte, error) {
	if len(value.Records) > MaxReplicatedExecutionPinScanRows ||
		!validReplicatedExecutionPinScanRecords(value.Records, value.Next) {
		return dst, ErrReplicatedWire
	}
	start := len(dst)
	total := ReplicatedExecutionPinScanValueHeaderBytes + len(value.Records)*executionpin.RecordBytes
	dst = appendZeroReplicatedBytes(dst, total)
	frame := dst[start:]
	copy(frame[:4], replicatedExecutionPinScanValueMagic[:])
	binary.BigEndian.PutUint32(frame[4:8], uint32(len(value.Records)))
	copy(frame[8:40], value.Next[:])
	cursor := ReplicatedExecutionPinScanValueHeaderBytes
	for index := range value.Records {
		if _, err := executionpin.AppendRecord(frame[cursor:cursor], value.Records[index]); err != nil {
			return dst[:start], ErrReplicatedWire
		}
		cursor += executionpin.RecordBytes
	}
	return dst, nil
}

// OpenReplicatedExecutionPinScanValue decodes one page without sizing memory
// from an unchecked peer count: the exact frame length bounds the count.
func OpenReplicatedExecutionPinScanValue(raw []byte) (ReplicatedExecutionPinScanValue, error) {
	count, ok := inspectReplicatedExecutionPinScanValue(raw)
	if !ok {
		return ReplicatedExecutionPinScanValue{}, ErrReplicatedWire
	}
	value := ReplicatedExecutionPinScanValue{Records: make([]executionpin.Record, count)}
	copy(value.Next[:], raw[8:40])
	cursor := ReplicatedExecutionPinScanValueHeaderBytes
	for index := range value.Records {
		record, err := executionpin.OpenRecord(raw[cursor : cursor+executionpin.RecordBytes])
		if err != nil {
			return ReplicatedExecutionPinScanValue{}, ErrReplicatedWire
		}
		value.Records[index] = record
		cursor += executionpin.RecordBytes
	}
	if !validReplicatedExecutionPinScanRecords(value.Records, value.Next) {
		return ReplicatedExecutionPinScanValue{}, ErrReplicatedWire
	}
	return value, nil
}

func inspectReplicatedExecutionPinScanValue(raw []byte) (int, bool) {
	if len(raw) < ReplicatedExecutionPinScanValueHeaderBytes ||
		!bytes.Equal(raw[:4], replicatedExecutionPinScanValueMagic[:]) {
		return 0, false
	}
	count := binary.BigEndian.Uint32(raw[4:8])
	if count > MaxReplicatedExecutionPinScanRows ||
		len(raw) != ReplicatedExecutionPinScanValueHeaderBytes+int(count)*executionpin.RecordBytes {
		return 0, false
	}
	return int(count), true
}

// validReplicatedExecutionPinScanRecords is the request-independent shape
// check: active valid records in strictly increasing PinID order on one
// ledger-home group, and a Next that is zero or the last PinID. The client
// additionally checks the page against its own cursor, group, and limit.
func validReplicatedExecutionPinScanRecords(
	records []executionpin.Record,
	next executionpin.PinID,
) bool {
	if len(records) == 0 {
		return next == (executionpin.PinID{})
	}
	group := records[0].Binding.LedgerHomeGroup
	return replicatedstate.ValidExecutionPinScanPage(
		group, executionpin.PinID{}, len(records), records, next,
	) && len(records) <= MaxReplicatedExecutionPinScanRows
}

func validReplicatedExecutionPinScanValue(raw []byte) bool {
	_, err := OpenReplicatedExecutionPinScanValue(raw)
	return err == nil
}

func encodeReplicatedExecutionPinScan(e *encbuf, request ReplicatedExecutionPinScanRequest) {
	e.b = append(e.b, request.After[:]...)
	e.u64(request.MinimumApplied)
	e.b = binary.BigEndian.AppendUint16(e.b, request.Limit)
}

func decodeReplicatedExecutionPinScan(d *deccur) ReplicatedExecutionPinScanRequest {
	request := ReplicatedExecutionPinScanRequest{
		After: executionpin.PinID(d.fixed32()), MinimumApplied: d.u64(),
	}
	if len(d.b) < 2 {
		d.fail(errTruncated)
	} else {
		request.Limit = binary.BigEndian.Uint16(d.b[:2])
		d.b = d.b[2:]
	}
	return request
}
