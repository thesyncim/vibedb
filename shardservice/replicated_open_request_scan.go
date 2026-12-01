package shardservice

import (
	"bytes"
	"encoding/binary"

	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/requestledger"
)

const (
	// MaxReplicatedOpenRequestScanRows is the server-side hard page cap.
	MaxReplicatedOpenRequestScanRows = replicatedstate.MaxOpenRequestScanRows
	// ReplicatedOpenRequestScanValueHeaderBytes is magic (4), entry count
	// (big-endian uint32), and the canonical next-cursor RequestKey.
	ReplicatedOpenRequestScanValueHeaderBytes = 4 + 4 + requestledger.RequestKeyBytes
	// Open-request scans carry the common 242-byte authenticated prefix, the
	// expected ledger range identity, the exclusive canonical RequestKey
	// cursor, an applied floor, and a uint16 page limit. The scanned group is
	// the serving fence's group.
	replicatedOpenRequestScanRequestBodyBytes = 242 + 32 + requestledger.RequestKeyBytes + 8 + 2
)

var replicatedOpenRequestScanValueMagic = [4]byte{'V', 'O', 'R', 'S'}

// ReplicatedOpenRequestScanRequest pages the open request heads of the
// serving ledger group. RangeIdentity is the group's ledger range identity.
// After is the exclusive cursor; the zero key starts the scan. Limit must be
// in [1, MaxReplicatedOpenRequestScanRows].
type ReplicatedOpenRequestScanRequest struct {
	RangeIdentity  requestledger.Digest
	After          requestledger.RequestKey
	MinimumApplied uint64
	Limit          uint16
}

func (request ReplicatedOpenRequestScanRequest) valid() bool {
	return request.RangeIdentity != (requestledger.Digest{}) && request.MinimumApplied != 0 &&
		request.Limit != 0 && request.Limit <= MaxReplicatedOpenRequestScanRows &&
		(request.After == (requestledger.RequestKey{}) || request.After.Valid())
}

// ReplicatedOpenRequestScanValue is one detached canonical page. Next is the
// last entry's key when more open requests follow, and zero when the page
// ends the scan.
type ReplicatedOpenRequestScanValue struct {
	Requests []requestledger.OpenRequest
	Next     requestledger.RequestKey
}

func AppendReplicatedOpenRequestScanValue(
	dst []byte,
	value ReplicatedOpenRequestScanValue,
) ([]byte, error) {
	if len(value.Requests) > MaxReplicatedOpenRequestScanRows ||
		!validReplicatedOpenRequestScanEntries(value.Requests, value.Next) {
		return dst, ErrReplicatedWire
	}
	start := len(dst)
	dst = append(dst, replicatedOpenRequestScanValueMagic[:]...)
	dst = binary.BigEndian.AppendUint32(dst, uint32(len(value.Requests)))
	dst = requestledger.AppendRequestKeyFields(dst, value.Next)
	for index := range value.Requests {
		var err error
		if dst, err = requestledger.AppendOpenRequest(dst, value.Requests[index]); err != nil {
			return dst[:start], ErrReplicatedWire
		}
	}
	return dst, nil
}

// OpenReplicatedOpenRequestScanValue decodes one page without sizing memory
// from an unchecked peer count: the exact frame length bounds the count.
func OpenReplicatedOpenRequestScanValue(raw []byte) (ReplicatedOpenRequestScanValue, error) {
	count, ok := inspectReplicatedOpenRequestScanValue(raw)
	if !ok {
		return ReplicatedOpenRequestScanValue{}, ErrReplicatedWire
	}
	value := ReplicatedOpenRequestScanValue{Requests: make([]requestledger.OpenRequest, count)}
	value.Next, _ = requestledger.OpenRequestKeyFields(raw[8:ReplicatedOpenRequestScanValueHeaderBytes])
	cursor := ReplicatedOpenRequestScanValueHeaderBytes
	for index := range value.Requests {
		entry, err := requestledger.OpenOpenRequest(raw[cursor : cursor+requestledger.OpenRequestBytes])
		if err != nil {
			return ReplicatedOpenRequestScanValue{}, ErrReplicatedWire
		}
		value.Requests[index] = entry
		cursor += requestledger.OpenRequestBytes
	}
	if !validReplicatedOpenRequestScanEntries(value.Requests, value.Next) {
		return ReplicatedOpenRequestScanValue{}, ErrReplicatedWire
	}
	return value, nil
}

func inspectReplicatedOpenRequestScanValue(raw []byte) (int, bool) {
	if len(raw) < ReplicatedOpenRequestScanValueHeaderBytes ||
		!bytes.Equal(raw[:4], replicatedOpenRequestScanValueMagic[:]) {
		return 0, false
	}
	count := binary.BigEndian.Uint32(raw[4:8])
	if count > MaxReplicatedOpenRequestScanRows ||
		len(raw) != ReplicatedOpenRequestScanValueHeaderBytes+int(count)*requestledger.OpenRequestBytes {
		return 0, false
	}
	return int(count), true
}

// validReplicatedOpenRequestScanEntries is the request-independent shape
// check: valid open entries in strictly increasing index order, and a Next
// that is zero or the last key. The client additionally checks the page
// against its own cursor and limit.
func validReplicatedOpenRequestScanEntries(
	requests []requestledger.OpenRequest,
	next requestledger.RequestKey,
) bool {
	if len(requests) == 0 {
		return next == (requestledger.RequestKey{})
	}
	return len(requests) <= MaxReplicatedOpenRequestScanRows && replicatedstate.ValidOpenRequestScanPage(
		requestledger.RequestKey{}, len(requests), requests, next,
	)
}

func validReplicatedOpenRequestScanValue(raw []byte) bool {
	_, err := OpenReplicatedOpenRequestScanValue(raw)
	return err == nil
}

func encodeReplicatedOpenRequestScan(e *encbuf, request ReplicatedOpenRequestScanRequest) {
	e.b = append(e.b, request.RangeIdentity[:]...)
	e.b = requestledger.AppendRequestKeyFields(e.b, request.After)
	e.u64(request.MinimumApplied)
	e.b = binary.BigEndian.AppendUint16(e.b, request.Limit)
}

func decodeReplicatedOpenRequestScan(d *deccur) ReplicatedOpenRequestScanRequest {
	request := ReplicatedOpenRequestScanRequest{RangeIdentity: requestledger.Digest(d.fixed32())}
	request.After = decodeReplicatedRequestKey(d)
	request.MinimumApplied = d.u64()
	if len(d.b) < 2 {
		d.fail(errTruncated)
	} else {
		request.Limit = binary.BigEndian.Uint16(d.b[:2])
		d.b = d.b[2:]
	}
	return request
}
