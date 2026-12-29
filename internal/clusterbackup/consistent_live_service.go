package clusterbackup

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"io"
	"strconv"

	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/rafttransport"
)

const (
	// ConsistentLiveRequestBytes is the fixed SHA-256 authenticated wire frame
	// size for v2 HLC-consistent live backup requests (VBBACKU2).
	ConsistentLiveRequestBytes = 168

	// ConsistentLiveResponseBytes is the fixed SHA-256 authenticated response
	// header size for v2 HLC-consistent live backup responses (VBBACKO2).
	ConsistentLiveResponseBytes   = consistentLiveResponseBodyEnd + sha256.Size
	consistentLiveResponseBodyEnd = 40 + GroupCutBytes + 28

	// ConsistentLiveErrorBytes is the fixed SHA-256 authenticated refusal frame
	// size for v2 consistent backup errors (VBBACKE2).
	ConsistentLiveErrorBytes = 88

	// ClockProbeRequestBytes and ClockProbeResponseBytes are the fixed SHA-256
	// authenticated frame sizes for shard HLC clock probes (VBBACKCK/VBBACKCO).
	ClockProbeRequestBytes  = 160
	ClockProbeResponseBytes = 112

	clockProbeFlagAsOfArmed uint32 = 1 << 0
)

// ConsistentErrorCode identifies a structured v2 consistent backup refusal.
type ConsistentErrorCode uint32

const (
	ConsistentErrorHistoryUnavailable  ConsistentErrorCode = 1
	ConsistentErrorTimestampNotClosed  ConsistentErrorCode = 2
	ConsistentErrorSnapshotUnavailable ConsistentErrorCode = 3
	// ConsistentErrorSourceBusy reports that every backup stream slot of the
	// shard process is in use. Nothing was exported; the caller retries the
	// same request once a slot frees. Shards send it for every backup
	// request kind, including v1 exports and clock probes.
	ConsistentErrorSourceBusy ConsistentErrorCode = 4
)

var (
	// ErrConsistentHistoryUnavailable reports that historical state at the
	// requested SnapshotTimestamp has been pruned or is unavailable on the
	// serving shard.
	ErrConsistentHistoryUnavailable = errors.New("clusterbackup: consistent snapshot history unavailable")

	// ErrConsistentTimestampNotClosed reports that the shard's closed timestamp
	// has not yet reached the requested SnapshotTimestamp.
	ErrConsistentTimestampNotClosed = errors.New("clusterbackup: consistent snapshot timestamp not closed")

	// ErrSourceBusy reports that the shard admitted no further backup stream
	// because all of its slots are in use. Collection waits and retries.
	ErrSourceBusy = errors.New("clusterbackup: shard backup stream slots busy")

	consistentLiveRequest  = [8]byte{'V', 'B', 'B', 'A', 'C', 'K', 'U', '2'}
	consistentLiveResponse = [8]byte{'V', 'B', 'B', 'A', 'C', 'K', 'O', '2'}
	consistentLiveError    = [8]byte{'V', 'B', 'B', 'A', 'C', 'K', 'E', '2'}
	clockProbeRequest      = [8]byte{'V', 'B', 'B', 'A', 'C', 'K', 'C', 'K'}
	clockProbeResponse     = [8]byte{'V', 'B', 'B', 'A', 'C', 'K', 'C', 'O'}
)

// ConsistentLiveRequestDiscriminator returns the 8-byte shard-control mux
// discriminator for v2 HLC-consistent live backup requests (VBBACKU2).
func ConsistentLiveRequestDiscriminator() [8]byte { return consistentLiveRequest }

// ClockProbeRequestDiscriminator returns the 8-byte shard-control mux
// discriminator for shard HLC clock probe requests (VBBACKCK).
func ClockProbeRequestDiscriminator() [8]byte { return clockProbeRequest }

// ClockProbeResult reports a shard group's replicated HLC clock and AS OF
// before-image window status without exporting snapshot bytes.
type ClockProbeResult struct {
	CommitClock     hlc.Timestamp
	ClosedTimestamp hlc.Timestamp
	AsOfFloor       hlc.Timestamp
	AsOfArmed       bool
}

func putHLC(dst []byte, ts hlc.Timestamp) {
	binary.BigEndian.PutUint64(dst[:8], uint64(ts.WallTime))
	binary.BigEndian.PutUint32(dst[8:12], uint32(ts.Logical))
}

func getHLC(src []byte) hlc.Timestamp {
	return hlc.Timestamp{
		WallTime: int64(binary.BigEndian.Uint64(src[:8])),
		Logical:  int32(binary.BigEndian.Uint32(src[8:12])),
	}
}

func appendHLC(dst []byte, ts hlc.Timestamp) []byte {
	dst = binary.BigEndian.AppendUint64(dst, uint64(ts.WallTime))
	return binary.BigEndian.AppendUint32(dst, uint32(ts.Logical))
}

func validHLC(ts hlc.Timestamp, allowZero bool) bool {
	if ts.IsEmpty() {
		return allowZero
	}
	return ts.WallTime >= 0 && ts.Logical >= 0
}

// Valid reports whether r carries a canonical non-zero commit clock and valid
// optional closed/as-of bounds.
func (r ClockProbeResult) Valid() bool {
	if !validHLC(r.CommitClock, false) || !validHLC(r.ClosedTimestamp, true) || !validHLC(r.AsOfFloor, true) {
		return false
	}
	if !r.ClosedTimestamp.IsEmpty() && r.CommitClock.Less(r.ClosedTimestamp) {
		return false
	}
	if !r.AsOfArmed && !r.AsOfFloor.IsEmpty() {
		return false
	}
	return true
}

// Valid reports whether request carries a valid base LiveRequest and either a
// zero SnapshotTimestamp (linearizable latest) or a non-negative HLC timestamp.
func (request ConsistentLiveRequest) Valid() bool {
	return request.LiveRequest.Valid() && validHLC(request.SnapshotTimestamp, true)
}

// ConsistentRemoteError carries a structured refusal returned by a shard over
// the v2 consistent backup protocol.
type ConsistentRemoteError struct {
	Code           ConsistentErrorCode
	AvailableFloor hlc.Timestamp
}

func (e *ConsistentRemoteError) Error() string {
	if e == nil {
		return ErrConsistentTimestamp.Error()
	}
	switch e.Code {
	case ConsistentErrorHistoryUnavailable:
		if !e.AvailableFloor.IsEmpty() {
			return ErrConsistentHistoryUnavailable.Error() + " (available floor " + e.AvailableFloor.String() + ")"
		}
		return ErrConsistentHistoryUnavailable.Error()
	case ConsistentErrorTimestampNotClosed:
		return ErrConsistentTimestampNotClosed.Error()
	case ConsistentErrorSnapshotUnavailable:
		return ErrConsistentTimestamp.Error() + ": snapshot unavailable"
	case ConsistentErrorSourceBusy:
		return ErrSourceBusy.Error()
	default:
		return ErrConsistentTimestamp.Error() + ": remote refusal code " + strconv.FormatUint(uint64(e.Code), 10)
	}
}

func (e *ConsistentRemoteError) Is(target error) bool {
	if e == nil {
		return false
	}
	if target == ErrLiveBackup {
		return true
	}
	if e.Code == ConsistentErrorSourceBusy {
		return target == ErrSourceBusy
	}
	if target == ErrConsistentTimestamp {
		return true
	}
	switch e.Code {
	case ConsistentErrorHistoryUnavailable:
		return target == ErrConsistentHistoryUnavailable
	case ConsistentErrorTimestampNotClosed:
		return target == ErrConsistentTimestampNotClosed
	default:
		return false
	}
}

// AppendClockProbeRequest encodes a fixed-size SHA-256 authenticated HLC clock
// probe request (VBBACKCK).
func AppendClockProbeRequest(request LiveRequest) [ClockProbeRequestBytes]byte {
	return appendLiveRequestFrame(clockProbeRequest, request)
}

// OpenClockProbeRequest authenticates and decodes a VBBACKCK clock probe frame.
func OpenClockProbeRequest(raw []byte) (LiveRequest, error) {
	return openLiveRequestFrame(raw, clockProbeRequest)
}

// AppendClockProbeResponse encodes a fixed-size SHA-256 authenticated HLC clock
// probe response (VBBACKCO).
func AppendClockProbeResponse(operation [sha256.Size]byte, result ClockProbeResult) (raw [ClockProbeResponseBytes]byte, err error) {
	if operation == ([sha256.Size]byte{}) || !result.Valid() {
		return raw, ErrLiveBackup
	}
	copy(raw[:8], clockProbeResponse[:])
	copy(raw[8:40], operation[:])
	putHLC(raw[40:52], result.CommitClock)
	putHLC(raw[52:64], result.ClosedTimestamp)
	putHLC(raw[64:76], result.AsOfFloor)
	var flags uint32
	if result.AsOfArmed {
		flags |= clockProbeFlagAsOfArmed
	}
	binary.BigEndian.PutUint32(raw[76:80], flags)
	digest := sha256.Sum256(raw[:80])
	copy(raw[80:], digest[:])
	return raw, nil
}

func verifyAuthFrame(raw []byte, wantLen int, magic [8]byte, bodyEnd int, op [sha256.Size]byte, checkOp bool) bool {
	if len(raw) != wantLen || [8]byte(raw[:8]) != magic || sha256.Sum256(raw[:bodyEnd]) != [sha256.Size]byte(raw[bodyEnd:]) {
		return false
	}
	return !checkOp || (op != ([sha256.Size]byte{}) && [sha256.Size]byte(raw[8:40]) == op)
}

// OpenClockProbeResponse authenticates and decodes a VBBACKCO clock probe reply.
func OpenClockProbeResponse(raw []byte, operation [sha256.Size]byte) (ClockProbeResult, error) {
	if !verifyAuthFrame(raw, ClockProbeResponseBytes, clockProbeResponse, 80, operation, true) {
		return ClockProbeResult{}, ErrLiveBackup
	}
	flags := binary.BigEndian.Uint32(raw[76:80])
	if flags&^clockProbeFlagAsOfArmed != 0 {
		return ClockProbeResult{}, ErrLiveBackup
	}
	result := ClockProbeResult{
		CommitClock:     getHLC(raw[40:52]),
		ClosedTimestamp: getHLC(raw[52:64]),
		AsOfFloor:       getHLC(raw[64:76]),
		AsOfArmed:       flags&clockProbeFlagAsOfArmed != 0,
	}
	if !result.Valid() {
		return ClockProbeResult{}, ErrLiveBackup
	}
	return result, nil
}

// AppendConsistentLiveRequest encodes a v2 consistent live backup request (VBBACKU2).
func AppendConsistentLiveRequest(request ConsistentLiveRequest) (raw [ConsistentLiveRequestBytes]byte, err error) {
	if !request.Valid() {
		return raw, ErrLiveBackup
	}
	copy(raw[:8], consistentLiveRequest[:])
	copy(raw[8:40], request.Operation[:])
	appendGroup(raw[40:40], request.Group)
	binary.BigEndian.PutUint64(raw[112:120], request.SourceMember)
	putHLC(raw[120:132], request.SnapshotTimestamp)
	digest := sha256.Sum256(raw[:136])
	copy(raw[136:], digest[:])
	return raw, nil
}

// OpenConsistentLiveRequest authenticates and decodes a VBBACKU2 request frame.
func OpenConsistentLiveRequest(raw []byte) (ConsistentLiveRequest, error) {
	if !verifyAuthFrame(raw, ConsistentLiveRequestBytes, consistentLiveRequest, 136, [sha256.Size]byte{}, false) ||
		binary.BigEndian.Uint32(raw[132:136]) != 0 {
		return ConsistentLiveRequest{}, ErrLiveBackup
	}
	request := ConsistentLiveRequest{
		LiveRequest: LiveRequest{
			Group:        openLiveGroup(raw[40:112]),
			SourceMember: binary.BigEndian.Uint64(raw[112:120]),
		},
		SnapshotTimestamp: getHLC(raw[120:132]),
	}
	copy(request.Operation[:], raw[8:40])
	if !request.Valid() {
		return ConsistentLiveRequest{}, ErrLiveBackup
	}
	return request, nil
}

// AppendConsistentLiveResponse encodes a v2 consistent live backup header (VBBACKO2).
func AppendConsistentLiveResponse(operation [sha256.Size]byte, cut ConsistentGroupCut) (raw [ConsistentLiveResponseBytes]byte, err error) {
	if operation == ([sha256.Size]byte{}) || !cut.Cut.Valid() ||
		!validHLC(cut.SnapshotTimestamp, true) || !validHLC(cut.CutTimestamp, false) ||
		(!cut.SnapshotTimestamp.IsEmpty() && cut.CutTimestamp.Less(cut.SnapshotTimestamp)) {
		return raw, ErrLiveBackup
	}
	copy(raw[:8], consistentLiveResponse[:])
	copy(raw[8:40], operation[:])
	appendGroupCut(raw[40:40+GroupCutBytes], cut.Cut)
	off := 40 + GroupCutBytes
	putHLC(raw[off:off+12], cut.SnapshotTimestamp)
	putHLC(raw[off+12:off+24], cut.CutTimestamp)
	digest := sha256.Sum256(raw[:consistentLiveResponseBodyEnd])
	copy(raw[consistentLiveResponseBodyEnd:], digest[:])
	return raw, nil
}

// OpenConsistentLiveResponse authenticates and decodes a VBBACKO2 response header.
func OpenConsistentLiveResponse(raw []byte, operation [sha256.Size]byte) (ConsistentGroupCut, error) {
	if !verifyAuthFrame(raw, ConsistentLiveResponseBytes, consistentLiveResponse, consistentLiveResponseBodyEnd, operation, true) {
		return ConsistentGroupCut{}, ErrLiveBackup
	}
	cut := openGroupCut(raw[40 : 40+GroupCutBytes])
	off := 40 + GroupCutBytes
	snapTS, cutTS := getHLC(raw[off:off+12]), getHLC(raw[off+12:off+24])
	if binary.BigEndian.Uint32(raw[off+24:off+28]) != 0 ||
		!cut.Valid() || !validHLC(snapTS, true) || !validHLC(cutTS, false) ||
		(!snapTS.IsEmpty() && cutTS.Less(snapTS)) {
		return ConsistentGroupCut{}, ErrLiveBackup
	}
	return ConsistentGroupCut{Cut: cut, SnapshotTimestamp: snapTS, CutTimestamp: cutTS}, nil
}

// AppendConsistentLiveErrorResponse encodes a structured v2 consistent backup
// refusal frame (VBBACKE2).
func AppendConsistentLiveErrorResponse(
	operation [sha256.Size]byte, code ConsistentErrorCode, floor hlc.Timestamp,
) (raw [ConsistentLiveErrorBytes]byte, err error) {
	if operation == ([sha256.Size]byte{}) || code == 0 || !validHLC(floor, true) {
		return raw, ErrLiveBackup
	}
	copy(raw[:8], consistentLiveError[:])
	copy(raw[8:40], operation[:])
	binary.BigEndian.PutUint32(raw[40:44], uint32(code))
	putHLC(raw[44:56], floor)
	digest := sha256.Sum256(raw[:56])
	copy(raw[56:], digest[:])
	return raw, nil
}

// OpenConsistentLiveErrorResponse authenticates and decodes a VBBACKE2 refusal.
func OpenConsistentLiveErrorResponse(raw []byte, operation [sha256.Size]byte) (*ConsistentRemoteError, error) {
	if !verifyAuthFrame(raw, ConsistentLiveErrorBytes, consistentLiveError, 56, operation, true) {
		return nil, ErrLiveBackup
	}
	code := ConsistentErrorCode(binary.BigEndian.Uint32(raw[40:44]))
	floor := getHLC(raw[44:56])
	if code == 0 || !validHLC(floor, true) {
		return nil, ErrLiveBackup
	}
	return &ConsistentRemoteError{Code: code, AvailableFloor: floor}, nil
}

// ProbeClock queries a shard group's current replicated HLC commit clock,
// closed timestamp, and AS OF history floor without streaming snapshot bytes.
func (client LiveClient) ProbeClock(ctx context.Context, request LiveRequest) (ClockProbeResult, error) {
	if ctx == nil || !request.Valid() || client.Open == nil ||
		client.ReadDeadline == nil || client.WriteDeadline == nil {
		return ClockProbeResult{}, ErrLiveBackup
	}
	connection, err := client.Open(ctx)
	if err != nil || connection == nil {
		return ClockProbeResult{}, liveExchangeError(err)
	}
	defer connection.Close()
	raw := AppendClockProbeRequest(request)
	var response [ClockProbeResponseBytes]byte
	if err = openFramedReply(ctx, connection, client.WriteDeadline, client.ReadDeadline, raw[:], request.Operation, clockProbeResponse, response[:], false); err != nil {
		return ClockProbeResult{}, err
	}
	result, err := OpenClockProbeResponse(response[:], request.Operation)
	if err != nil {
		return ClockProbeResult{}, err
	}
	if err = checkTrailingEOF(connection); err != nil {
		return ClockProbeResult{}, err
	}
	return result, nil
}

// ExportAt executes the v2 HLC-consistent live backup stream (VBBACKU2) at
// request.SnapshotTimestamp, returning the authenticated ConsistentGroupCut or
// a typed refusal when historical state is unavailable or not yet closed.
func (client LiveClient) ExportAt(
	ctx context.Context,
	request ConsistentLiveRequest,
	destination io.Writer,
) (ConsistentGroupCut, error) {
	if ctx == nil || !request.Valid() || destination == nil || client.Open == nil ||
		client.ReadDeadline == nil || client.WriteDeadline == nil {
		return ConsistentGroupCut{}, ErrLiveBackup
	}
	connection, err := client.Open(ctx)
	if err != nil || connection == nil {
		return ConsistentGroupCut{}, liveExchangeError(err)
	}
	defer connection.Close()
	raw, err := AppendConsistentLiveRequest(request)
	if err != nil {
		return ConsistentGroupCut{}, err
	}
	var response [ConsistentLiveResponseBytes]byte
	if err = openFramedReply(ctx, connection, client.WriteDeadline, client.ReadDeadline, raw[:], request.Operation, consistentLiveResponse, response[:], false); err != nil {
		return ConsistentGroupCut{}, err
	}
	ccut, err := OpenConsistentLiveResponse(response[:], request.Operation)
	if err != nil || ccut.Cut.Group != request.Group || ccut.Cut.SourceMember != request.SourceMember ||
		ccut.SnapshotTimestamp != request.SnapshotTimestamp {
		return ConsistentGroupCut{}, ErrLiveBackup
	}
	if !request.SnapshotTimestamp.IsEmpty() && ccut.CutTimestamp.Less(request.SnapshotTimestamp) {
		return ConsistentGroupCut{}, ErrConsistentTimestamp
	}
	if err = streamVerifiedArtifact(ctx, connection, client.ReadDeadline, destination, ccut.Cut.ArtifactBytes, ccut.Cut.ArtifactHash, false); err != nil {
		return ConsistentGroupCut{}, err
	}
	return ccut, nil
}

// Compile-time checks that LiveClient satisfies both v1 and v2 backup exporter
// contracts and that GroupKey stays in scope for callers.
var (
	_ LiveArtifactExporter       = LiveClient{}
	_ ConsistentArtifactExporter = LiveClient{}
	_ raftmember.GroupKey
	_ rafttransport.PeerConnection
)
