package clusterbackup

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"io"
	"net"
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
func AppendClockProbeRequest(request LiveRequest) (raw [ClockProbeRequestBytes]byte) {
	copy(raw[:8], clockProbeRequest[:])
	copy(raw[8:40], request.Operation[:])
	appendGroup(raw[40:40], request.Group)
	binary.BigEndian.PutUint64(raw[112:120], request.SourceMember)
	digest := sha256.Sum256(raw[:128])
	copy(raw[128:], digest[:])
	return raw
}

// OpenClockProbeRequest authenticates and decodes a VBBACKCK clock probe frame.
func OpenClockProbeRequest(raw []byte) (LiveRequest, error) {
	if len(raw) != ClockProbeRequestBytes || [8]byte(raw[:8]) != clockProbeRequest ||
		sha256.Sum256(raw[:128]) != [sha256.Size]byte(raw[128:]) {
		return LiveRequest{}, ErrLiveBackup
	}
	request := LiveRequest{
		Group:        openLiveGroup(raw[40:112]),
		SourceMember: binary.BigEndian.Uint64(raw[112:120]),
	}
	copy(request.Operation[:], raw[8:40])
	if !request.Valid() || binary.BigEndian.Uint64(raw[120:128]) != 0 {
		return LiveRequest{}, ErrLiveBackup
	}
	return request, nil
}

// AppendClockProbeResponse encodes a fixed-size SHA-256 authenticated HLC clock
// probe response (VBBACKCO).
func AppendClockProbeResponse(operation [sha256.Size]byte, result ClockProbeResult) (raw [ClockProbeResponseBytes]byte, err error) {
	if operation == ([sha256.Size]byte{}) || !result.Valid() {
		return raw, ErrLiveBackup
	}
	copy(raw[:8], clockProbeResponse[:])
	copy(raw[8:40], operation[:])
	binary.BigEndian.PutUint64(raw[40:48], uint64(result.CommitClock.WallTime))
	binary.BigEndian.PutUint32(raw[48:52], uint32(result.CommitClock.Logical))
	binary.BigEndian.PutUint64(raw[52:60], uint64(result.ClosedTimestamp.WallTime))
	binary.BigEndian.PutUint32(raw[60:64], uint32(result.ClosedTimestamp.Logical))
	binary.BigEndian.PutUint64(raw[64:72], uint64(result.AsOfFloor.WallTime))
	binary.BigEndian.PutUint32(raw[72:76], uint32(result.AsOfFloor.Logical))
	var flags uint32
	if result.AsOfArmed {
		flags |= clockProbeFlagAsOfArmed
	}
	binary.BigEndian.PutUint32(raw[76:80], flags)
	digest := sha256.Sum256(raw[:80])
	copy(raw[80:], digest[:])
	return raw, nil
}

// OpenClockProbeResponse authenticates and decodes a VBBACKCO clock probe reply.
func OpenClockProbeResponse(raw []byte, operation [sha256.Size]byte) (ClockProbeResult, error) {
	if len(raw) != ClockProbeResponseBytes || [8]byte(raw[:8]) != clockProbeResponse ||
		operation == ([sha256.Size]byte{}) || [sha256.Size]byte(raw[8:40]) != operation ||
		sha256.Sum256(raw[:80]) != [sha256.Size]byte(raw[80:]) {
		return ClockProbeResult{}, ErrLiveBackup
	}
	flags := binary.BigEndian.Uint32(raw[76:80])
	if flags&^clockProbeFlagAsOfArmed != 0 {
		return ClockProbeResult{}, ErrLiveBackup
	}
	result := ClockProbeResult{
		CommitClock: hlc.Timestamp{
			WallTime: int64(binary.BigEndian.Uint64(raw[40:48])),
			Logical:  int32(binary.BigEndian.Uint32(raw[48:52])),
		},
		ClosedTimestamp: hlc.Timestamp{
			WallTime: int64(binary.BigEndian.Uint64(raw[52:60])),
			Logical:  int32(binary.BigEndian.Uint32(raw[60:64])),
		},
		AsOfFloor: hlc.Timestamp{
			WallTime: int64(binary.BigEndian.Uint64(raw[64:72])),
			Logical:  int32(binary.BigEndian.Uint32(raw[72:76])),
		},
		AsOfArmed: flags&clockProbeFlagAsOfArmed != 0,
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
	binary.BigEndian.PutUint64(raw[120:128], uint64(request.SnapshotTimestamp.WallTime))
	binary.BigEndian.PutUint32(raw[128:132], uint32(request.SnapshotTimestamp.Logical))
	digest := sha256.Sum256(raw[:136])
	copy(raw[136:], digest[:])
	return raw, nil
}

// OpenConsistentLiveRequest authenticates and decodes a VBBACKU2 request frame.
func OpenConsistentLiveRequest(raw []byte) (ConsistentLiveRequest, error) {
	if len(raw) != ConsistentLiveRequestBytes || [8]byte(raw[:8]) != consistentLiveRequest ||
		sha256.Sum256(raw[:136]) != [sha256.Size]byte(raw[136:]) {
		return ConsistentLiveRequest{}, ErrLiveBackup
	}
	if binary.BigEndian.Uint32(raw[132:136]) != 0 {
		return ConsistentLiveRequest{}, ErrLiveBackup
	}
	request := ConsistentLiveRequest{
		LiveRequest: LiveRequest{
			Group:        openLiveGroup(raw[40:112]),
			SourceMember: binary.BigEndian.Uint64(raw[112:120]),
		},
		SnapshotTimestamp: hlc.Timestamp{
			WallTime: int64(binary.BigEndian.Uint64(raw[120:128])),
			Logical:  int32(binary.BigEndian.Uint32(raw[128:132])),
		},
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
	binary.BigEndian.PutUint64(raw[off:off+8], uint64(cut.SnapshotTimestamp.WallTime))
	binary.BigEndian.PutUint32(raw[off+8:off+12], uint32(cut.SnapshotTimestamp.Logical))
	binary.BigEndian.PutUint64(raw[off+12:off+20], uint64(cut.CutTimestamp.WallTime))
	binary.BigEndian.PutUint32(raw[off+20:off+24], uint32(cut.CutTimestamp.Logical))
	// raw[off+24:off+28] reserved zero
	digest := sha256.Sum256(raw[:consistentLiveResponseBodyEnd])
	copy(raw[consistentLiveResponseBodyEnd:], digest[:])
	return raw, nil
}

// OpenConsistentLiveResponse authenticates and decodes a VBBACKO2 response header.
func OpenConsistentLiveResponse(raw []byte, operation [sha256.Size]byte) (ConsistentGroupCut, error) {
	if len(raw) != ConsistentLiveResponseBytes || [8]byte(raw[:8]) != consistentLiveResponse ||
		operation == ([sha256.Size]byte{}) || [sha256.Size]byte(raw[8:40]) != operation ||
		sha256.Sum256(raw[:consistentLiveResponseBodyEnd]) != [sha256.Size]byte(raw[consistentLiveResponseBodyEnd:]) {
		return ConsistentGroupCut{}, ErrLiveBackup
	}
	cut := openGroupCut(raw[40 : 40+GroupCutBytes])
	off := 40 + GroupCutBytes
	snapTS := hlc.Timestamp{
		WallTime: int64(binary.BigEndian.Uint64(raw[off : off+8])),
		Logical:  int32(binary.BigEndian.Uint32(raw[off+8 : off+12])),
	}
	cutTS := hlc.Timestamp{
		WallTime: int64(binary.BigEndian.Uint64(raw[off+12 : off+20])),
		Logical:  int32(binary.BigEndian.Uint32(raw[off+20 : off+24])),
	}
	if binary.BigEndian.Uint32(raw[off+24:off+28]) != 0 ||
		!cut.Valid() || !validHLC(snapTS, true) || !validHLC(cutTS, false) ||
		(!snapTS.IsEmpty() && cutTS.Less(snapTS)) {
		return ConsistentGroupCut{}, ErrLiveBackup
	}
	return ConsistentGroupCut{
		Cut:               cut,
		SnapshotTimestamp: snapTS,
		CutTimestamp:      cutTS,
	}, nil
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
	binary.BigEndian.PutUint64(raw[44:52], uint64(floor.WallTime))
	binary.BigEndian.PutUint32(raw[52:56], uint32(floor.Logical))
	digest := sha256.Sum256(raw[:56])
	copy(raw[56:], digest[:])
	return raw, nil
}

// OpenConsistentLiveErrorResponse authenticates and decodes a VBBACKE2 refusal.
func OpenConsistentLiveErrorResponse(raw []byte, operation [sha256.Size]byte) (*ConsistentRemoteError, error) {
	if len(raw) != ConsistentLiveErrorBytes || [8]byte(raw[:8]) != consistentLiveError ||
		operation == ([sha256.Size]byte{}) || [sha256.Size]byte(raw[8:40]) != operation ||
		sha256.Sum256(raw[:56]) != [sha256.Size]byte(raw[56:]) {
		return nil, ErrLiveBackup
	}
	code := ConsistentErrorCode(binary.BigEndian.Uint32(raw[40:44]))
	floor := hlc.Timestamp{
		WallTime: int64(binary.BigEndian.Uint64(raw[44:52])),
		Logical:  int32(binary.BigEndian.Uint32(raw[52:56])),
	}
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
	if err = connection.SetWriteDeadline(client.WriteDeadline()); err != nil {
		return ClockProbeResult{}, liveExchangeError(err)
	}
	raw := AppendClockProbeRequest(request)
	if err = writeFull(connection, raw[:]); err != nil {
		return ClockProbeResult{}, liveExchangeError(err)
	}
	if err = connection.SetReadDeadline(client.ReadDeadline()); err != nil {
		return ClockProbeResult{}, liveExchangeError(err)
	}
	var magic [8]byte
	if _, err = io.ReadFull(connection, magic[:]); err != nil {
		return ClockProbeResult{}, liveExchangeError(err)
	}
	if magic == consistentLiveError {
		var errFrame [ConsistentLiveErrorBytes]byte
		copy(errFrame[:8], magic[:])
		if _, err = io.ReadFull(connection, errFrame[8:]); err != nil {
			return ClockProbeResult{}, liveExchangeError(err)
		}
		remoteErr, parseErr := OpenConsistentLiveErrorResponse(errFrame[:], request.Operation)
		if parseErr != nil {
			return ClockProbeResult{}, parseErr
		}
		return ClockProbeResult{}, remoteErr
	}
	if magic != clockProbeResponse {
		return ClockProbeResult{}, ErrLiveBackup
	}
	var response [ClockProbeResponseBytes]byte
	copy(response[:8], magic[:])
	if _, err = io.ReadFull(connection, response[8:]); err != nil {
		return ClockProbeResult{}, liveExchangeError(err)
	}
	result, err := OpenClockProbeResponse(response[:], request.Operation)
	if err != nil {
		return ClockProbeResult{}, err
	}
	var trailing [1]byte
	n, trailingErr := connection.Read(trailing[:])
	if n != 0 || trailingErr == nil {
		return ClockProbeResult{}, liveExchangeError(trailingErr)
	}
	if networkErr, ok := trailingErr.(net.Error); ok && networkErr.Timeout() {
		return ClockProbeResult{}, liveExchangeError(trailingErr)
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
	if err = connection.SetWriteDeadline(client.WriteDeadline()); err != nil {
		return ConsistentGroupCut{}, err
	}
	raw, err := AppendConsistentLiveRequest(request)
	if err != nil {
		return ConsistentGroupCut{}, err
	}
	if err = writeFull(connection, raw[:]); err != nil {
		return ConsistentGroupCut{}, liveExchangeError(err)
	}
	if err = connection.SetReadDeadline(client.ReadDeadline()); err != nil {
		return ConsistentGroupCut{}, err
	}
	var magic [8]byte
	if _, err = io.ReadFull(connection, magic[:]); err != nil {
		return ConsistentGroupCut{}, liveExchangeError(err)
	}
	if magic == consistentLiveError {
		var errFrame [ConsistentLiveErrorBytes]byte
		copy(errFrame[:8], magic[:])
		if _, err = io.ReadFull(connection, errFrame[8:]); err != nil {
			return ConsistentGroupCut{}, liveExchangeError(err)
		}
		remoteErr, parseErr := OpenConsistentLiveErrorResponse(errFrame[:], request.Operation)
		if parseErr != nil {
			return ConsistentGroupCut{}, parseErr
		}
		return ConsistentGroupCut{}, remoteErr
	}
	if magic != consistentLiveResponse {
		return ConsistentGroupCut{}, ErrLiveBackup
	}
	var response [ConsistentLiveResponseBytes]byte
	copy(response[:8], magic[:])
	if _, err = io.ReadFull(connection, response[8:]); err != nil {
		return ConsistentGroupCut{}, liveExchangeError(err)
	}
	ccut, err := OpenConsistentLiveResponse(response[:], request.Operation)
	if err != nil || ccut.Cut.Group != request.Group || ccut.Cut.SourceMember != request.SourceMember ||
		ccut.SnapshotTimestamp != request.SnapshotTimestamp {
		return ConsistentGroupCut{}, ErrLiveBackup
	}
	if !request.SnapshotTimestamp.IsEmpty() && ccut.CutTimestamp.Less(request.SnapshotTimestamp) {
		return ConsistentGroupCut{}, ErrConsistentTimestamp
	}
	digest := acquireBackupSHA256()
	var buffer [32 << 10]byte
	remaining := ccut.Cut.ArtifactBytes
	streamTerminal := false
	for remaining != 0 {
		if cause := context.Cause(ctx); cause != nil {
			releaseBackupSHA256(digest)
			return ConsistentGroupCut{}, cause
		}
		if err = connection.SetReadDeadline(client.ReadDeadline()); err != nil {
			releaseBackupSHA256(digest)
			return ConsistentGroupCut{}, err
		}
		chunk := buffer[:min(uint64(len(buffer)), remaining)]
		n, readErr := io.ReadFull(connection, chunk)
		if n > 0 {
			if writeErr := writeFull(destination, chunk[:n]); writeErr != nil {
				releaseBackupSHA256(digest)
				return ConsistentGroupCut{}, writeErr
			}
			_, _ = digest.h.Write(chunk[:n])
			remaining -= uint64(n)
		}
		if readErr != nil && remaining != 0 {
			releaseBackupSHA256(digest)
			return ConsistentGroupCut{}, liveExchangeError(readErr)
		}
		streamTerminal = readErr != nil
	}
	var got [sha256.Size]byte
	digest.h.Sum(got[:0])
	releaseBackupSHA256(digest)
	if got != ccut.Cut.ArtifactHash {
		return ConsistentGroupCut{}, ErrLiveBackup
	}
	if streamTerminal {
		return ccut, nil
	}
	var trailing [1]byte
	n, trailingErr := connection.Read(trailing[:])
	if n != 0 || trailingErr == nil {
		return ConsistentGroupCut{}, liveExchangeError(trailingErr)
	}
	if networkErr, ok := trailingErr.(net.Error); ok && networkErr.Timeout() {
		return ConsistentGroupCut{}, liveExchangeError(trailingErr)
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
