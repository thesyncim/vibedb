package clusterbackup

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"time"

	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/rafttransport"
)

const (
	LiveRequestBytes   = 160
	LiveResponseBytes  = liveResponseCutEnd + sha256.Size
	liveResponseCutEnd = 40 + GroupCutBytes
)

var (
	ErrLiveBackup = errors.New("clusterbackup: live backup exchange")
	liveRequest   = [8]byte{'V', 'B', 'B', 'A', 'C', 'K', 'U', 'P'}
	liveResponse  = [8]byte{'V', 'B', 'B', 'A', 'C', 'K', 'O', 'K'}
)

func LiveRequestDiscriminator() [8]byte { return liveRequest }

type LiveRequest struct {
	Operation    [sha256.Size]byte
	Group        raftmember.GroupKey
	SourceMember uint64
}

func (request LiveRequest) Valid() bool {
	return request.Operation != ([sha256.Size]byte{}) && validGroup(request.Group) && request.SourceMember != 0
}

func appendLiveRequestFrame(magic [8]byte, request LiveRequest) (raw [LiveRequestBytes]byte) {
	copy(raw[:8], magic[:])
	copy(raw[8:40], request.Operation[:])
	appendGroup(raw[40:40], request.Group)
	binary.BigEndian.PutUint64(raw[112:120], request.SourceMember)
	digest := sha256.Sum256(raw[:128])
	copy(raw[128:], digest[:])
	return raw
}

func openLiveRequestFrame(raw []byte, magic [8]byte) (LiveRequest, error) {
	if len(raw) != LiveRequestBytes || [8]byte(raw[:8]) != magic ||
		sha256.Sum256(raw[:128]) != [sha256.Size]byte(raw[128:]) {
		return LiveRequest{}, ErrLiveBackup
	}
	request := LiveRequest{Group: openLiveGroup(raw[40:112]), SourceMember: binary.BigEndian.Uint64(raw[112:120])}
	copy(request.Operation[:], raw[8:40])
	if !request.Valid() || binary.BigEndian.Uint64(raw[120:128]) != 0 {
		return LiveRequest{}, ErrLiveBackup
	}
	return request, nil
}

func AppendLiveRequest(request LiveRequest) [LiveRequestBytes]byte {
	return appendLiveRequestFrame(liveRequest, request)
}

func OpenLiveRequest(raw []byte) (LiveRequest, error) {
	return openLiveRequestFrame(raw, liveRequest)
}

func openLiveGroup(raw []byte) (group raftmember.GroupKey) {
	copy(group.ClusterID[:], raw[:16])
	copy(group.ClusterIncarnation[:], raw[16:32])
	group.TopologyRecoveryEpoch = binary.BigEndian.Uint64(raw[32:40])
	copy(group.ShardIncarnation[:], raw[40:56])
	copy(group.GroupID[:], raw[56:72])
	return group
}

func AppendLiveResponse(operation [sha256.Size]byte, cut GroupCut) (raw [LiveResponseBytes]byte) {
	copy(raw[:8], liveResponse[:])
	copy(raw[8:40], operation[:])
	appendGroupCut(raw[40:liveResponseCutEnd], cut)
	digest := sha256.Sum256(raw[:liveResponseCutEnd])
	copy(raw[liveResponseCutEnd:], digest[:])
	return raw
}

func OpenLiveResponse(raw []byte, operation [sha256.Size]byte) (GroupCut, error) {
	if len(raw) != LiveResponseBytes || [8]byte(raw[:8]) != liveResponse ||
		[sha256.Size]byte(raw[8:40]) != operation ||
		sha256.Sum256(raw[:liveResponseCutEnd]) != [sha256.Size]byte(raw[liveResponseCutEnd:]) {
		return GroupCut{}, ErrLiveBackup
	}
	cut := openGroupCut(raw[40:liveResponseCutEnd])
	if !cut.Valid() {
		return GroupCut{}, ErrLiveBackup
	}
	return cut, nil
}

type LiveClient struct {
	Open                        func(context.Context) (rafttransport.PeerConnection, error)
	ReadDeadline, WriteDeadline rafttransport.DeadlineFunc
	// Limiter optionally caps bytes/sec streamed over the wire.
	Limiter *RateLimiter
	// Retry optionally retries transient connection/handshake errors before any
	// artifact byte is written to destination.
	Retry RetryPolicy
}

func (client LiveClient) Export(ctx context.Context, request LiveRequest, destination io.Writer) (GroupCut, error) {
	if ctx == nil || !request.Valid() || destination == nil || client.Open == nil ||
		client.ReadDeadline == nil || client.WriteDeadline == nil {
		return GroupCut{}, ErrLiveBackup
	}
	if cause := context.Cause(ctx); cause != nil {
		return GroupCut{}, cause
	}
	reqRaw := AppendLiveRequest(request)
	var connection rafttransport.PeerConnection
	var cut GroupCut
	if err := Retry(ctx, client.Retry, func(_ int) error {
		conn, err := client.Open(ctx)
		if err != nil || conn == nil {
			return liveExchangeError(err)
		}
		stopCancel := context.AfterFunc(ctx, func() {
			_ = conn.SetDeadline(time.Now())
			_ = conn.Close()
		})
		var response [LiveResponseBytes]byte
		if err = openFramedReply(ctx, conn, client.WriteDeadline, client.ReadDeadline, reqRaw[:], request.Operation, liveResponse, response[:], true); err != nil {
			stopCancel()
			_ = conn.Close()
			return err
		}
		openedCut, err := OpenLiveResponse(response[:], request.Operation)
		if err != nil || openedCut.Group != request.Group || openedCut.SourceMember != request.SourceMember {
			stopCancel()
			_ = conn.Close()
			return ErrLiveBackup
		}
		stopCancel()
		connection = conn
		cut = openedCut
		return nil
	}); err != nil {
		return GroupCut{}, err
	}
	defer connection.Close()
	stopCancel := context.AfterFunc(ctx, func() {
		_ = connection.SetDeadline(time.Now())
		_ = connection.Close()
	})
	defer stopCancel()

	throttledDst := ThrottleWriter(ctx, destination, client.Limiter)
	if err := streamVerifiedArtifact(ctx, connection, client.ReadDeadline, throttledDst, cut.ArtifactBytes, cut.ArtifactHash, true); err != nil {
		return GroupCut{}, err
	}
	return cut, nil
}

func exchangeErrOrCancel(ctx context.Context, err error, checkCancel bool) error {
	if checkCancel {
		if cause := context.Cause(ctx); cause != nil {
			return cause
		}
	}
	return liveExchangeError(err)
}

func openFramedReply(
	ctx context.Context,
	conn rafttransport.PeerConnection,
	writeDeadline, readDeadline rafttransport.DeadlineFunc,
	reqRaw []byte,
	operation [sha256.Size]byte,
	wantMagic [8]byte,
	replyBuf []byte,
	checkCancel bool,
) error {
	if err := conn.SetWriteDeadline(writeDeadline()); err != nil {
		return err
	}
	if err := writeFull(conn, reqRaw); err != nil {
		return exchangeErrOrCancel(ctx, err, checkCancel)
	}
	if err := conn.SetReadDeadline(readDeadline()); err != nil {
		return err
	}
	var magic [8]byte
	if _, err := io.ReadFull(conn, magic[:]); err != nil {
		return exchangeErrOrCancel(ctx, err, checkCancel)
	}
	if magic == consistentLiveError {
		var errFrame [ConsistentLiveErrorBytes]byte
		copy(errFrame[:8], magic[:])
		if _, err := io.ReadFull(conn, errFrame[8:]); err != nil {
			return exchangeErrOrCancel(ctx, err, checkCancel)
		}
		remoteErr, parseErr := OpenConsistentLiveErrorResponse(errFrame[:], operation)
		if parseErr != nil {
			return parseErr
		}
		return remoteErr
	}
	if magic != wantMagic {
		return ErrLiveBackup
	}
	copy(replyBuf[:8], magic[:])
	if _, err := io.ReadFull(conn, replyBuf[8:]); err != nil {
		return exchangeErrOrCancel(ctx, err, checkCancel)
	}
	return nil
}

func streamVerifiedArtifact(
	ctx context.Context,
	conn rafttransport.PeerConnection,
	readDeadline rafttransport.DeadlineFunc,
	dst io.Writer,
	expectedBytes uint64,
	expectedHash [sha256.Size]byte,
	checkCancel bool,
) error {
	digest := acquireBackupSHA256()
	defer releaseBackupSHA256(digest)
	var buffer [32 << 10]byte
	remaining := expectedBytes
	streamTerminal := false
	for remaining != 0 {
		if cause := context.Cause(ctx); cause != nil {
			return cause
		}
		if err := conn.SetReadDeadline(readDeadline()); err != nil {
			return err
		}
		chunk := buffer[:min(uint64(len(buffer)), remaining)]
		n, readErr := io.ReadFull(conn, chunk)
		if n > 0 {
			if writeErr := writeFull(dst, chunk[:n]); writeErr != nil {
				return writeErr
			}
			_, _ = digest.h.Write(chunk[:n])
			remaining -= uint64(n)
		}
		if readErr != nil && remaining != 0 {
			return exchangeErrOrCancel(ctx, readErr, checkCancel)
		}
		streamTerminal = readErr != nil
	}
	var got [sha256.Size]byte
	digest.h.Sum(got[:0])
	if got != expectedHash {
		return ErrLiveBackup
	}
	if streamTerminal {
		return nil
	}
	return checkTrailingEOF(conn)
}

func checkTrailingEOF(conn rafttransport.PeerConnection) error {
	var trailing [1]byte
	n, trailingErr := conn.Read(trailing[:])
	if n != 0 || trailingErr == nil {
		return liveExchangeError(trailingErr)
	}
	if networkErr, ok := trailingErr.(net.Error); ok && networkErr.Timeout() {
		return liveExchangeError(trailingErr)
	}
	return nil
}

func writeFull(writer io.Writer, raw []byte) error {
	for len(raw) != 0 {
		n, err := writer.Write(raw)
		if n < 0 || n > len(raw) {
			return io.ErrShortWrite
		}
		raw = raw[n:]
		if err != nil {
			return err
		}
		if n == 0 {
			return io.ErrNoProgress
		}
	}
	return nil
}

// liveExchangeError reports a failed backup exchange on one line: the
// transport cause after ErrLiveBackup, which it still matches.
func liveExchangeError(cause error) error {
	if cause == nil {
		return ErrLiveBackup
	}
	return fmt.Errorf("%w: %w", ErrLiveBackup, cause)
}
