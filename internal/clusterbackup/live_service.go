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

func AppendLiveRequest(request LiveRequest) (raw [LiveRequestBytes]byte) {
	copy(raw[:8], liveRequest[:])
	copy(raw[8:40], request.Operation[:])
	appendGroup(raw[40:40], request.Group)
	binary.BigEndian.PutUint64(raw[112:120], request.SourceMember)
	digest := sha256.Sum256(raw[:128])
	copy(raw[128:], digest[:])
	return raw
}

func OpenLiveRequest(raw []byte) (LiveRequest, error) {
	if len(raw) != LiveRequestBytes || [8]byte(raw[:8]) != liveRequest ||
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
		if err = conn.SetWriteDeadline(client.WriteDeadline()); err != nil {
			stopCancel()
			_ = conn.Close()
			return err
		}
		raw := AppendLiveRequest(request)
		if err = writeFull(conn, raw[:]); err != nil {
			stopCancel()
			_ = conn.Close()
			if cause := context.Cause(ctx); cause != nil {
				return cause
			}
			return liveExchangeError(err)
		}
		if err = conn.SetReadDeadline(client.ReadDeadline()); err != nil {
			stopCancel()
			_ = conn.Close()
			return err
		}
		var response [LiveResponseBytes]byte
		if _, err = io.ReadFull(conn, response[:8]); err == nil && [8]byte(response[:8]) == consistentLiveError {
			// A typed refusal sent before any artifact byte, such as busy
			// stream slots.
			var errFrame [ConsistentLiveErrorBytes]byte
			copy(errFrame[:8], response[:8])
			_, err = io.ReadFull(conn, errFrame[8:])
			stopCancel()
			_ = conn.Close()
			if err != nil {
				return fmt.Errorf("%w: %w", ErrLiveBackup, err)
			}
			remoteErr, parseErr := OpenConsistentLiveErrorResponse(errFrame[:], request.Operation)
			if parseErr != nil {
				return parseErr
			}
			return remoteErr
		}
		if err == nil {
			_, err = io.ReadFull(conn, response[8:])
		}
		if err != nil {
			stopCancel()
			_ = conn.Close()
			if cause := context.Cause(ctx); cause != nil {
				return cause
			}
			return liveExchangeError(err)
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
	digest := sha256.New()
	var buffer [32 << 10]byte
	remaining := cut.ArtifactBytes
	streamTerminal := false
	for remaining != 0 {
		if cause := context.Cause(ctx); cause != nil {
			return GroupCut{}, cause
		}
		if err := connection.SetReadDeadline(client.ReadDeadline()); err != nil {
			return GroupCut{}, err
		}
		chunk := buffer[:min(uint64(len(buffer)), remaining)]
		n, readErr := io.ReadFull(connection, chunk)
		if n > 0 {
			if writeErr := writeFull(throttledDst, chunk[:n]); writeErr != nil {
				return GroupCut{}, writeErr
			}
			_, _ = digest.Write(chunk[:n])
			remaining -= uint64(n)
		}
		if readErr != nil && remaining != 0 {
			if cause := context.Cause(ctx); cause != nil {
				return GroupCut{}, cause
			}
			return GroupCut{}, liveExchangeError(readErr)
		}
		streamTerminal = readErr != nil
	}
	var got [sha256.Size]byte
	copy(got[:], digest.Sum(nil))
	if got != cut.ArtifactHash {
		return GroupCut{}, ErrLiveBackup
	}
	if streamTerminal {
		return cut, nil
	}
	var trailing [1]byte
	n, trailingErr := connection.Read(trailing[:])
	if n != 0 || trailingErr == nil {
		return GroupCut{}, liveExchangeError(trailingErr)
	}
	if networkErr, ok := trailingErr.(net.Error); ok && networkErr.Timeout() {
		return GroupCut{}, liveExchangeError(trailingErr)
	}
	return cut, nil
}

func writeFull(writer io.Writer, raw []byte) error {
	for len(raw) != 0 {
		n, err := writer.Write(raw)
		if n > 0 {
			raw = raw[n:]
		}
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
