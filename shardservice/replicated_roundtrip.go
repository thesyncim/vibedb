package shardservice

import (
	"context"
	"errors"
	"io"
	"net"
	"time"

	"github.com/thesyncim/vibedb/internal/raftservice"
)

// RoundTripReplicated performs one exact request/response exchange. Any
// Propose transport error is outcome-unknown because the peer may have admitted
// the complete frame before the connection failed. The request prefix encodes
// with a fresh arena; holders of a persistent native stream should use the
// same exchange with the stream's owned encoder instead.
func RoundTripReplicated(
	ctx context.Context,
	conn net.Conn,
	request *ReplicatedRequest,
) (*ReplicatedResponse, error) {
	var enc FrameEncoder
	return roundTripReplicated(ctx, conn, conn, request, &enc, nil)
}

// RoundTripReplicated performs one exact request/response exchange using this
// encoder's owned request arena. The encoder must be exclusively held for the
// call; persistent authenticated streams keep one alongside their connection.
func (f *FrameEncoder) RoundTripReplicated(
	ctx context.Context,
	conn net.Conn,
	request *ReplicatedRequest,
) (*ReplicatedResponse, error) {
	if f == nil {
		return nil, ErrReplicatedWire
	}
	return roundTripReplicated(ctx, conn, conn, request, f, nil)
}

// RoundTripReplicatedReader is RoundTripReplicated reading responses from r
// (typically a per-connection bufio.Reader wrapping conn so header and body
// coalesce into one TLS read). The caller exclusively holds conn, r, and f.
func (f *FrameEncoder) RoundTripReplicatedReader(
	ctx context.Context,
	conn net.Conn,
	r io.Reader,
	request *ReplicatedRequest,
) (*ReplicatedResponse, error) {
	if f == nil || r == nil {
		return nil, ErrReplicatedWire
	}
	return roundTripReplicated(ctx, conn, r, request, f, nil)
}

// RoundTripReplicatedReaderCachedDeadline is RoundTripReplicatedReader that
// tracks the deadline currently installed on conn in *installedDeadline so
// consecutive round trips sharing the same deadline (or no deadline) avoid
// redundant SetDeadline calls. The caller exclusively holds conn, r, f, and
// installedDeadline.
func (f *FrameEncoder) RoundTripReplicatedReaderCachedDeadline(
	ctx context.Context,
	conn net.Conn,
	r io.Reader,
	request *ReplicatedRequest,
	installedDeadline *time.Time,
) (*ReplicatedResponse, error) {
	if f == nil || r == nil {
		return nil, ErrReplicatedWire
	}
	return roundTripReplicated(ctx, conn, r, request, f, installedDeadline)
}

// roundTripReplicated is RoundTripReplicated with an explicit encoder for the
// request prefix and response reader. enc and r must be exclusively held.
func roundTripReplicated(
	ctx context.Context,
	conn net.Conn,
	r io.Reader,
	request *ReplicatedRequest,
	enc *FrameEncoder,
	installedDeadline *time.Time,
) (*ReplicatedResponse, error) {
	if ctx == nil || conn == nil || r == nil || request == nil {
		return nil, ErrReplicatedWire
	}
	if deadline, ok := ctx.Deadline(); ok {
		if installedDeadline == nil || !installedDeadline.Equal(deadline) {
			if err := conn.SetDeadline(deadline); err != nil {
				return nil, err
			}
			if installedDeadline != nil {
				*installedDeadline = deadline
			}
		}
	} else if installedDeadline != nil && !installedDeadline.IsZero() {
		if err := conn.SetDeadline(time.Time{}); err != nil {
			return nil, err
		}
		*installedDeadline = time.Time{}
	}
	// Uncancellable contexts need no trip arm: the callback could never fire.
	if ctx.Done() != nil {
		cancelDone := make(chan struct{})
		stop := context.AfterFunc(ctx, func() {
			_ = conn.SetDeadline(time.Now())
			close(cancelDone)
		})
		defer func() {
			if !stop() {
				<-cancelDone
				if installedDeadline != nil {
					*installedDeadline = time.Unix(0, 1)
				}
			}
		}()
	}
	if err := enc.EncodeReplicatedRequestBorrowed(conn, request); err != nil {
		if request.Operation == ReplicatedPropose {
			return nil, &raftservice.UnknownOutcomeError{
				Command: append([]byte(nil), request.Command...), Cause: err,
			}
		}
		if request.Operation == ReplicatedMembership {
			return nil, errors.Join(raftservice.ErrOutcomeUnknown, err)
		}
		return nil, err
	}
	maximumResponse, boundErr := maximumReplicatedResponseBodyValidated(request)
	if boundErr != nil {
		return nil, boundErr
	}
	response, err := decodeReplicatedResponseLimit(r, maximumResponse)
	if err != nil && request.Operation == ReplicatedPropose {
		return nil, &raftservice.UnknownOutcomeError{
			Command: append([]byte(nil), request.Command...), Cause: err,
		}
	}
	if err != nil && request.Operation == ReplicatedMembership {
		return nil, errors.Join(raftservice.ErrOutcomeUnknown, err)
	}
	return response, err
}

// replicatedIntentRefusal refuses a read that met an active intent, naming
// the intent's owner when the read knows it.
