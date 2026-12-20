package splitartifact

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"io"

	"github.com/thesyncim/vibedb/internal/rafttransport"
)

type StreamOptions struct {
	// Receipt streams end at an explicit terminal frame. Restart
	// from byte zero after a failure, since each request opens a fresh cut.
	Receipts      bool
	Opener        rafttransport.SnapshotStreamOpener
	SourceNode    rafttransport.NodeID
	Identity      Identity
	ReadDeadline  rafttransport.DeadlineFunc
	WriteDeadline rafttransport.DeadlineFunc
	ChunkBytes    uint32
	MaxReconnects int
	Workspace     []byte
}

// Stream is a bounded retrying io.ReadCloser. A transport chunk is fully read
// and checksummed before any of its bytes become visible to the artifact
// verifier. Reconnect therefore resumes at the first byte not yet validated.
type Stream struct {
	header     [RequestBytes]byte
	ctx        context.Context
	options    StreamOptions
	connection rafttransport.PeerConnection
	buffer     []byte
	cursor     int
	offset     uint64
	reconnects int
	complete   bool
	closed     bool
}

func OpenStream(ctx context.Context, options StreamOptions) (*Stream, error) {
	return openStreamInto(new(Stream), ctx, options)
}

// ReceiptTransfer is caller-owned scratch for one concurrent transfer.
// Copy clears borrowed handles on return, including error paths.
type ReceiptTransfer struct{ stream Stream }

func (transfer *ReceiptTransfer) Copy(ctx context.Context, options StreamOptions, dst io.Writer) error {
	if transfer == nil || !options.Receipts || dst == nil {
		return ErrProtocol
	}
	ws := &transfer.stream
	defer func() { *ws = Stream{} }()
	s, err := openStreamInto(ws, ctx, options)
	if err != nil {
		return err
	}
	defer s.Close()
	_, err = s.WriteTo(dst)
	return err
}

func openStreamInto(stream *Stream, ctx context.Context, options StreamOptions) (*Stream, error) {
	if options.Receipts && (options.MaxReconnects != 0 || options.Identity.ArtifactBytes != ReceiptStreamMarker) || ctx == nil || options.Opener == nil || options.SourceNode == (rafttransport.NodeID{}) ||
		!options.Identity.Valid() || options.ReadDeadline == nil || options.WriteDeadline == nil ||
		options.ChunkBytes < MinChunkBytes || options.ChunkBytes > AbsoluteMaxChunkBytes ||
		options.MaxReconnects < 0 || options.MaxReconnects > AbsoluteMaxReconnects ||
		cap(options.Workspace) < int(options.ChunkBytes) {
		return nil, ErrBound
	}
	options.Workspace = options.Workspace[:options.ChunkBytes]
	stream.ctx, stream.options = ctx, options
	return stream, nil
}

func (stream *Stream) Read(dst []byte) (int, error) {
	if stream == nil || stream.closed {
		return 0, ErrProtocol
	}
	if len(dst) == 0 {
		return 0, nil
	}
	for stream.cursor == len(stream.buffer) {
		stream.buffer, stream.cursor = nil, 0
		if stream.complete {
			return 0, io.EOF
		}
		if err := stream.nextChunk(); err != nil {
			if stream.options.Receipts && errors.Is(err, io.EOF) {
				return 0, io.ErrUnexpectedEOF
			}
			return 0, err
		}
	}
	n := copy(dst, stream.buffer[stream.cursor:])
	stream.cursor += n
	return n, nil
}

// WriteTo drains verified chunks straight into a durable sink. Do not copy
// through another buffer or interpret a dropped connection as a complete cut.
func (stream *Stream) WriteTo(dst io.Writer) (int64, error) {
	if stream == nil || stream.closed {
		return 0, ErrProtocol
	}
	var copied int64
	for {
		if stream.cursor < len(stream.buffer) {
			p := stream.buffer[stream.cursor:]
			n, err := dst.Write(p)
			if n < 0 || n > len(p) {
				return copied, io.ErrShortWrite
			}
			copied += int64(n)
			stream.cursor += n
			if err != nil {
				return copied, err
			}
			if n != len(p) {
				return copied, io.ErrShortWrite
			}
		}
		if stream.complete {
			return copied, nil
		}
		stream.cursor = 0
		stream.buffer = nil
		if err := stream.nextChunk(); err != nil {
			if errors.Is(err, io.EOF) {
				return copied, io.ErrUnexpectedEOF
			}
			return copied, err
		}
	}
}

func (stream *Stream) Close() error {
	if stream == nil || stream.closed {
		return nil
	}
	stream.closed = true
	if stream.connection != nil {
		return stream.connection.Close()
	}
	return nil
}

func (stream *Stream) nextChunk() error {
	for {
		if stream.connection == nil {
			if err := stream.connect(); err != nil {
				if cause := context.Cause(stream.ctx); cause != nil {
					return cause
				}
				if !IsRetryable(err) || stream.reconnects == stream.options.MaxReconnects {
					return err
				}
				stream.reconnects++
				continue
			}
		}
		chunk, complete, err := stream.readChunk()
		if err == nil {
			stream.buffer = chunk
			stream.complete = complete
			return nil
		}
		_ = stream.connection.Close()
		stream.connection = nil
		if cause := context.Cause(stream.ctx); cause != nil {
			return cause
		}
		if !IsRetryable(err) || stream.reconnects == stream.options.MaxReconnects {
			return err
		}
		stream.reconnects++
	}
}

func (stream *Stream) connect() error {
	connection, err := stream.options.Opener.OpenSnapshot(stream.ctx, stream.options.SourceNode)
	if err != nil {
		return err
	}
	if connection == nil || connection.TrafficClass() != rafttransport.TrafficSnapshot || stream.options.Receipts && connection.PeerIdentity().Node != stream.options.SourceNode {
		if connection != nil {
			_ = connection.Close()
		}
		return ErrUnauthorized
	}
	request := request{Receipts: stream.options.Receipts, Identity: stream.options.Identity, Offset: stream.offset,
		ChunkBytes: stream.options.ChunkBytes}
	encoded, err := appendRequest(stream.header[:0], request)
	if err == nil {
		when := stream.options.WriteDeadline()
		if when.IsZero() {
			err = ErrBound
		} else if err = connection.SetWriteDeadline(when); err == nil {
			err = writeFull(connection, encoded)
		}
	}
	if err != nil {
		_ = connection.Close()
		return err
	}
	stream.connection = connection
	return nil
}

func (stream *Stream) readChunk() ([]byte, bool, error) {
	when := stream.options.ReadDeadline()
	if when.IsZero() {
		return nil, false, ErrBound
	}
	if err := stream.connection.SetReadDeadline(when); err != nil {
		return nil, false, err
	}
	raw := stream.header[:ResponseBytes]
	if _, err := io.ReadFull(stream.connection, raw[:]); err != nil {
		return nil, false, err
	}
	if !bytes.Equal(raw[:8], responseMagic[:]) || !allZero(raw[9:16]) ||
		!allZero(raw[36:40]) || binary.BigEndian.Uint64(raw[16:24]) != stream.offset ||
		binary.BigEndian.Uint64(raw[24:32]) != stream.options.Identity.ArtifactBytes {
		return nil, false, ErrChunk
	}
	length := binary.BigEndian.Uint32(raw[32:36])
	if raw[8] == responseComplete && !stream.options.Receipts || raw[8] == responseReceipts && stream.options.Receipts {
		empty := sha256.Sum256(nil)
		if length != 0 || !stream.options.Receipts && stream.offset != stream.options.Identity.ArtifactBytes ||
			!bytes.Equal(raw[40:72], empty[:]) {
			return nil, false, ErrChunk
		}
		return nil, true, nil
	}
	limit := stream.options.Identity.ArtifactBytes
	if stream.options.Receipts {
		limit = maxReceiptOffset
	}
	if raw[8] != responseChunk || length == 0 || length > stream.options.ChunkBytes ||
		stream.offset > limit || uint64(length) > limit-stream.offset {
		return nil, false, ErrChunk
	}
	chunk := stream.options.Workspace[:length]
	if _, err := io.ReadFull(stream.connection, chunk); err != nil {
		return nil, false, err
	}
	want := sha256.Sum256(chunk)
	if !bytes.Equal(raw[40:72], want[:]) {
		return nil, false, ErrChunk
	}
	stream.offset += uint64(length)
	return chunk, false, nil
}

var _ io.ReadCloser = (*Stream)(nil)

func IsRetryable(err error) bool {
	return err != nil && !errors.Is(err, ErrProtocol) && !errors.Is(err, ErrUnauthorized) &&
		!errors.Is(err, ErrBound) && !errors.Is(err, ErrChunk)
}
