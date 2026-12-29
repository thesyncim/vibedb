package pgdump

import (
	"context"
	"io"
	"net"
	"time"

	extpgdump "github.com/thesyncim/vibedb-ext/pgdump"
)

// Default batch and deferred post-data limits.
const (
	DefaultBatchSize        = extpgdump.DefaultBatchSize
	DefaultMaxBatchBytes    = extpgdump.DefaultMaxBatchBytes
	DefaultInsertBatchRows  = extpgdump.DefaultInsertBatchRows
	DefaultMaxDeferredBytes = extpgdump.DefaultMaxDeferredBytes
	PhasePostData           = extpgdump.PhasePostData
	MaxRecordedFailures     = extpgdump.MaxRecordedFailures
)

// Sentinel errors for unsupported importer options.
var (
	ErrContinueOnErrorUnsupported = extpgdump.ErrContinueOnErrorUnsupported
	ErrBulkUnsupported            = extpgdump.ErrBulkUnsupported
)

// Re-exported types from github.com/thesyncim/vibedb-ext/pgdump.
type (
	Stats          = extpgdump.Stats
	Failure        = extpgdump.Failure
	Progress       = extpgdump.Progress
	Options        = extpgdump.Options
	Option         = extpgdump.Option
	ChunkKind      = extpgdump.ChunkKind
	CopyHeader     = extpgdump.CopyHeader
	StreamReader   = extpgdump.StreamReader
	CopyField      = extpgdump.CopyField
	CopyRowScratch = extpgdump.CopyRowScratch
	PGError        = extpgdump.PGError
)

// Re-exported ChunkKind constants.
const (
	ChunkSQL  = extpgdump.ChunkSQL
	ChunkCopy = extpgdump.ChunkCopy
)

func WithBatchSize(rows int) Option         { return extpgdump.WithBatchSize(rows) }
func WithMaxBatchBytes(n int) Option        { return extpgdump.WithMaxBatchBytes(n) }
func WithInsertBatchRows(rows int) Option   { return extpgdump.WithInsertBatchRows(rows) }
func WithSkipUnsupported(skip bool) Option  { return extpgdump.WithSkipUnsupported(skip) }
func WithBulk(bulk bool) Option             { return extpgdump.WithBulk(bulk) }
func WithMaxDeferredBytes(n int) Option     { return extpgdump.WithMaxDeferredBytes(n) }
func WithContinueOnError(on bool) Option    { return extpgdump.WithContinueOnError(on) }
func WithOnFailure(fn func(Failure)) Option { return extpgdump.WithOnFailure(fn) }
func WithOnSkipped(fn func(string, error)) Option {
	return extpgdump.WithOnSkipped(fn)
}
func WithProgress(interval time.Duration, fn func(Progress)) Option {
	return extpgdump.WithProgress(interval, fn)
}

func NewStreamReader(r io.Reader) *StreamReader { return extpgdump.NewStreamReader(r) }
func IsCopyTerminator(line []byte) bool         { return extpgdump.IsCopyTerminator(line) }
func DecodeCopyRow(line []byte, dst *CopyRowScratch) error {
	return extpgdump.DecodeCopyRow(line, dst)
}
func AppendPGArrayToJSON(dst, src []byte) ([]byte, error) {
	return extpgdump.AppendPGArrayToJSON(dst, src)
}
func ImportPGWire(ctx context.Context, dsn string, r io.Reader, opts ...Option) (Stats, error) {
	return extpgdump.ImportPGWire(ctx, dsn, r, opts...)
}
func ImportPGWireConn(
	ctx context.Context,
	rw io.ReadWriter,
	user, database, password string,
	r io.Reader,
	opts ...Option,
) (Stats, error) {
	return extpgdump.ImportPGWireConn(ctx, rw, user, database, password, r, opts...)
}
func PingLocal(conn net.Conn, user, database string) error {
	return extpgdump.PingLocal(conn, user, database)
}

func resolveOptions(opts []Option) Options { return extpgdump.ResolveOptions(opts) }
func truncateSnippet(s string, maxLen int) string {
	return extpgdump.TruncateSnippet(s, maxLen)
}
