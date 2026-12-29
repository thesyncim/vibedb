package pgwire

import (
	"bufio"
	"io"

	"github.com/thesyncim/vibekit/pgproto"
)

var (
	errMessageTooLarge = pgproto.ErrMessageTooLarge
	errBadLength       = pgproto.ErrBadLength
	errTruncated       = pgproto.ErrTruncated
	errUnterminated    = pgproto.ErrUnterminated
	errTrailing        = pgproto.ErrTrailing
	errNameTooLong     = pgproto.ErrNameTooLong
	errImpossibleCount = pgproto.ErrImpossibleCount
)

type reader struct {
	br            *bufio.Reader
	inner         *pgproto.Reader
	extraReceived int64
}

func newReader(r io.Reader, bufSize int) *reader {
	br := bufio.NewReaderSize(r, bufSize)
	return &reader{
		br:    br,
		inner: pgproto.NewReader(br, br.Size()),
	}
}

func (r *reader) reset(src io.Reader) {
	r.br.Reset(src)
	r.inner.Reset(r.br)
	r.extraReceived = 0
}

func (r *reader) received() int64 {
	if r == nil || r.inner == nil {
		return 0
	}
	return r.inner.Received() + r.extraReceived
}
func (r *reader) addReceived(n int64) { r.extraReceived += n }
func (r *reader) discardPending() {
	if r != nil && r.inner != nil {
		r.inner.DiscardPending()
	}
}
func (r *reader) buffered() int {
	if r == nil || r.inner == nil {
		return 0
	}
	return r.inner.Buffered()
}
func (r *reader) pendingBytes() int {
	if r == nil || r.br == nil || r.inner == nil {
		return 0
	}
	return r.br.Buffered() - r.inner.Buffered()
}
func (r *reader) hasCompleteMessage() bool {
	return r != nil && r.inner != nil && r.inner.HasCompleteMessage()
}
func (r *reader) hasBufferedSyncOrFlush() bool {
	return r != nil && r.inner != nil && r.inner.HasBufferedSyncOrFlush()
}
func (r *reader) syncFollows() bool {
	return r != nil && r.inner != nil && r.inner.SyncFollows()
}
func (r *reader) startup() (int32, []byte, error) { return r.inner.Startup() }
func (r *reader) next(maxBody int) (byte, []byte, error) {
	return r.inner.Next(maxBody)
}

// advancePending consumes the current zero-copy frame plus n fused trailing
// bytes directly from the shared bufio.Reader.
func (r *reader) advancePending(n int) {
	r.inner.DiscardPending()
	if n > 0 {
		_, _ = r.br.Discard(n)
		r.extraReceived += int64(n)
	}
}

// fields wraps pgproto.Fields so existing callers constructing fields{b: body}
// keep working with zero extra allocations.
type fields struct {
	b    []byte
	cur  pgproto.Fields
	init bool
}

func (f *fields) ensure() *pgproto.Fields {
	if !f.init {
		f.cur = pgproto.NewFields(f.b)
		f.init = true
	}
	return &f.cur
}

func (f *fields) bad() bool               { return f.ensure().Bad() }
func (f *fields) remaining() int          { return f.ensure().Remaining() }
func (f *fields) uint8() byte             { return f.ensure().Uint8() }
func (f *fields) int16() int              { return f.ensure().Int16() }
func (f *fields) int32() int32            { return f.ensure().Int32() }
func (f *fields) slice(n int) []byte      { return f.ensure().Slice(n) }
func (f *fields) cstring() string         { return f.ensure().CString() }
func (f *fields) name() string            { return f.ensure().Name() }
func (f *fields) count(elemBytes int) int { return f.ensure().Count(elemBytes) }
func (f *fields) end() error              { return f.ensure().End() }
