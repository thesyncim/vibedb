package pgwire

import (
	"bytes"
	"encoding/binary"
	"slices"

	"github.com/thesyncim/vibejson/x/byteview"
	"github.com/thesyncim/vibekit/pgproto"
)

var (
	errUnimplementedSubprotocol = pgproto.ErrUnimplementedSubprotocol
	errBadTarget                = pgproto.ErrBadTarget
	errBadFormat                = pgproto.ErrBadFormat
	errBadRowLimit              = pgproto.ErrBadRowLimit
)

type frontendMessage struct {
	inner pgproto.FrontendMessage

	tag           byte
	name          string
	portal        string
	query         string
	target        byte
	maxRows       int32
	paramOIDs     []int32
	paramFormats  []int16
	resultFormats []int16
	params        [][]byte
	payload       []byte
}

func (m *frontendMessage) reset() {
	m.tag = 0
	m.name = ""
	m.portal = ""
	m.query = ""
	m.target = 0
	m.maxRows = 0
	m.paramOIDs = m.paramOIDs[:0]
	m.paramFormats = m.paramFormats[:0]
	m.resultFormats = m.resultFormats[:0]
	clear(m.params[:cap(m.params)])
	m.params = m.params[:0]
	m.payload = nil
}

func (m *frontendMessage) releaseBodyViews() {
	m.inner.ReleaseBodyViews()
	clear(m.params[:cap(m.params)])
	m.params = m.params[:0]
	m.name = ""
	m.portal = ""
	m.payload = nil
	m.query = ""
}

// decode decodes one frontend message body into m. Common hot tags use
// zero-copy byteview.String views and preserve m's reusable slice capacities so
// steady-state pipelines allocate 0 B/op.
func (m *frontendMessage) decode(tag byte, body []byte) error {
	m.reset()
	m.tag = tag
	switch tag {
	case msgQuery:
		i := bytes.IndexByte(body, 0)
		if i < 0 {
			return errUnterminated
		}
		if i+1 != len(body) {
			return errTrailing
		}
		m.query = byteview.String(body[:i])
		return nil

	case msgBind:
		b := body
		pi := bytes.IndexByte(b, 0)
		if pi < 0 {
			return errUnterminated
		}
		if pi > maxIdentifier {
			return errNameTooLong
		}
		m.portal = byteview.String(b[:pi])
		b = b[pi+1:]
		si := bytes.IndexByte(b, 0)
		if si < 0 {
			return errUnterminated
		}
		if si > maxIdentifier {
			return errNameTooLong
		}
		m.name = byteview.String(b[:si])
		b = b[si+1:]
		var err error
		if b, m.paramFormats, err = decodeFormatsZC(b, m.paramFormats); err != nil {
			return err
		}
		if len(b) < 2 {
			return errTruncated
		}
		n := int(int16(binary.BigEndian.Uint16(b)))
		b = b[2:]
		if n < 0 || n > maxParameters || n*4 > len(b) {
			return errImpossibleCount
		}
		// Reserve before borrowing the first span so growth cannot leave
		// stale reader references in the connection's inline slots.
		m.params = slices.Grow(m.params[:0], n)
		for range n {
			if len(b) < 4 {
				return errTruncated
			}
			size := int(int32(binary.BigEndian.Uint32(b)))
			b = b[4:]
			if size == -1 {
				m.params = append(m.params, nil)
				continue
			}
			if size < 0 || size > len(b) {
				return errTruncated
			}
			m.params = append(m.params, b[:size:size])
			b = b[size:]
		}
		if b, m.resultFormats, err = decodeFormatsZC(b, m.resultFormats); err != nil {
			return err
		}
		if len(b) != 0 {
			return errTrailing
		}
		return nil

	case msgDescribe, msgClose:
		if len(body) < 1 {
			return errTruncated
		}
		m.target = body[0]
		rest := body[1:]
		i := bytes.IndexByte(rest, 0)
		if i < 0 {
			return errUnterminated
		}
		if i > maxIdentifier {
			return errNameTooLong
		}
		if i+1 != len(rest) {
			return errTrailing
		}
		name := byteview.String(rest[:i])
		if m.target == targetPortal {
			m.portal = name
		} else {
			m.name = name
		}
		if m.target != targetStatement && m.target != targetPortal {
			return errBadTarget
		}
		return nil

	case msgExecute:
		i := bytes.IndexByte(body, 0)
		if i < 0 {
			return errUnterminated
		}
		if i > maxIdentifier {
			return errNameTooLong
		}
		m.portal = byteview.String(body[:i])
		rest := body[i+1:]
		if len(rest) < 4 {
			return errTruncated
		}
		m.maxRows = int32(binary.BigEndian.Uint32(rest))
		if len(rest) != 4 {
			return errTrailing
		}
		if m.maxRows < 0 {
			return errBadRowLimit
		}
		return nil

	case msgSync, msgFlush, msgTerminate:
		if len(body) != 0 {
			return errTrailing
		}
		return nil
	}

	err := m.inner.Decode(tag, body)
	m.name = m.inner.Name
	m.portal = m.inner.Portal
	m.query = m.inner.Query
	m.target = m.inner.Target
	m.maxRows = m.inner.MaxRows
	m.paramOIDs = append(m.paramOIDs[:0], m.inner.ParamOIDs...)
	m.payload = m.inner.Payload
	return err
}

func decodeFormatsZC(b []byte, dst []int16) ([]byte, []int16, error) {
	if len(b) < 2 {
		return nil, dst, errTruncated
	}
	n := int(int16(binary.BigEndian.Uint16(b)))
	b = b[2:]
	if n < 0 || n > maxParameters || n*2 > len(b) {
		return nil, dst, errImpossibleCount
	}
	dst = slices.Grow(dst[:0], n)
	for range n {
		code := int16(binary.BigEndian.Uint16(b))
		b = b[2:]
		if code != formatText && code != formatBinary {
			return nil, dst, errBadFormat
		}
		dst = append(dst, code)
	}
	return b, dst, nil
}

func formatFor(codes []int16, index int) int16 {
	return pgproto.FormatFor(codes, index)
}
