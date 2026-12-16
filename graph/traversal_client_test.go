package graph

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"testing"
)

type failedStream struct {
	readFailure bool
	closed      bool
}

func (*failedStream) Read([]byte) (int, error) { return 0, io.ErrUnexpectedEOF }
func (s *failedStream) Write(p []byte) (int, error) {
	if s.readFailure {
		return len(p), nil
	}
	return 0, io.ErrClosedPipe
}
func (s *failedStream) Close() error { s.closed = true; return nil }

func TestTraversalClientDropsFailedStream(t *testing.T) {
	for _, read := range []bool{false, true} {
		s := &failedStream{readFailure: read}
		c := NewTraversalClient(s)
		q := Expansion{Sources: []NodeID{0}, Operation: ReadScanEdges}
		var page ExpansionPage
		err := c.Expand(&q, &page)
		want := io.ErrClosedPipe
		if read {
			want = io.ErrUnexpectedEOF
		}
		if !errors.Is(err, want) || c.Expand(&q, &page) != err {
			t.Fatal(err)
		}
		if c.reader != nil || c.writer != nil || c.bulk != nil || s.closed {
			t.Fatal("failed route retained or closed a borrowed stream")
		}
	}
}

func TestTraversalClientMissingViewReusable(t *testing.T) {
	var b bytes.Buffer
	c := NewTraversalClient(&b)
	c.writer = io.Discard
	var header [responseHeader]byte
	binary.LittleEndian.PutUint32(header[:], traversalMagic)
	binary.LittleEndian.PutUint32(header[4:], missingView)
	b.Write(header[:])
	q := Expansion{Sources: []NodeID{0}}
	var page ExpansionPage
	if err := c.Expand(&q, &page); err != ErrMissingView {
		t.Fatal(err)
	}
	if err := writeIDs(&b, make([]byte, responseHeader+4), responseHeader, []NodeID{InvalidNodeID}); err != nil {
		t.Fatal(err)
	}
	if err := c.Expand(&q, &page); err != nil || len(page.IDs) != 1 {
		t.Fatal(err, page.IDs)
	}
}
