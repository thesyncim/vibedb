package pgwire

import (
	"encoding/binary"
	"testing"
)

func TestCopyFromBinaryRejectsTrailingFrameAfterEOF(t *testing.T) {
	c := connect(t)
	requireWireOK(t, c.query(`CREATE TABLE bin_eof (id BIGINT PRIMARY KEY)`))
	c.send(msgQuery, append([]byte(`COPY bin_eof (id) FROM STDIN (FORMAT BINARY)`), 0))
	if msg := c.recv(); msg.tag != msgCopyInResponse {
		t.Fatalf("expected CopyInResponse, got %q: %s", msg.tag, msg.body)
	}

	frame := appendCopyBinaryHeader(nil)
	frame = binary.BigEndian.AppendUint16(frame, 1)
	frame = binary.BigEndian.AppendUint32(frame, 8)
	frame = binary.BigEndian.AppendUint64(frame, 1)
	frame = appendCopyBinaryTrailer(frame)

	c.send(msgCopyData, frame)
	// Trailing bytes in a separate CopyData frame after the -1 trailer must fail with 22P04.
	c.send(msgCopyData, []byte{0x00, 0x01})
	c.send(msgCopyDone, nil)
	expectError(t, c.until(msgReadyForQuery), sqlstateCopyDataException)
}
