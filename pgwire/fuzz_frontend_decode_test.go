package pgwire

import (
	"bytes"
	"encoding/binary"
	"testing"
)

// FuzzPGWireFrontendDecode fuzzes the untrusted frontend wire message framing
// and decoding path (startup packets + message stream framing + decodeFrontend)
// for zero panics, fail-closed framing errors, and bounded allocations.
func FuzzPGWireFrontendDecode(f *testing.F) {
	seed := func(tag byte, body []byte) {
		f.Add(frame(tag, body))
	}
	// Valid framed frontend messages covering simple query, extended query,
	// COPY, auth/SASL, and control messages.
	seed(msgQuery, append([]byte("SELECT id, payload -> 'user' ->> 'name' FROM events FOR UPDATE SKIP LOCKED"), 0))
	seed(msgParse, parseMsg("stmt1", "SELECT ROW_NUMBER() OVER (PARTITION BY grp ORDER BY id) FROM items WHERE meta @> $1::jsonb", 3802))
	seed(msgBind, bindMsg("portal1", "stmt1", []int16{0, 1}, [][]byte{[]byte(`{"active":true}`), nil}, []int16{0}))
	seed(msgDescribe, describeMsg(targetStatement, "stmt1"))
	seed(msgDescribe, describeMsg(targetPortal, "portal1"))
	seed(msgExecute, executeMsg("portal1", 0))
	seed(msgExecute, executeMsg("portal1", 100))
	seed(msgClose, closeMsg(targetStatement, "stmt1"))
	seed(msgClose, closeMsg(targetPortal, "portal1"))
	seed(msgSync, nil)
	seed(msgFlush, nil)
	seed(msgTerminate, nil)
	seed(msgCopyData, []byte("1\talice\t100\n"))
	seed(msgCopyDone, nil)
	seed(msgCopyFail, append([]byte("client aborted copy"), 0))
	seed(msgPasswordOrSASL, []byte("SCRAM-SHA-256\x00\x00\x00\x00\x0bn,,n=,r=abc"))

	// Multi-message pipeline (Parse + Bind + Describe + Execute + Sync).
	pipeline := append([]byte(nil), frame(msgParse, parseMsg("p", "SELECT 1", 0))...)
	pipeline = append(pipeline, frame(msgBind, bindMsg("", "p", nil, nil, nil))...)
	pipeline = append(pipeline, frame(msgDescribe, describeMsg(targetPortal, ""))...)
	pipeline = append(pipeline, frame(msgExecute, executeMsg("", 10))...)
	pipeline = append(pipeline, frame(msgSync, nil)...)
	f.Add(pipeline)

	// Hostile / malformed wire frames.
	f.Add([]byte{})
	f.Add([]byte{msgQuery})
	f.Add([]byte{msgQuery, 0x00, 0x00, 0x00, 0x00})
	f.Add([]byte{msgQuery, 0x00, 0x00, 0x00, 0x03})
	f.Add([]byte{msgQuery, 0x7f, 0xff, 0xff, 0xff})
	f.Add([]byte{msgQuery, 0xff, 0xff, 0xff, 0xff})
	f.Add(frame(msgBind, []byte{0, 0, 0x7f, 0xff, 0x7f, 0xff}))
	f.Add(frame(msgParse, []byte{'s', 0, 'S', 'E', 'L', 0, 0x7f, 0xff}))
	f.Add(frame(msgExecute, []byte{'p', 0, 0xff, 0xff, 0xff, 0xff}))
	f.Add(frame(msgDescribe, []byte{'X', 's', 0}))
	f.Add(frame(0xff, []byte{0x01, 0x02, 0x03, 0x04}))
	// Regression seed: rejected Execute with negative maxRows followed by Terminate
	// must not leak stale maxRows into the reused frontendMessage.
	f.Add([]byte("E\x00\x00\x00\t\x00\x80000X\x00\x00\x00\x04"))

	// Startup / SSL / Cancel packet shapes.
	sslReq := binary.BigEndian.AppendUint32(nil, 8)
	sslReq = binary.BigEndian.AppendUint32(sslReq, codeSSLRequest)
	f.Add(sslReq)
	cancelReq := binary.BigEndian.AppendUint32(nil, 16)
	cancelReq = binary.BigEndian.AppendUint32(cancelReq, codeCancelRequest)
	cancelReq = binary.BigEndian.AppendUint32(cancelReq, 1234)
	cancelReq = binary.BigEndian.AppendUint32(cancelReq, 5678)
	f.Add(cancelReq)

	f.Fuzz(func(t *testing.T, data []byte) {
		// 1. Drive framed frontend message stream reader + decoder.
		r := newReader(bytes.NewReader(data), 64)
		var m frontendMessage
		for {
			tag, body, err := r.next(maxMessageBody)
			if err != nil {
				if !acceptableReadError(err) {
					t.Fatalf("unexpected framing error %v", err)
				}
				break
			}
			if err := decodeFrontend(&m, tag, body); err != nil {
				continue
			}
			checkDecoded(t, &m)
		}
		if cap(r.buf) > retainedBuffer {
			t.Fatalf("reader retained buffer cap %d exceeds %d", cap(r.buf), retainedBuffer)
		}
		if cap(m.params) > len(data) || cap(m.paramFormats) > len(data) ||
			cap(m.resultFormats) > len(data) || cap(m.paramOIDs) > len(data) {
			t.Fatalf("decoder over-allocated slice beyond %d-byte input", len(data))
		}

		// 2. Also drive startup packet framing on the same arbitrary bytes.
		sr := newReader(bytes.NewReader(data), 64)
		code, body, err := sr.startup()
		if err != nil {
			if !acceptableReadError(err) {
				t.Fatalf("unexpected startup framing error %v", err)
			}
			return
		}
		if code == protocolVersion30 {
			fs := fields{b: body}
			for range maxStartupPacket {
				name := fs.cstring()
				if fs.bad() || name == "" {
					return
				}
				fs.cstring()
				if fs.bad() {
					return
				}
			}
			t.Fatal("startup parameter walk did not terminate")
		}
	})
}
