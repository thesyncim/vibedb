package pgwire

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"sync/atomic"
	"testing"
	"time"
)

type x5CountingConn struct {
	net.Conn
	in        bytes.Reader
	out       io.Writer
	writes    atomic.Int64
	deadlines atomic.Int64
}

func (c *x5CountingConn) Read(p []byte) (int, error) { return c.in.Read(p) }
func (c *x5CountingConn) Write(p []byte) (int, error) {
	c.writes.Add(1)
	if c.out != nil {
		return c.out.Write(p)
	}
	return len(p), nil
}
func (c *x5CountingConn) Close() error                     { return nil }
func (c *x5CountingConn) LocalAddr() net.Addr              { return nil }
func (c *x5CountingConn) RemoteAddr() net.Addr             { return nil }
func (c *x5CountingConn) SetDeadline(time.Time) error      { return nil }
func (c *x5CountingConn) SetReadDeadline(time.Time) error  { return nil }
func (c *x5CountingConn) SetWriteDeadline(time.Time) error { c.deadlines.Add(1); return nil }

func appendX5Frame(dst []byte, tag byte, body []byte) []byte {
	dst = append(dst, tag, 0, 0, 0, 0)
	start := len(dst)
	dst = append(dst, body...)
	binary.BigEndian.PutUint32(dst[start-4:start], uint32(len(body)+4))
	return dst
}

func buildX5BindExecSync(idArg string) []byte {
	var body []byte
	var out []byte
	// Bind unnamed portal to stmt "s1" with 1 text param (if non-empty) and text results.
	body = append(body, 0) // portal ""
	body = append(body, 's', '1', 0)
	body = binary.BigEndian.AppendUint16(body, 0) // 0 param format codes (all text)
	if idArg != "" {
		body = binary.BigEndian.AppendUint16(body, 1)
		body = binary.BigEndian.AppendUint32(body, uint32(len(idArg)))
		body = append(body, idArg...)
	} else {
		body = binary.BigEndian.AppendUint16(body, 0)
	}
	body = binary.BigEndian.AppendUint16(body, 0) // 0 result format codes (all text)
	out = appendX5Frame(out, msgBind, body)

	body = body[:0]
	body = append(body, 0)
	body = binary.BigEndian.AppendUint32(body, 0) // maxRows = 0 (all)
	out = appendX5Frame(out, msgExecute, body)

	out = appendX5Frame(out, msgSync, nil)
	return out
}

func buildX5Parse(sql string) []byte {
	var body []byte
	body = append(body, 's', '1', 0)
	body = append(body, sql...)
	body = append(body, 0)
	body = binary.BigEndian.AppendUint16(body, 0)
	return appendX5Frame(nil, msgParse, body)
}

func BenchmarkExtendedWireShapes(b *testing.B) {
	const totalRows = 1000
	docs := make([]string, totalRows)
	for i := range docs {
		docs[i] = fmt.Sprintf(`{"id":%d,"name":"user-%04d","score":%d,"active":%t}`, i, i, i*17, i%2 == 0)
	}
	db := testDatabase(b, "x5_items", docs)
	srv, err := NewServer(db, Options{Auth: Trust(), WriteTimeout: time.Second})
	if err != nil {
		b.Fatal(err)
	}
	defer srv.Close()

	shapes := []struct {
		name string
		sql  string
		arg  string
	}{
		{"point_1", `SELECT id, name, score, active FROM x5_items WHERE id = $1`, "42"},
		{"range_64", `SELECT id, name, score, active FROM x5_items WHERE id >= 100 AND id < 164`, ""},
		{"scan_1000", `SELECT id, name, score, active FROM x5_items`, ""},
	}

	for _, sh := range shapes {
		b.Run(sh.name, func(b *testing.B) {
			sqlSess, err := srv.backend.NewSession(context.Background(), SessionIdentity{User: "tester"})
			if err != nil {
				b.Fatal(err)
			}
			defer sqlSess.Close()

			conn := &x5CountingConn{}
			s := &session{
				server:     srv,
				sql:        sqlSess,
				user:       "tester",
				statements: make(map[string]*prepared),
				portals:    make(map[string]*portal),
			}
			s.setTransport(conn)
			defer func() {
				if p := s.unnamedPortal; p != nil {
					p.release()
				}
				for _, p := range s.portals {
					p.release()
				}
				if st := s.unnamedStmt; st != nil {
					st.release()
				}
				for _, st := range s.statements {
					st.release()
				}
			}()

			// Parse once (prepared statement hot path).
			parseReq := append(buildX5Parse(sh.sql), appendX5Frame(nil, msgSync, nil)...)
			conn.in.Reset(parseReq)
			for {
				tag, body, err := s.nextMessage(maxMessageBody, 0, waitIdleSession)
				if err != nil {
					if err == io.EOF {
						break
					}
					b.Fatal(err)
				}
				if err := s.dispatch(tag, body); err != nil {
					b.Fatal(err)
				}
			}
			req := buildX5BindExecSync(sh.arg)

			// Warm buffers and verify non-empty response.
			var sink bytes.Buffer
			conn.out = &sink
			conn.in.Reset(req)
			for {
				tag, body, err := s.nextMessage(maxMessageBody, 0, waitIdleSession)
				if err != nil {
					if err == io.EOF {
						break
					}
					b.Fatal(err)
				}
				if err := s.dispatch(tag, body); err != nil {
					b.Fatal(err)
				}
			}
			if sink.Len() == 0 {
				b.Fatalf("%s: empty response", sh.name)
			}
			conn.out = nil
			conn.writes.Store(0)
			conn.deadlines.Store(0)

			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				conn.in.Reset(req)
				for {
					tag, body, err := s.nextMessage(maxMessageBody, 0, waitIdleSession)
					if err != nil {
						if err == io.EOF {
							break
						}
						b.Fatal(err)
					}
					if err := s.dispatch(tag, body); err != nil {
						b.Fatal(err)
					}
				}
			}
			b.StopTimer()
			b.ReportMetric(float64(conn.writes.Load())/float64(b.N), "writes/op")
			b.ReportMetric(float64(conn.deadlines.Load())/float64(b.N), "deadlines/op")
		})
	}
}
