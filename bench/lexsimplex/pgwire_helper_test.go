package lexsimplex_test

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"path/filepath"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/pgwire"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

type pgwireClient struct {
	conn net.Conn
	srv  *pgwire.Server
	db   *sqldriver.Database
	done chan struct{}
}

func openPGWireClient(tb testing.TB, name string) *pgwireClient {
	tb.Helper()
	dbPath := filepath.Join(tb.TempDir(), name+".vdb")
	db, err := sqldriver.Open(dbPath)
	if err != nil {
		tb.Fatalf("sqldriver.Open: %v", err)
	}
	srv, err := pgwire.NewServer(db, pgwire.Options{
		Database: "lexsimplex",
		Auth:     pgwire.Trust(),
	})
	if err != nil {
		_ = db.Close()
		tb.Fatalf("pgwire.NewServer: %v", err)
	}

	cSide, sSide := net.Pipe()
	done := make(chan struct{})
	go func() {
		defer close(done)
		srv.ServeConn(sSide)
	}()

	cli := &pgwireClient{conn: cSide, srv: srv, db: db, done: done}
	if err := cli.startup("lexsimplex", "lexsimplex"); err != nil {
		cli.Close()
		tb.Fatalf("pgwire startup: %v", err)
	}
	return cli
}

func (c *pgwireClient) Close() {
	if c.conn != nil {
		// Send Terminate ('X', len=4)
		_, _ = c.conn.Write([]byte{'X', 0, 0, 0, 4})
		_ = c.conn.Close()
	}
	if c.done != nil {
		<-c.done
	}
	if c.srv != nil {
		_ = c.srv.Close()
	}
	if c.db != nil {
		_ = c.db.Close()
	}
}

func (c *pgwireClient) startup(user, database string) error {
	var body bytes.Buffer
	_ = binary.Write(&body, binary.BigEndian, uint32(196608)) // PG v3.0
	body.WriteString("user\x00" + user + "\x00database\x00" + database + "\x00\x00")
	pkt := make([]byte, 4+body.Len())
	binary.BigEndian.PutUint32(pkt[:4], uint32(len(pkt)))
	copy(pkt[4:], body.Bytes())
	if _, err := c.conn.Write(pkt); err != nil {
		return err
	}
	_, err := c.readUntilReady()
	return err
}

type pgwireResult struct {
	Rows       [][]string
	CommandTag string
	ErrCode    string
	ErrMsg     string
}

func (c *pgwireClient) SimpleQuery(query string) (pgwireResult, error) {
	pkt := make([]byte, 1+4+len(query)+1)
	pkt[0] = 'Q'
	binary.BigEndian.PutUint32(pkt[1:5], uint32(4+len(query)+1))
	copy(pkt[5:], query)
	pkt[len(pkt)-1] = 0
	if _, err := c.conn.Write(pkt); err != nil {
		return pgwireResult{}, err
	}
	return c.readUntilReady()
}

func (c *pgwireClient) ExtendedQuery(query string, params ...string) (pgwireResult, error) {
	var wire bytes.Buffer
	// Parse ('P'): stmt="", query, numParamOIDs=0
	{
		var b bytes.Buffer
		b.WriteByte(0) // unnamed stmt
		b.WriteString(query)
		b.WriteByte(0)
		_ = binary.Write(&b, binary.BigEndian, int16(0))
		writePGMsg(&wire, 'P', b.Bytes())
	}
	// Bind ('B'): portal="", stmt="", 0 format codes, N params, 0 result formats
	{
		var b bytes.Buffer
		b.WriteByte(0) // unnamed portal
		b.WriteByte(0) // unnamed stmt
		_ = binary.Write(&b, binary.BigEndian, int16(0))
		_ = binary.Write(&b, binary.BigEndian, int16(len(params)))
		for _, p := range params {
			_ = binary.Write(&b, binary.BigEndian, int32(len(p)))
			b.WriteString(p)
		}
		_ = binary.Write(&b, binary.BigEndian, int16(0))
		writePGMsg(&wire, 'B', b.Bytes())
	}
	// Execute ('E'): portal="", maxRows=0
	{
		var b bytes.Buffer
		b.WriteByte(0)
		_ = binary.Write(&b, binary.BigEndian, int32(0))
		writePGMsg(&wire, 'E', b.Bytes())
	}
	// Sync ('S')
	writePGMsg(&wire, 'S', nil)

	if _, err := c.conn.Write(wire.Bytes()); err != nil {
		return pgwireResult{}, err
	}
	return c.readUntilReady()
}

func writePGMsg(w *bytes.Buffer, typ byte, payload []byte) {
	w.WriteByte(typ)
	var lenBuf [4]byte
	binary.BigEndian.PutUint32(lenBuf[:], uint32(4+len(payload)))
	w.Write(lenBuf[:])
	w.Write(payload)
}

func (c *pgwireClient) readUntilReady() (pgwireResult, error) {
	var res pgwireResult
	var hdr [5]byte
	for {
		if _, err := io.ReadFull(c.conn, hdr[:]); err != nil {
			return res, err
		}
		typ := hdr[0]
		n := int(binary.BigEndian.Uint32(hdr[1:5])) - 4
		if n < 0 {
			return res, fmt.Errorf("invalid pgwire length %d", n)
		}
		body := make([]byte, n)
		if n > 0 {
			if _, err := io.ReadFull(c.conn, body); err != nil {
				return res, err
			}
		}
		switch typ {
		case 'D': // DataRow
			if len(body) >= 2 {
				cols := int(binary.BigEndian.Uint16(body[:2]))
				off := 2
				row := make([]string, cols)
				for i := 0; i < cols && off+4 <= len(body); i++ {
					clen := int(int32(binary.BigEndian.Uint32(body[off : off+4])))
					off += 4
					if clen < 0 {
						row[i] = "<NULL>"
						continue
					}
					if off+clen <= len(body) {
						row[i] = string(body[off : off+clen])
						off += clen
					}
				}
				res.Rows = append(res.Rows, row)
			}
		case 'C': // CommandComplete
			res.CommandTag = strings.TrimRight(string(body), "\x00")
		case 'E': // ErrorResponse
			fields := bytes.Split(body, []byte{0})
			for _, f := range fields {
				if len(f) < 2 {
					continue
				}
				switch f[0] {
				case 'C':
					res.ErrCode = string(f[1:])
				case 'M':
					res.ErrMsg = string(f[1:])
				}
			}
		case 'Z': // ReadyForQuery
			if res.ErrMsg != "" {
				return res, fmt.Errorf("SQLSTATE %s: %s", res.ErrCode, res.ErrMsg)
			}
			return res, nil
		}
	}
}
