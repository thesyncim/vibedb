package tpch_test

import (
	"bufio"
	"bytes"
	"context"
	"crypto/md5"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net"
	"net/url"
	"strings"
	"time"
)

const (
	pgOIDBool    int32 = 16
	pgOIDInt8    int32 = 20
	pgOIDInt2    int32 = 21
	pgOIDInt4    int32 = 23
	pgOIDText    int32 = 25
	pgOIDJSON    int32 = 114
	pgOIDFloat4  int32 = 700
	pgOIDFloat8  int32 = 701
	pgOIDBPChar  int32 = 1042
	pgOIDVarchar int32 = 1043
	pgOIDNumeric int32 = 1700
	pgOIDJSONB   int32 = 3802
)

type pgColDesc struct {
	name    string
	typeOID int32
}

type pgCell struct {
	null bool
	raw  []byte
}

type pgQueryResult struct {
	cols []pgColDesc
	rows [][]pgCell
	err  string
}

type pgWireClient struct {
	conn net.Conn
	br   *bufio.Reader
	bw   *bufio.Writer
}

func dialPGWire(ctx context.Context, dsn string) (*pgWireClient, error) {
	u, err := url.Parse(strings.TrimSpace(dsn))
	if err != nil {
		return nil, fmt.Errorf("parse PG DSN: %w", err)
	}
	host := u.Hostname()
	if host == "" {
		host = "127.0.0.1"
	}
	port := u.Port()
	if port == "" {
		port = "5432"
	}
	user := "postgres"
	password := ""
	if u.User != nil {
		if u.User.Username() != "" {
			user = u.User.Username()
		}
		if pw, ok := u.User.Password(); ok {
			password = pw
		}
	}
	database := strings.TrimPrefix(u.Path, "/")
	if database == "" {
		database = "postgres"
	}

	var d net.Dialer
	conn, err := d.DialContext(ctx, "tcp", net.JoinHostPort(host, port))
	if err != nil {
		return nil, err
	}
	c := &pgWireClient{
		conn: conn,
		br:   bufio.NewReaderSize(conn, 64*1024),
		bw:   bufio.NewWriterSize(conn, 64*1024),
	}
	if err := c.applyDeadline(ctx); err != nil {
		_ = conn.Close()
		return nil, err
	}
	defer func() { _ = c.conn.SetDeadline(time.Time{}) }()
	if err := c.startup(user, password, database); err != nil {
		_ = conn.Close()
		return nil, err
	}
	return c, nil
}

func (c *pgWireClient) applyDeadline(ctx context.Context) error {
	if dl, ok := ctx.Deadline(); ok {
		return c.conn.SetDeadline(dl)
	}
	return c.conn.SetDeadline(time.Time{})
}

func (c *pgWireClient) startup(user, password, database string) error {
	var body bytes.Buffer
	var proto [4]byte
	binary.BigEndian.PutUint32(proto[:], 196608)
	body.Write(proto[:])
	writeCStr(&body, "user")
	writeCStr(&body, user)
	writeCStr(&body, "database")
	writeCStr(&body, database)
	writeCStr(&body, "client_encoding")
	writeCStr(&body, "UTF8")
	writeCStr(&body, "application_name")
	writeCStr(&body, "vibedb-v7-complex")
	body.WriteByte(0)

	var lenBuf [4]byte
	binary.BigEndian.PutUint32(lenBuf[:], uint32(body.Len()+4))
	if _, err := c.bw.Write(lenBuf[:]); err != nil {
		return err
	}
	if _, err := c.bw.Write(body.Bytes()); err != nil {
		return err
	}
	if err := c.bw.Flush(); err != nil {
		return err
	}

	for {
		tag, payload, err := c.readMsg()
		if err != nil {
			return err
		}
		switch tag {
		case 'R':
			if len(payload) < 4 {
				return errors.New("short Authentication message")
			}
			authType := int32(binary.BigEndian.Uint32(payload[:4]))
			switch authType {
			case 0:
			case 3:
				if err := c.writePassword(password); err != nil {
					return err
				}
			case 5:
				if len(payload) < 8 {
					return errors.New("short MD5 salt")
				}
				if err := c.writePassword(pgMD5Password(user, password, payload[4:8])); err != nil {
					return err
				}
			default:
				return fmt.Errorf("unsupported PG auth type %d", authType)
			}
		case 'S', 'K', 'N':
		case 'E':
			return fmt.Errorf("PG startup error: %s", parsePGWireErr(payload))
		case 'Z':
			return nil
		default:
			return fmt.Errorf("unexpected PG startup tag %q", tag)
		}
	}
}

func (c *pgWireClient) Exec(ctx context.Context, query string) (pgQueryResult, error) {
	if err := c.applyDeadline(ctx); err != nil {
		return pgQueryResult{}, err
	}
	defer func() { _ = c.conn.SetDeadline(time.Time{}) }()

	if err := c.writeHeader('Q', len(query)+1); err != nil {
		return pgQueryResult{}, err
	}
	if _, err := c.bw.WriteString(query); err != nil {
		return pgQueryResult{}, err
	}
	if err := c.bw.WriteByte(0); err != nil {
		return pgQueryResult{}, err
	}
	if err := c.bw.Flush(); err != nil {
		return pgQueryResult{}, err
	}

	var res pgQueryResult
	for {
		tag, payload, err := c.readMsg()
		if err != nil {
			return pgQueryResult{}, err
		}
		switch tag {
		case 'T':
			cols, err := parsePGRowDesc(payload)
			if err != nil {
				return pgQueryResult{}, err
			}
			res.cols = cols
		case 'D':
			row, err := parsePGDataRow(payload)
			if err != nil {
				return pgQueryResult{}, err
			}
			res.rows = append(res.rows, row)
		case 'C', 'I', 'N', 'S', 'A', 'K':
		case 'E':
			res.err = parsePGWireErr(payload)
		case 'Z':
			return res, nil
		default:
			return pgQueryResult{}, fmt.Errorf("unexpected PG message tag %q", tag)
		}
	}
}

func (c *pgWireClient) Close() error {
	if c == nil || c.conn == nil {
		return nil
	}
	_ = c.conn.SetWriteDeadline(time.Now().Add(time.Second))
	_, _ = c.bw.Write([]byte{'X', 0, 0, 0, 4})
	_ = c.bw.Flush()
	return c.conn.Close()
}

func (c *pgWireClient) readMsg() (byte, []byte, error) {
	var head [5]byte
	if _, err := io.ReadFull(c.br, head[:]); err != nil {
		return 0, nil, err
	}
	n := binary.BigEndian.Uint32(head[1:])
	if n < 4 {
		return 0, nil, fmt.Errorf("invalid PG message length %d", n)
	}
	body := make([]byte, int(n-4))
	if _, err := io.ReadFull(c.br, body); err != nil {
		return 0, nil, err
	}
	return head[0], body, nil
}

func (c *pgWireClient) writeHeader(tag byte, bodyLen int) error {
	var head [5]byte
	head[0] = tag
	binary.BigEndian.PutUint32(head[1:], uint32(bodyLen+4))
	_, err := c.bw.Write(head[:])
	return err
}

func (c *pgWireClient) writePassword(pw string) error {
	if err := c.writeHeader('p', len(pw)+1); err != nil {
		return err
	}
	if _, err := c.bw.WriteString(pw); err != nil {
		return err
	}
	if err := c.bw.WriteByte(0); err != nil {
		return err
	}
	return c.bw.Flush()
}

func writeCStr(b *bytes.Buffer, s string) {
	b.WriteString(s)
	b.WriteByte(0)
}

func parsePGRowDesc(b []byte) ([]pgColDesc, error) {
	if len(b) < 2 {
		return nil, errors.New("short RowDescription")
	}
	count := int(binary.BigEndian.Uint16(b[:2]))
	cols := make([]pgColDesc, count)
	off := 2
	for i := 0; i < count; i++ {
		end := bytes.IndexByte(b[off:], 0)
		if end < 0 {
			return nil, errors.New("unterminated column name")
		}
		name := string(b[off : off+end])
		off += end + 1
		if off+18 > len(b) {
			return nil, errors.New("truncated RowDescription entry")
		}
		typeOID := int32(binary.BigEndian.Uint32(b[off+6 : off+10]))
		off += 18
		cols[i] = pgColDesc{name: name, typeOID: typeOID}
	}
	return cols, nil
}

func parsePGDataRow(b []byte) ([]pgCell, error) {
	if len(b) < 2 {
		return nil, errors.New("short DataRow")
	}
	count := int(binary.BigEndian.Uint16(b[:2]))
	cells := make([]pgCell, count)
	off := 2
	for i := 0; i < count; i++ {
		if off+4 > len(b) {
			return nil, errors.New("truncated DataRow length")
		}
		n := int32(binary.BigEndian.Uint32(b[off : off+4]))
		off += 4
		if n == -1 {
			cells[i] = pgCell{null: true}
			continue
		}
		if n < 0 || off+int(n) > len(b) {
			return nil, errors.New("invalid DataRow cell length")
		}
		raw := make([]byte, int(n))
		copy(raw, b[off:off+int(n)])
		off += int(n)
		cells[i] = pgCell{raw: raw}
	}
	return cells, nil
}

func parsePGWireErr(b []byte) string {
	var code, msg string
	for i := 0; i < len(b); {
		t := b[i]
		i++
		if t == 0 {
			break
		}
		end := bytes.IndexByte(b[i:], 0)
		if end < 0 {
			break
		}
		val := string(b[i : i+end])
		i += end + 1
		switch t {
		case 'C':
			code = val
		case 'M':
			msg = val
		}
	}
	if code != "" {
		return fmt.Sprintf("SQLSTATE %s: %s", code, msg)
	}
	return msg
}

func pgMD5Password(user, password string, salt []byte) string {
	h1 := md5.Sum([]byte(password + user))
	s1 := hex.EncodeToString(h1[:])
	h2 := md5.New()
	h2.Write([]byte(s1))
	h2.Write(salt)
	return "md5" + hex.EncodeToString(h2.Sum(nil))
}
