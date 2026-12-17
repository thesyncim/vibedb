package pgdump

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
	"strconv"
	"strings"
	"time"
)

// PGError represents a PostgreSQL ErrorResponse ('E') returned over pgwire.
type PGError struct {
	Severity string
	Code     string
	Message  string
	Detail   string
}

func (e *PGError) Error() string {
	if e.Detail != "" {
		return fmt.Sprintf("postgres %s: %s (%s)", e.Code, e.Message, e.Detail)
	}
	return fmt.Sprintf("postgres %s: %s", e.Code, e.Message)
}

type pgDSN struct {
	addr     string
	user     string
	password string
	database string
}

func parsePGDSN(dsn string) (pgDSN, error) {
	dsn = strings.TrimSpace(dsn)
	if dsn == "" {
		return pgDSN{}, errors.New("pgdump: empty PostgreSQL DSN")
	}
	out := pgDSN{
		user:     "postgres",
		database: "postgres",
	}
	if strings.HasPrefix(dsn, "postgres://") || strings.HasPrefix(dsn, "postgresql://") {
		u, err := url.Parse(dsn)
		if err != nil {
			return pgDSN{}, fmt.Errorf("pgdump: parse DSN: %w", err)
		}
		host := u.Hostname()
		if host == "" {
			host = "127.0.0.1"
		}
		port := u.Port()
		if port == "" {
			port = "5432"
		}
		out.addr = net.JoinHostPort(host, port)
		if u.User != nil {
			if name := u.User.Username(); name != "" {
				out.user = name
			}
			if pw, ok := u.User.Password(); ok {
				out.password = pw
			}
		}
		if db := strings.TrimPrefix(u.Path, "/"); db != "" {
			out.database = db
		}
		return out, nil
	}

	// libpq keyword=value form.
	host := "127.0.0.1"
	port := "5432"
	for _, field := range strings.Fields(dsn) {
		k, v, ok := strings.Cut(field, "=")
		if !ok {
			continue
		}
		v = strings.Trim(v, `"'`)
		switch strings.ToLower(k) {
		case "host", "hostaddr":
			host = v
		case "port":
			port = v
		case "user":
			out.user = v
		case "password":
			out.password = v
		case "dbname", "database":
			out.database = v
		}
	}
	out.addr = net.JoinHostPort(host, port)
	return out, nil
}

// ImportPGWire connects to a live pgwire / PostgreSQL TCP server using dsn and
// streams a pg_dump script directly over the PostgreSQL v3 wire protocol, using
// native CopyInResponse / CopyData / CopyDone framing for COPY ... FROM stdin.
func ImportPGWire(ctx context.Context, dsn string, r io.Reader, opts ...Option) (Stats, error) {
	parsed, err := parsePGDSN(dsn)
	if err != nil {
		return Stats{}, err
	}
	var dialer net.Dialer
	conn, err := dialer.DialContext(ctx, "tcp", parsed.addr)
	if err != nil {
		return Stats{}, fmt.Errorf("pgdump: dial %s: %w", parsed.addr, err)
	}
	defer conn.Close()

	if dl, ok := ctx.Deadline(); ok {
		_ = conn.SetDeadline(dl)
	}
	return ImportPGWireConn(ctx, conn, parsed.user, parsed.database, parsed.password, r, opts...)
}

// ImportPGWireConn streams a pg_dump script over an already-connected PG v3
// stream (e.g. TCP net.Conn or net.Pipe) using native CopyData/CopyDone frames.
func ImportPGWireConn(
	ctx context.Context,
	rw io.ReadWriter,
	user, database, password string,
	r io.Reader,
	opts ...Option,
) (Stats, error) {
	if rw == nil {
		return Stats{}, errors.New("pgdump: nil pgwire connection")
	}
	if r == nil {
		return Stats{}, errors.New("pgdump: nil io.Reader")
	}
	cfg := resolveOptions(opts)
	if cfg.Bulk {
		// The server owns durability; pgwire has no session command that defers
		// it behind a server-side marker and fences it again before success.
		return Stats{}, fmt.Errorf("%w over pgwire; use an embedded --db target", ErrBulkUnsupported)
	}
	if cfg.ContinueOnError {
		return Stats{}, fmt.Errorf("%w over pgwire; use an embedded --db target", ErrContinueOnErrorUnsupported)
	}
	start := time.Now()
	lastProgress := start

	c := &pgWireConn{
		r: bufio.NewReaderSize(rw, 64<<10),
		w: bufio.NewWriterSize(rw, 64<<10),
	}
	if err := c.startup(user, database, password); err != nil {
		return Stats{}, fmt.Errorf("pgdump: pgwire startup: %w", err)
	}
	defer c.terminate()

	// Enable streaming chunk commits for COPY FROM stdin when talking to VibeDB
	// pgwire (clamped to 64 rows per durable chunk to stay within VibeDB's
	// MaxChunkDocuments bound); ignore 42704 if connected to upstream PostgreSQL.
	if cfg.BatchSize > 0 {
		chunkRows := cfg.BatchSize
		if chunkRows > 64 {
			chunkRows = 64
		}
		_, _ = c.simpleQuery(fmt.Sprintf("SET vibedb.copy_chunk_rows = %d", chunkRows))
	}

	sr := NewStreamReader(r)
	var stats Stats
	copyFrameBuf := make([]byte, 0, 32<<10)

	reportProgress := func(table string, force bool) {
		if cfg.OnProgress == nil {
			return
		}
		now := time.Now()
		if !force && cfg.ProgressInterval > 0 && now.Sub(lastProgress) < cfg.ProgressInterval {
			return
		}
		lastProgress = now
		cfg.OnProgress(Progress{
			Table:        table,
			Statements:   stats.Statements,
			CopyTables:   stats.CopyTables,
			RowsImported: stats.RowsImported,
			BytesRead:    sr.BytesRead(),
			Elapsed:      now.Sub(start),
		})
	}

	for {
		if err := ctx.Err(); err != nil {
			stats.BytesRead = sr.BytesRead()
			stats.Duration = time.Since(start)
			return stats, err
		}
		kind, sqlBytes, copyHdr, err := sr.NextStatement()
		if err != nil {
			if errors.Is(err, io.EOF) {
				break
			}
			stats.BytesRead = sr.BytesRead()
			stats.Duration = time.Since(start)
			return stats, err
		}

		switch kind {
		case ChunkSQL:
			sqlText := string(sqlBytes)
			if _, err := c.simpleQuery(sqlText); err != nil {
				// Skip only a statement rejected outside a transaction. An
				// aborted transaction can otherwise turn COMMIT into ROLLBACK.
				if cfg.SkipUnsupported && c.readyStatus == 'I' && isSkippableDumpError(sqlText, err) {
					stats.SkippedStatements++
					if cfg.OnSkipped != nil {
						cfg.OnSkipped(sqlText, err)
					}
					continue
				}
				stats.BytesRead = sr.BytesRead()
				stats.Duration = time.Since(start)
				return stats, fmt.Errorf("pgdump: pgwire statement #%d (%s): %w", stats.Statements+1, truncateSnippet(sqlText, 120), err)
			}
			stats.Statements++
			reportProgress("", false)

		case ChunkCopy:
			rows, err := c.streamCopyIn(ctx, sr, copyHdr.RawSQL, &copyFrameBuf, func(delta int64) {
				stats.RowsImported += delta
				reportProgress(copyHdr.Table, false)
			})
			if err != nil {
				stats.BytesRead = sr.BytesRead()
				stats.Duration = time.Since(start)
				return stats, fmt.Errorf("pgdump: pgwire COPY %s: %w", copyHdr.Table, err)
			}
			_ = rows
			stats.CopyTables++
			stats.Statements++
			reportProgress(copyHdr.Table, false)
		}
	}

	stats.BytesRead = sr.BytesRead()
	stats.Duration = time.Since(start)
	reportProgress("", true)
	return stats, nil
}

type pgWireConn struct {
	readyStatus byte
	r           *bufio.Reader
	w           *bufio.Writer
	body        []byte
}

func (c *pgWireConn) writeFrame(typ byte, payload []byte) error {
	var hdr [5]byte
	hdr[0] = typ
	binary.BigEndian.PutUint32(hdr[1:5], uint32(4+len(payload)))
	if _, err := c.w.Write(hdr[:]); err != nil {
		return err
	}
	if len(payload) > 0 {
		if _, err := c.w.Write(payload); err != nil {
			return err
		}
	}
	return nil
}

func (c *pgWireConn) readFrame() (byte, []byte, error) {
	var hdr [5]byte
	if _, err := io.ReadFull(c.r, hdr[:]); err != nil {
		return 0, nil, err
	}
	n := int(binary.BigEndian.Uint32(hdr[1:5])) - 4
	if n < 0 {
		return 0, nil, fmt.Errorf("invalid pgwire frame length %d", n)
	}
	if cap(c.body) < n {
		c.body = make([]byte, n)
	}
	c.body = c.body[:n]
	if n > 0 {
		if _, err := io.ReadFull(c.r, c.body); err != nil {
			return 0, nil, err
		}
	}
	return hdr[0], c.body, nil
}

func (c *pgWireConn) startup(user, database, password string) error {
	if user == "" {
		user = "postgres"
	}
	if database == "" {
		database = user
	}
	var payload bytes.Buffer
	_ = binary.Write(&payload, binary.BigEndian, uint32(196608)) // protocol 3.0
	payload.WriteString("user\x00")
	payload.WriteString(user)
	payload.WriteByte(0)
	payload.WriteString("database\x00")
	payload.WriteString(database)
	payload.WriteByte(0)
	payload.WriteString("client_encoding\x00UTF8\x00\x00")

	var lenBuf [4]byte
	binary.BigEndian.PutUint32(lenBuf[:], uint32(4+payload.Len()))
	if _, err := c.w.Write(lenBuf[:]); err != nil {
		return err
	}
	if _, err := c.w.Write(payload.Bytes()); err != nil {
		return err
	}
	if err := c.w.Flush(); err != nil {
		return err
	}

	for {
		typ, body, err := c.readFrame()
		if err != nil {
			return err
		}
		switch typ {
		case 'R': // Authentication*
			if len(body) < 4 {
				return errors.New("short Authentication frame")
			}
			authType := binary.BigEndian.Uint32(body[:4])
			switch authType {
			case 0: // AuthenticationOk
			case 3: // AuthenticationCleartextPassword
				pw := append([]byte(password), 0)
				if err := c.writeFrame('p', pw); err != nil {
					return err
				}
				if err := c.w.Flush(); err != nil {
					return err
				}
			case 5: // AuthenticationMD5Password
				if len(body) < 8 {
					return errors.New("short MD5 salt")
				}
				h1 := md5.Sum([]byte(password + user))
				h2Input := make([]byte, 32+4)
				hex.Encode(h2Input[:32], h1[:])
				copy(h2Input[32:], body[4:8])
				h2 := md5.Sum(h2Input)
				resp := make([]byte, 3+32+1)
				copy(resp[:3], "md5")
				hex.Encode(resp[3:35], h2[:])
				resp[35] = 0
				if err := c.writeFrame('p', resp); err != nil {
					return err
				}
				if err := c.w.Flush(); err != nil {
					return err
				}
			default:
				return fmt.Errorf("unsupported PostgreSQL auth mechanism %d", authType)
			}
		case 'E':
			return parsePGError(body)
		case 'Z':
			return nil
		}
	}
}

func (c *pgWireConn) terminate() {
	_ = c.writeFrame('X', nil)
	_ = c.w.Flush()
}

func (c *pgWireConn) simpleQuery(sqlText string) (string, error) {
	c.readyStatus = 0
	var hdr [5]byte
	hdr[0] = 'Q'
	binary.BigEndian.PutUint32(hdr[1:5], uint32(4+len(sqlText)+1))
	if _, err := c.w.Write(hdr[:]); err != nil {
		return "", err
	}
	if _, err := c.w.WriteString(sqlText); err != nil {
		return "", err
	}
	if err := c.w.WriteByte(0); err != nil {
		return "", err
	}
	if err := c.w.Flush(); err != nil {
		return "", err
	}
	var tag string
	var queryErr error
	for {
		typ, body, err := c.readFrame()
		if err != nil {
			return tag, err
		}
		switch typ {
		case 'C':
			tag = strings.TrimRight(string(body), "\x00")
		case 'E':
			queryErr = parsePGError(body)
		case 'Z':
			if len(body) == 1 {
				c.readyStatus = body[0]
			}
			return tag, queryErr
		}
	}
}

const copyDataFrameTarget = 32 << 10

func (c *pgWireConn) streamCopyIn(
	ctx context.Context,
	sr *StreamReader,
	copySQL string,
	frameBuf *[]byte,
	onRows func(delta int64),
) (int64, error) {
	var hdr [5]byte
	hdr[0] = 'Q'
	binary.BigEndian.PutUint32(hdr[1:5], uint32(4+len(copySQL)+1))
	if _, err := c.w.Write(hdr[:]); err != nil {
		return 0, err
	}
	if _, err := c.w.WriteString(copySQL); err != nil {
		return 0, err
	}
	if err := c.w.WriteByte(0); err != nil {
		return 0, err
	}
	if err := c.w.Flush(); err != nil {
		return 0, err
	}

	// Wait for CopyInResponse ('G') or ErrorResponse ('E') + ReadyForQuery ('Z').
	var respErr error
	gotCopyIn := false
	for !gotCopyIn {
		typ, body, err := c.readFrame()
		if err != nil {
			return 0, err
		}
		switch typ {
		case 'G':
			gotCopyIn = true
		case 'E':
			respErr = parsePGError(body)
		case 'Z':
			if respErr != nil {
				return 0, respErr
			}
			return 0, errors.New("server did not enter COPY IN mode")
		}
	}

	buf := (*frameBuf)[:0]
	var sentRows int64
	var pendingRows int64

	flushCopyData := func() error {
		if len(buf) == 0 {
			return nil
		}
		if err := c.writeFrame('d', buf); err != nil {
			return err
		}
		buf = buf[:0]
		if pendingRows > 0 {
			if onRows != nil {
				onRows(pendingRows)
			}
			pendingRows = 0
		}
		return nil
	}

	sendCopyFail := func(reason string) {
		msg := append([]byte(reason), 0)
		_ = c.writeFrame('f', msg)
		_ = c.w.Flush()
		for {
			typ, _, rErr := c.readFrame()
			if rErr != nil || typ == 'Z' {
				break
			}
		}
	}

	for {
		if err := ctx.Err(); err != nil {
			sendCopyFail("client context cancelled")
			return sentRows, err
		}
		line, err := sr.ReadCopyLine()
		if err != nil {
			sendCopyFail("unexpected EOF during COPY IN")
			if errors.Is(err, io.EOF) {
				return sentRows, errors.New("unexpected EOF before COPY terminator \\.")
			}
			return sentRows, err
		}
		if IsCopyTerminator(line) {
			break
		}
		if len(buf) > 0 && len(buf)+len(line) > copyDataFrameTarget {
			if err := flushCopyData(); err != nil {
				return sentRows, err
			}
		}
		// Stream oversized lines (> 32 KiB) directly as their own CopyData frame
		// without permanently inflating frameBuf.
		if len(line) > copyDataFrameTarget {
			if err := c.writeFrame('d', line); err != nil {
				return sentRows, err
			}
			sentRows++
			if onRows != nil {
				onRows(1)
			}
			continue
		}
		buf = append(buf, line...)
		sentRows++
		pendingRows++
	}

	if err := flushCopyData(); err != nil {
		return sentRows, err
	}
	*frameBuf = buf[:0]

	if err := c.writeFrame('c', nil); err != nil {
		return sentRows, err
	}
	if err := c.w.Flush(); err != nil {
		return sentRows, err
	}

	var serverRows = sentRows
	var copyErr error
	for {
		typ, body, err := c.readFrame()
		if err != nil {
			return serverRows, err
		}
		switch typ {
		case 'C':
			tag := strings.TrimRight(string(body), "\x00")
			if after, ok := strings.CutPrefix(tag, "COPY "); ok {
				if n, pErr := strconv.ParseInt(strings.TrimSpace(after), 10, 64); pErr == nil {
					serverRows = n
				}
			}
		case 'E':
			copyErr = parsePGError(body)
		case 'Z':
			return serverRows, copyErr
		}
	}
}

func parsePGError(body []byte) *PGError {
	e := &PGError{}
	for len(body) > 0 {
		code := body[0]
		if code == 0 {
			break
		}
		body = body[1:]
		nul := bytes.IndexByte(body, 0)
		var val string
		if nul < 0 {
			val = string(body)
			body = nil
		} else {
			val = string(body[:nul])
			body = body[nul+1:]
		}
		switch code {
		case 'S':
			e.Severity = val
		case 'C':
			e.Code = val
		case 'M':
			e.Message = val
		case 'D':
			e.Detail = val
		}
	}
	return e
}

// PingLocal checks the pgwire startup exchange and a read-only query on an
// already connected, trusted local endpoint. The caller owns the connection.
func PingLocal(conn net.Conn, user, database string) error {
	client := pgWireConn{r: bufio.NewReader(conn), w: bufio.NewWriter(conn)}
	if err := client.startup(user, database, ""); err != nil {
		return err
	}
	defer client.terminate()
	tag, err := client.simpleQuery("SELECT 1")
	if err != nil {
		return err
	}
	if tag != "SELECT 1" {
		return fmt.Errorf("pgwire: unexpected readiness response %q", tag)
	}
	return nil
}
