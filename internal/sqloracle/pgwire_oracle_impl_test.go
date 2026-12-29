package sqloracle

import (
	"bufio"
	stdsql "database/sql"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math/big"
	"math/rand/v2"
	"net"
	"strconv"
	"strings"
	"time"

	extsqloracle "github.com/thesyncim/vibedb-ext/sqloracle"
	"github.com/thesyncim/vibedb/pgwire"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibejson"
)

type canonicalRow string

func projectionList(tbl extsqloracle.Table, qualified bool) string {
	cols := make([]string, len(tbl.Columns))
	for i, c := range tbl.Columns {
		if qualified {
			cols[i] = tbl.Name + "." + c.Name
		} else {
			cols[i] = c.Name
		}
	}
	return strings.Join(cols, ", ")
}

func parseExactRat(v any) (*big.Rat, bool, error) {
	switch x := v.(type) {
	case nil:
		return nil, false, nil
	case int64:
		return new(big.Rat).SetInt64(x), true, nil
	case []byte:
		r, ok := new(big.Rat).SetString(string(x))
		if !ok {
			return nil, false, fmt.Errorf("invalid numeric value %q", string(x))
		}
		return r, true, nil
	case string:
		r, ok := new(big.Rat).SetString(x)
		if !ok {
			return nil, false, fmt.Errorf("invalid numeric value %q", x)
		}
		return r, true, nil
	case float64:
		r := new(big.Rat).SetFloat64(x)
		if r == nil {
			return nil, false, fmt.Errorf("non-finite float64 %v", x)
		}
		return r, true, nil
	default:
		return nil, false, fmt.Errorf("unexpected numeric type %T (%v)", v, v)
	}
}

func queryRows(db *stdsql.DB, query string) ([][]any, error) {
	rows, err := db.Query(query)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	cols, err := rows.Columns()
	if err != nil {
		return nil, err
	}
	n := len(cols)
	var rawRows [][]any
	scanVals := make([]any, n)
	scanPtrs := make([]any, n)
	for i := range scanVals {
		scanPtrs[i] = &scanVals[i]
	}
	for rows.Next() {
		for i := range scanVals {
			scanVals[i] = nil
		}
		if err := rows.Scan(scanPtrs...); err != nil {
			return nil, err
		}
		copied := make([]any, n)
		for i, v := range scanVals {
			if bs, ok := v.([]byte); ok {
				cp := make([]byte, len(bs))
				copy(cp, bs)
				copied[i] = cp
			} else {
				copied[i] = v
			}
		}
		rawRows = append(rawRows, copied)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return rawRows, nil
}

func multisetEqual(a, b []canonicalRow) (bool, string) {
	if len(a) != len(b) {
		return false, fmt.Sprintf("row count mismatch: got %d vs %d", len(a), len(b))
	}
	counts := make(map[canonicalRow]int, len(a))
	for _, r := range a {
		counts[r]++
	}
	for _, r := range b {
		counts[r]--
		if counts[r] < 0 {
			return false, fmt.Sprintf("row %q count mismatch", r)
		}
	}
	return true, ""
}

func orderedEqual(a, b []canonicalRow) (bool, string) {
	if len(a) != len(b) {
		return false, fmt.Sprintf("ordered row count mismatch: got %d vs %d", len(a), len(b))
	}
	for i := range a {
		if a[i] != b[i] {
			return false, fmt.Sprintf("ordered row[%d] mismatch: left=%q right=%q", i, a[i], b[i])
		}
	}
	return true, ""
}

const (
	pgOIDNumeric int32 = 1700
	pgOIDBool    int32 = 16
	pgOIDName    int32 = 19
	pgOIDInt8    int32 = 20
	pgOIDInt4    int32 = 23
	pgOIDText    int32 = 25
	pgOIDJSON    int32 = 114
	pgOIDBPChar  int32 = 1042
	pgOIDVarchar int32 = 1043
)

type pgColDesc struct {
	name       string
	typeOID    int32
	formatCode int16
}

type pgWireCell struct {
	isNull bool
	data   []byte
}

// pgPipeClient is a minimal PostgreSQL v3 client (supporting both simple query
// and extended Parse/Bind/Describe/Execute/Sync in text and binary formats)
// speaking to an in-process pgwire.Server over net.Pipe() (zero TCP sockets).
type pgPipeClient struct {
	srv        *pgwire.Server
	conn       net.Conn
	br         *bufio.Reader
	outbox     chan []byte
	writerDone chan struct{}
	done       chan struct{}
	closed     bool
}

func newPGPipeClient(pgDB *sqldriver.Database) (*pgPipeClient, error) {
	srv, err := pgwire.NewServer(pgDB, pgwire.Options{
		Auth: pgwire.Trust(),
	})
	if err != nil {
		return nil, fmt.Errorf("pgwire.NewServer: %w", err)
	}

	clientConn, serverConn := net.Pipe()
	done := make(chan struct{})
	go func() {
		defer close(done)
		srv.ServeConn(serverConn)
	}()

	writerDone := make(chan struct{})
	c := &pgPipeClient{
		srv:        srv,
		conn:       clientConn,
		br:         bufio.NewReader(clientConn),
		outbox:     make(chan []byte, 32),
		writerDone: writerDone,
		done:       done,
	}
	go func() {
		defer close(writerDone)
		for pkt := range c.outbox {
			_ = clientConn.SetWriteDeadline(time.Now().Add(10 * time.Second))
			if _, err := clientConn.Write(pkt); err != nil {
				return
			}
		}
	}()

	if err := c.startup(); err != nil {
		_ = c.Close()
		return nil, err
	}
	return c, nil
}

func (c *pgPipeClient) Close() error {
	if c.closed {
		return nil
	}
	c.closed = true

	// Send Terminate ('X', len=4) and wait for the writer goroutine to flush it
	// before closing the pipe so the server sees a clean Terminate and no
	// goroutine leaks after Close returns.
	term := []byte{'X', 0, 0, 0, 4}
	c.outbox <- term
	close(c.outbox)

	select {
	case <-c.writerDone:
	case <-time.After(5 * time.Second):
		_ = c.conn.Close()
		<-c.writerDone
	}

	select {
	case <-c.done:
	case <-time.After(5 * time.Second):
		_ = c.conn.Close()
		_ = c.srv.Close()
		return errors.New("pgwire session did not exit after client close")
	}
	_ = c.conn.Close()
	if err := c.srv.Close(); err != nil && !errors.Is(err, pgwire.ErrServerClosed) {
		return err
	}
	return nil
}

func (c *pgPipeClient) readMessage() (byte, []byte, error) {
	if err := c.conn.SetReadDeadline(time.Now().Add(10 * time.Second)); err != nil {
		return 0, nil, err
	}
	var head [5]byte
	if _, err := io.ReadFull(c.br, head[:]); err != nil {
		return 0, nil, err
	}
	tag := head[0]
	length := binary.BigEndian.Uint32(head[1:])
	if length < 4 {
		return 0, nil, fmt.Errorf("invalid pgwire message length %d for tag %q", length, tag)
	}
	bodyLen := int(length - 4)
	body := make([]byte, bodyLen)
	if _, err := io.ReadFull(c.br, body); err != nil {
		return 0, nil, err
	}
	return tag, body, nil
}

func parsePGError(body []byte) string {
	var code, msg string
	for i := 0; i < len(body); {
		fieldType := body[i]
		i++
		if fieldType == 0 {
			break
		}
		end := i
		for end < len(body) && body[end] != 0 {
			end++
		}
		val := string(body[i:end])
		if end < len(body) {
			end++
		}
		i = end
		switch fieldType {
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

func (c *pgPipeClient) startup() error {
	// Protocol version 3.0 (196608) + key/value pairs + trailing NUL.
	var payload []byte
	payload = append(payload, 0, 0, 0, 0) // length placeholder
	payload = binary.BigEndian.AppendUint32(payload, 196608)
	payload = append(payload, "user\x00oracle\x00database\x00oracle\x00\x00"...)
	binary.BigEndian.PutUint32(payload[:4], uint32(len(payload)))
	c.outbox <- payload

	for {
		tag, body, err := c.readMessage()
		if err != nil {
			return fmt.Errorf("pgwire startup read: %w", err)
		}
		switch tag {
		case 'R': // AuthenticationOk
			if len(body) < 4 || binary.BigEndian.Uint32(body[:4]) != 0 {
				return fmt.Errorf("unexpected pgwire auth response: %x", body)
			}
		case 'S', 'K', 'N':
			// ParameterStatus, BackendKeyData, NoticeResponse
		case 'Z':
			return nil
		case 'E':
			return fmt.Errorf("pgwire startup error: %s", parsePGError(body))
		default:
			return fmt.Errorf("unexpected pgwire startup tag %q", tag)
		}
	}
}

func (c *pgPipeClient) Query(sql string) ([]pgColDesc, [][]pgWireCell, error) {
	pkt := make([]byte, 0, 5+len(sql)+1)
	pkt = append(pkt, 'Q')
	pkt = binary.BigEndian.AppendUint32(pkt, uint32(4+len(sql)+1))
	pkt = append(pkt, sql...)
	pkt = append(pkt, 0)
	c.outbox <- pkt

	var cols []pgColDesc
	var rows [][]pgWireCell
	var queryErr error

	for {
		tag, body, err := c.readMessage()
		if err != nil {
			return nil, nil, fmt.Errorf("pgwire read: %w", err)
		}
		switch tag {
		case 'T':
			parsed, err := parseRowDescription(body)
			if err != nil {
				return nil, nil, err
			}
			cols = parsed
		case 'D':
			row, err := parseDataRow(body)
			if err != nil {
				return nil, nil, err
			}
			rows = append(rows, row)
		case 'E':
			queryErr = errors.New(parsePGError(body))
		case 'C', 'I', 'N', 'S':
			// CommandComplete, EmptyQueryResponse, NoticeResponse, ParameterStatus
		case 'Z':
			if queryErr != nil {
				return nil, nil, queryErr
			}
			return cols, rows, nil
		default:
			return nil, nil, fmt.Errorf("unexpected pgwire query tag %q", tag)
		}
	}
}

// QueryExtended executes sql via the PostgreSQL v3 extended query protocol
// (Parse + Bind + Describe Portal + Execute + Sync) requesting either text (0)
// or binary (1) result column encoding.
func (c *pgPipeClient) QueryExtended(sql string, binaryResult bool) ([]pgColDesc, [][]pgWireCell, error) {
	var pkt []byte

	// Parse ('P'): unnamed statement "", query, 0 parameter OIDs.
	parseBody := make([]byte, 0, 1+len(sql)+1+2)
	parseBody = append(parseBody, 0) // unnamed statement
	parseBody = append(parseBody, sql...)
	parseBody = append(parseBody, 0)
	parseBody = binary.BigEndian.AppendUint16(parseBody, 0) // 0 param types
	pkt = append(pkt, 'P')
	pkt = binary.BigEndian.AppendUint32(pkt, uint32(4+len(parseBody)))
	pkt = append(pkt, parseBody...)

	// Bind ('B'): unnamed portal "", unnamed statement "", 0 param formats,
	// 0 params, 1 result format code (applied to all result columns).
	var fmtCode uint16
	if binaryResult {
		fmtCode = 1
	}
	bindBody := make([]byte, 0, 10)
	bindBody = append(bindBody, 0)                        // unnamed portal
	bindBody = append(bindBody, 0)                        // unnamed statement
	bindBody = binary.BigEndian.AppendUint16(bindBody, 0) // 0 param format codes
	bindBody = binary.BigEndian.AppendUint16(bindBody, 0) // 0 params
	bindBody = binary.BigEndian.AppendUint16(bindBody, 1) // 1 result format code
	bindBody = binary.BigEndian.AppendUint16(bindBody, fmtCode)
	pkt = append(pkt, 'B')
	pkt = binary.BigEndian.AppendUint32(pkt, uint32(4+len(bindBody)))
	pkt = append(pkt, bindBody...)

	// Describe ('D'): portal 'P', unnamed portal "".
	pkt = append(pkt, 'D', 0, 0, 0, 6, 'P', 0)

	// Execute ('E'): unnamed portal "", maxRows = 0 (unlimited).
	pkt = append(pkt, 'E', 0, 0, 0, 9, 0, 0, 0, 0, 0)

	// Sync ('S'): len = 4.
	pkt = append(pkt, 'S', 0, 0, 0, 4)

	c.outbox <- pkt

	var cols []pgColDesc
	var rows [][]pgWireCell
	var queryErr error

	for {
		tag, body, err := c.readMessage()
		if err != nil {
			return nil, nil, fmt.Errorf("pgwire extended read: %w", err)
		}
		switch tag {
		case '1', '2', 'n', 'C', 'I', 'N', 'S':
			// ParseComplete, BindComplete, NoData, CommandComplete, EmptyQuery, Notice, ParameterStatus
		case 'T':
			parsed, err := parseRowDescription(body)
			if err != nil {
				return nil, nil, err
			}
			if binaryResult {
				for _, col := range parsed {
					if col.formatCode != 1 {
						return nil, nil, fmt.Errorf("pgwire extended binary requested, but column %q declared formatCode=%d", col.name, col.formatCode)
					}
				}
			}
			cols = parsed
		case 'D':
			row, err := parseDataRow(body)
			if err != nil {
				return nil, nil, err
			}
			rows = append(rows, row)
		case 'E':
			if queryErr == nil {
				queryErr = errors.New(parsePGError(body))
			}
		case 'Z':
			if queryErr != nil {
				return nil, nil, queryErr
			}
			return cols, rows, nil
		default:
			return nil, nil, fmt.Errorf("unexpected pgwire extended tag %q", tag)
		}
	}
}

func parseRowDescription(body []byte) ([]pgColDesc, error) {
	if len(body) < 2 {
		return nil, errors.New("truncated RowDescription")
	}
	n := int(binary.BigEndian.Uint16(body[:2]))
	off := 2
	cols := make([]pgColDesc, 0, n)
	for i := 0; i < n; i++ {
		nul := off
		for nul < len(body) && body[nul] != 0 {
			nul++
		}
		if nul >= len(body) || nul+1+18 > len(body) {
			return nil, errors.New("truncated RowDescription field")
		}
		name := string(body[off:nul])
		off = nul + 1
		// Layout: tableOID(4), attrNum(2), typeOID(4), size(2), typeMod(4), formatCode(2).
		typeOID := int32(binary.BigEndian.Uint32(body[off+6 : off+10]))
		formatCode := int16(binary.BigEndian.Uint16(body[off+16 : off+18]))
		off += 18
		cols = append(cols, pgColDesc{name: name, typeOID: typeOID, formatCode: formatCode})
	}
	return cols, nil
}

func parseDataRow(body []byte) ([]pgWireCell, error) {
	if len(body) < 2 {
		return nil, errors.New("truncated DataRow")
	}
	n := int(binary.BigEndian.Uint16(body[:2]))
	off := 2
	row := make([]pgWireCell, 0, n)
	for i := 0; i < n; i++ {
		if off+4 > len(body) {
			return nil, errors.New("truncated DataRow field length")
		}
		flen := int32(binary.BigEndian.Uint32(body[off : off+4]))
		off += 4
		if flen == -1 {
			row = append(row, pgWireCell{isNull: true})
			continue
		}
		if flen < 0 || off+int(flen) > len(body) {
			return nil, fmt.Errorf("invalid DataRow field length %d", flen)
		}
		cp := make([]byte, int(flen))
		copy(cp, body[off:off+int(flen)])
		off += int(flen)
		row = append(row, pgWireCell{data: cp})
	}
	return row, nil
}

// Decode finite PostgreSQL NUMERIC independently of the server encoder.
// A digit at index i has weight 10000^(weight-i). Keep the exact fraction
// so large integers and fractional aggregates never pass through float64.
func binaryNumericRat(data []byte) (*big.Rat, error) {
	if len(data) < 8 {
		return nil, errors.New("truncated binary numeric")
	}
	n := int(binary.BigEndian.Uint16(data))
	weight := int(int16(binary.BigEndian.Uint16(data[2:])))
	sign := binary.BigEndian.Uint16(data[4:])
	scale := int(binary.BigEndian.Uint16(data[6:]))
	if n > 32767 || len(data) != 8+2*n || (sign != 0 && sign != 0x4000) || scale > 16383 {
		return nil, errors.New("invalid or nonfinite binary numeric")
	}
	var value, digit big.Int
	base := big.NewInt(10000)
	for i := 0; i < n; i++ {
		d := binary.BigEndian.Uint16(data[8+i*2:])
		if d >= 10000 {
			return nil, fmt.Errorf("invalid numeric digit %d", d)
		}
		value.Mul(&value, base)
		value.Add(&value, digit.SetInt64(int64(d)))
	}
	if sign != 0 {
		value.Neg(&value)
	}
	shift := weight + 1 - n
	if shift >= 0 {
		value.Mul(&value, new(big.Int).Exp(base, big.NewInt(int64(shift)), nil))
		return new(big.Rat).SetInt(&value), nil
	}
	denominator := new(big.Int).Exp(base, big.NewInt(int64(-shift)), nil)
	if scale < -4*shift {
		scaled := new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(scale)), nil)
		scaled.Mul(scaled, &value)
		if scaled.Rem(scaled, denominator).Sign() != 0 {
			return nil, errors.New("binary numeric exceeds declared scale")
		}
	}
	return new(big.Rat).SetFrac(&value, denominator), nil
}

func encodePGWireCell(col pgColDesc, cell pgWireCell) (string, error) {
	if cell.isNull {
		return "N", nil
	}
	switch col.typeOID {
	case pgOIDBool:
		if col.formatCode == 1 {
			if len(cell.data) != 1 {
				return "", fmt.Errorf("invalid binary pgwire bool len %d", len(cell.data))
			}
			switch cell.data[0] {
			case 1:
				return "B:1", nil
			case 0:
				return "B:0", nil
			default:
				return "", fmt.Errorf("invalid binary pgwire bool byte %d", cell.data[0])
			}
		}
		switch string(cell.data) {
		case "t", "true":
			return "B:1", nil
		case "f", "false":
			return "B:0", nil
		default:
			return "", fmt.Errorf("invalid pgwire bool %q", string(cell.data))
		}
	case pgOIDNumeric:
		if col.formatCode == 1 {
			r, err := binaryNumericRat(cell.data)
			if err != nil {
				return "", err
			}
			return "Q:" + r.RatString(), nil
		}
		r, ok, err := parseExactRat(string(cell.data))
		if err != nil || !ok {
			return "", fmt.Errorf("invalid numeric %q", cell.data)
		}
		return "Q:" + r.RatString(), nil
	case pgOIDInt8, pgOIDInt4:
		width := 8
		if col.typeOID == pgOIDInt4 {
			width = 4
		}
		var v int64
		if col.formatCode == 1 {
			if len(cell.data) != width {
				return "", fmt.Errorf("invalid binary pgwire int%d len %d", width, len(cell.data))
			}
			if width == 4 {
				v = int64(int32(binary.BigEndian.Uint32(cell.data)))
			} else {
				v = int64(binary.BigEndian.Uint64(cell.data))
			}
		} else {
			parsed, err := strconv.ParseInt(string(cell.data), 10, width*8)
			if err != nil {
				return "", fmt.Errorf("invalid pgwire int%d %q: %w", width, string(cell.data), err)
			}
			v = parsed
		}
		return "Q:" + new(big.Rat).SetInt64(v).RatString(), nil
	case pgOIDText, pgOIDVarchar, pgOIDName, pgOIDBPChar:
		s := string(cell.data)
		return "S:" + strconv.Itoa(len(s)) + ":" + s, nil
	case pgOIDJSON:
		s := strings.TrimSpace(string(cell.data))
		switch s {
		case "null":
			return "", errors.New("unexpected non-NULL pgwire JSON 'null' cell (SQL NULL must use flen=-1)")
		case "true":
			return "B:1", nil
		case "false":
			return "B:0", nil
		}
		if len(s) > 0 && s[0] == '"' {
			var decoded string
			if err := vibejson.Unmarshal(cell.data, &decoded); err != nil {
				return "", fmt.Errorf("invalid pgwire JSON string %q: %w", s, err)
			}
			return "S:" + strconv.Itoa(len(decoded)) + ":" + decoded, nil
		}
		r, ok, err := parseExactRat(s)
		if err != nil || !ok {
			return "", fmt.Errorf("invalid pgwire JSON number %q: %v", s, err)
		}
		return "Q:" + r.RatString(), nil
	default:
		s := string(cell.data)
		return "O:" + strconv.Itoa(len(s)) + ":" + s, nil
	}
}

func encodeDriverCellForDiff(v any, colType extsqloracle.ColType) (string, error) {
	if v == nil {
		return "N", nil
	}
	switch x := v.(type) {
	case bool:
		if x {
			return "B:1", nil
		}
		return "B:0", nil
	case int64:
		return "Q:" + new(big.Rat).SetInt64(x).RatString(), nil
	case float64:
		r, ok, err := parseExactRat(x)
		if err != nil || !ok {
			return "", fmt.Errorf("invalid driver float64 %v: %v", x, err)
		}
		return "Q:" + r.RatString(), nil
	case []byte:
		if colType == extsqloracle.ColNumeric || colType == extsqloracle.ColInteger {
			r, ok, err := parseExactRat(x)
			if err != nil || !ok {
				return "", fmt.Errorf("invalid driver numeric %q: %v", string(x), err)
			}
			return "Q:" + r.RatString(), nil
		}
		s := string(x)
		return "S:" + strconv.Itoa(len(s)) + ":" + s, nil
	case string:
		if colType == extsqloracle.ColNumeric || colType == extsqloracle.ColInteger {
			r, ok, err := parseExactRat(x)
			if err != nil || !ok {
				return "", fmt.Errorf("invalid driver numeric %q: %v", x, err)
			}
			return "Q:" + r.RatString(), nil
		}
		return "S:" + strconv.Itoa(len(x)) + ":" + x, nil
	default:
		s := fmt.Sprint(x)
		return "O:" + strconv.Itoa(len(s)) + ":" + s, nil
	}
}

func encodePGWireRows(cols []pgColDesc, rows [][]pgWireCell) ([]canonicalRow, error) {
	out := make([]canonicalRow, 0, len(rows))
	for _, row := range rows {
		if len(row) != len(cols) {
			return nil, fmt.Errorf("pgwire row width %d != RowDescription cols %d", len(row), len(cols))
		}
		var b strings.Builder
		for i, cell := range row {
			if i > 0 {
				b.WriteByte('|')
			}
			enc, err := encodePGWireCell(cols[i], cell)
			if err != nil {
				return nil, fmt.Errorf("col %d (%s): %w", i, cols[i].name, err)
			}
			b.WriteString(enc)
		}
		out = append(out, canonicalRow(b.String()))
	}
	return out, nil
}

func encodeDriverRowsForDiff(rows [][]any, colTypes []extsqloracle.ColType) ([]canonicalRow, error) {
	out := make([]canonicalRow, 0, len(rows))
	for _, row := range rows {
		if len(row) != len(colTypes) {
			return nil, fmt.Errorf("driver row width %d != expected cols %d", len(row), len(colTypes))
		}
		var b strings.Builder
		for i, v := range row {
			if i > 0 {
				b.WriteByte('|')
			}
			enc, err := encodeDriverCellForDiff(v, colTypes[i])
			if err != nil {
				return nil, fmt.Errorf("col %d: %w", i, err)
			}
			b.WriteString(enc)
		}
		out = append(out, canonicalRow(b.String()))
	}
	return out, nil
}

func execSchemaOnPGClient(pg *pgPipeClient, schema extsqloracle.Schema) error {
	for _, stmt := range schema.DDL {
		if _, _, err := pg.Query(stmt); err != nil {
			return fmt.Errorf("seed=0x%016x pgwire DDL failed: %s: %w", schema.Seed, stmt, err)
		}
	}
	if len(schema.Inserts) == 0 {
		return nil
	}
	if _, _, err := pg.Query("BEGIN"); err != nil {
		return fmt.Errorf("seed=0x%016x pgwire BEGIN failed: %w", schema.Seed, err)
	}
	for _, stmt := range schema.Inserts {
		if _, _, err := pg.Query(stmt); err != nil {
			_, _, _ = pg.Query("ROLLBACK")
			return fmt.Errorf("seed=0x%016x pgwire INSERT failed: %s: %w", schema.Seed, stmt, err)
		}
	}
	if _, _, err := pg.Query("COMMIT"); err != nil {
		return fmt.Errorf("seed=0x%016x pgwire COMMIT failed: %w", schema.Seed, err)
	}
	return nil
}

func tableColTypes(tbl extsqloracle.Table) []extsqloracle.ColType {
	out := make([]extsqloracle.ColType, len(tbl.Columns))
	for i, c := range tbl.Columns {
		out[i] = c.Type
	}
	return out
}

// RunPGWireDifferentialSeed populates identical databases for sql/driver and an
// in-process pgwire.Server (over net.Pipe(), zero TCP sockets) and executes
// queriesPerSeed generated SELECT / WHERE / GROUP BY / ORDER BY / JOIN / scalar
// function queries against both, asserting identical canonical results.
func RunPGWireDifferentialSeed(sqlDB *stdsql.DB, pgDB *sqldriver.Database, seed uint64, queriesPerSeed int) error {
	if queriesPerSeed <= 0 {
		queriesPerSeed = 12
	}
	gen := extsqloracle.NewGenerator(seed)
	rng := rand.New(rand.NewPCG(seed^0x9e3779b97f4a7c15, seed^0xbf58476d1ce4e5b9))
	schema := gen.GenerateSchema(2, 2)

	if err := extsqloracle.ExecSchema(sqlDB, schema); err != nil {
		return err
	}

	pg, err := newPGPipeClient(pgDB)
	if err != nil {
		return fmt.Errorf("seed=0x%016x newPGPipeClient: %w", seed, err)
	}
	defer func() { _ = pg.Close() }()

	if err := execSchemaOnPGClient(pg, schema); err != nil {
		return err
	}

	for q := 0; q < queriesPerSeed; q++ {
		tbl := schema.Tables[q%len(schema.Tables)]

		var query string
		var colTypes []extsqloracle.ColType
		ordered := false

		switch q % 6 {
		case 0:
			// SELECT ... WHERE (P)
			var pred extsqloracle.Predicate
			if rng.IntN(2) == 0 {
				pred = gen.GenerateIndexTargetedPredicate(tbl, false)
			} else {
				pred = gen.GeneratePredicate([]extsqloracle.Table{tbl}, false, 2)
			}
			query = fmt.Sprintf("SELECT %s FROM %s WHERE (%s)", projectionList(tbl, false), tbl.Name, pred.SQL)
			colTypes = tableColTypes(tbl)

		case 1:
			// SELECT ... WHERE (P) ORDER BY col ASC/DESC, id ASC
			pred := gen.GeneratePredicate([]extsqloracle.Table{tbl}, false, 2)
			orderCol := gen.PickAnyColumn(tbl)
			dir := "ASC"
			if q%2 == 1 {
				dir = "DESC"
			}
			query = fmt.Sprintf("SELECT %s FROM %s WHERE (%s) ORDER BY %s %s, id ASC",
				projectionList(tbl, false), tbl.Name, pred.SQL, orderCol.Name, dir)
			colTypes = tableColTypes(tbl)
			ordered = true

		case 2:
			// GROUP BY with COUNT(*), SUM, MIN, MAX
			pred := gen.GeneratePredicate([]extsqloracle.Table{tbl}, false, 2)
			groupCol := gen.PickAnyColumn(tbl)
			aggCol, ok := gen.PickColumn(tbl, extsqloracle.ColNumeric)
			if !ok || rng.IntN(2) == 0 {
				aggCol, ok = gen.PickColumn(tbl, extsqloracle.ColInteger)
				if !ok {
					aggCol = tbl.Columns[0]
				}
			}
			query = fmt.Sprintf("SELECT %s, COUNT(*), SUM(%s), MIN(%s), MAX(%s) FROM %s WHERE (%s) GROUP BY %s",
				groupCol.Name, aggCol.Name, aggCol.Name, aggCol.Name, tbl.Name, pred.SQL, groupCol.Name)
			colTypes = []extsqloracle.ColType{groupCol.Type, extsqloracle.ColInteger, extsqloracle.ColNumeric, extsqloracle.ColNumeric, extsqloracle.ColNumeric}

		case 3:
			// INNER JOIN or LEFT JOIN
			left, right := schema.Tables[0], schema.Tables[1]
			lc, rc := gen.PickJoinColumns(left, right)
			joinType := "INNER JOIN"
			if rng.IntN(2) == 0 {
				joinType = "LEFT JOIN"
			}
			pred := gen.GeneratePredicate([]extsqloracle.Table{left, right}, true, 2)
			proj := projectionList(left, true) + ", " + projectionList(right, true)
			query = fmt.Sprintf("SELECT %s FROM %s %s %s ON %s.%s = %s.%s WHERE (%s)",
				proj, left.Name, joinType, right.Name, left.Name, lc.Name, right.Name, rc.Name, pred.SQL)
			colTypes = append(tableColTypes(left), tableColTypes(right)...)

		case 4:
			// Scalar functions & CASTs (exercises oidText, oidBool, oidInt8, oidJSON).
			pred := gen.GeneratePredicate([]extsqloracle.Table{tbl}, false, 2)
			query = fmt.Sprintf(
				"SELECT id, LOWER(s1), UPPER(s1), LENGTH(s1), COALESCE(i1, -999), NULLIF(i1, 0), ABS(i1), "+
					"n1 * 2, CASE WHEN b1 THEN 'yes' ELSE 'no' END, CAST(i1 AS TEXT), CAST(b1 AS BOOLEAN) "+
					"FROM %s WHERE (%s) ORDER BY id ASC",
				tbl.Name, pred.SQL,
			)
			colTypes = []extsqloracle.ColType{
				extsqloracle.ColInteger, // id
				extsqloracle.ColString,  // LOWER(s1)
				extsqloracle.ColString,  // UPPER(s1)
				extsqloracle.ColInteger, // LENGTH(s1)
				extsqloracle.ColInteger, // COALESCE(i1, -999)
				extsqloracle.ColInteger, // NULLIF(i1, 0)
				extsqloracle.ColInteger, // ABS(i1)
				extsqloracle.ColNumeric, // n1 * 2
				extsqloracle.ColString,  // CASE WHEN ...
				extsqloracle.ColString,  // CAST(i1 AS TEXT)
				extsqloracle.ColBoolean, // CAST(b1 AS BOOLEAN)
			}
			ordered = true

		default:
			// ORDER BY + LIMIT + OFFSET
			orderCol := gen.PickAnyColumn(tbl)
			limit := 1 + rng.IntN(6)
			offset := rng.IntN(4)
			query = fmt.Sprintf("SELECT %s FROM %s ORDER BY %s ASC, id ASC LIMIT %d OFFSET %d",
				projectionList(tbl, false), tbl.Name, orderCol.Name, limit, offset)
			colTypes = tableColTypes(tbl)
			ordered = true
		}

		rawDriver, errDriver := queryRows(sqlDB, query)
		var pgCols []pgColDesc
		var pgRows [][]pgWireCell
		var errPG error
		var protoMode string
		switch q % 3 {
		case 0:
			protoMode = "simple-text"
			pgCols, pgRows, errPG = pg.Query(query)
		case 1:
			protoMode = "extended-text"
			pgCols, pgRows, errPG = pg.QueryExtended(query, false)
		default:
			protoMode = "extended-binary"
			pgCols, pgRows, errPG = pg.QueryExtended(query, true)
		}

		mismatch := func(detail string) *extsqloracle.Discrepancy {
			return &extsqloracle.Discrepancy{
				Oracle:  "PGWire-Diff(" + protoMode + ")",
				Seed:    seed,
				DDL:     schema.DDL,
				Inserts: schema.Inserts,
				Queries: []string{query},
				Detail:  detail,
			}
		}

		if (errDriver == nil) != (errPG == nil) {
			return mismatch(fmt.Sprintf("error parity mismatch: sql/driver=%v pgwire=%v", errDriver, errPG))
		}
		if errDriver != nil {
			continue
		}

		if len(pgCols) != len(colTypes) {
			return mismatch(fmt.Sprintf("column count mismatch: expected=%d pgwire=%d", len(colTypes), len(pgCols)))
		}

		driverCanon, err := encodeDriverRowsForDiff(rawDriver, colTypes)
		if err != nil {
			return mismatch(fmt.Sprintf("sql/driver canonicalize error: %v", err))
		}
		pgCanon, err := encodePGWireRows(pgCols, pgRows)
		if err != nil {
			return mismatch(fmt.Sprintf("pgwire canonicalize error: %v", err))
		}

		var ok bool
		var detail string
		if ordered {
			ok, detail = orderedEqual(driverCanon, pgCanon)
		} else {
			ok, detail = multisetEqual(driverCanon, pgCanon)
		}
		if !ok {
			return mismatch(detail)
		}
	}

	return nil
}
