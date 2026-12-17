// Package pgdiff implements a grammar-guided deterministic SQL differential
// oracle that executes identical sessions against VibeDB and PostgreSQL over
// the PostgreSQL v3 wire protocol and reports minimal reproducers on mismatch.
package pgdiff

import (
	"bufio"
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/md5"
	"crypto/pbkdf2"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net"
	"net/url"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

// PostgreSQL wire protocol v3 type OIDs used during canonicalization.
const (
	OIDBool    int32 = 16
	OIDInt8    int32 = 20
	OIDInt2    int32 = 21
	OIDInt4    int32 = 23
	OIDText    int32 = 25
	OIDJSON    int32 = 114
	OIDFloat4  int32 = 700
	OIDFloat8  int32 = 701
	OIDUnknown int32 = 705
	OIDBPChar  int32 = 1042
	OIDVarchar int32 = 1043
	OIDNumeric int32 = 1700
	OIDJSONB   int32 = 3802
)

// DSNConfig holds parsed PostgreSQL connection parameters.
type DSNConfig struct {
	Host            string
	Port            string
	User            string
	Password        string
	Database        string
	ApplicationName string
}

// ParseDSN parses either a PostgreSQL URL (postgres:// or postgresql://) or a
// libpq key=value connection string.
func ParseDSN(dsn string) (DSNConfig, error) {
	trimmed := strings.TrimSpace(dsn)
	if trimmed == "" {
		return DSNConfig{}, errors.New("empty DSN")
	}
	cfg := DSNConfig{
		Host:            "127.0.0.1",
		Port:            "5432",
		User:            "postgres",
		Database:        "postgres",
		ApplicationName: "vibedb-pgdiff",
	}

	if strings.HasPrefix(trimmed, "postgres://") || strings.HasPrefix(trimmed, "postgresql://") {
		u, err := url.Parse(trimmed)
		if err != nil {
			return DSNConfig{}, fmt.Errorf("parse DSN URL: %w", err)
		}
		if h := u.Hostname(); h != "" {
			cfg.Host = h
		}
		if p := u.Port(); p != "" {
			cfg.Port = p
		}
		if u.User != nil {
			if user := u.User.Username(); user != "" {
				cfg.User = user
			}
			if pass, ok := u.User.Password(); ok {
				cfg.Password = pass
			}
		}
		if db := strings.TrimPrefix(u.Path, "/"); db != "" {
			cfg.Database = db
		}
		q := u.Query()
		if app := q.Get("application_name"); app != "" {
			cfg.ApplicationName = app
		}
		if h := q.Get("host"); h != "" {
			cfg.Host = h
		}
		if p := q.Get("port"); p != "" {
			cfg.Port = p
		}
		if err := validateSSLMode(q.Get("sslmode")); err != nil {
			return DSNConfig{}, err
		}
		return cfg, nil
	}

	// Parse libpq key=value pairs (supports single-quoted values).
	pairs, err := splitLibpqPairs(trimmed)
	if err != nil {
		return DSNConfig{}, fmt.Errorf("parse libpq DSN: %w", err)
	}
	for k, v := range pairs {
		switch strings.ToLower(k) {
		case "host", "hostaddr":
			if v != "" {
				cfg.Host = v
			}
		case "port":
			if v != "" {
				cfg.Port = v
			}
		case "user":
			if v != "" {
				cfg.User = v
			}
		case "password":
			cfg.Password = v
		case "dbname", "database":
			if v != "" {
				cfg.Database = v
			}
		case "application_name":
			if v != "" {
				cfg.ApplicationName = v
			}
		case "sslmode":
			if err := validateSSLMode(v); err != nil {
				return DSNConfig{}, err
			}
		}
	}
	return cfg, nil
}

func validateSSLMode(mode string) error {
	switch strings.ToLower(strings.TrimSpace(mode)) {
	case "", "disable", "allow", "prefer":
		return nil
	default:
		return fmt.Errorf("unsupported sslmode %q: wireclient only supports non-TLS connections (use sslmode=disable)", mode)
	}
}

func splitLibpqPairs(s string) (map[string]string, error) {
	out := make(map[string]string)
	i := 0
	for i < len(s) {
		for i < len(s) && (s[i] == ' ' || s[i] == '\t' || s[i] == '\n' || s[i] == '\r') {
			i++
		}
		if i >= len(s) {
			break
		}
		kStart := i
		for i < len(s) && s[i] != '=' && s[i] != ' ' && s[i] != '\t' {
			i++
		}
		if i >= len(s) || s[i] != '=' {
			return nil, fmt.Errorf("expected '=' near %q", s[kStart:])
		}
		key := s[kStart:i]
		i++ // skip '='
		var val strings.Builder
		if i < len(s) && s[i] == '\'' {
			i++ // opening quote
			closed := false
			for i < len(s) {
				if s[i] == '\\' && i+1 < len(s) {
					val.WriteByte(s[i+1])
					i += 2
					continue
				}
				if s[i] == '\'' {
					closed = true
					i++
					break
				}
				val.WriteByte(s[i])
				i++
			}
			if !closed {
				return nil, fmt.Errorf("unterminated quote for key %q", key)
			}
		} else {
			for i < len(s) && s[i] != ' ' && s[i] != '\t' && s[i] != '\n' && s[i] != '\r' {
				val.WriteByte(s[i])
				i++
			}
		}
		out[key] = val.String()
	}
	return out, nil
}

// ColumnDesc describes a single result column from a RowDescription message.
type ColumnDesc struct {
	Name    string
	TypeOID int32
}

// Cell holds a single wire DataRow field (Null is true when wire length == -1).
type Cell struct {
	Null bool
	Raw  []byte
}

// PGError represents a PostgreSQL ErrorResponse ('E') message.
type PGError struct {
	Severity string `json:"severity,omitempty"`
	Code     string `json:"code,omitempty"`
	Message  string `json:"message"`
	Detail   string `json:"detail,omitempty"`
	Hint     string `json:"hint,omitempty"`
}

func (e *PGError) Error() string {
	if e == nil {
		return ""
	}
	if e.Code != "" {
		return fmt.Sprintf("SQLSTATE %s: %s", e.Code, e.Message)
	}
	return e.Message
}

// QueryResult is the outcome of executing one SQL statement via simple query.
type QueryResult struct {
	Columns    []ColumnDesc
	Rows       [][]Cell
	CommandTag string
	Err        *PGError
	TxStatus   byte
}

// Client is a minimal, zero-dependency PostgreSQL v3 wire protocol client.
type Client struct {
	conn net.Conn
	br   *bufio.Reader
	bw   *bufio.Writer
}

// Dial connects to a PostgreSQL-wire endpoint described by dsn and completes
// startup and authentication.
func Dial(ctx context.Context, dsn string) (*Client, error) {
	cfg, err := ParseDSN(dsn)
	if err != nil {
		return nil, err
	}
	dialer := &net.Dialer{Timeout: 10 * time.Second}
	network, addr := "tcp", net.JoinHostPort(cfg.Host, cfg.Port)
	if filepath.IsAbs(cfg.Host) {
		if _, err := strconv.ParseUint(cfg.Port, 10, 16); err != nil {
			return nil, fmt.Errorf("invalid unix socket port %q", cfg.Port)
		}
		network, addr = "unix", filepath.Join(cfg.Host, ".s.PGSQL."+cfg.Port)
	}
	conn, err := dialer.DialContext(ctx, network, addr)
	if err != nil {
		return nil, fmt.Errorf("dial %s: %w", addr, err)
	}
	c, err := NewClientFromConn(ctx, conn, cfg)
	if err != nil {
		_ = conn.Close()
		return nil, err
	}
	return c, nil
}

// NewClientFromConn performs the PostgreSQL v3 startup handshake on an already
// established net.Conn (including net.Pipe for in-process testing).
func NewClientFromConn(ctx context.Context, conn net.Conn, cfg DSNConfig) (*Client, error) {
	c := &Client{
		conn: conn,
		br:   bufio.NewReaderSize(conn, 64*1024),
		bw:   bufio.NewWriterSize(conn, 16*1024),
	}
	if err := c.applyDeadline(ctx); err != nil {
		return nil, err
	}
	defer func() { _ = c.conn.SetDeadline(time.Time{}) }()

	if err := c.startup(cfg); err != nil {
		return nil, err
	}
	return c, nil
}

func (c *Client) applyDeadline(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if dl, ok := ctx.Deadline(); ok {
		return c.conn.SetDeadline(dl)
	}
	return c.conn.SetDeadline(time.Time{})
}

func (c *Client) startup(cfg DSNConfig) error {
	if cfg.User == "" {
		cfg.User = "postgres"
	}
	if cfg.ApplicationName == "" {
		cfg.ApplicationName = "vibedb-pgdiff"
	}

	var body bytes.Buffer
	_ = binary.Write(&body, binary.BigEndian, int32(196608)) // protocol 3.0
	writeCString(&body, "user")
	writeCString(&body, cfg.User)
	if cfg.Database != "" {
		writeCString(&body, "database")
		writeCString(&body, cfg.Database)
	}
	writeCString(&body, "client_encoding")
	writeCString(&body, "UTF8")
	writeCString(&body, "application_name")
	writeCString(&body, cfg.ApplicationName)
	body.WriteByte(0)

	var frame bytes.Buffer
	_ = binary.Write(&frame, binary.BigEndian, int32(body.Len()+4))
	frame.Write(body.Bytes())

	if _, err := c.bw.Write(frame.Bytes()); err != nil {
		return fmt.Errorf("write startup: %w", err)
	}
	if err := c.bw.Flush(); err != nil {
		return fmt.Errorf("flush startup: %w", err)
	}

	var scram *scramClient
	for {
		tag, payload, err := c.readMessage()
		if err != nil {
			return fmt.Errorf("startup read: %w", err)
		}
		switch tag {
		case 'R':
			if len(payload) < 4 {
				return errors.New("short Authentication message")
			}
			authType := int32(binary.BigEndian.Uint32(payload[:4]))
			switch authType {
			case 0: // AuthenticationOk
			case 3: // AuthenticationCleartextPassword
				if err := c.writePasswordMessage(cfg.Password); err != nil {
					return err
				}
			case 5: // AuthenticationMD5Password
				if len(payload) < 8 {
					return errors.New("short MD5 auth message")
				}
				salt := payload[4:8]
				if err := c.writePasswordMessage(md5Password(cfg.User, cfg.Password, salt)); err != nil {
					return err
				}
			case 10: // AuthenticationSASL
				mechs := parseCStringList(payload[4:])
				hasScram := false
				for _, m := range mechs {
					if m == "SCRAM-SHA-256" {
						hasScram = true
						break
					}
				}
				if !hasScram {
					return fmt.Errorf("unsupported SASL mechanisms: %v", mechs)
				}
				scram, err = newScramClient(cfg.Password)
				if err != nil {
					return err
				}
				if err := c.writeSASLInitial("SCRAM-SHA-256", scram.clientFirst()); err != nil {
					return err
				}
			case 11: // AuthenticationSASLContinue
				if scram == nil {
					return errors.New("unexpected SASLContinue")
				}
				clientFinal, err := scram.step(string(payload[4:]))
				if err != nil {
					return err
				}
				if err := c.writeSASLResponse(clientFinal); err != nil {
					return err
				}
			case 12: // AuthenticationSASLFinal
				if scram == nil {
					return errors.New("unexpected SASLFinal")
				}
				if err := scram.verifyFinal(string(payload[4:])); err != nil {
					return err
				}
			default:
				return fmt.Errorf("unsupported PostgreSQL auth type %d", authType)
			}
		case 'S', 'K', 'N':
			// ParameterStatus, BackendKeyData, NoticeResponse — ignored during startup.
		case 'E':
			return fmt.Errorf("startup error: %w", parsePGError(payload))
		case 'Z':
			return nil
		default:
			return fmt.Errorf("unexpected startup message tag %q", tag)
		}
	}
}

// Exec runs a single SQL statement using the simple query protocol ('Q').
// SQL errors returned by the server are stored in QueryResult.Err with a nil
// Go error; transport/protocol errors return a non-nil Go error.
func (c *Client) Exec(ctx context.Context, sql string) (QueryResult, error) {
	if err := c.applyDeadline(ctx); err != nil {
		return QueryResult{}, err
	}
	defer func() { _ = c.conn.SetDeadline(time.Time{}) }()

	msgLen := int32(4 + len(sql) + 1)
	if err := c.bw.WriteByte('Q'); err != nil {
		return QueryResult{}, err
	}
	if err := binary.Write(c.bw, binary.BigEndian, msgLen); err != nil {
		return QueryResult{}, err
	}
	if _, err := c.bw.WriteString(sql); err != nil {
		return QueryResult{}, err
	}
	if err := c.bw.WriteByte(0); err != nil {
		return QueryResult{}, err
	}
	if err := c.bw.Flush(); err != nil {
		return QueryResult{}, fmt.Errorf("send query: %w", err)
	}

	var res QueryResult
	for {
		tag, payload, err := c.readMessage()
		if err != nil {
			return QueryResult{}, fmt.Errorf("read query response: %w", err)
		}
		switch tag {
		case 'T':
			cols, err := parseRowDescription(payload)
			if err != nil {
				return QueryResult{}, err
			}
			res.Columns = cols
		case 'D':
			row, err := parseDataRow(payload)
			if err != nil {
				return QueryResult{}, err
			}
			res.Rows = append(res.Rows, row)
		case 'C':
			res.CommandTag = strings.TrimRight(string(payload), "\x00")
		case 'I':
			// EmptyQueryResponse
		case 'E':
			res.Err = parsePGError(payload)
		case 'N', 'S', 'A', 'K':
			// Notice, ParameterStatus, Notification, BackendKeyData
		case 'Z':
			if len(payload) >= 1 {
				res.TxStatus = payload[0]
			}
			return res, nil
		default:
			return QueryResult{}, fmt.Errorf("unexpected backend message tag %q", tag)
		}
	}
}

// Close sends a Terminate ('X') message and closes the underlying connection.
func (c *Client) Close() error {
	if c == nil || c.conn == nil {
		return nil
	}
	_ = c.conn.SetWriteDeadline(time.Now().Add(time.Second))
	_, _ = c.bw.Write([]byte{'X', 0, 0, 0, 4})
	_ = c.bw.Flush()
	return c.conn.Close()
}

func (c *Client) readMessage() (byte, []byte, error) {
	var header [5]byte
	if _, err := io.ReadFull(c.br, header[:]); err != nil {
		return 0, nil, err
	}
	tag := header[0]
	length := int(binary.BigEndian.Uint32(header[1:5]))
	if length < 4 || length > 64*1024*1024 {
		return 0, nil, fmt.Errorf("invalid message length %d for tag %q", length, tag)
	}
	payload := make([]byte, length-4)
	if len(payload) > 0 {
		if _, err := io.ReadFull(c.br, payload); err != nil {
			return 0, nil, err
		}
	}
	return tag, payload, nil
}

func (c *Client) writePasswordMessage(password string) error {
	msgLen := int32(4 + len(password) + 1)
	if err := c.bw.WriteByte('p'); err != nil {
		return err
	}
	if err := binary.Write(c.bw, binary.BigEndian, msgLen); err != nil {
		return err
	}
	if _, err := c.bw.WriteString(password); err != nil {
		return err
	}
	if err := c.bw.WriteByte(0); err != nil {
		return err
	}
	return c.bw.Flush()
}

func (c *Client) writeSASLInitial(mech, initial string) error {
	bodyLen := len(mech) + 1 + 4 + len(initial)
	if err := c.bw.WriteByte('p'); err != nil {
		return err
	}
	if err := binary.Write(c.bw, binary.BigEndian, int32(4+bodyLen)); err != nil {
		return err
	}
	if _, err := c.bw.WriteString(mech); err != nil {
		return err
	}
	if err := c.bw.WriteByte(0); err != nil {
		return err
	}
	if err := binary.Write(c.bw, binary.BigEndian, int32(len(initial))); err != nil {
		return err
	}
	if _, err := c.bw.WriteString(initial); err != nil {
		return err
	}
	return c.bw.Flush()
}

func (c *Client) writeSASLResponse(resp string) error {
	if err := c.bw.WriteByte('p'); err != nil {
		return err
	}
	if err := binary.Write(c.bw, binary.BigEndian, int32(4+len(resp))); err != nil {
		return err
	}
	if _, err := c.bw.WriteString(resp); err != nil {
		return err
	}
	return c.bw.Flush()
}

func writeCString(b *bytes.Buffer, s string) {
	b.WriteString(s)
	b.WriteByte(0)
}

func parseCStringList(b []byte) []string {
	var out []string
	for len(b) > 0 {
		idx := bytes.IndexByte(b, 0)
		if idx <= 0 {
			break
		}
		out = append(out, string(b[:idx]))
		b = b[idx+1:]
	}
	return out
}

func parseRowDescription(b []byte) ([]ColumnDesc, error) {
	if len(b) < 2 {
		return nil, errors.New("short RowDescription")
	}
	count := int(binary.BigEndian.Uint16(b[:2]))
	off := 2
	cols := make([]ColumnDesc, 0, count)
	for i := 0; i < count; i++ {
		nul := bytes.IndexByte(b[off:], 0)
		if nul < 0 {
			return nil, errors.New("unterminated column name in RowDescription")
		}
		name := string(b[off : off+nul])
		off += nul + 1
		if off+18 > len(b) {
			return nil, errors.New("truncated column metadata in RowDescription")
		}
		// tableOID(4), attrNum(2), typeOID(4), typeSize(2), typeMod(4), format(2)
		typeOID := int32(binary.BigEndian.Uint32(b[off+6 : off+10]))
		off += 18
		cols = append(cols, ColumnDesc{Name: name, TypeOID: typeOID})
	}
	return cols, nil
}

func parseDataRow(b []byte) ([]Cell, error) {
	if len(b) < 2 {
		return nil, errors.New("short DataRow")
	}
	count := int(binary.BigEndian.Uint16(b[:2]))
	off := 2
	row := make([]Cell, count)
	for i := 0; i < count; i++ {
		if off+4 > len(b) {
			return nil, errors.New("truncated DataRow field length")
		}
		fieldLen := int32(binary.BigEndian.Uint32(b[off : off+4]))
		off += 4
		if fieldLen < 0 {
			row[i] = Cell{Null: true}
			continue
		}
		n := int(fieldLen)
		if off+n > len(b) {
			return nil, errors.New("truncated DataRow field value")
		}
		raw := make([]byte, n)
		copy(raw, b[off:off+n])
		off += n
		row[i] = Cell{Raw: raw}
	}
	return row, nil
}

func parsePGError(b []byte) *PGError {
	pgErr := &PGError{}
	for len(b) > 0 && b[0] != 0 {
		fieldType := b[0]
		b = b[1:]
		nul := bytes.IndexByte(b, 0)
		if nul < 0 {
			break
		}
		val := string(b[:nul])
		b = b[nul+1:]
		switch fieldType {
		case 'S', 'V':
			if pgErr.Severity == "" {
				pgErr.Severity = val
			}
		case 'C':
			pgErr.Code = val
		case 'M':
			pgErr.Message = val
		case 'D':
			pgErr.Detail = val
		case 'H':
			pgErr.Hint = val
		}
	}
	return pgErr
}

func md5Password(user, password string, salt []byte) string {
	inner := md5.Sum([]byte(password + user))
	innerHex := hex.EncodeToString(inner[:])
	outerInput := make([]byte, 0, len(innerHex)+len(salt))
	outerInput = append(outerInput, innerHex...)
	outerInput = append(outerInput, salt...)
	outer := md5.Sum(outerInput)
	return "md5" + hex.EncodeToString(outer[:])
}

type scramClient struct {
	password        string
	clientNonce     string
	clientFirstBare string
	expectedServer  []byte
}

func newScramClient(password string) (*scramClient, error) {
	var nonceBytes [18]byte
	if _, err := io.ReadFull(rand.Reader, nonceBytes[:]); err != nil {
		return nil, fmt.Errorf("scram nonce: %w", err)
	}
	nonce := base64.StdEncoding.EncodeToString(nonceBytes[:])
	return &scramClient{
		password:        password,
		clientNonce:     nonce,
		clientFirstBare: "n=,r=" + nonce,
	}, nil
}

func (s *scramClient) clientFirst() string {
	return "n,," + s.clientFirstBare
}

func (s *scramClient) step(serverFirst string) (string, error) {
	attrs := parseScramAttrs(serverFirst)
	fullNonce := attrs["r"]
	saltB64 := attrs["s"]
	iterStr := attrs["i"]
	if !strings.HasPrefix(fullNonce, s.clientNonce) {
		return "", errors.New("scram: server nonce does not match client nonce")
	}
	salt, err := base64.StdEncoding.DecodeString(saltB64)
	if err != nil {
		return "", fmt.Errorf("scram: decode salt: %w", err)
	}
	iters, err := strconv.Atoi(iterStr)
	if err != nil || iters < 1 {
		return "", fmt.Errorf("scram: invalid iterations %q", iterStr)
	}

	salted, err := pbkdf2.Key(sha256.New, s.password, salt, iters, sha256.Size)
	if err != nil {
		return "", fmt.Errorf("scram: pbkdf2: %w", err)
	}
	clientKey := hmacSHA256(salted, "Client Key")
	storedKey := sha256.Sum256(clientKey)
	clientFinalNoProof := "c=biws,r=" + fullNonce
	authMsg := s.clientFirstBare + "," + serverFirst + "," + clientFinalNoProof
	clientSig := hmacSHA256(storedKey[:], authMsg)
	proof := make([]byte, len(clientKey))
	for i := range proof {
		proof[i] = clientKey[i] ^ clientSig[i]
	}
	serverKey := hmacSHA256(salted, "Server Key")
	s.expectedServer = hmacSHA256(serverKey, authMsg)
	return clientFinalNoProof + ",p=" + base64.StdEncoding.EncodeToString(proof), nil
}

func (s *scramClient) verifyFinal(serverFinal string) error {
	attrs := parseScramAttrs(serverFinal)
	if errMsg, ok := attrs["e"]; ok {
		return fmt.Errorf("scram server error: %s", errMsg)
	}
	vB64, ok := attrs["v"]
	if !ok {
		return errors.New("scram: missing server signature")
	}
	got, err := base64.StdEncoding.DecodeString(vB64)
	if err != nil {
		return fmt.Errorf("scram: decode server signature: %w", err)
	}
	if subtle.ConstantTimeCompare(got, s.expectedServer) != 1 {
		return errors.New("scram: server signature mismatch")
	}
	return nil
}

func parseScramAttrs(msg string) map[string]string {
	out := make(map[string]string)
	for _, part := range strings.Split(msg, ",") {
		k, v, ok := strings.Cut(part, "=")
		if ok {
			out[k] = v
		}
	}
	return out
}

func hmacSHA256(key []byte, msg string) []byte {
	h := hmac.New(sha256.New, key)
	_, _ = h.Write([]byte(msg))
	return h.Sum(nil)
}
