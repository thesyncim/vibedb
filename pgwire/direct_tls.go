//go:build !noext

package pgwire

import (
	"crypto/tls"
	"fmt"
	"io"
	"net"
	"slices"
	"time"
)

// alpnPostgreSQL is the ALPN protocol identifier required by PostgreSQL 17/18
// direct TLS connections (sslnegotiation=direct).
const alpnPostgreSQL = "postgresql"

// tlsRecordHandshake is the first byte of a TLS ClientHello record. Classic
// PostgreSQL startup/SSLRequest/CancelRequest packets begin with a 4-byte
// big-endian length <= 10000, so their first byte is always 0x00.
const tlsRecordHandshake = 0x16

// cloneTLSConfigWithALPN clones cfg and ensures alpnPostgreSQL is advertised
// in NextProtos (including configs returned dynamically by GetConfigForClient).
func cloneTLSConfigWithALPN(cfg *tls.Config) *tls.Config {
	cloned := ensureALPNPostgreSQL(cfg.Clone())
	if prev := cloned.GetConfigForClient; prev != nil {
		cloned.GetConfigForClient = func(hello *tls.ClientHelloInfo) (*tls.Config, error) {
			c, err := prev(hello)
			if err != nil || c == nil {
				return c, err
			}
			return ensureALPNPostgreSQL(c.Clone()), nil
		}
	}
	return cloned
}

func ensureALPNPostgreSQL(cfg *tls.Config) *tls.Config {
	if !slices.Contains(cfg.NextProtos, alpnPostgreSQL) {
		cfg.NextProtos = append(slices.Clone(cfg.NextProtos), alpnPostgreSQL)
	}
	return cfg
}

// prefixConn replays bytes already peeked from a buffered reader before
// reading directly from the underlying net.Conn.
type prefixConn struct {
	net.Conn
	prefix []byte
}

func (c *prefixConn) Read(p []byte) (int, error) {
	if len(c.prefix) > 0 {
		n := copy(p, c.prefix)
		c.prefix = c.prefix[n:]
		if len(c.prefix) == 0 {
			c.prefix = nil
		}
		return n, nil
	}
	return c.Conn.Read(p)
}

// tryDirectTLS peeks the first byte of a newly accepted connection when TLS is
// configured. If it is 0x16 (TLS ClientHello), it performs a direct TLS
// handshake (PostgreSQL 17/18 sslnegotiation=direct) and verifies that ALPN
// negotiated "postgresql".
func (s *session) tryDirectTLS() (bool, error) {
	if !s.tlsEnabled() || s.r == nil || s.r.br == nil {
		return false, nil
	}
	deadline(s.conn, s.conn.SetReadDeadline, s.server.opts.ReadTimeout)
	p1, err := s.r.br.Peek(1)
	if err != nil || len(p1) == 0 || p1[0] != tlsRecordHandshake {
		return false, nil
	}
	var raw net.Conn = s.conn
	if n := s.r.br.Buffered(); n > 0 {
		prefix := make([]byte, n)
		if _, err := io.ReadFull(s.r.br, prefix); err != nil {
			return false, err
		}
		raw = &prefixConn{Conn: s.conn, prefix: prefix}
	}
	if err := s.handshakeTLSConn(raw, s.server.opts.directTLSConfig, true); err != nil {
		return false, err
	}
	return true, nil
}

func (s *session) handshakeTLSConn(raw net.Conn, cfg *tls.Config, requireALPN bool) error {
	if cfg == nil {
		cfg = s.server.opts.TLSConfig
	}
	tlsConn := tls.Server(raw, cfg)
	deadline(tlsConn, tlsConn.SetDeadline, s.server.opts.ReadTimeout)
	if err := tlsConn.Handshake(); err != nil {
		return fmt.Errorf("pgwire: TLS handshake: %w", err)
	}
	if requireALPN {
		if proto := tlsConn.ConnectionState().NegotiatedProtocol; proto != alpnPostgreSQL {
			return fmt.Errorf("pgwire: direct TLS requires ALPN %q, got %q", alpnPostgreSQL, proto)
		}
	}
	_ = tlsConn.SetDeadline(time.Time{})
	s.setTransport(tlsConn)
	return nil
}
