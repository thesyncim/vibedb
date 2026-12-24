//go:build !noext

package pgwire

import (
	"crypto/tls"
	"errors"
	"fmt"
	"time"
)

type tlsOptions struct {
	// TLSConfig enables PostgreSQL SSLRequest negotiation. NewServer clones the
	// configuration before serving, so callers must use callbacks such as
	// GetCertificate for live certificate rotation instead of mutating the
	// supplied value. A nil configuration preserves plaintext-only operation
	// and answers SSLRequest with 'N'.
	TLSConfig *tls.Config
}

func (opts *Options) validateTLS() error {
	if opts.RequireTLS && opts.TLSConfig == nil {
		return errors.New("pgwire: RequireTLS requires a non-nil TLSConfig")
	}
	if opts.TLSConfig != nil {
		if len(opts.TLSConfig.Certificates) == 0 &&
			opts.TLSConfig.GetCertificate == nil &&
			opts.TLSConfig.GetConfigForClient == nil {
			return errors.New(
				"pgwire: TLSConfig must provide a certificate or certificate callback")
		}
		opts.TLSConfig = opts.TLSConfig.Clone()
	}
	return nil
}

func (s *session) tlsEnabled() bool {
	return s.server.opts.TLSConfig != nil
}

func (s *session) handshakeTLS() error {
	tlsConn := tls.Server(s.conn, s.server.opts.TLSConfig)
	deadline(tlsConn, tlsConn.SetDeadline, s.server.opts.ReadTimeout)
	if err := tlsConn.Handshake(); err != nil {
		return fmt.Errorf("pgwire: TLS handshake: %w", err)
	}
	_ = tlsConn.SetDeadline(time.Time{})
	s.setTransport(tlsConn)
	return nil
}
