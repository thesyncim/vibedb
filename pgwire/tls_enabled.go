//go:build !noext

package pgwire

import (
	"crypto/tls"
	"errors"
)

type tlsOptions struct {
	// TLSConfig enables PostgreSQL SSLRequest negotiation and direct TLS
	// startup (sslnegotiation=direct with ALPN "postgresql"). NewServer clones
	// the configuration before serving, so callers must use callbacks such as
	// GetCertificate for live certificate rotation instead of mutating the
	// supplied value. A nil configuration preserves plaintext-only operation
	// and answers SSLRequest with 'N'.
	TLSConfig *tls.Config
	// directTLSConfig is a clone of TLSConfig guaranteed to advertise ALPN
	// "postgresql" for PostgreSQL 17/18 direct TLS startup.
	directTLSConfig *tls.Config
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
		opts.directTLSConfig = cloneTLSConfigWithALPN(opts.TLSConfig)
	}
	return nil
}

func (s *session) tlsEnabled() bool {
	return s.server.opts.TLSConfig != nil
}

func (s *session) handshakeTLS() error {
	return s.handshakeTLSConn(s.conn, s.server.opts.TLSConfig, false)
}
