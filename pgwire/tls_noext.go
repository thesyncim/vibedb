//go:build noext

package pgwire

import "errors"

type tlsOptions struct{}

func (opts *Options) validateTLS() error {
	if opts.RequireTLS {
		return errors.New("pgwire: TLS is disabled in noext builds")
	}
	return nil
}

func (s *session) tlsEnabled() bool {
	return false
}

func (s *session) handshakeTLS() error {
	return errors.New("pgwire: TLS is disabled in noext builds")
}

func (s *session) tryDirectTLS() (bool, error) {
	return false, nil
}
