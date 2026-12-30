package pgwire

import (
	"errors"
	"fmt"
	"strings"

	"github.com/thesyncim/vibekit/pgproto"
	"github.com/thesyncim/vibekit/pgscram"
	"github.com/thesyncim/vibekit/saslprep"
)

// Authenticator is a closed interface implemented by Trust and SCRAM.
type Authenticator interface {
	validate() error
	authenticate(c authConn, user string) error
}

// authConn is the subset of session operations an authentication mechanism may use.
type authConn interface {
	out() *writer
	push() error
	nextAuthReply() ([]byte, error)
}

// Trust accepts every connection without asking for a credential.
func Trust() Authenticator { return trustAuth{} }

type trustAuth struct{}

func (trustAuth) validate() error                     { return nil }
func (trustAuth) authenticate(authConn, string) error { return nil }

// Verifier holds one user's stored SCRAM-SHA-256 credentials.
type Verifier = pgscram.Verifier

// NewVerifier derives a fresh SCRAM-SHA-256 verifier for password.
func NewVerifier(password string) (Verifier, error) {
	return pgscram.NewVerifier(password)
}

// ParseVerifier parses a canonical PostgreSQL SCRAM-SHA-256 verifier string.
func ParseVerifier(encoded string) (Verifier, error) {
	return pgscram.ParseVerifier(encoded)
}

// SCRAM returns an Authenticator speaking RFC 5802/7677 SCRAM-SHA-256.
func SCRAM(lookup func(user string) (Verifier, bool, error)) Authenticator {
	srv, err := pgscram.NewServer(lookup)
	return &scramAuth{server: srv, initErr: err}
}

type scramAuth struct {
	server  *pgscram.Server
	initErr error
}

func (a *scramAuth) validate() error {
	if a.initErr != nil {
		return fmt.Errorf("pgwire: %w", a.initErr)
	}
	if a.server == nil {
		return errors.New("pgwire: SCRAM authenticator requires a lookup function")
	}
	return a.server.Validate()
}

func (a *scramAuth) authenticate(c authConn, user string) error {
	if err := a.validate(); err != nil {
		return fatal(sqlstateInternalError, err.Error())
	}
	ex, err := a.server.Start(user)
	if err != nil {
		return mapSCRAMError(err)
	}
	c.out().authenticationSASL(pgscram.Mechanism)
	if err := c.push(); err != nil {
		return err
	}
	body, err := c.nextAuthReply()
	if err != nil {
		return err
	}
	serverFirst, err := ex.HandleClientFirst(body)
	if err != nil {
		return mapSCRAMError(err)
	}
	c.out().authenticationSASLContinue(serverFirst)
	if err := c.push(); err != nil {
		return err
	}
	final, err := c.nextAuthReply()
	if err != nil {
		return err
	}
	serverFinal, err := ex.HandleClientFinal(final)
	if err != nil {
		return mapSCRAMError(err)
	}
	c.out().authenticationSASLFinal(serverFinal)
	return nil
}

func mapSCRAMError(err error) error {
	if err == nil {
		return nil
	}
	var pe *pgproto.Error
	if errors.As(err, &pe) {
		msg := strings.TrimPrefix(pe.Error(), pe.SQLState()+": ")
		return fatal(pe.SQLState(), msg)
	}
	return err
}

func mapPGProtoError(err error) error {
	if err == nil {
		return nil
	}
	var pe *pgproto.Error
	if errors.As(err, &pe) {
		msg := strings.TrimPrefix(pe.Error(), pe.SQLState()+": ")
		e := newError(pe.SQLState(), msg)
		e.position = pe.Position
		return e
	}
	return err
}

func protocolError(err error) error {
	return fatal(sqlstateProtocolViolation, err.Error())
}

func sqlstateOr(err error, fallback string) string {
	return pgproto.SQLStateOr(err, fallback)
}

// normalizeSASLprep applies RFC 4013 SASLprep normalization and validation.
func normalizeSASLprep(password string) (string, error) {
	return saslprep.Normalize(password)
}
