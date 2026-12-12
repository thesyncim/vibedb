package pgwire

import (
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"fmt"
	"strconv"
	"strings"
)

// Encode serializes v into the canonical PostgreSQL SCRAM-SHA-256 verifier
// string ("SCRAM-SHA-256$<iterations>:<b64salt>$<b64storedKey>:<b64serverKey>").
func (v Verifier) Encode() (string, error) {
	if !v.valid() {
		return "", errors.New("pgwire: cannot encode invalid SCRAM-SHA-256 verifier")
	}
	return "SCRAM-SHA-256$" + strconv.Itoa(v.iterations) + ":" +
		base64.StdEncoding.EncodeToString(v.salt) + "$" +
		base64.StdEncoding.EncodeToString(v.storedKey) + ":" +
		base64.StdEncoding.EncodeToString(v.serverKey), nil
}

// ParseVerifier decodes a PostgreSQL SCRAM-SHA-256 verifier string produced by
// Verifier.Encode or SQL CREATE/ALTER ROLE ... PASSWORD into a Verifier.
func ParseVerifier(encoded string) (Verifier, error) {
	rest, ok := strings.CutPrefix(encoded, "SCRAM-SHA-256$")
	if !ok {
		return Verifier{}, errors.New("pgwire: invalid SCRAM-SHA-256 verifier prefix")
	}
	part1, part2, ok := strings.Cut(rest, "$")
	if !ok || strings.Contains(part2, "$") {
		return Verifier{}, errors.New("pgwire: malformed SCRAM-SHA-256 verifier sections")
	}
	iterStr, saltB64, ok := strings.Cut(part1, ":")
	if !ok {
		return Verifier{}, errors.New("pgwire: malformed SCRAM-SHA-256 iterations/salt")
	}
	storedB64, serverB64, ok := strings.Cut(part2, ":")
	if !ok {
		return Verifier{}, errors.New("pgwire: malformed SCRAM-SHA-256 keys")
	}
	iterations, err := strconv.Atoi(iterStr)
	if err != nil || iterations < defaultIterations {
		return Verifier{}, fmt.Errorf("pgwire: invalid SCRAM-SHA-256 iteration count %q", iterStr)
	}
	salt, err := base64.StdEncoding.Strict().DecodeString(saltB64)
	if err != nil || len(salt) < saltLength {
		return Verifier{}, errors.New("pgwire: invalid SCRAM-SHA-256 salt")
	}
	storedKey, err := base64.StdEncoding.Strict().DecodeString(storedB64)
	if err != nil || len(storedKey) != sha256.Size {
		return Verifier{}, errors.New("pgwire: invalid SCRAM-SHA-256 stored key")
	}
	serverKey, err := base64.StdEncoding.Strict().DecodeString(serverB64)
	if err != nil || len(serverKey) != sha256.Size {
		return Verifier{}, errors.New("pgwire: invalid SCRAM-SHA-256 server key")
	}
	return Verifier{
		salt:       salt,
		iterations: iterations,
		storedKey:  storedKey,
		serverKey:  serverKey,
	}, nil
}
