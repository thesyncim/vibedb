package driver

import (
	"crypto/hmac"
	"crypto/pbkdf2"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
	"time"

	"github.com/thesyncim/vibekit/saslprep"
)

// HashSCRAMSHA256 derives a PostgreSQL-format SCRAM-SHA-256 verifier string
// ("SCRAM-SHA-256$<iterations>:<b64salt>$<b64storedKey>:<b64serverKey>") from
// a password normalized with RFC 4013 SASLprep and a fresh random 16-byte salt.
func HashSCRAMSHA256(password string) (string, error) {
	normalized, err := saslprep.Normalize(password)
	if err != nil {
		return "", fmt.Errorf("vibedb: invalid SCRAM password: %w", err)
	}
	if normalized == "" {
		return "", errors.New("vibedb: SCRAM password may not be empty")
	}
	salt := make([]byte, scramMinSaltBytes)
	if _, err := io.ReadFull(rand.Reader, salt); err != nil {
		return "", err
	}
	salted, err := pbkdf2.Key(sha256.New, normalized, salt, scramDefaultIterations, sha256.Size)
	if err != nil {
		return "", err
	}
	clientKey := scramHMACSHA256(salted, "Client Key")
	storedKey := sha256.Sum256(clientKey)
	serverKey := scramHMACSHA256(salted, "Server Key")
	return FormatSCRAMSHA256(salt, scramDefaultIterations, storedKey[:], serverKey), nil
}

// FormatSCRAMSHA256 formats raw SCRAM-SHA-256 verifier components in the
// canonical PostgreSQL verifier syntax.
func FormatSCRAMSHA256(salt []byte, iterations int, storedKey, serverKey []byte) string {
	return "SCRAM-SHA-256$" + strconv.Itoa(iterations) + ":" +
		base64.StdEncoding.EncodeToString(salt) + "$" +
		base64.StdEncoding.EncodeToString(storedKey) + ":" +
		base64.StdEncoding.EncodeToString(serverKey)
}

// ParseSCRAMSHA256 parses and validates a PostgreSQL SCRAM-SHA-256 verifier string.
func ParseSCRAMSHA256(encoded string) (salt []byte, iterations int, storedKey, serverKey []byte, err error) {
	rest, ok := strings.CutPrefix(encoded, "SCRAM-SHA-256$")
	if !ok {
		return nil, 0, nil, nil, errors.New("missing SCRAM-SHA-256$ prefix")
	}
	part1, part2, ok := strings.Cut(rest, "$")
	if !ok || strings.Contains(part2, "$") {
		return nil, 0, nil, nil, errors.New("malformed SCRAM-SHA-256 sections")
	}
	iterStr, saltB64, ok := strings.Cut(part1, ":")
	if !ok {
		return nil, 0, nil, nil, errors.New("malformed SCRAM-SHA-256 iterations/salt")
	}
	storedB64, serverB64, ok := strings.Cut(part2, ":")
	if !ok {
		return nil, 0, nil, nil, errors.New("malformed SCRAM-SHA-256 stored/server keys")
	}
	iterations, err = strconv.Atoi(iterStr)
	if err != nil || iterations < scramDefaultIterations {
		return nil, 0, nil, nil, fmt.Errorf("invalid SCRAM-SHA-256 iterations %q", iterStr)
	}
	salt, err = base64.StdEncoding.Strict().DecodeString(saltB64)
	if err != nil || len(salt) < scramMinSaltBytes {
		return nil, 0, nil, nil, errors.New("invalid SCRAM-SHA-256 salt")
	}
	storedKey, err = base64.StdEncoding.Strict().DecodeString(storedB64)
	if err != nil || len(storedKey) != sha256.Size {
		return nil, 0, nil, nil, errors.New("invalid SCRAM-SHA-256 stored key")
	}
	serverKey, err = base64.StdEncoding.Strict().DecodeString(serverB64)
	if err != nil || len(serverKey) != sha256.Size {
		return nil, 0, nil, nil, errors.New("invalid SCRAM-SHA-256 server key")
	}
	return salt, iterations, storedKey, serverKey, nil
}

// NormalizeSCRAMPassword keeps an already valid SCRAM-SHA-256 verifier string
// unchanged, or hashes a cleartext password with HashSCRAMSHA256.
func NormalizeSCRAMPassword(raw string) (string, error) {
	if raw == "" {
		return "", errors.New("vibedb: password may not be empty")
	}
	if strings.HasPrefix(raw, "SCRAM-SHA-256$") {
		if _, _, _, _, err := ParseSCRAMSHA256(raw); err != nil {
			return "", fmt.Errorf("vibedb: invalid pre-hashed SCRAM-SHA-256 verifier: %w", err)
		}
		return raw, nil
	}
	return HashSCRAMSHA256(raw)
}

func scramHMACSHA256(key []byte, msg string) []byte {
	h := hmac.New(sha256.New, key)
	h.Write([]byte(msg))
	return h.Sum(nil)
}

// ParseValidUntil parses a PostgreSQL VALID UNTIL timestamp literal into UTC.
// "infinity" (case-insensitive) clears expiration and returns (nil, nil).
func ParseValidUntil(raw string) (*time.Time, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || eqFoldASCII(trimmed, "infinity") {
		return nil, nil
	}
	layouts := []string{
		time.RFC3339Nano,
		time.RFC3339,
		"2006-01-02 15:04:05.999999999Z07:00",
		"2006-01-02 15:04:05Z07:00",
		"2006-01-02 15:04:05.999999999",
		"2006-01-02 15:04:05",
		"2006-01-02",
	}
	for _, layout := range layouts {
		if t, err := time.Parse(layout, trimmed); err == nil {
			utc := t.UTC()
			return &utc, nil
		}
	}
	return nil, fmt.Errorf("vibedb: invalid VALID UNTIL timestamp %q", raw)
}
