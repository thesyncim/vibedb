package driver

import (
	"time"

	"github.com/thesyncim/vibedb-ext/rbac"
)

// HashSCRAMSHA256 derives a PostgreSQL-format SCRAM-SHA-256 verifier string.
func HashSCRAMSHA256(password string) (string, error) {
	return rbac.HashSCRAMSHA256(password)
}

// FormatSCRAMSHA256 formats raw SCRAM-SHA-256 verifier components in the
// canonical PostgreSQL verifier syntax.
func FormatSCRAMSHA256(salt []byte, iterations int, storedKey, serverKey []byte) string {
	return rbac.FormatSCRAMSHA256(salt, iterations, storedKey, serverKey)
}

// ParseSCRAMSHA256 parses and validates a PostgreSQL SCRAM-SHA-256 verifier string.
func ParseSCRAMSHA256(encoded string) (salt []byte, iterations int, storedKey, serverKey []byte, err error) {
	return rbac.ParseSCRAMSHA256(encoded)
}

// NormalizeSCRAMPassword keeps an already valid SCRAM-SHA-256 verifier string
// unchanged, or hashes a cleartext password with HashSCRAMSHA256.
func NormalizeSCRAMPassword(raw string) (string, error) {
	return rbac.NormalizeSCRAMPassword(raw)
}

// ParseValidUntil parses a PostgreSQL VALID UNTIL timestamp literal into UTC.
func ParseValidUntil(raw string) (*time.Time, error) {
	return rbac.ParseValidUntil(raw)
}
