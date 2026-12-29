package pgwire

import "github.com/thesyncim/vibekit/saslprep"

// normalizeSASLprep applies RFC 4013 SASLprep normalization and validation.
func normalizeSASLprep(password string) (string, error) {
	return saslprep.Normalize(password)
}
