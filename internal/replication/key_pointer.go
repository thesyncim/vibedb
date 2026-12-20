package replication

import "strings"

// ValidKeyPointer checks the RFC 6901 spelling used in catalog identities.
// The empty pointer denotes the document itself and is not a primary key.
// No token text, object hashes or array offsets are needed for validation.
func ValidKeyPointer(key string) bool {
	if len(key) == 0 || key[0] != '/' {
		return false
	}
	for {
		i := strings.IndexByte(key, '~')
		if i < 0 {
			return true
		}
		if i+1 == len(key) || key[i+1] != '0' && key[i+1] != '1' {
			return false
		}
		key = key[i+2:]
	}
}
