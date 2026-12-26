package executionpin

import "crypto/sha256"

// operationAuthorityDigest binds an Acquire or Release applied in the same
// entry as a ledger transition to its complete immutable command bytes.
func operationAuthorityDigest(domain string, op Operation, command []byte) (Digest, error) {
	var framed [64 + CommandBytes]byte
	if len(domain) > 64 {
		panic("executionpin: authority domain too long")
	}
	view, err := OpenCommand(command)
	if err != nil || view.Operation != op {
		return Digest{}, ErrCorrupt
	}
	n := copy(framed[:], domain)
	n += copy(framed[n:], command)
	return Digest(sha256.Sum256(framed[:n])), nil
}

// ReleaseAuthorityDigest binds a co-located ledger release to its complete
// immutable pin binding, authenticated gateway, lease, and prepared result.
// The ledger adapter authenticates the gateway before applying this command.
func ReleaseAuthorityDigest(command []byte) (Digest, error) {
	return operationAuthorityDigest("vibedb/execution-pin/ledger-release\x00", OperationRelease, command)
}

// LedgerAcquireAuthorityDigest binds an Acquire that a request ledger's
// Create applies in the same entry to its complete immutable pin binding,
// authenticated gateway and requested lease. The ledger adapter authenticates
// the gateway before applying the command.
func LedgerAcquireAuthorityDigest(command []byte) (Digest, error) {
	return operationAuthorityDigest("vibedb/execution-pin/ledger-acquire\x00", OperationAcquire, command)
}
