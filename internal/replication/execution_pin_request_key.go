package replication

import (
	"github.com/thesyncim/vibedb/internal/executionpin"
	"github.com/thesyncim/vibedb/internal/requestledger"
)

// executionpin carries the canonical request-ledger key opaquely without
// importing requestledger. These two array lengths fail to compile unless the
// widths are equal.
var (
	_ [executionpin.RequestKeyBytes - requestledger.RequestKeyBytes]struct{}
	_ [requestledger.RequestKeyBytes - executionpin.RequestKeyBytes]struct{}
)

// EncodeExecutionPinRequestKey returns the canonical bytes an execution-pin
// binding carries for key.
func EncodeExecutionPinRequestKey(key requestledger.RequestKey) (executionpin.RequestKey, error) {
	var encoded executionpin.RequestKey
	if _, err := requestledger.AppendRequestKey(encoded[:0], key); err != nil {
		return executionpin.RequestKey{}, err
	}
	return encoded, nil
}

// openExecutionPinCommand admits a pin command only when its binding names a
// valid canonical request key, so every replicated pin record can be turned
// back into the request-ledger key it fences.
func openExecutionPinCommand(raw []byte) (executionpin.Command, error) {
	command, err := executionpin.OpenCommand(raw)
	if err != nil {
		return executionpin.Command{}, err
	}
	if _, _, err = ExecutionPinRequestKey(command.Binding); err != nil {
		return executionpin.Command{}, err
	}
	return command, nil
}

// ExecutionPinRequestKey decodes and validates the request key a pin binding
// names, together with its ledger key digest.
func ExecutionPinRequestKey(
	binding executionpin.Binding,
) (requestledger.RequestKey, requestledger.Digest, error) {
	key, err := requestledger.OpenRequestKey(binding.RequestKey[:])
	if err != nil {
		return requestledger.RequestKey{}, requestledger.Digest{}, err
	}
	digest, err := requestledger.KeyDigest(key)
	if err != nil {
		return requestledger.RequestKey{}, requestledger.Digest{}, err
	}
	return key, digest, nil
}
