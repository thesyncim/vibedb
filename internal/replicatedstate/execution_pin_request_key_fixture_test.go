package replicatedstate

import (
	"testing"

	"github.com/thesyncim/vibedb/internal/executionpin"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/requestledger"
)

// testExecutionPinRequestKey is one valid canonical request key; replication
// admission refuses a pin binding whose key does not decode.
func testExecutionPinRequestKey(seed byte) executionpin.RequestKey {
	key, err := replication.EncodeExecutionPinRequestKey(requestledger.RequestKey{
		Scope: requestledger.ScopeAuthenticated, Principal: requestledger.PrincipalID{seed},
		Request: requestledger.RequestID{seed}, TenantDigest: requestledger.Digest{seed},
	})
	if err != nil {
		panic(err)
	}
	return key
}

func mustExecutionPinRequestKey(t testing.TB, key requestledger.RequestKey) executionpin.RequestKey {
	t.Helper()
	encoded, err := replication.EncodeExecutionPinRequestKey(key)
	if err != nil {
		t.Fatal(err)
	}
	return encoded
}
