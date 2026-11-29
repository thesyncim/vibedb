package gateway

import (
	"testing"

	"github.com/thesyncim/vibedb/shardservice"
)

// A shard under a resource watermark answers client data requests with the
// state-free Unavailable refusal. The gateway must classify it as a definite
// pre-admission refusal: retried for proposals, next-endpoint for reads.
func TestStateFreeUnavailableRefusalIsRetryablePreAdmission(t *testing.T) {
	response := &shardservice.ReplicatedResponse{
		Kind: shardservice.ReplicatedRefusal, Refusal: shardservice.ReplicatedRefusalUnavailable,
	}
	if !validReplicatedUnavailableWithoutState(response) {
		t.Fatal("state-free Unavailable is not recognized")
	}
	if !validReplicatedWritePreAdmissionRefusal(response, response.Refusal, false) {
		t.Fatal("state-free Unavailable is not a write pre-admission refusal")
	}
	refusal := &ReplicatedRefusalError{Code: response.Refusal}
	if !replicatedDefiniteUnavailable(refusal) {
		t.Fatal("proposal path does not retry state-free Unavailable")
	}
	if !IsReplicatedReadRetryable(refusal) {
		t.Fatal("read path does not retry state-free Unavailable")
	}
}
