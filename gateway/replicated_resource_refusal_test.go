package gateway

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/resourceguard"
	"github.com/thesyncim/vibedb/shardservice"
)

// A shard whose watermark is tripped answers with a typed, state-free
// resource refusal. The gateway must end the operation with that resource
// error: it is not a leadership signal, so it must neither surface as
// ErrReplicatedLeader nor send the retry loops to rediscover a leader.
func TestReplicatedResourceRefusalIsTerminalResourceError(t *testing.T) {
	for _, test := range []struct {
		code shardservice.ReplicatedRefusalCode
		want error
	}{
		{shardservice.ReplicatedRefusalMemoryPressure, resourceguard.ErrMemoryWatermarkExceeded},
		{shardservice.ReplicatedRefusalDiskPressure, resourceguard.ErrDiskWatermarkExceeded},
	} {
		response := &shardservice.ReplicatedResponse{Kind: shardservice.ReplicatedRefusal, Refusal: test.code}
		if !validReplicatedTerminalWithoutState(response) {
			t.Fatalf("refusal %d is not terminal", test.code)
		}
		if validReplicatedUnavailableWithoutState(response) {
			t.Fatalf("refusal %d is treated as leader unavailability", test.code)
		}
		err := error(&ReplicatedRefusalError{Code: test.code})
		if !errors.Is(err, test.want) || errors.Is(err, ErrReplicatedLeader) {
			t.Fatalf("refusal %d unwraps to %v", test.code, errors.Unwrap(err))
		}
		if got := err.Error(); got != "gateway: replicated shard refused the request: "+test.want.Error() {
			t.Fatalf("refusal %d message %q", test.code, got)
		}
	}
	// A stateful response carrying a resource code is malformed, not terminal.
	stateful := &shardservice.ReplicatedResponse{Kind: shardservice.ReplicatedRefusal,
		Refusal: shardservice.ReplicatedRefusalMemoryPressure, HasState: true}
	if validReplicatedTerminalWithoutState(stateful) {
		t.Fatal("stateful resource refusal accepted as terminal")
	}
}

// A state-free Unavailable refusal (a member that cannot serve, such as one
// still starting) remains a definite pre-admission refusal: retried for
// proposals, next-endpoint for reads.
func TestStateFreeUnavailableRefusalIsRetryablePreAdmission(t *testing.T) {
	response := &shardservice.ReplicatedResponse{
		Kind: shardservice.ReplicatedRefusal, Refusal: shardservice.ReplicatedRefusalUnavailable,
	}
	if !validReplicatedUnavailableWithoutState(response) {
		t.Fatal("state-free Unavailable is not recognized")
	}
	if validReplicatedTerminalWithoutState(response) {
		t.Fatal("state-free Unavailable is terminal")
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

func TestResultLimitCarriesProgramLimitState(t *testing.T) {
	var diagnostic interface{ SQLState() string }
	err := fmt.Errorf("%w: shard exceeded negotiated total result limits", ErrResultLimit)
	if !errors.Is(err, ErrResultLimit) || !errors.As(err, &diagnostic) || diagnostic.SQLState() != "54000" {
		t.Fatalf("result limit %v does not carry 54000", err)
	}
	// A shard's resource-limit frame (an execution budget the result
	// exceeded) is the same configured limit.
	frame := shardError(shardservice.NewErrorResponse(shardservice.ErrorResourceLimit,
		"query: result needs 4200068 bytes, exceeding the execution limit of 4194304"))
	if !errors.Is(frame, ErrResultLimit) || frame.SQLState() != "54000" {
		t.Fatalf("shard resource limit %v reports %q", frame, frame.SQLState())
	}
	if malformed := shardError(shardservice.NewErrorResponse(shardservice.ErrorMalformedRequest, "bad")); malformed.SQLState() != "" {
		t.Fatalf("malformed request reports %q", malformed.SQLState())
	}
}

// A statement whose execution budget elapsed on the shard is not an internal
// error: clients see query_canceled, as for a PostgreSQL statement timeout.
func TestShardDeadlineCarriesQueryCanceledState(t *testing.T) {
	frame := shardError(shardservice.NewErrorResponse(shardservice.ErrorDeadlineExceeded,
		"context deadline exceeded"))
	if !errors.Is(frame, ErrShardDeadlineExceeded) || frame.SQLState() != "57014" {
		t.Fatalf("shard deadline %v reports %q", frame, frame.SQLState())
	}
	var diagnostic interface{ SQLState() string }
	wrapped := fmt.Errorf("shard right: %w", frame)
	if !errors.As(wrapped, &diagnostic) || diagnostic.SQLState() != "57014" {
		t.Fatalf("wrapped shard deadline %v does not carry 57014", wrapped)
	}
}

// resourcePressureClient answers probes with the leader's state and every
// data operation with one typed resource refusal.
type resourcePressureClient struct {
	states  map[string]shardservice.ReplicatedMemberState
	refusal shardservice.ReplicatedRefusalCode
	data    int
}

func (client *resourcePressureClient) DoReplicated(
	_ context.Context,
	endpoint ReplicatedEndpoint,
	request *shardservice.ReplicatedRequest,
) (*shardservice.ReplicatedResponse, error) {
	if request.Operation == shardservice.ReplicatedProbe {
		return &shardservice.ReplicatedResponse{
			Kind: shardservice.ReplicatedHandshake, HasState: true, State: client.states[endpoint.Address],
		}, nil
	}
	client.data++
	return &shardservice.ReplicatedResponse{Kind: shardservice.ReplicatedRefusal, Refusal: client.refusal}, nil
}

// The executor loops end a proposal on the first resource refusal: one data
// attempt, the resource sentinel, and no outcome-unknown, instead of
// rotating replicas until ErrReplicatedLeader.
func TestReplicatedExecutorEndsProposalOnResourceRefusal(t *testing.T) {
	for _, test := range []struct {
		code shardservice.ReplicatedRefusalCode
		want error
	}{
		{shardservice.ReplicatedRefusalMemoryPressure, resourceguard.ErrMemoryWatermarkExceeded},
		{shardservice.ReplicatedRefusalDiskPressure, resourceguard.ErrDiskWatermarkExceeded},
	} {
		route, command, states := testReplicatedRouteCommand(t)
		client := &resourcePressureClient{states: states, refusal: test.code}
		executor, err := NewReplicatedExecutor(client, 3, time.Second)
		if err != nil {
			t.Fatal(err)
		}
		_, err = executor.Propose(context.Background(), route, command)
		if !errors.Is(err, test.want) || errors.Is(err, ErrReplicatedLeader) ||
			errors.Is(err, raftservice.ErrOutcomeUnknown) || replicatedDefiniteUnavailable(err) {
			t.Fatalf("refusal %d: proposal error %v", test.code, err)
		}
		if client.data != 1 {
			t.Fatalf("refusal %d: %d data attempts, want 1", test.code, client.data)
		}
	}
}
