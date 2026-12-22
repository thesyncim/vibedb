package gateway

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/shardservice"
)

// TestRF3SQLReadAdmissionBoundIsARetryableOverloadNotALostLeader drives the
// SQL query path: a full shard read admission is retried on the same member
// and, once retries run out, reaches the caller as SQLSTATE 53200.
func TestRF3SQLReadAdmissionBoundIsARetryableOverloadNotALostLeader(t *testing.T) {
	executor, client := newSQLRF3TestExecutor(t)
	ctx, err := serviceauthz.WithAuthority(t.Context(), serviceauthz.Authority{
		Node: [16]byte{0x71}, Generation: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	query := Query{SQL: `SELECT id FROM messages WHERE id = 'a'`, Class: ClassBatch}
	if _, err := executor.Query(ctx, query); err != nil {
		t.Fatalf("priming query: %v", err)
	}
	client.mu.Lock()
	client.admissionRefusals = 2
	client.mu.Unlock()
	result, err := executor.Query(ctx, query)
	if err != nil || result == nil || result.Rows.Len() != 1 {
		t.Fatalf("query after two admission refusals=%+v err=%v", result, err)
	}
	client.mu.Lock()
	client.admissionRefusals = 3
	client.mu.Unlock()
	_, err = executor.Query(ctx, query)
	var overload *ReplicatedReadOverloadError
	var diagnostic interface{ SQLState() string }
	if !errors.As(err, &overload) || errors.Is(err, ErrReplicatedLeader) ||
		!errors.As(err, &diagnostic) || diagnostic.SQLState() != "53200" {
		t.Fatalf("exhausted admission error=%T %v", err, err)
	}
}

// countingAdmissionClient refuses the first refusals reads with AdmissionBound
// and then serves them, counting reads per member address.
type countingAdmissionClient struct {
	pointReadClient
	refusals int
	reads    map[string]int
}

func (client *countingAdmissionClient) DoReplicated(
	ctx context.Context,
	endpoint ReplicatedEndpoint,
	request *shardservice.ReplicatedRequest,
) (*shardservice.ReplicatedResponse, error) {
	if request.Operation != shardservice.ReplicatedProbe {
		client.reads[endpoint.Address]++
		client.readRefusal = shardservice.ReplicatedRefusalNone
		if client.refusals > 0 {
			client.refusals--
			client.readRefusal = shardservice.ReplicatedRefusalAdmissionBound
		}
	}
	return client.pointReadClient.DoReplicated(ctx, endpoint, request)
}

func TestReplicatedPointReadAdmissionBoundIsAResourceRefusalNotALostLeader(t *testing.T) {
	route, _, states := testReplicatedRouteCommand(t)
	for address, state := range states {
		state.Applied, state.Commit, state.CheckpointApplied = 10, 10, 9
		states[address] = state
	}
	read := ReplicatedPointRead{Relation: 1, Key: []byte{0, 1}, MinimumApplied: 9,
		MaxValueBytes: 1024, Linearizable: true}
	const attempts = 3

	t.Run("exhausted", func(t *testing.T) {
		client := &countingAdmissionClient{pointReadClient: pointReadClient{states: states},
			refusals: attempts, reads: map[string]int{}}
		executor, err := NewReplicatedExecutor(client, attempts, time.Second)
		if err != nil {
			t.Fatal(err)
		}
		_, err = executor.ReadPoint(context.Background(), route, read)
		var overload *ReplicatedReadOverloadError
		if !errors.As(err, &overload) || errors.Is(err, ErrReplicatedLeader) ||
			!errors.Is(err, raftmodel.ErrAdmissionBound) {
			t.Fatalf("error=%T %v", err, err)
		}
		var refusal *ReplicatedRefusalError
		if !errors.As(err, &refusal) || refusal.Code != shardservice.ReplicatedRefusalAdmissionBound {
			t.Fatalf("refusal=%+v", refusal)
		}
		var diagnostic interface{ SQLState() string }
		if wrapped := fmt.Errorf("statement: %w", err); !errors.As(wrapped, &diagnostic) ||
			diagnostic.SQLState() != "53200" {
			t.Fatalf("SQLSTATE carrier=%T", diagnostic)
		}
		if !IsReplicatedReadRetryable(err) {
			t.Fatal("a read-admission refusal admitted nothing and must be retryable")
		}
		// Every attempt went back to the member that answered: the leader
		// was reachable throughout.
		if len(client.reads) != 1 {
			t.Fatalf("admission refusals rediscovered members: %v", client.reads)
		}
		for _, count := range client.reads {
			if count != attempts {
				t.Fatalf("reads=%d want %d", count, attempts)
			}
		}
	})

	t.Run("recovers", func(t *testing.T) {
		client := &countingAdmissionClient{pointReadClient: pointReadClient{states: states},
			refusals: attempts - 1, reads: map[string]int{}}
		executor, err := NewReplicatedExecutor(client, attempts, time.Second)
		if err != nil {
			t.Fatal(err)
		}
		result, err := executor.ReadPoint(context.Background(), route, read)
		if err != nil || !result.Found || result.Retries != attempts-1 {
			t.Fatalf("result=%+v err=%v", result, err)
		}
	})
}

// frameBudgetClient answers every read with the shard's state-free
// FrameBudget refusal, as a shard whose frame budget is full does.
type frameBudgetClient struct {
	pointReadClient
	reads int
}

func (client *frameBudgetClient) DoReplicated(
	ctx context.Context,
	endpoint ReplicatedEndpoint,
	request *shardservice.ReplicatedRequest,
) (*shardservice.ReplicatedResponse, error) {
	if request.Operation == shardservice.ReplicatedProbe {
		return client.pointReadClient.DoReplicated(ctx, endpoint, request)
	}
	client.reads++
	return &shardservice.ReplicatedResponse{
		Kind: shardservice.ReplicatedRefusal, Refusal: shardservice.ReplicatedRefusalFrameBudget,
	}, nil
}

func TestReplicatedFrameBudgetRefusalIsTypedEndToEnd(t *testing.T) {
	route, _, states := testReplicatedRouteCommand(t)
	client := &frameBudgetClient{pointReadClient: pointReadClient{states: states}}
	executor, err := NewReplicatedExecutor(client, 3, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	_, err = executor.ReadPoint(context.Background(), route, ReplicatedPointRead{
		Relation: 1, Key: []byte{0, 1}, MinimumApplied: 1, MaxValueBytes: 1024, Linearizable: true,
	})
	var refusal *ReplicatedRefusalError
	var diagnostic interface{ SQLState() string }
	if !errors.As(err, &refusal) || refusal.Code != shardservice.ReplicatedRefusalFrameBudget ||
		!errors.Is(err, ErrReplicatedFrameBudget) || errors.Is(err, ErrReplicatedLeader) ||
		!errors.As(err, &diagnostic) || diagnostic.SQLState() != "53200" ||
		!IsReplicatedReadRetryable(err) {
		t.Fatalf("frame budget refusal error=%T %v", err, err)
	}
	if client.reads != 1 {
		t.Fatalf("reads=%d: a resource refusal is reported, not rediscovered", client.reads)
	}
}
