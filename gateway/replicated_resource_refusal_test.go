package gateway

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/nodemem"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/resourceguard"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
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
	failure error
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
	if client.failure != nil {
		return nil, client.failure
	}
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

// resourceRefusingProposeClient serves probes and reads like its base and
// refuses every proposal with one typed resource refusal.
type resourceRefusingProposeClient struct {
	*benchParticipantMockClient
	refusal shardservice.ReplicatedRefusalCode
}

func (client resourceRefusingProposeClient) DoReplicated(
	ctx context.Context,
	endpoint ReplicatedEndpoint,
	request *shardservice.ReplicatedRequest,
) (*shardservice.ReplicatedResponse, error) {
	if request.Operation == shardservice.ReplicatedPropose {
		return &shardservice.ReplicatedResponse{Kind: shardservice.ReplicatedRefusal, Refusal: client.refusal}, nil
	}
	return client.benchParticipantMockClient.DoReplicated(ctx, endpoint, request)
}

// A one-phase commit the shard refuses for memory or disk pressure was never
// admitted, so it definitely did not commit: CommitSingleGroup reports the
// resource error, not an unknown commit outcome.
func TestCommitSingleGroupResourceRefusalIsDefinite(t *testing.T) {
	for _, test := range []struct {
		code shardservice.ReplicatedRefusalCode
		want error
	}{
		{shardservice.ReplicatedRefusalMemoryPressure, resourceguard.ErrMemoryWatermarkExceeded},
		{shardservice.ReplicatedRefusalDiskPressure, resourceguard.ErrDiskWatermarkExceeded},
	} {
		snapshot, _ := replicatedSQLTransactionFixture(t, true)
		var replicas [ServingReplicaCount]ReplicatedEndpoint
		route, ok := snapshot.ResolveReplicatedRoute("data", "all", replicas[:0])
		if !ok {
			t.Fatal("missing route")
		}
		endpoint := route.Replicas[0]
		state := shardservice.ReplicatedMemberState{
			Fence: shardservice.ReplicatedFence{
				Group: route.Group, AllocationGeneration: route.AllocationGeneration,
				Command: route.Command, MemberID: endpoint.Member, StoreID: endpoint.StoreID,
				NodeIncarnation: endpoint.NodeIncarnation, Term: 1,
			},
			LeaderID: endpoint.Member, Commit: 1, Applied: 1, CheckpointApplied: 1,
		}
		base := &benchParticipantMockClient{route: route, state: state, value: []byte(`{"id":"m1","n":1}`)}
		base.applied.Store(1)
		exec, err := NewReplicatedExecutor(resourceRefusingProposeClient{base, test.code}, 3, time.Minute)
		if err != nil {
			t.Fatal(err)
		}
		exec.leaderHints.publish(route, endpoint, state)
		auth := serviceauthz.Authority{Node: [16]byte{7}, Generation: 1}
		store, err := NewReplicatedShardParticipantStore(ReplicatedShardParticipantStoreOptions{
			Catalog: NewCatalogHolder(snapshot), Executor: exec, Authority: auth, Tenant: []byte("resource-1pc"),
		})
		if err != nil {
			t.Fatal(err)
		}
		ctx, err := serviceauthz.WithAuthority(t.Context(), auth)
		if err != nil {
			t.Fatal(err)
		}
		now := hlc.Timestamp{WallTime: time.Now().UnixNano()}
		err = store.CommitSingleGroup(ctx, DistributedShardGroupID(route.Distribution, route.Shard), 500,
			now, hlc.Timestamp{WallTime: now.WallTime + 10}, nil, []distributedtxn.WriteIntent{{
				Op: distributedtxn.WriteOpPut, Key: EncodeDistributedKey("messages", "m1"), Value: []byte(`{"id":"m1","n":2}`),
			}})
		if !errors.Is(err, test.want) || errors.Is(err, distributedtxn.ErrCommitOutcomeUnknown) {
			t.Fatalf("refusal %d: CommitSingleGroup error %v, want %v without an unknown outcome", test.code, err, test.want)
		}
	}
}

func TestSQLCursorStepPreservesMemoryRefusal(t *testing.T) {
	route, _, states := testReplicatedRouteCommand(t)
	client := &resourcePressureClient{states: states, refusal: shardservice.ReplicatedRefusalMemoryPressure}
	executor, err := NewReplicatedExecutor(client, 3, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	endpoint := route.Replicas[0]
	pin := &sqlCursorPin{member: endpoint.Member, endpoint: endpoint, fence: states[endpoint.Address].Fence}
	req := &shardservice.ShardRequest{Authority: serviceauthz.Authority{Node: endpoint.Node, Generation: 1}, SQL: "SELECT 1", ExecutionMode: shardservice.ExecutionReadOnly, Cursor: shardservice.SQLCursorRequest{Op: shardservice.SQLCursorNext, ID: 77, PageBytes: 4096}}
	size, err := shardservice.RequestFrameBytes(req)
	if err != nil {
		t.Fatal(err)
	}
	_, _, err = executor.stepSQLCursor(t.Context(), route, req, size, pin)
	if !errors.Is(err, resourceguard.ErrMemoryWatermarkExceeded) || errors.Is(err, ErrSQLCursorLost) || client.data != 1 {
		t.Fatal(err, client.data)
	}

	client.refusal = shardservice.ReplicatedRefusalUnauthorized
	_, _, err = executor.stepSQLCursor(t.Context(), route, req, size, pin)
	if !errors.Is(err, ErrReplicatedUnauthorized) || errors.Is(err, ErrSQLCursorLost) || client.data != 2 {
		t.Fatal(err, client.data)
	}

	for i, cause := range []error{resourceguard.ErrMemoryWatermarkExceeded, nodemem.ErrQueryShed,
		nodemem.ErrConnectionMemory, ErrReplicatedUnauthorized} {
		client.failure = fmt.Errorf("local admission: %w", cause)
		_, _, err = executor.stepSQLCursor(t.Context(), route, req, size, pin)
		if !errors.Is(err, cause) || errors.Is(err, ErrSQLCursorLost) || client.data != 3+i {
			t.Fatal(err, client.data)
		}
	}
}

func TestSQLCursorStepBoundedDiagnostics(t *testing.T) {
	path := filepath.Join(t.TempDir(), "loss")
	if err := os.WriteFile(path, nil, 0600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("VIBEDB_QUALIFICATION_CURSOR_DIAGNOSTICS", path)
	before := cursorLossSamples.Swap(0)
	defer cursorLossSamples.Store(before)
	recordCursorLoss("transport", &sqlCursorPin{member: 2}, nil, fmt.Errorf("private text: %w", context.DeadlineExceeded))
	shardError(shardservice.NewErrorResponse(shardservice.ErrorCursorLost, "private text"))
	for range 24 {
		recordCursorLoss("unexpected_reply", nil, &shardservice.ReplicatedResponse{Kind: shardservice.ReplicatedRefusal, Refusal: shardservice.ReplicatedRefusalStaleFence}, nil)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	text := string(data)
	if strings.Count(text, "\n") != 16 || strings.Contains(text, "private") || !strings.Contains(text, "cause=deadline") ||
		!strings.Contains(text, "stage=shard_cursor_lost") || !strings.Contains(text, "refusal=1 ") {
		t.Fatalf("cursor diagnostics: %q", text)
	}
}
