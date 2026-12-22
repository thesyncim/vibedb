package gateway

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/shardservice"
	"github.com/thesyncim/vibedb/shardservice/shardtest"
	sqlast "github.com/thesyncim/vibedb/sql"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

type sqlRF3TestTransport struct {
	mu          sync.Mutex
	routes      map[raftmember.GroupKey]ReplicatedRoute
	queries     int
	probes      int
	noStateOnce bool
	// goneOnQuery, when set, runs as the replica is about to answer a read and
	// the read is then answered with the state-free Unavailable refusal, the
	// answer of a replica whose read was canceled under it.
	goneOnQuery func()
	// admissionRefusals answers that many reads with a full read admission.
	admissionRefusals int
	fail              bool
	sqlError          bool
	sqlErrorMessage   string
	nullResult        bool
	started           chan struct{}
	lastParams        []shardservice.Param
	lastTypes         []sqldriver.ParamType
}

func (c *sqlRF3TestTransport) DoReplicated(ctx context.Context, endpoint ReplicatedEndpoint, req *shardservice.ReplicatedRequest) (*shardservice.ReplicatedResponse, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	route := c.routes[req.Fence.Group]
	state := shardservice.ReplicatedMemberState{Fence: shardservice.ReplicatedFence{Group: route.Group, AllocationGeneration: route.AllocationGeneration, Command: route.Command, MemberID: endpoint.Member, StoreID: endpoint.StoreID, NodeIncarnation: endpoint.NodeIncarnation, Term: 3}, LeaderID: 2, Applied: 20, Commit: 20, CheckpointApplied: 1}
	if req.Operation == shardservice.ReplicatedProbe {
		c.probes++
		return &shardservice.ReplicatedResponse{Kind: shardservice.ReplicatedHandshake, HasState: true, State: state}, nil
	}
	if req.Operation != shardservice.ReplicatedQueryLeader || req.Capability != serviceauthz.CapabilityDataRead || endpoint.Member != 2 {
		return nil, ErrReplicatedRoute
	}
	inner, err := shardservice.DecodeRequest(bytes.NewReader(req.Query))
	if err != nil {
		return nil, err
	}
	// The shard admits a statement only against its own fence.
	if inner.Authority != req.Authority || inner.Shard != route.Shard ||
		uint64(inner.AllocationGeneration) != req.Fence.AllocationGeneration ||
		uint64(inner.RoutingVersion) != req.Fence.Command.RoutingVersion ||
		uint64(inner.OwnershipEpoch) != req.Fence.Command.OwnershipEpoch {
		return nil, ErrReplicatedRoute
	}
	if inner.Transaction.Operation != 0 || !inner.ReadFenceID.IsZero() {
		return nil, errors.New("RF3 must not use legacy read fences")
	}
	if c.noStateOnce {
		c.noStateOnce = false
		return &shardservice.ReplicatedResponse{Kind: shardservice.ReplicatedRefusal, Refusal: shardservice.ReplicatedRefusalUnavailable}, nil
	}
	if c.goneOnQuery != nil {
		c.goneOnQuery()
		return &shardservice.ReplicatedResponse{Kind: shardservice.ReplicatedRefusal, Refusal: shardservice.ReplicatedRefusalUnavailable}, nil
	}
	if c.admissionRefusals > 0 {
		c.admissionRefusals--
		return &shardservice.ReplicatedResponse{Kind: shardservice.ReplicatedRefusal, Refusal: shardservice.ReplicatedRefusalAdmissionBound, HasState: true, State: state}, nil
	}
	c.lastParams = append(c.lastParams[:0], inner.Params...)
	c.lastTypes = append(c.lastTypes[:0], inner.ParamTypes...)
	c.queries++
	if c.started != nil {
		select {
		case c.started <- struct{}{}:
		default:
		}
		<-ctx.Done()
		return nil, ctx.Err()
	}
	if c.fail && route.Shard == "right" {
		return &shardservice.ReplicatedResponse{Kind: shardservice.ReplicatedRefusal, Refusal: shardservice.ReplicatedRefusalReadIntentActive, HasState: true, State: state}, nil
	}
	name, value := "id", `"a"`
	if route.Shard == "right" {
		value = `"z"`
	}
	if strings.Contains(strings.ToUpper(inner.SQL), "COUNT(") {
		name, value = "count(*)", "2"
	}
	columns, row := []shardservice.Column{{Name: name, TypeOID: 114}}, []shardservice.Cell{{Bytes: []byte(value)}}
	if c.nullResult {
		row[0] = shardservice.Cell{Null: true}
	}
	// The other columns of the SELECT list are NULL, or the constant written.
	if tree, err := sqlast.ParseStatement(inner.SQL); err == nil && tree.Select != nil && tree.Select.Set == nil {
		for i := 1; i < len(tree.Select.Columns); i++ {
			cell := shardservice.Cell{Null: true}
			if e := tree.Select.Columns[i].Scalar; e != nil && e.Kind == sqlast.ScalarLiteral && e.Value.Kind == sqlast.OperandNumber {
				cell = shardservice.Cell{Bytes: []byte(e.Value.Text)}
			}
			columns, row = append(columns, shardservice.Column{Name: "n", TypeOID: 114}), append(row, cell)
		}
	}
	var encoded bytes.Buffer
	response := shardservice.RowsResponse(columns, rowsOfJSON([][]shardservice.Cell{row}))
	if c.sqlError {
		message := c.sqlErrorMessage
		if message == "" {
			message = "SQL refused"
		}
		response = shardservice.NewErrorResponse(shardservice.ErrorMalformedRequest, message)
	}
	if err := shardservice.EncodeResponse(&encoded, response); err != nil {
		return nil, err
	}
	return &shardservice.ReplicatedResponse{Kind: shardservice.ReplicatedQueryResult, HasState: true, State: state, ReadApplied: 20, Value: encoded.Bytes()}, nil
}

func TestRF3SQLRetriesNoStateUnavailableAfterRefreshingLeaderHint(t *testing.T) {
	executor, client := newSQLRF3TestExecutor(t)
	ctx, err := serviceauthz.WithAuthority(t.Context(), serviceauthz.Authority{
		Node: [16]byte{0x71}, Generation: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	query := Query{SQL: `SELECT id FROM messages WHERE id = 'a'`, Class: ClassBatch}
	result, err := executor.Query(ctx, query)
	if err != nil || result == nil || result.Rows.Len() != 1 || client.queries != 1 {
		t.Fatalf("priming result=%+v err=%v queries=%d probes=%d", result, err, client.queries, client.probes)
	}
	primingProbes := client.probes
	client.noStateOnce = true
	result, err = executor.Query(ctx, query)
	if err != nil || result == nil || result.Rows.Len() != 1 || client.queries != 2 || client.probes-primingProbes < 2 {
		t.Fatalf("retry result=%+v err=%v queries=%d probes=%d priming=%d", result, err, client.queries, client.probes, primingProbes)
	}
}

// A replica whose read is canceled under it answers with the state-free
// Unavailable refusal, whoever canceled it. When it was the statement's own
// caller, the statement reports that cancellation, not an unavailable group:
// the refusal only sends the gateway back to its own context.
func TestRF3SQLCallerCancelDuringAStateFreeRefusalReportsTheCancellation(t *testing.T) {
	executor, client := newSQLRF3TestExecutor(t)
	base, err := serviceauthz.WithAuthority(t.Context(), serviceauthz.Authority{
		Node: [16]byte{0x71}, Generation: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	query := Query{SQL: `SELECT id FROM messages WHERE id = 'a'`, Class: ClassBatch}
	if result, err := executor.Query(base, query); err != nil || result == nil || result.Rows.Len() != 1 {
		t.Fatalf("priming result=%+v err=%v", result, err)
	}
	ctx, cancel := context.WithCancel(base)
	defer cancel()
	answered := 0
	client.goneOnQuery = func() {
		answered++
		cancel()
	}
	result, err := executor.Query(ctx, query)
	if result != nil || !errors.Is(err, context.Canceled) {
		t.Fatalf("result=%+v err=%v, want the caller's cancellation", result, err)
	}
	if errors.Is(err, ErrReplicatedLeader) {
		t.Fatalf("err=%v reports an unavailable group for a canceled statement", err)
	}
	if answered != 1 {
		t.Fatalf("replica answered %d reads after the caller canceled, want 1", answered)
	}
}

func newSQLRF3TestExecutor(t testing.TB) (*Executor, *sqlRF3TestTransport) {
	t.Helper()
	return newSQLRF3TestExecutorWithShards(t, nil)
}

// newSQLRF3TestExecutorWithShards lets a test adjust the two shard
// descriptors before the catalog is sealed.
func newSQLRF3TestExecutorWithShards(
	t testing.TB, adjust func(left, right *ReplicatedShardDescriptor),
) (*Executor, *sqlRF3TestTransport) {
	t.Helper()
	config, endpoints, descriptor, profile := testReplicatedTableInput(t)
	boundary := distribution.KeyspacePoint{0x80}
	manifest, err := distribution.NewManifest("data", 3, []distribution.Shard{
		{ID: "left", AllocationGeneration: 1, Epoch: 7, Leaders: []distribution.EndpointID{"peer-a", "peer-b", "peer-c"}, Range: distribution.KeyRange{End: distribution.KeyspaceEnd{Point: boundary}}},
		{ID: "right", AllocationGeneration: 2, Epoch: 7, Leaders: []distribution.EndpointID{"peer-a", "peer-b", "peer-c"}, Range: distribution.KeyRange{Start: boundary, End: distribution.KeyspaceEnd{Max: true}}},
	})
	if err != nil {
		t.Fatal(err)
	}
	config.Manifests = []*distribution.Manifest{manifest}
	left, right := descriptor, descriptor
	left.Shard = "left"
	right.Shard = "right"
	right.AllocationGeneration = 2
	right.Group.GroupID[0]++
	right.Group.ShardIncarnation[0]++
	if adjust != nil {
		adjust(&left, &right)
	}
	snapshot, err := NewSnapshotWithReplicatedTableMetadata(config, endpoints, 5, nil, nil, []ReplicatedShardDescriptor{left, right}, []ReplicatedTableProfile{profile})
	if err != nil {
		t.Fatal(err)
	}
	client := &sqlRF3TestTransport{routes: make(map[raftmember.GroupKey]ReplicatedRoute)}
	for _, id := range []distribution.ShardID{"left", "right"} {
		route, ok := snapshot.ResolveReplicatedRoute("data", id, nil)
		if !ok {
			t.Fatal("missing route")
		}
		client.routes[route.Group] = route
	}
	native, err := NewReplicatedExecutor(client, 3, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	return NewExecutor(&ReplicatedSQLTransport{Executor: native}, NewCatalogHolder(snapshot), Options{}), client
}

func TestRF3SQLReusesTargetingScatterGlobalOrderAndAggregate(t *testing.T) {
	executor, client := newSQLRF3TestExecutor(t)
	queryContext, err := serviceauthz.WithAuthority(context.Background(), serviceauthz.Authority{
		Node: [16]byte{0x71}, Generation: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		sql, want string
		calls     int
	}{
		{`SELECT id FROM messages ORDER BY id DESC LIMIT 1`, `"z"`, 2},
		{`SELECT COUNT(*) FROM messages`, "4", 2},
		{`SELECT id FROM messages WHERE id = 'a'`, "", 1},
	} {
		before := client.queries
		result, err := executor.Query(queryContext, Query{SQL: test.sql, Class: ClassBatch})
		if err != nil {
			t.Fatal(err)
		}
		if result.Rows.Len() != 1 || client.queries-before != test.calls || result.ShardsFanned != test.calls {
			t.Fatalf("%s: rows=%v calls=%d shards=%d", test.sql, result.Rows, client.queries-before, result.ShardsFanned)
		}
		if test.want != "" && string(shardtest.JSONRow(&result.Rows, 0)[0].Bytes) != test.want {
			t.Fatalf("%s: got %s", test.sql, shardtest.JSONRow(&result.Rows, 0)[0].Bytes)
		}
		if len(result.Observations) != test.calls {
			t.Fatalf("missing group cuts: %+v", result.Observations)
		}
		for i, observation := range result.Observations {
			if observation.Applied != 20 || (i > 0 && bytes.Compare(result.Observations[i-1].RouteID[:], observation.RouteID[:]) >= 0) {
				t.Fatalf("invalid observation vector: %+v", result.Observations)
			}
		}
	}
	client.fail = true
	result, err := executor.Query(queryContext, Query{SQL: `SELECT id FROM messages ORDER BY id`, Class: ClassBatch})
	if err == nil || result != nil {
		t.Fatalf("failed shard leaked result: %+v %v", result, err)
	}
	var refusal *ReplicatedRefusalError
	if !errors.As(err, &refusal) {
		t.Fatalf("lost refusal: %v", err)
	}
	client.fail, client.sqlError = false, true
	result, err = executor.Query(queryContext, Query{SQL: `SELECT id FROM messages WHERE id = 'a'`, Class: ClassBatch})
	var sqlErr *ShardError
	if result != nil || !errors.As(err, &sqlErr) {
		t.Fatalf("SQL error became success: %+v %v", result, err)
	}
	if !errors.Is(err, ErrMalformedRequest) || sqlErr.SQLState() != "" {
		t.Fatalf("legacy RF3 SQL error changed classification: %+v", sqlErr)
	}
	// Golden v1 envelope for 22012, message "division by zero", and authored
	// byte position 9. This exercises both RF3 decode sites without importing a
	// shardservice-internal constructor into the gateway.
	client.sqlErrorMessage = "VDBSQL:ATIyMDEyAQAAAAkAEGRpdmlzaW9uIGJ5IHplcm8AAA"
	result, err = executor.Query(queryContext, Query{SQL: `SELECT id FROM messages WHERE id = 'a'`, Class: ClassBatch})
	if result != nil || !errors.As(err, &sqlErr) || sqlErr.SQLState() != "22012" || sqlErr.Message != "division by zero" {
		t.Fatalf("RF3 diagnostic error = result %+v, error %+v", result, err)
	}
	if position, ok := sqlErr.SQLPosition(); !ok || position != 9 {
		t.Fatalf("RF3 SQL position = (%d, %v), want (9, true)", position, ok)
	}
}

// A split or move of one shard advances the distribution's manifest version;
// the other shard's command fence keeps the version of its own last
// transition. A scatter statement plans against the manifest and must still
// reach the shard whose fence trails it.
func TestRF3SQLReachesAShardWhoseFenceTrailsTheManifestVersion(t *testing.T) {
	executor, client := newSQLRF3TestExecutorWithShards(t, func(left, _ *ReplicatedShardDescriptor) {
		left.Command.RoutingVersion--
	})
	queryContext, err := serviceauthz.WithAuthority(context.Background(), serviceauthz.Authority{
		Node: [16]byte{0x71}, Generation: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, statement := range []string{
		`SELECT COUNT(*) FROM messages`,
		`SELECT id FROM messages WHERE id = 'a'`,
	} {
		before := client.queries
		result, err := executor.Query(queryContext, Query{SQL: statement, Class: ClassBatch})
		if err != nil {
			t.Fatalf("%s: %v", statement, err)
		}
		if result.Rows.Len() != 1 || client.queries == before {
			t.Fatalf("%s: rows=%v calls=%d", statement, result.Rows, client.queries-before)
		}
	}
}
