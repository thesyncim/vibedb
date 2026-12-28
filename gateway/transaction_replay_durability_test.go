package gateway

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftserve"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/requestledger"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/pgwire"
	"github.com/thesyncim/vibedb/shardservice"
	"github.com/thesyncim/vibedb/sql/driver"
)

func TestTxDDLIndeterminateReplaySkipsCompensatingDrop(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name string
		err  error
	}{
		{name: "GatewayErrCommitOutcomeUnknown", err: ErrCommitOutcomeUnknown},
		{name: "DistributedErrCommitOutcomeUnknown", err: distributedtxn.ErrCommitOutcomeUnknown},
		{name: "RaftErrOutcomeUnknown", err: raftservice.ErrOutcomeUnknown},
	} {
		t.Run(tc.name, func(t *testing.T) {
			executor, _ := newSQLRF3TestExecutor(t)
			authority := serviceauthz.Authority{Generation: 1}
			authority.Node[0] = 1
			var ddlLog [][]string
			backend := &PostgreSQLBackend{
				ViewStore: &memoryViews{},
				Executor:  executor,
				Authorize: func(pgwire.SessionIdentity) (serviceauthz.Authority, error) { return authority, nil },
				DDLBatch: func(_ context.Context, _ serviceauthz.Authority, _ uint64, stmts []string) error {
					ddlLog = append(ddlLog, slices.Clone(stmts))
					return nil
				},
				WriteBatch: func(_ context.Context, _ serviceauthz.Authority, _ []Query) (*Result, error) {
					return nil, tc.err
				},
			}
			s, err := backend.NewSession(ctx, pgwire.SessionIdentity{})
			if err != nil {
				t.Fatal(err)
			}
			defer s.Close()
			if err := s.Begin(ctx, driver.TxOptions{}); err != nil {
				t.Fatal(err)
			}
			if _, err := execPGStmt(t, ctx, s, `CREATE TABLE indet_t (id TEXT PRIMARY KEY)`); err != nil {
				t.Fatal(err)
			}
			if _, err := execPGStmt(t, ctx, s, `INSERT INTO indet_t (id) VALUES ('r1')`); err != nil {
				t.Fatal(err)
			}
			commitErr := s.Commit(ctx)
			if !errors.Is(commitErr, tc.err) {
				t.Fatalf("Commit() err = %v, want %v", commitErr, tc.err)
			}
			if len(ddlLog) != 1 {
				t.Fatalf("indeterminate replay must not issue compensating DROP TABLE, got ddlLog = %v", ddlLog)
			}
		})
	}
}

func TestTxDDLCompensatingDropErrorPropagated(t *testing.T) {
	ctx := context.Background()
	executor, _ := newSQLRF3TestExecutor(t)
	authority := serviceauthz.Authority{Generation: 1}
	authority.Node[0] = 1
	replayErr := errors.New("replay write refused")
	compErr := errors.New("compensating drop failed")
	ddlCalls := 0
	backend := &PostgreSQLBackend{
		ViewStore: &memoryViews{},
		Executor:  executor,
		Authorize: func(pgwire.SessionIdentity) (serviceauthz.Authority, error) { return authority, nil },
		DDLBatch: func(_ context.Context, _ serviceauthz.Authority, _ uint64, stmts []string) error {
			ddlCalls++
			if ddlCalls == 2 {
				return compErr
			}
			return nil
		},
		WriteBatch: func(_ context.Context, _ serviceauthz.Authority, _ []Query) (*Result, error) {
			return nil, replayErr
		},
	}
	s, err := backend.NewSession(ctx, pgwire.SessionIdentity{})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if err := s.Begin(ctx, driver.TxOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := execPGStmt(t, ctx, s, `CREATE TABLE comp_err_t (id TEXT PRIMARY KEY)`); err != nil {
		t.Fatal(err)
	}
	if _, err := execPGStmt(t, ctx, s, `INSERT INTO comp_err_t (id) VALUES ('r1')`); err != nil {
		t.Fatal(err)
	}
	got := s.Commit(ctx)
	if !errors.Is(got, replayErr) || !errors.Is(got, compErr) {
		t.Fatalf("Commit() err = %v, want joined replayErr and compErr", got)
	}
	if ddlCalls != 2 {
		t.Fatalf("ddlCalls = %d, want 2", ddlCalls)
	}
}

type failingViewStore struct {
	err error
}

func (f failingViewStore) Load(context.Context) ([]driver.ViewInfo, error) { return nil, nil }
func (f failingViewStore) Save(context.Context, []driver.ViewInfo) error   { return f.err }

func TestTxDDLReplaySuccessPreventsSequenceUndoOnLateFailure(t *testing.T) {
	ctx := context.Background()
	executor, _ := newSQLRF3TestExecutor(t)
	authority := serviceauthz.Authority{Generation: 1}
	authority.Node[0] = 1
	viewErr := errors.New("view store save failed")
	backend := &PostgreSQLBackend{
		ViewStore:      failingViewStore{err: viewErr},
		ProcedureStore: new(procedureTestStore),
		Executor:       executor,
		Authorize:      func(pgwire.SessionIdentity) (serviceauthz.Authority, error) { return authority, nil },
		DDLBatch: func(_ context.Context, _ serviceauthz.Authority, _ uint64, _ []string) error {
			return nil
		},
		WriteBatch: func(_ context.Context, _ serviceauthz.Authority, _ []Query) (*Result, error) {
			return &Result{}, nil
		},
	}
	s, err := backend.NewSession(ctx, pgwire.SessionIdentity{})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if err := s.Begin(ctx, driver.TxOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := execPGStmt(t, ctx, s, `CREATE SEQUENCE late_fail_seq`); err != nil {
		t.Fatal(err)
	}
	if _, err := execPGStmt(t, ctx, s, `CREATE TABLE late_fail_t (id TEXT PRIMARY KEY)`); err != nil {
		t.Fatal(err)
	}
	if _, err := execPGStmt(t, ctx, s, `INSERT INTO late_fail_t (id) VALUES ('r1')`); err != nil {
		t.Fatal(err)
	}
	if _, err := execPGStmt(t, ctx, s, `CREATE VIEW late_fail_v AS SELECT id FROM late_fail_t`); err != nil {
		t.Fatal(err)
	}
	got := s.Commit(ctx)
	if !errors.Is(got, viewErr) {
		t.Fatalf("Commit() err = %v, want %v", got, viewErr)
	}
	if !backend.clusterSequences().exists(ctx, "late_fail_seq") {
		t.Fatal("sequence was undone after replay rows committed")
	}
}

type scriptParticipantClient struct {
	route      ReplicatedRoute
	state      shardservice.ReplicatedMemberState
	applied    atomic.Uint64
	onPropose  func(attempt int, req *shardservice.ReplicatedRequest, state shardservice.ReplicatedMemberState) (*shardservice.ReplicatedResponse, error)
	proposeHit atomic.Int32
}

func (c *scriptParticipantClient) DoReplicated(
	_ context.Context,
	endpoint ReplicatedEndpoint,
	request *shardservice.ReplicatedRequest,
) (*shardservice.ReplicatedResponse, error) {
	state := c.state
	state.Fence.MemberID = endpoint.Member
	state.Fence.StoreID = endpoint.StoreID
	state.Fence.NodeIncarnation = endpoint.NodeIncarnation
	switch request.Operation {
	case shardservice.ReplicatedProbe:
		return &shardservice.ReplicatedResponse{
			Kind: shardservice.ReplicatedHandshake, HasState: true, State: state,
		}, nil
	case shardservice.ReplicatedReadLeader, shardservice.ReplicatedReadFollower:
		return &shardservice.ReplicatedResponse{
			Kind: shardservice.ReplicatedReadMissing, HasState: true, State: state, ReadApplied: state.Applied,
		}, nil
	case shardservice.ReplicatedReadBatchLeader:
		// 1-entry missing batch reply: count=1 (u32 LE), bitmap=0 (1 byte), length=0 (u32 LE).
		out := []byte{1, 0, 0, 0, 0, 0, 0, 0, 0}
		return &shardservice.ReplicatedResponse{
			Kind: shardservice.ReplicatedReadBatchResult, HasState: true, State: state, ReadApplied: state.Applied, Value: out,
		}, nil
	case shardservice.ReplicatedPropose:
		attempt := int(c.proposeHit.Add(1))
		return c.onPropose(attempt, request, state)
	default:
		return nil, ErrReplicatedTransaction
	}
}

func newParticipantScriptFixture(t *testing.T, onPropose func(int, *shardservice.ReplicatedRequest, shardservice.ReplicatedMemberState) (*shardservice.ReplicatedResponse, error)) (context.Context, *ReplicatedShardParticipantStore, *CatalogHolder, *scriptParticipantClient, uint64) {
	t.Helper()
	snapshot, _ := replicatedSQLTransactionFixture(t, true)
	var replicas [ServingReplicaCount]ReplicatedEndpoint
	route, ok := snapshot.ResolveReplicatedRoute("data", "all", replicas[:0])
	if !ok {
		t.Fatal("missing route")
	}
	endpoint := route.Replicas[0]
	state := shardservice.ReplicatedMemberState{
		Fence: shardservice.ReplicatedFence{
			Group:                route.Group,
			AllocationGeneration: route.AllocationGeneration,
			Command:              route.Command,
			MemberID:             endpoint.Member,
			StoreID:              endpoint.StoreID,
			NodeIncarnation:      endpoint.NodeIncarnation,
			Term:                 1,
		},
		LeaderID:          endpoint.Member,
		Commit:            1,
		Applied:           1,
		CheckpointApplied: 1,
	}
	client := &scriptParticipantClient{route: route, state: state, onPropose: onPropose}
	client.applied.Store(1)
	exec, err := NewReplicatedExecutor(client, 1, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	exec.leaderHints.publish(route, endpoint, state)
	holder := NewCatalogHolder(snapshot)
	auth := serviceauthz.Authority{Node: [16]byte{9}, Generation: 1}
	nextSnap := bumpSnapshotGeneration(t, snapshot)
	store, err := NewReplicatedShardParticipantStore(ReplicatedShardParticipantStoreOptions{
		Catalog:   holder,
		Executor:  exec,
		Authority: auth,
		Tenant:    []byte("wave37-14"),
		Refresh: func(context.Context, uint64) (*Snapshot, error) {
			return nextSnap, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, err := serviceauthz.WithAuthority(context.Background(), auth)
	if err != nil {
		t.Fatal(err)
	}
	return ctx, store, holder, client, DistributedShardGroupID(route.Distribution, route.Shard)
}

func bumpSnapshotGeneration(t *testing.T, base *Snapshot) *Snapshot {
	t.Helper()
	state, err := base.initialCatalogState()
	if err != nil {
		t.Fatal(err)
	}
	next, err := NewSnapshotWithReplicatedTableMetadata(
		cloneConfig(state.config), state.endpoints, state.Generation()+1,
		state.indexDescriptors(), state.statistics.Descriptors(), state.replicatedDescriptors(),
		state.replicatedTableProfiles(), state.ReplicatedTableDeclarations(),
	)
	if err != nil {
		t.Fatal(err)
	}
	advanced, err := state.advanceCatalogState(next)
	if err != nil {
		t.Fatal(err)
	}
	return advanced
}

func makeCommandCompletionResponse(t *testing.T, req *shardservice.ReplicatedRequest, state shardservice.ReplicatedMemberState, applied uint64, resultCode uint32, wall int64) *shardservice.ReplicatedResponse {
	t.Helper()
	view, err := replication.OpenCommand(req.Command)
	if err != nil {
		t.Fatal(err)
	}
	control, err := distributedtxn.OpenReplicatedCommand(view.TransactionBytes())
	if err != nil {
		t.Fatal(err)
	}
	state.Commit, state.Applied, state.CheckpointApplied = applied, applied, applied
	payload := transactionOrchestratorResult(control.Role, control.Operation, control.ExpectedRevision, 1)
	if resultCode == replicatedstate.ResultTransactionReclaimed {
		binary.LittleEndian.PutUint64(payload[16:24], uint64(wall))
	} else {
		payload[2] |= 1
		binary.LittleEndian.PutUint64(payload[16:24], 1)
	}
	completion := appendTransactionOrchestratorCompletion(view, resultCode, payload[:], applied)
	return &shardservice.ReplicatedResponse{
		Kind:          shardservice.ReplicatedCompletion,
		HasState:      true,
		State:         state,
		RequestDigest: replicatedRequestDigest(req.Command),
		Outcome: raftserve.Outcome{
			Code:                      raftserve.OutcomeCompletion,
			AppliedIndex:              applied,
			CompletionAppliedSequence: applied,
			CompletionBytes:           len(completion),
		},
		Completion: completion,
	}
}

func TestCommitSingleGroupPriorUnknownOverridesReclaimedAndDraining(t *testing.T) {
	key := EncodeDistributedKey("messages", "m1")
	intents := []distributedtxn.WriteIntent{{
		Op:    distributedtxn.WriteOpPut,
		Key:   key,
		Value: []byte(`{"id":"m1","n":1}`),
	}}
	readTS := hlc.Timestamp{WallTime: 100}
	commitTS := hlc.Timestamp{WallTime: 200}

	t.Run("ReclaimedAfterUnknownStaysUnknown", func(t *testing.T) {
		ctx, store, _, client, groupID := newParticipantScriptFixture(t, func(attempt int, req *shardservice.ReplicatedRequest, state shardservice.ReplicatedMemberState) (*shardservice.ReplicatedResponse, error) {
			if attempt == 1 {
				return nil, &raftservice.UnknownOutcomeError{Cause: raftservice.ErrServingFence}
			}
			return makeCommandCompletionResponse(t, req, state, 2, replicatedstate.ResultTransactionReclaimed, 999), nil
		})
		err := store.CommitSingleGroup(ctx, groupID, 1, readTS, commitTS, nil, intents)
		if !errors.Is(err, distributedtxn.ErrCommitOutcomeUnknown) {
			t.Fatalf("err = %v, want ErrCommitOutcomeUnknown", err)
		}
		if client.proposeHit.Load() != 2 {
			t.Fatalf("proposeHit = %d, want 2", client.proposeHit.Load())
		}
	})

	t.Run("DrainingAfterUnknownStaysUnknown", func(t *testing.T) {
		ctx, store, _, client, groupID := newParticipantScriptFixture(t, func(attempt int, _ *shardservice.ReplicatedRequest, state shardservice.ReplicatedMemberState) (*shardservice.ReplicatedResponse, error) {
			if attempt == 1 {
				return nil, &raftservice.UnknownOutcomeError{Cause: raftservice.ErrServingFence}
			}
			return &shardservice.ReplicatedResponse{
				Kind:     shardservice.ReplicatedRefusal,
				Refusal:  shardservice.ReplicatedRefusalRouteGateDraining,
				HasState: true,
				State:    state,
			}, nil
		})
		err := store.CommitSingleGroup(ctx, groupID, 2, readTS, commitTS, nil, intents)
		if !errors.Is(err, distributedtxn.ErrCommitOutcomeUnknown) {
			t.Fatalf("err = %v, want ErrCommitOutcomeUnknown", err)
		}
		if client.proposeHit.Load() != 2 {
			t.Fatalf("proposeHit = %d, want 2", client.proposeHit.Load())
		}
	})

	t.Run("DefiniteDrainingNotUnknown", func(t *testing.T) {
		ctx, store, _, _, groupID := newParticipantScriptFixture(t, func(_ int, _ *shardservice.ReplicatedRequest, state shardservice.ReplicatedMemberState) (*shardservice.ReplicatedResponse, error) {
			return &shardservice.ReplicatedResponse{
				Kind:     shardservice.ReplicatedRefusal,
				Refusal:  shardservice.ReplicatedRefusalRouteGateDraining,
				HasState: true,
				State:    state,
			}, nil
		})
		err := store.CommitSingleGroup(ctx, groupID, 3, readTS, commitTS, nil, intents)
		if errors.Is(err, distributedtxn.ErrCommitOutcomeUnknown) {
			t.Fatalf("definite pre-admission drain must not be ErrCommitOutcomeUnknown: %v", err)
		}
		if !errors.Is(err, ErrReplicatedRouteGateDraining) {
			t.Fatalf("err = %v, want ErrReplicatedRouteGateDraining", err)
		}
	})

	t.Run("MalformedCompletionIsUnknown", func(t *testing.T) {
		ctx, store, _, _, groupID := newParticipantScriptFixture(t, func(_ int, req *shardservice.ReplicatedRequest, state shardservice.ReplicatedMemberState) (*shardservice.ReplicatedResponse, error) {
			resp := makeCommandCompletionResponse(t, req, state, 2, replicatedstate.ResultApplied, 0)
			resp.Completion[len(resp.Completion)-1] ^= 0xff
			return resp, nil
		})
		err := store.CommitSingleGroup(ctx, groupID, 4, readTS, commitTS, nil, intents)
		if !errors.Is(err, distributedtxn.ErrCommitOutcomeUnknown) {
			t.Fatalf("err = %v, want ErrCommitOutcomeUnknown", err)
		}
	})
}

func TestStageIntentsPriorUnknownRetainsStagedRPCOnSubsequentConflict(t *testing.T) {
	key := EncodeDistributedKey("messages", "m2")
	intents := []distributedtxn.WriteIntent{{
		Op:    distributedtxn.WriteOpPut,
		Key:   key,
		Value: []byte(`{"id":"m2","n":2}`),
	}}
	readTS := hlc.Timestamp{WallTime: 100}
	commitTS := hlc.Timestamp{WallTime: 200}

	ctx, store, _, client, groupID := newParticipantScriptFixture(t, func(attempt int, req *shardservice.ReplicatedRequest, state shardservice.ReplicatedMemberState) (*shardservice.ReplicatedResponse, error) {
		if attempt == 1 {
			return nil, &raftservice.UnknownOutcomeError{Cause: raftservice.ErrServingFence}
		}
		return makeCommandCompletionResponse(t, req, state, 2, replicatedstate.ResultIntentBusy, 0), nil
	})
	err := store.StageIntents(ctx, groupID, 55, readTS, commitTS, intents)
	if err == nil {
		t.Fatal("expected conflict error")
	}
	if client.proposeHit.Load() != 2 {
		t.Fatalf("proposeHit = %d, want 2", client.proposeHit.Load())
	}
	g := store.getGroup(groupID)
	g.mu.RLock()
	st := g.stagedTxns[55]
	g.mu.RUnlock()
	if st == nil || !st.stagedRPC {
		t.Fatalf("stagedTxns[55] = %+v, want stagedRPC=true so ResolveIntent(abort) sends abort/fence", st)
	}
}

func TestReplicatedBackfillRemoteChunkPropagatesCleanupError(t *testing.T) {
	snapshot, _ := replicatedSQLTransactionFixture(t, true)
	var replicas [ServingReplicaCount]ReplicatedEndpoint
	route, ok := snapshot.ResolveReplicatedRoute("data", "all", replicas[:0])
	if !ok {
		t.Fatal("missing route")
	}
	endpoint := route.Replicas[0]
	state := shardservice.ReplicatedMemberState{
		Fence: shardservice.ReplicatedFence{
			Group:                route.Group,
			AllocationGeneration: route.AllocationGeneration,
			Command:              route.Command,
			MemberID:             endpoint.Member,
			StoreID:              endpoint.StoreID,
			NodeIncarnation:      endpoint.NodeIncarnation,
			Term:                 1,
		},
		LeaderID:          endpoint.Member,
		Commit:            1,
		Applied:           1,
		CheckpointApplied: 1,
	}
	cleanupErr := errors.New("cleanup transport failure")
	var proposes atomic.Int32
	client := &scriptParticipantClient{
		route: route,
		state: state,
		onPropose: func(attempt int, req *shardservice.ReplicatedRequest, s shardservice.ReplicatedMemberState) (*shardservice.ReplicatedResponse, error) {
			proposes.Add(1)
			if attempt == 1 {
				return makeCommandCompletionResponse(t, req, s, 2, replicatedstate.ResultApplied, 0), nil
			}
			return nil, cleanupErr
		},
	}
	exec, err := NewReplicatedExecutor(client, 1, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	exec.leaderHints.publish(route, endpoint, state)
	ctx, err := serviceauthz.WithAuthority(context.Background(), serviceauthz.Authority{Node: [16]byte{1}, Generation: 1})
	if err != nil {
		t.Fatal(err)
	}
	profile, ok := snapshot.replicatedTableProfile("messages")
	if !ok {
		t.Fatal("missing messages profile")
	}
	tenant := []byte("backfill-tenant")
	tenantDigest := requestledger.Digest(sha256.Sum256(tenant))
	var seq uint64
	nextKey := func(_ raftmember.GroupKey, _ replication.Digest) requestledger.RequestKey {
		seq++
		var id requestledger.RequestID
		id[0] = byte(seq)
		StampNewRequestID(&id)
		return requestledger.RequestKey{
			Scope: requestledger.ScopeLocalInstall, Principal: requestledger.PrincipalID{1},
			Request: id, TenantDigest: tenantDigest, IssuerEpoch: 1, IssuerSequence: seq,
			IssuerLane: requestledger.IssuerLane{1},
		}
	}
	pk := EncodeDistributedKey("messages", "m1")[len("messages")+2:]
	doc := []byte(`{"id":"m1","n":1}`)
	docDigest := sha256.Sum256(doc)
	got := commitReplicatedBackfillRemoteChunk(
		ctx, exec, route, profile, route, profile.Relation, 8,
		[]replicatedBackfillEntry{{
			basePK: pk, baseDigest: docDigest, baseDocLen: uint64(len(doc)),
			entryKey: pk, locatorValue: []byte(`["m1"]`),
			indexScope: distributedtxn.IntentScope{Start: 0, End: 256},
		}},
		tenant,
		nextKey,
		IndexMetadata{Table: "messages", Name: "idx_m"},
	)
	if !errors.Is(got, cleanupErr) {
		t.Fatalf("got err = %v, want cleanupErr (%v)", got, cleanupErr)
	}
	if proposes.Load() != 2 {
		t.Fatalf("proposes = %d, want 2 (stage put + compensating delete)", proposes.Load())
	}
}

func TestIntentBucketSetInlineAndSpill(t *testing.T) {
	var set intentBucketSet
	for b := uint32(0); b < 8; b++ {
		if set.has(b) {
			t.Fatalf("unexpected bucket %d before add", b)
		}
		set.add(b)
		set.add(b)
		if !set.has(b) {
			t.Fatalf("missing inline bucket %d", b)
		}
	}
	if set.overflow != nil || set.len() != 8 {
		t.Fatalf("inline state overflow=%v len=%d, want nil/8", set.overflow != nil, set.len())
	}
	// Spill on 9th distinct bucket.
	set.add(100)
	if set.overflow == nil || set.len() != 9 {
		t.Fatalf("spilled state overflow=%v len=%d, want non-nil/9", set.overflow != nil, set.len())
	}
	for b := uint32(0); b < 8; b++ {
		if !set.has(b) {
			t.Fatalf("lost inline bucket %d after spill", b)
		}
	}
	if !set.has(100) || set.has(101) {
		t.Fatal("spilled membership mismatch")
	}
}
