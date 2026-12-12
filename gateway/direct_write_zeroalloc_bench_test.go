package gateway

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"sync/atomic"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/raftserve"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/requestledger"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/shardservice"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

var (
	benchSinkDigest replication.Digest
	benchSinkBool   bool
)

func BenchmarkValidateTypedQuery(b *testing.B) {
	ctx := context.Background()
	cases := []struct {
		name string
		q    Query
	}{
		{
			name: "Select",
			q: Query{
				SQL:        `SELECT "$doc" FROM messages WHERE id = ?`,
				Params:     []shardservice.Param{shardservice.StringParam("message-1")},
				ParamTypes: []sqldriver.ParamType{sqldriver.ParamTypeText},
				Class:      ClassInteractive,
			},
		},
		{
			name: "Insert",
			q: Query{
				SQL:        `INSERT INTO messages (id, n) VALUES (?, ?)`,
				Params:     []shardservice.Param{shardservice.StringParam("message-1"), shardservice.NumberParam("42")},
				ParamTypes: []sqldriver.ParamType{sqldriver.ParamTypeText, sqldriver.ParamTypeOther},
				Class:      ClassInteractive,
			},
		},
		{
			name: "Update",
			q: Query{
				SQL:        `UPDATE messages SET n = n + 1 WHERE id = ?`,
				Params:     []shardservice.Param{shardservice.StringParam("message-1")},
				ParamTypes: []sqldriver.ParamType{sqldriver.ParamTypeText},
				Class:      ClassInteractive,
			},
		},
	}
	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			if err := validateTypedQuery(ctx, &tc.q); err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				if err := validateTypedQuery(ctx, &tc.q); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkRequestDigest(b *testing.B) {
	singleUntyped := []Query{{
		SQL:    "UPDATE messages SET n = n + ? WHERE id = ?",
		Params: []shardservice.Param{shardservice.NumberParam("1"), shardservice.StringParam("message-1")},
		Class:  ClassInteractive,
	}}
	singleTyped := []Query{{
		SQL:        "UPDATE messages SET n = n + ? WHERE id = ?",
		Params:     []shardservice.Param{shardservice.NumberParam("1"), shardservice.StringParam("message-1")},
		ParamTypes: []sqldriver.ParamType{sqldriver.ParamTypeOther, sqldriver.ParamTypeText},
		Class:      ClassInteractive,
	}}
	batch16 := durableSQLPerfQueries(16)
	batch64 := durableSQLPerfQueries(64)

	b.Run("SingleUntyped", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			benchSinkDigest = replicatedSQLTransactionRequestDigest(singleUntyped)
		}
	})
	b.Run("SingleTyped", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			benchSinkDigest = replicatedSQLTransactionRequestDigest(singleTyped)
		}
	})
	b.Run("Batch16", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			benchSinkDigest = replicatedSQLTransactionRequestDigest(batch16)
		}
	})
	b.Run("Batch64", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			benchSinkDigest = replicatedSQLTransactionRequestDigest(batch64)
		}
	})
}

func BenchmarkDirectMutationFingerprint(b *testing.B) {
	req := directMutationAllocationFixture(b)
	var ws directMutationEncodeWorkspace
	_, control, err := appendReplicatedDirectMutationCommandPrepared(make([]byte, 0, 512), &ws, req)
	if err != nil {
		b.Fatal(err)
	}
	controlBytes, err := distributedtxn.AppendReplicatedCommand(ws.control[:0], control)
	if err != nil {
		b.Fatal(err)
	}
	keyDigest, err := requestledger.KeyDigest(req.Key)
	if err != nil {
		b.Fatal(err)
	}

	b.Run("Standalone", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			benchSinkDigest = directMutationFingerprint(keyDigest, req.RequestDigest, controlBytes)
		}
	})
	b.Run("EncodePrepared", func(b *testing.B) {
		dst := make([]byte, 0, 1024)
		b.ReportAllocs()
		for b.Loop() {
			var encErr error
			dst, _, encErr = appendReplicatedDirectMutationCommandPrepared(dst[:0], &ws, req)
			if encErr != nil {
				b.Fatal(encErr)
			}
		}
	})
	b.Run("EncodeUnprepared", func(b *testing.B) {
		dst := make([]byte, 0, 1024)
		b.ReportAllocs()
		for b.Loop() {
			var encErr error
			dst, _, encErr = appendReplicatedDirectMutationCommand(dst[:0], req)
			if encErr != nil {
				b.Fatal(encErr)
			}
		}
	})
}

type benchDirectProposalClient struct {
	state      shardservice.ReplicatedMemberState
	applied    atomic.Uint64
	completion []byte
	digest     [sha256.Size]byte
}

func (c *benchDirectProposalClient) DoReplicated(
	ctx context.Context,
	endpoint ReplicatedEndpoint,
	request *shardservice.ReplicatedRequest,
) (*shardservice.ReplicatedResponse, error) {
	dst := new(shardservice.ReplicatedResponse)
	if err := c.DoReplicatedInto(ctx, endpoint, request, dst, nil); err != nil {
		return nil, err
	}
	return dst, nil
}

func (c *benchDirectProposalClient) DoReplicatedInto(
	_ context.Context,
	_ ReplicatedEndpoint,
	request *shardservice.ReplicatedRequest,
	dst *shardservice.ReplicatedResponse,
	payloadBuf *[]byte,
) error {
	if request.Operation == shardservice.ReplicatedProbe {
		*dst = shardservice.ReplicatedResponse{
			Kind:     shardservice.ReplicatedHandshake,
			HasState: true,
			State:    c.state,
		}
		return nil
	}
	applied := c.applied.Add(1)
	state := c.state
	state.Commit = applied
	state.Applied = applied
	state.CheckpointApplied = applied
	var completion []byte
	if payloadBuf != nil {
		*payloadBuf = append((*payloadBuf)[:0], c.completion...)
		completion = *payloadBuf
	} else {
		completion = append([]byte(nil), c.completion...)
	}
	*dst = shardservice.ReplicatedResponse{
		Kind:          shardservice.ReplicatedCompletion,
		HasState:      true,
		State:         state,
		RequestDigest: c.digest,
		Outcome: raftserve.Outcome{
			Code:                      raftserve.OutcomeCompletion,
			AppliedIndex:              applied,
			CompletionAppliedSequence: 1,
			CompletionBytes:           len(completion),
		},
		Completion: completion,
	}
	return nil
}

func BenchmarkPreparedDirect(b *testing.B) {
	snapshot, planner := replicatedSQLTransactionFixture(b, true)
	oldRow := []byte(`{"id":"message-1","n":41}`)
	_, data := attachReplicatedSQLIndexedReadClient(b, snapshot, oldRow)
	executor := &DurableSQLRequestExecutor{planner: planner, data: data, singleFast: true}
	tenant := []byte("bench-prepared-direct")
	key := preparedDirectTestKey(tenant)
	ctx, err := serviceauthz.WithAuthority(
		context.Background(), serviceauthz.Authority{Node: [16]byte{7}, Generation: 1},
	)
	if err != nil {
		b.Fatal(err)
	}

	untypedQueries := []Query{{
		SQL:    `UPDATE messages SET n = n + 1 WHERE id = ?`,
		Params: []shardservice.Param{shardservice.StringParam("message-1")},
		Class:  ClassInteractive,
	}}
	typedQueries := []Query{{
		SQL:        `UPDATE messages SET n = n + 1 WHERE id = ?`,
		Params:     []shardservice.Param{shardservice.StringParam("message-1")},
		ParamTypes: []sqldriver.ParamType{sqldriver.ParamTypeText},
		Class:      ClassInteractive,
	}}

	// Warm caches and leader hints.
	plan, err := executor.PrepareDirect(ctx, key, tenant, untypedQueries)
	if err != nil {
		b.Fatal(err)
	}
	if _, err := executor.PrepareDirect(ctx, key, tenant, typedQueries); err != nil {
		b.Fatal(err)
	}

	b.Run("PrepareDirect_UpdateUntyped", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			p, err := executor.PrepareDirect(ctx, key, tenant, untypedQueries)
			if err != nil || p == nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("PrepareDirect_UpdateTyped", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			p, err := executor.PrepareDirect(ctx, key, tenant, typedQueries)
			if err != nil || p == nil {
				b.Fatal(err)
			}
		}
	})

	targets := []ReplicatedTransactionTarget{plan.Target}
	b.Run("EligibleCheck_Update", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			benchSinkBool = preparedDirectEligibleWithSnapshot(snapshot, untypedQueries, targets)
			if !benchSinkBool {
				b.Fatal("expected eligible")
			}
		}
	})

	// Build a fast DoReplicatedInto mock for ExecutePreparedDirect.
	encoded, control, err := appendReplicatedDirectMutationCommand(nil, ReplicatedDirectMutation{
		Key:           plan.Key,
		RequestDigest: plan.RequestDigest,
		Tenant:        tenant,
		Target:        plan.Target,
	})
	if err != nil {
		b.Fatal(err)
	}
	view, err := replication.OpenCommand(encoded)
	if err != nil {
		b.Fatal(err)
	}
	payload := transactionOrchestratorResult(
		control.Role, control.Operation, plan.Key.IssuerSequence, 1,
	)
	payload[2] |= 1
	binary.LittleEndian.PutUint64(payload[16:24], 1)
	completion := appendTransactionOrchestratorCompletion(
		view, replicatedstate.ResultApplied, payload[:], 1,
	)
	endpoint := plan.Target.Route.Replicas[0]
	state := shardservice.ReplicatedMemberState{
		Fence: shardservice.ReplicatedFence{
			Group:                plan.Target.Route.Group,
			AllocationGeneration: plan.Target.Route.AllocationGeneration,
			Command:              plan.Target.Route.Command,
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
	mockClient := &benchDirectProposalClient{
		state:      state,
		completion: completion,
		digest:     replicatedRequestDigest(encoded),
	}
	mockClient.applied.Store(1)
	execData, err := NewReplicatedExecutor(mockClient, 3, time.Minute)
	if err != nil {
		b.Fatal(err)
	}
	execData.leaderHints.publish(plan.Target.Route, endpoint, state)
	execRunner := &DurableSQLRequestExecutor{planner: planner, data: execData, singleFast: true}
	if _, err := execRunner.ExecutePreparedDirect(ctx, key, tenant, untypedQueries, plan, false); err != nil {
		b.Fatal(err)
	}

	b.Run("ExecutePreparedDirect_Update", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			res, err := execRunner.ExecutePreparedDirect(ctx, key, tenant, untypedQueries, plan, false)
			if err != nil || !res.Direct {
				b.Fatal(err)
			}
		}
	})
}

type benchParticipantMockClient struct {
	route   ReplicatedRoute
	state   shardservice.ReplicatedMemberState
	applied atomic.Uint64
	value   []byte
}

func (c *benchParticipantMockClient) DoReplicated(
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
			Kind:        shardservice.ReplicatedReadFound,
			HasState:    true,
			State:       state,
			ReadApplied: state.Applied,
			Value:       bytes.Clone(c.value),
		}, nil
	case shardservice.ReplicatedPropose:
		view, err := replication.OpenCommand(request.Command)
		if err != nil {
			return nil, err
		}
		control, err := distributedtxn.OpenReplicatedCommand(view.TransactionBytes())
		if err != nil {
			return nil, err
		}
		applied := c.applied.Add(1)
		state.Commit = applied
		state.Applied = applied
		state.CheckpointApplied = applied
		payload := transactionOrchestratorResult(control.Role, control.Operation, control.ExpectedRevision, 1)
		payload[2] |= 1
		binary.LittleEndian.PutUint64(payload[16:24], 1)
		completion := appendTransactionOrchestratorCompletion(view, replicatedstate.ResultApplied, payload[:], applied)
		return &shardservice.ReplicatedResponse{
			Kind:          shardservice.ReplicatedCompletion,
			HasState:      true,
			State:         state,
			RequestDigest: replicatedRequestDigest(request.Command),
			Outcome: raftserve.Outcome{
				Code:                      raftserve.OutcomeCompletion,
				AppliedIndex:              applied,
				CompletionAppliedSequence: applied,
				CompletionBytes:           len(completion),
			},
			Completion: completion,
		}, nil
	default:
		return nil, ErrReplicatedTransaction
	}
}

func BenchmarkParticipantStore(b *testing.B) {
	b.Run("TxnReadLogCycle_4Reads", func(b *testing.B) {
		g := &replicatedParticipantGroup{
			keyIdx:       make(map[string]uint32),
			stagedTxns:   make(map[uint64]*replicatedStagedTxn),
			resolvedTxns: make(map[uint64]bool),
		}
		keys := [][]byte{
			EncodeDistributedKey("messages", "k1"),
			EncodeDistributedKey("messages", "k2"),
			EncodeDistributedKey("messages", "k3"),
			EncodeDistributedKey("messages", "k4"),
		}
		val := []byte(`{"id":"k1","n":42}`)
		nowNano := time.Now().UnixNano()
		var txnID uint64 = 1
		// Warm txnReadLog pool.
		g.recordTxnReadLocked(txnID, keys[0], true, val, replicatedKeyKindString, nowNano)
		releaseTxnReadLog(g.takeTxnReadsLocked(txnID))

		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			txnID++
			for _, k := range keys {
				g.recordTxnReadLocked(txnID, k, true, val, replicatedKeyKindString, nowNano)
			}
			for _, k := range keys {
				if _, ok := g.txnReadLocked(txnID, k); !ok {
					b.Fatal("missing recorded read")
				}
			}
			reads := g.takeTxnReadsLocked(txnID)
			if reads.len() != len(keys) {
				b.Fatalf("reads len=%d", reads.len())
			}
			for _, k := range keys {
				if _, ok := reads.lookup(k); !ok {
					b.Fatal("missing handed-off read")
				}
			}
			releaseTxnReadLog(reads)
		}
	})

	b.Run("ReadAndCommit1PC", func(b *testing.B) {
		snapshot, _ := replicatedSQLTransactionFixture(b, true)
		var replicas [ServingReplicaCount]ReplicatedEndpoint
		route, ok := snapshot.ResolveReplicatedRoute("data", "all", replicas[:0])
		if !ok {
			b.Fatal("missing route")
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
		client := &benchParticipantMockClient{
			route: route,
			state: state,
			value: []byte(`{"id":"message-1","n":41}`),
		}
		client.applied.Store(1)
		exec, err := NewReplicatedExecutor(client, 3, time.Minute)
		if err != nil {
			b.Fatal(err)
		}
		exec.leaderHints.publish(route, endpoint, state)
		auth := serviceauthz.Authority{Node: [16]byte{7}, Generation: 1}
		store, err := NewReplicatedShardParticipantStore(ReplicatedShardParticipantStoreOptions{
			Catalog:   NewCatalogHolder(snapshot),
			Executor:  exec,
			Authority: auth,
			Tenant:    []byte("bench-participant"),
		})
		if err != nil {
			b.Fatal(err)
		}
		ctx, err := serviceauthz.WithAuthority(context.Background(), auth)
		if err != nil {
			b.Fatal(err)
		}
		groupID := DistributedShardGroupID(route.Distribution, route.Shard)
		key1 := EncodeDistributedKey("messages", "message-1")
		key2 := EncodeDistributedKey("messages", "message-2")
		newVal := []byte(`{"id":"message-2","n":42}`)
		readKeys := [][]byte{key1}
		intents := []distributedtxn.WriteIntent{{
			Op:    distributedtxn.WriteOpPut,
			Key:   key2,
			Value: newVal,
		}}

		var txnID uint64 = 100
		wall := time.Now().UnixNano()
		// Warm once.
		cut := hlc.NewClosedReadCut(hlc.Timestamp{WallTime: wall})
		if _, err := store.ReadMVCC(ctx, groupID, key1, cut, txnID); err != nil {
			b.Fatal(err)
		}
		wall += 10
		if err := store.CommitSingleGroup(ctx, groupID, txnID, cut.ReadTS, hlc.Timestamp{WallTime: wall}, readKeys, intents); err != nil {
			b.Fatal(err)
		}

		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			txnID++
			wall += 10
			readTS := hlc.Timestamp{WallTime: wall}
			if _, err := store.ReadMVCC(ctx, groupID, key1, hlc.NewClosedReadCut(readTS), txnID); err != nil {
				b.Fatal(err)
			}
			wall += 10
			commitTS := hlc.Timestamp{WallTime: wall}
			if err := store.CommitSingleGroup(ctx, groupID, txnID, readTS, commitTS, readKeys, intents); err != nil {
				b.Fatal(err)
			}
		}
	})
}
