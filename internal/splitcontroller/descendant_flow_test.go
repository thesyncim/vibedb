package splitcontroller

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibedb/autosplit"
	"github.com/thesyncim/vibedb/clusterdriver"
	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftstore"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/rangesplit"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/pkg/hlc"
	"github.com/thesyncim/vibedb/store/durable"
)

// runFullControllerSplit executes one complete online split through splitcontroller
// (Reconcile + CompositeShardActionExecutor + LocalSourceActions + LocalChildActions
// + ExecutePublishCatalog + ExecuteCertifiedPruneRetained + TerminalSplitOperationRetirer).
func runFullControllerSplit(
	t testing.TB,
	catalogAuth *e2eCatalogAuthority,
	source *e2eShard,
	dist distribution.DistributionName,
	rightShard distribution.ShardID,
	rightAlloc distribution.ShardAllocationGeneration,
	rightEndpoint distribution.EndpointID,
	rightGroupNum byte,
	splitPoint distribution.KeyspacePoint,
	indexRelations []clusterdriver.ReplicatedShardRelationIdentity,
	indexProfiles []rangesplit.RelationProfile,
	onMidBackfill func(),
	onMidPrune func(),
	crashMidSplit bool,
	crashPrePrune bool,
	crashMidReclaim bool,
	faults *e2eReleaseFaults,
) *e2eShard {
	t.Helper()
	ctx := t.Context()
	manifest, ok := catalogAuth.current.Manifest(dist)
	if !ok {
		t.Fatal("missing manifest")
	}
	srcState := source.currentState(t)
	srcManifestDigest, err := source.machine.RelationManifestDigest()
	if err != nil {
		t.Fatal(err)
	}

	sourceIdent := autosplit.SourceIdentity{
		Distribution: dist, Shard: distribution.ShardID(srcState.Binding.Shard),
		AllocationGeneration: distribution.ShardAllocationGeneration(srcState.Binding.AllocationGeneration),
		OwnershipEpoch:       distribution.OwnershipEpoch(srcState.Binding.OwnershipEpoch),
		RoutingVersion:       manifest.Version(),
		Range:                srcState.Binding.OwnedRange,
		BucketBits:           e2eBucketBits,
	}
	splitPlan, err := autosplit.PlanSplit(manifest, autosplit.SplitRequest{
		Recommendation: autosplit.Recommendation{
			Source: sourceIdent, WindowSequence: 1, Kind: autosplit.RecommendationBinarySplit,
			Boundaries: [2]distribution.KeyspacePoint{splitPoint}, BoundaryCount: 1,
			CandidateBin: 32, CurrentPressurePPM: 950_000,
			PredictedPressurePPM: 700_000, BenefitPPM: 250_000,
		},
		RetainChild: 0, NextRoutingVersion: manifest.Version() + 1,
		AllocationHighWater: rightAlloc - 1,
		Destinations: []autosplit.Destination{{
			Shard: rightShard, AllocationGeneration: rightAlloc,
			Leaders: []distribution.EndpointID{rightEndpoint}, OwnershipEpoch: sourceIdent.OwnershipEpoch + 1,
		}},
	})
	if err != nil {
		t.Fatalf("PlanRangeSplit: %v", err)
	}
	partitioner, err := rangesplit.NewPartitioner(splitPlan, "docs", []string{"/id"}, e2eBucketBits)
	if err != nil {
		t.Fatalf("NewPartitioner: %v", err)
	}
	baseOnly := partitioner
	if len(indexProfiles) > 0 {
		partitioner, err = partitioner.BindRelations(rangesplit.BundleProfile{
			SchemaGeneration: srcState.Binding.SchemaGeneration,
			SourceManifest:   srcManifestDigest,
			ChildManifests:   [][32]byte{srcManifestDigest, srcManifestDigest},
			Relations:        indexProfiles,
		})
		if err != nil {
			t.Fatalf("BindRelations: %v", err)
		}
	}

	rightIdent, _ := splitPlan.ChildIdentity(1)
	walID := raftstore.Identity{
		ClusterID: testID(1), ClusterIncarnation: testID(2),
		Distribution: string(dist), Shard: string(rightShard),
		AllocationGeneration: uint64(rightAlloc),
		ShardIncarnation:     testID(10 + rightGroupNum),
		GroupID:              testID(20 + rightGroupNum),
		MemberID:             1, StoreID: testID(30 + rightGroupNum),
	}
	authority := clusterdriver.ReplicatedAuthorityProfile{
		ActivePolicyGeneration: 1, ProtectionEpoch: 1,
		OwnershipEpoch: uint64(rightIdent.OwnershipEpoch), SchemaGeneration: 1,
		RoutingVersion: uint64(splitPlan.Manifest().Version()), RouteGeneration: catalogAuth.current.Generation() + 1,
	}
	childSQLBinding, err := raftmember.BindingForNewWAL(walID, 1, authority)
	if err != nil {
		t.Fatal(err)
	}
	replicaRoot := filepath.Join(t.TempDir(), "replica-1")
	childSQL := clusterdriver.ReplicatedShardStoreIdentity{
		Binding: childSQLBinding, LogID: testID(50 + rightGroupNum),
		UserTable: "docs", Relations: indexRelations,
		RelationManifestDigest: srcManifestDigest,
	}
	target := ChildTarget{
		Child: 1, Endpoint: rightEndpoint, ReplicaSetVersion: 1,
		RelationManifestDigest: srcManifestDigest,
		WAL:                    walID, TopologyRecoveryEpoch: 1, Authority: authority,
		SQL: childSQL,
		Replicas: []ChildReplicaTarget{{
			Member: 1, Node: testID(20 + rightGroupNum), StoreID: walID.StoreID,
			NodeIncarnation: 1,
			Endpoint:        distribution.EndpointID(string(rightEndpoint) + "-peer"),
			NativeEndpoint:  rightEndpoint,
			ControlEndpoint: distribution.EndpointID(string(rightEndpoint) + "-control"),
			SnapshotAddress: fmt.Sprintf("127.0.0.1:%d", 9200+int(rightGroupNum)),
			WAL:             walID,
			RuntimeRoot:     replicaRoot,
			WALPath:         filepath.Join(replicaRoot, "child.wal"),
			SQLPath:         filepath.Join(replicaRoot, "child.vdb"),
			SQL:             childSQL,
			Apply: clusterdriver.ReplicatedApplyIdentity{
				Storage:          "apply-1",
				CaptureStorage:   "capture-1",
				ValidationDigest: sha256.Sum256([]byte("e2e-apply-validation")),
				MaxSessions:      128, RetryWindow: 8,
				Placement: clusterdriver.ReplicatedPlacementProfile{
					ShardKeys: []string{"/id"},
					Range:     rightIdent.Range,
				},
			},
			CertificateDigest: sha256.Sum256([]byte("e2e-cert")),
		}},
	}
	if len(indexRelations) > 1 {
		// A recipe that routes only the base relation would move base rows
		// without their index rows; admission must refuse it.
		if _, err := NewPlan(catalogAuth.current, splitPlan, baseOnly, []ChildTarget{target}); !errors.Is(err, ErrInvalidPlan) {
			t.Fatalf("base-only recipe for an index bundle: %v", err)
		}
	}
	plan, err := NewPlan(catalogAuth.current, splitPlan, partitioner, []ChildTarget{target})
	if err != nil {
		t.Fatalf("NewPlan: %v", err)
	}
	if plan.RecipeRelationCount() != max(1, len(indexRelations)) {
		t.Fatalf("plan recipe routes %d relations, child owns %d", plan.RecipeRelationCount(), len(indexRelations))
	}
	source.bindOperation(plan.OperationID())

	// Open durable runtime stores for source and non-retained child.
	srcStoreDir := t.TempDir()
	srcStore, err := OpenDurableRuntimeStore(srcStoreDir, plan.OperationID(), srcManifestDigest)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = srcStore.Close() })
	srcActions, err := srcStore.NewLocalSourceActions(source.machine, source.capture)
	if err != nil {
		t.Fatal(err)
	}

	childDir := t.TempDir()
	childSys, childSysF := e2eOpenTable(t, childDir, "system", durable.Options{OpaqueValues: true}, true)
	childBase, childBaseF := e2eOpenTable(t, childDir, "docs", durable.Options{
		MaxDocumentBytes: 4096, MaxBatchDocuments: 64, MaxBatchBytes: 256 << 10,
	}, true)
	childCap, childCapF := e2eOpenTable(t, childDir, replicatedstate.TransitionCaptureTableName, e2eCaptureOptions(), true)
	childFiles := []*os.File{childSysF, childBaseF, childCapF}
	childCols := []*durable.Table{childBase}
	childRelNames := []string{"docs"}
	if source.indexProfile != nil {
		childIdx, childIdxF := e2eOpenTable(t, childDir, "docs_idx_email", durable.Options{
			MaxDocumentBytes: 4096, MaxBatchDocuments: 64, MaxBatchBytes: 256 << 10,
		}, true)
		childCols = append(childCols, childIdx)
		childRelNames = append(childRelNames, "docs_idx_email")
		childFiles = append(childFiles, childIdxF)
	}

	childStore, err := OpenDurableRuntimeStore(t.TempDir(), plan.OperationID(), srcManifestDigest)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = childStore.Close() })
	var childActions *LocalChildActions
	if len(childCols) > 1 {
		childActions, err = childStore.NewLocalChildBundleActions(childCols, 0)
	} else {
		childActions, err = childStore.NewLocalChildActions(childBase, 0)
	}
	if err != nil {
		t.Fatal(err)
	}

	retireProposer := &e2eRetireProposer{t: t, shard: source, faults: faults}
	makeExec := func(sa *LocalSourceActions) (*CompositeShardActionExecutor, *CompositeShardActionExecutor) {
		srcExec, err := NewCompositeShardActionExecutor(CompositeShardActionExecutorOptions{
			Operation:     plan.OperationID(),
			Actions:       SourceSplitActionMask(),
			Source:        sa,
			Capture:       &e2eCaptureProposer{t: t, shard: source},
			TailSinks:     e2eTailResolver{retained: 0, child: 1, actions: childActions},
			Seal:          &e2eSealProposer{t: t, shard: source},
			Prune:         &e2ePruneProposer{t: t, shard: source, store: srcStore, plan: plan},
			RetireFactory: retireProposer,
			PruneLimits: rangesplit.RetainedPruneLimits{
				MaxKeys: 2, MaxKeyBytes: 1024, MaxScanRows: 16,
			},
			ArtifactChunkBytes: rangesplit.MinChildArtifactChunkBytes,
		})
		if err != nil {
			t.Fatal(err)
		}
		childExec, err := NewCompositeShardActionExecutor(CompositeShardActionExecutorOptions{
			Operation: plan.OperationID(),
			Actions:   actionBit(ActionStageChild),
			Child:     1,
			Stage:     e2eStageExecutor{source: sa, child: childActions},
		})
		if err != nil {
			t.Fatal(err)
		}
		return srcExec, childExec
	}
	srcExec, childExec := makeExec(srcActions)

	// Open the topology session BEFORE capture activation so cutState matches
	// the exact prior cut when ProposeSourceCaptureActivation applies.
	if !source.topoOpened {
		source.topoEpoch = source.openSession(t, replication.CommandAuthorityTopology, source.topoTenant, source.topoClient)
		source.topoSeq = 1
		source.topoOpened = true
	}

	var rightChild *e2eShard
	var cutClock hlc.Timestamp
	var childObs *ChildObservation
	olderDrained := false
	midBackfillRan := false
	midPruneRan := false
	crashedMidSplit := false
	crashedPrePrune := false

	buildObservation := func() Observation {
		st := source.currentState(t)
		obs := Observation{
			Catalog:             catalogAuth.current,
			SourceState:         st,
			SourceStatus:        testLeaderStatus(st),
			SourceServing:       source.servingState(t),
			OlderCatalogDrained: olderDrained,
		}
		if capAct, ok := source.machine.ActiveTransitionCapture().(*rangesplit.SourceCapture); ok && capAct != nil {
			obs.Capture = capAct
			obs.CaptureHead = capAct.Head()
		}
		if art, _, ok, err := srcStore.LoadChildArtifacts(plan.partitioner); err != nil {
			t.Fatal(err)
		} else if ok {
			obs.Artifacts = &art
			if stage, ok, err := childActions.Observe(plan, art, 1); err != nil {
				t.Fatal(err)
			} else if ok {
				obs.Stages[1] = &stage
			}
		}
		if tail, _, ok, err := srcStore.LoadTailCursor(plan.partitioner); err != nil {
			t.Fatal(err)
		} else if ok {
			obs.Tail = &tail
		}
		if cert, _, ok, err := srcStore.LoadCutoverCertificate(plan.partitioner); err != nil {
			t.Fatal(err)
		} else if ok {
			obs.Certificate = &cert
			if prune, _, ok, err := srcStore.LoadRetainedPrune(plan.partitioner, cert); err != nil {
				t.Fatal(err)
			} else if ok {
				obs.Prune = &prune
			}
			if olderDrained {
				obs.RetainedPruneCertificate = testRetainedPruneCertificate(t, plan, catalogAuth.current, cert)
			}
		}
		obs.Children[1] = childObs
		obs.Release = source.release(t, plan.OperationID())
		return obs
	}

	var lastAction Action
	var lastErr error
	for step := 0; step < 2048; step++ {
		obs := buildObservation()
		action, err := plan.Reconcile(obs)
		lastAction, lastErr = action, err
		if faults != nil && faults.observe != nil && olderDrained {
			faults.observe(plan, obs, action, err)
			if source.currentState(t).Applied != obs.SourceState.Applied {
				// The hook applied entries to the source; act on a fresh cut.
				continue
			}
		}
		if errors.Is(err, ErrSessionTransferRequired) {
			source.closeAllSessions(t)
			continue
		}
		if err != nil {
			t.Fatalf("step=%d Reconcile: %v", step, err)
		}
		switch action.Kind {
		case ActionStartCapture:
			if err := srcExec.ExecuteAuthorizedSplitAction(ctx, plan, obs, action); err != nil {
				t.Fatalf("ActionStartCapture: %v", err)
			}
			if crashMidSplit && !crashedMidSplit {
				crashedMidSplit = true
				beforeFactory := source.factoryCalls
				source.crashAndReopen(t)
				if source.factoryCalls != beforeFactory+1 {
					t.Fatalf("mid-split reopen did not invoke TransitionCaptureFactory: %d -> %d", beforeFactory, source.factoryCalls)
				}
				srcActions, err = srcStore.NewLocalSourceActions(source.machine, source.capture)
				if err != nil {
					t.Fatal(err)
				}
				srcExec, childExec = makeExec(srcActions)
			}
		case ActionBuildArtifacts:
			if err := srcExec.ExecuteAuthorizedSplitAction(ctx, plan, obs, action); err != nil {
				t.Fatalf("ActionBuildArtifacts: %v", err)
			}
			if onMidBackfill != nil && !midBackfillRan {
				midBackfillRan = true
				onMidBackfill()
			}
		case ActionStageChild:
			if err := childExec.ExecuteAuthorizedSplitAction(ctx, plan, obs, action); err != nil {
				t.Fatalf("ActionStageChild: %v", err)
			}
		case ActionCatchUpTail:
			if err := srcExec.ExecuteAuthorizedSplitAction(ctx, plan, obs, action); err != nil {
				t.Fatalf("ActionCatchUpTail: %v", err)
			}
		case ActionSealSource:
			if err := srcExec.ExecuteAuthorizedSplitAction(ctx, plan, obs, action); err != nil {
				t.Fatalf("ActionSealSource: %v", err)
			}
			// Verify epoch N activation is retired from SplitCaptureActivation()
			// while the finishable SourceCapture stays attached for post-seal prune!
			if _, found := source.machine.SplitCaptureActivation(); found {
				t.Fatal("SplitCaptureActivation still active after ActionSealSource")
			}
			if source.machine.ActiveTransitionCapture() == nil {
				t.Fatal("SourceCapture prematurely detached on ActionSealSource")
			}
		case ActionCertifyCutover:
			if err := srcExec.ExecuteAuthorizedSplitAction(ctx, plan, obs, action); err != nil {
				t.Fatalf("ActionCertifyCutover: %v", err)
			}
		case ActionActivateChild:
			// Initialize the real durable replicatedstate.Machine for the non-retained child!
			cert := *obs.Certificate
			childTxn, err := durable.NewTxnLog(childDir, durable.TxnLogOptions{})
			if err != nil {
				t.Fatal(err)
			}
			childBinding := replicatedstate.Binding{
				ClusterID: walID.ClusterID, ClusterIncarnation: walID.ClusterIncarnation,
				TopologyRecoveryEpoch: 1,
				Distribution:          string(dist), Shard: string(rightShard),
				AllocationGeneration: uint64(rightAlloc),
				ShardIncarnation:     walID.ShardIncarnation, GroupID: walID.GroupID,
				ActivePolicyGeneration: 1, ProtectionEpoch: 1,
				OwnershipEpoch: uint64(rightIdent.OwnershipEpoch), SchemaGeneration: 1,
				RoutingVersion: uint64(splitPlan.Manifest().Version()), RouteGeneration: catalogAuth.current.Generation() + 1,
				OwnedRange: rightIdent.Range,
			}
			maxDocs, err := replicatedstate.RequiredBundleTransactionDocuments(64*len(childCols), 8, true)
			if err != nil {
				t.Fatal(err)
			}
			childShard := &e2eShard{
				dir:           childDir,
				binding:       childBinding,
				bootstrap:     e2eBootstrapSnapshot(),
				system:        childSys,
				relations:     childCols,
				relationNames: childRelNames,
				indexProfile:  source.indexProfile,
				placement:     rightIdent.Range,
				openBaseRange: rightIdent.Range,
				capture:       childCap,
				txnLog:        childTxn,
				files:         childFiles,
				term:          2,
				userClient:    replication.ID128(testID(40 + rightGroupNum)),
			}
			t.Cleanup(childShard.closeAll)
			childShard.machineOpts = replicatedstate.Options{
				MaxSessions: 128, RetryWindow: 8,
				TransitionCaptureTarget: replicatedstate.TransitionCaptureTarget{
					Name: replicatedstate.TransitionCaptureTableName, Table: childCap,
				},
				TransitionCaptureFactory: childShard.makeCaptureFactory(),
				TxnLimits: durable.TxnLimits{
					MaxTables: 2 + len(childCols), MaxDocuments: maxDocs, MaxBytes: 64 << 20,
				},
			}
			stageRaw, err := rangesplit.AppendChildStageCursor(nil, obs.Stages[1])
			if err != nil {
				t.Fatal(err)
			}
			stage, err := rangesplit.NewChildStageBundleWithOptions(
				plan.partitioner, obs.Artifacts.Children[1], childCols, stageRaw, rangesplit.ChildStageOptions{},
			)
			if err != nil {
				t.Fatal(err)
			}
			var childMachine *replicatedstate.Machine
			if len(childCols) == 1 {
				childMachine, _, _, err = stage.InitializeReplicatedChild(cert, rangesplit.ChildActivationTarget{
					Binding:         childBinding,
					StaticBootstrap: childShard.bootstrap,
					System:          e2eRelationTarget(childSys, true, nil),
					User:            replicatedstate.UserTable{Name: "docs", Target: e2eRelationTarget(childBase, false, nil)},
					TxnLog:          childTxn,
					MachineOptions:  childShard.machineOpts,
				})
			} else {
				idxVal := &e2eGlobalIndexValidator{profile: *source.indexProfile, owned: rightIdent.Range}
				childMachine, _, _, err = stage.InitializeReplicatedChildBundle(cert, rangesplit.ChildBundleActivationTarget{
					Binding:         childBinding,
					StaticBootstrap: childShard.bootstrap,
					System:          e2eRelationTarget(childSys, true, nil),
					Relations: []replicatedstate.RelationTable{
						{Relation: 1, Kind: replicatedstate.RelationJSON, Name: "docs", Target: e2eRelationTarget(childBase, false, nil)},
						{Relation: 2, Kind: replicatedstate.RelationGlobalIndex, Name: "docs_idx_email", GlobalIndex: *source.indexProfile, Target: e2eRelationTarget(childCols[1], false, idxVal)},
					},
					TxnLog:         childTxn,
					MachineOptions: childShard.machineOpts,
				})
			}
			if err != nil {
				t.Fatalf("InitializeReplicatedChild: %v", err)
			}
			// The child continues the parent's commit clock from the cut, so
			// no key's timestamp regresses across the split.
			cutClock = cert.CommitClock()
			if cutClock.IsEmpty() || childMachine.CommitClock() != cutClock ||
				source.machine.CommitClock().Less(cutClock) {
				t.Fatalf("child clock = %v, certificate = %v, parent = %v",
					childMachine.CommitClock(), cutClock, source.machine.CommitClock())
			}
			childShard.machine = childMachine
			childShard.nextIndex = childShard.currentState(t).Applied + 1
			rightChild = childShard

			applyProfile := clusterdriver.ReplicatedApplyCapacityProfile{
				Binding: target.SQL.Binding, Initialized: true,
				RelationManifestDigest: target.RelationManifestDigest,
				Applied:                cert.SourceCut().Applied,
				SessionEpochHighWater:  cert.SourceCut().Applied,
				MaxSessions:            128, RetryWindow: 8,
			}
			childObs = &ChildObservation{
				Child:           1,
				Phase:           ChildPhaseRuntimeAdopted,
				ApplyIdentity:   target.Replicas[0].Apply,
				ApplyProfile:    applyProfile,
				WALBinding:      target.SQL.Binding,
				RuntimeIdentity: testRuntimeIdentity(target),
				ReadyReplicas:   testReadyServingStates(target, applyProfile, int(plan.leaderCounts[1]), cert.SourceCut().Applied),
			}
		case ActionPublishCatalog:
			if err := ExecutePublishCatalog(ctx, plan, obs, catalogAuth); err != nil {
				t.Fatalf("ExecutePublishCatalog: %v", err)
			}
		case ActionAwaitCatalogDrain:
			olderDrained = true
		case ActionPruneRetained:
			if crashPrePrune && !crashedPrePrune {
				crashedPrePrune = true
				beforeFactory := source.factoryCalls
				source.crashAndReopen(t)
				if source.factoryCalls != beforeFactory+1 {
					t.Fatalf("pre-prune reopen did not re-attach SourceCapture: %d -> %d", beforeFactory, source.factoryCalls)
				}
				srcActions, err = srcStore.NewLocalSourceActions(source.machine, source.capture)
				if err != nil {
					t.Fatal(err)
				}
				srcExec, childExec = makeExec(srcActions)
				obs = buildObservation()
			}
			if faults != nil && faults.rebuildAfterPrune && !faults.rebuilt {
				if step, stepErr := plan.retainedSourceStep(obs); stepErr == nil && step == retainedStepRetire {
					// A fresh process holds no memory of the prune it ran.
					faults.rebuilt = true
					srcActions, err = srcStore.NewLocalSourceActions(source.machine, source.capture)
					if err != nil {
						t.Fatal(err)
					}
					srcExec, childExec = makeExec(srcActions)
				}
			}
			if err := srcExec.ExecuteAuthorizedSplitAction(ctx, plan, obs, action); err != nil {
				if !errors.Is(err, errE2EReleaseFault) {
					t.Fatalf("ActionPruneRetained: %v", err)
				}
				if faults.reopen {
					faults.reopen = false
					srcActions, err = srcStore.NewLocalSourceActions(source.machine, source.capture)
					if err != nil {
						t.Fatal(err)
					}
					srcExec, childExec = makeExec(srcActions)
				}
				continue
			}
			if onMidPrune != nil && !midPruneRan {
				midPruneRan = true
				onMidPrune()
			}
		case ActionComplete:
			// Completion is admitted only once the source shows the capture
			// retired and both operation sessions released.
			if release := source.release(t, plan.OperationID()); release.CaptureActive || release.PruneSession || release.CaptureSession {
				t.Fatalf("split completed with source state outstanding: %+v", release)
			}
			if retireProposer.proposals != 1 {
				t.Fatalf("retirement proposed %d times, want once", retireProposer.proposals)
			}
			if retireProposer.settlements == 0 {
				t.Fatal("operation sessions were never settled before completion")
			}
			// Terminal retirement only reclaims the retired backlog.
			if crashMidReclaim {
				// Reclaim 1 batch at a time and crash/reopen mid-reclamation!
				for i := 0; i < 64; i++ {
					done, err := srcActions.ReclaimRetiredCapture(plan, 1)
					if err != nil {
						t.Fatalf("ReclaimRetiredCapture step=%d: %v", i, err)
					}
					if done {
						break
					}
					beforeFactory := source.factoryCalls
					source.crashAndReopen(t)
					if source.factoryCalls != beforeFactory || source.machine.ActiveTransitionCapture() != nil {
						t.Fatalf("mid-reclaim reopen resurrected capture: factory %d->%d active=%v",
							beforeFactory, source.factoryCalls, source.machine.ActiveTransitionCapture())
					}
					srcActions, err = srcStore.NewLocalSourceActions(source.machine, source.capture)
					if err != nil {
						t.Fatal(err)
					}
				}
			} else {
				// Drive automatic finish & reclaim through TerminalSplitOperationRetirer + DynamicSplitData!
				data, err := NewDynamicSplitData(4)
				if err != nil {
					t.Fatal(err)
				}
				leaseRegistry, err := OpenRuntimeStoreRegistry(t.TempDir(), srcManifestDigest, 4, &runtimeTerminalAuthorityStub{
					operation: plan.OperationID(), proof: sha256.Sum256([]byte("terminal-proof")), terminal: true,
				})
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = leaseRegistry.Close() })
				lease, err := leaseRegistry.Acquire(plan.OperationID())
				if err != nil {
					t.Fatal(err)
				}
				if err := data.InstallSource(plan, plan.partitioner.Digest(), lease, srcActions, []rafttransport.NodeID{{1}}, nil); err != nil {
					t.Fatal(err)
				}
				retirer, err := NewTerminalSplitOperationRetirer(&splitOperationTerminalAuthorityStub{
					operation: plan.OperationID(), digest: plan.partitioner.Digest(),
					proof: sha256.Sum256([]byte("terminal-proof")), terminal: true,
				}, nil, nil, nil)
				if err != nil {
					// NewTerminalSplitOperationRetirer requires at least one live index; bind a DynamicShardActionGrants.
					grants, gErr := NewDynamicShardActionGrants(4)
					if gErr != nil {
						t.Fatal(gErr)
					}
					retirer, err = NewTerminalSplitOperationRetirer(&splitOperationTerminalAuthorityStub{
						operation: plan.OperationID(), digest: plan.partitioner.Digest(),
						proof: sha256.Sum256([]byte("terminal-proof")), terminal: true,
					}, nil, grants, nil)
					if err != nil {
						t.Fatal(err)
					}
				}
				if err := retirer.BindSplitData(data); err != nil {
					t.Fatal(err)
				}
				if err := retirer.RetireTerminalOperation(ctx, plan.OperationID(), plan.partitioner.Digest()); err != nil {
					t.Fatalf("RetireTerminalOperation: %v", err)
				}
			}
			if source.capture.Len() != 0 {
				t.Fatalf("retired capture not empty after terminal retirement: len=%d", source.capture.Len())
			}
			// The retained source carries no session of this operation, so
			// the next split of it can seal.
			userSessions := uint64(0)
			if source.userOpened {
				userSessions = 1
			}
			if st := source.currentState(t); st.SessionCount != userSessions {
				t.Fatalf("source sessions after terminal retirement = %d, want %d", st.SessionCount, userSessions)
			}
			if source.machine.ActiveTransitionCapture() != nil {
				t.Fatal("retired capture still attached after terminal retirement")
			}
			// Crash & reopen post-reclaim: factory MUST NOT be invoked for retired epoch!
			beforeFactory := source.factoryCalls
			source.crashAndReopen(t)
			if source.factoryCalls != beforeFactory || source.machine.ActiveTransitionCapture() != nil {
				t.Fatalf("post-reclaim reopen resurrected retired capture: factory %d->%d", beforeFactory, source.factoryCalls)
			}
			if rightChild == nil {
				t.Fatal("right child was never initialized")
			}
			beforeRestart := rightChild.machine.CommitClock()
			rightChild.crashAndReopen(t)
			if rightChild.machine.CommitClock() != beforeRestart || beforeRestart.Less(cutClock) {
				t.Fatalf("reopened child clock = %v, before restart %v, cut %v",
					rightChild.machine.CommitClock(), beforeRestart, cutClock)
			}
			return rightChild
		default:
			t.Fatalf("unexpected action %+v", action)
		}
	}
	t.Fatalf("controller split did not converge within 2048 steps: lastAction=%+v lastErr=%v state=%+v", lastAction, lastErr, source.currentState(t))
	return nil
}
