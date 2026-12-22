package gatewayruntime

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/frontenddrain"
	"github.com/thesyncim/vibedb/internal/rebalanceexec"
)

type scriptedRevisionRunner struct {
	passes []gatewayReplicaHealthRevisionPass
	errs   []error
	calls  atomic.Int64
	onCall func(int64)
}

func (runner *scriptedRevisionRunner) RunPass(context.Context) (gatewayReplicaHealthRevisionPass, error) {
	n := runner.calls.Add(1)
	if runner.onCall != nil {
		runner.onCall(n)
	}
	idx := int(n - 1)
	var pass gatewayReplicaHealthRevisionPass
	var err error
	if idx < len(runner.passes) {
		pass = runner.passes[idx]
	}
	if idx < len(runner.errs) {
		err = runner.errs[idx]
	}
	return pass, err
}

type scriptedHealthRunner struct {
	passes []gatewayReplicaHealthPass
	errs   []error
	calls  atomic.Int64
}

func (runner *scriptedHealthRunner) RunPass(context.Context) (gatewayReplicaHealthPass, error) {
	n := runner.calls.Add(1)
	idx := int(n - 1)
	var pass gatewayReplicaHealthPass
	var err error
	if idx < len(runner.passes) {
		pass = runner.passes[idx]
	}
	if idx < len(runner.errs) {
		err = runner.errs[idx]
	}
	return pass, err
}

type countingMoveRunner struct {
	calls atomic.Int64
}

func (runner *countingMoveRunner) RunPass(context.Context) (rebalanceexec.ControllerPass, error) {
	runner.calls.Add(1)
	return rebalanceexec.ControllerPass{}, nil
}

func TestReplicaControllersSkipIdleHealthPassAndWakeOnEvents(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// 1: startup -> always runs health
	// 2: healthy unchanged -> skips health
	// 3: healthy unchanged -> skips health
	// 4: revision published -> runs health (returns 0 certs)
	// 5: healthy unchanged -> skips health
	// 6: suspect observed -> runs health (returns 1 cert)
	// 7: healthy unchanged, but prior pass had 1 cert -> runs health (returns 0 certs)
	// 8: healthy unchanged -> skips health
	// 9: revision error -> runs health -> cancels
	healthyUnchanged := gatewayReplicaHealthRevisionPass{Groups: 2, Certified: 2, Unchanged: 4}
	revisions := &scriptedRevisionRunner{
		passes: []gatewayReplicaHealthRevisionPass{
			healthyUnchanged,
			healthyUnchanged,
			healthyUnchanged,
			{Groups: 2, Certified: 2, Published: 1},
			healthyUnchanged,
			{Groups: 2, Certified: 2, Suspects: 1},
			healthyUnchanged,
			healthyUnchanged,
			healthyUnchanged,
		},
		errs: []error{
			nil, nil, nil, nil, nil, nil, nil, nil, errors.New("revision transient"),
		},
		onCall: func(n int64) {
			if n == 9 {
				cancel()
			}
		},
	}
	health := &scriptedHealthRunner{
		passes: []gatewayReplicaHealthPass{
			{},                // tick 1
			{},                // tick 4
			{Certificates: 1}, // tick 6
			{},                // tick 7
			{},                // tick 9
		},
	}
	moves := &countingMoveRunner{}
	done, err := startGatewayReplicaControllers(
		ctx, revisions, moves, health, time.Millisecond, func(string, ...any) {},
	)
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("replica controllers did not stop")
	}
	if got := revisions.calls.Load(); got != 9 {
		t.Fatalf("revision calls=%d, want 9", got)
	}
	if got := health.calls.Load(); got != 5 {
		t.Fatalf("health calls=%d, want 5 (ticks 1,4,6,7,9)", got)
	}
	if got := moves.calls.Load(); got != 9 {
		t.Fatalf("move calls=%d, want 9", got)
	}
}

func TestRefreshLiveControlDirectorySkipsUnchangedCut(t *testing.T) {
	source, profile, policy, node := refreshDedupExpandedSource(t)
	reader := &refreshDedupRuntimeCutReader{cut: source}
	opener := &refreshDedupPreparedAckOpener{
		profile: profile, receiverNode: node.NodeID, receiverKey: [32]byte(node.ServiceKeyDigest),
	}
	runtime := newRefreshDedupRuntime(t, source, reader, opener, profile, policy)

	if err := runtime.refreshLiveControlDirectory(t.Context()); err != nil {
		t.Fatalf("first refresh: %v", err)
	}
	if !runtime.publishedFrontendDrainCutValid || !runtime.publishedFrontendDrainSourceOK {
		t.Fatal("first refresh did not populate source cache")
	}
	initialCalls := opener.callsObserved()
	if initialCalls != 4 {
		t.Fatalf("initial fanout=%d, want 4", initialCalls)
	}

	// Second refresh with identical cut must hit the unchanged source fast path.
	if err := runtime.refreshLiveControlDirectory(t.Context()); err != nil {
		t.Fatalf("second refresh: %v", err)
	}
	if got := opener.callsObserved(); got != initialCalls {
		t.Fatalf("unchanged refresh contacted receivers: got=%d want=%d", got, initialCalls)
	}

	// Invalidating publishedFrontendDrainCutValid must bypass the fast path and restore the flag.
	runtime.publishedFrontendDrainCutValid = false
	if err := runtime.refreshLiveControlDirectory(t.Context()); err != nil {
		t.Fatalf("refresh after invalidation: %v", err)
	}
	if !runtime.publishedFrontendDrainCutValid {
		t.Fatal("invalidated refresh did not restore publishedFrontendDrainCutValid")
	}

	// Advancing ServiceDirectoryRevision must bypass the fast path and re-publish.
	updated := source
	updated.ServiceDirectoryRevision++
	reader.cut = updated
	if err := runtime.refreshLiveControlDirectory(t.Context()); err != nil {
		t.Fatalf("refresh after service directory revision bump: %v", err)
	}
	if got := opener.callsObserved(); got != initialCalls*2 {
		t.Fatalf("advanced refresh fanout=%d, want %d", got, initialCalls*2)
	}
}

func TestPreparedAckCutReadResponseMarshalForRequestMatchesMarshal(t *testing.T) {
	source, profile, policy, _ := refreshDedupExpandedSource(t)
	serviceCut, err := runtimeServiceDirectoryCutFromFrontendDrainRuntimeCut(
		t.Context(), source, profile, policy.Generation(),
	)
	if err != nil {
		t.Fatal(err)
	}
	cut, err := frontendDrainPreparedAckCutFromRuntimeCut(source, serviceCut)
	if err != nil {
		t.Fatal(err)
	}
	var node [16]byte
	node[0] = 0x11
	var key [32]byte
	key[0] = 0x22
	var nonce [16]byte
	nonce[0] = 0x33
	req := frontenddrain.PreparedAckCutReadRequest{
		Operation:                frontenddrain.CutOperationReadLatest,
		Nonce:                    nonce,
		ReceiverNode:             node,
		ReceiverIncarnation:      1,
		ReceiverServiceKeyDigest: key,
	}
	resp := frontenddrain.PreparedAckCutReadResponse{
		Operation:                req.Operation,
		Nonce:                    req.Nonce,
		ReceiverNode:             req.ReceiverNode,
		ReceiverIncarnation:      req.ReceiverIncarnation,
		ReceiverServiceKeyDigest: req.ReceiverServiceKeyDigest,
		ReceiverNodeRevision:     1,
		DirectoryRevision:        cut.DirectoryRevision,
		DirectoryDigest:          cut.DirectoryDigest,
		CatalogGeneration:        cut.CatalogGeneration,
		CatalogHeadDigest:        cut.CatalogHeadDigest,
		ServiceDirectoryRevision: cut.ServiceDirectoryRevision,
		Cut:                      cut,
	}
	want, err := resp.Marshal()
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}
	got, err := resp.MarshalForRequest(req)
	if err != nil {
		t.Fatalf("MarshalForRequest (ReadLatest): %v", err)
	}
	if string(got) != string(want) {
		t.Fatal("MarshalForRequest output differed from Marshal")
	}
	// Verify InstallExact also works when caller leaves ServiceDirectoryDigest and
	// SourceCutDigest unset on resp (MarshalForRequest populates both before checking).
	installReq := req
	installReq.Operation = frontenddrain.CutOperationInstallExact
	installReq.ReceiverNodeRevision = 1
	installReq.SourceCutDigest = cut.Digest()
	installReq.SourceFloor = frontenddrain.PreparedAckCutReadFloor{
		DirectoryRevision:        cut.DirectoryRevision,
		DirectoryDigest:          cut.DirectoryDigest,
		CatalogGeneration:        cut.CatalogGeneration,
		CatalogHeadDigest:        cut.CatalogHeadDigest,
		ServiceDirectoryRevision: cut.ServiceDirectoryRevision,
		ServiceDirectoryDigest:   cut.ServiceDirectoryDigestValue(),
	}
	installResp := resp
	installResp.Operation = installReq.Operation
	wantInstall, err := installResp.Marshal()
	if err != nil {
		t.Fatalf("Marshal (InstallExact): %v", err)
	}
	gotInstall, err := installResp.MarshalForRequest(installReq)
	if err != nil {
		t.Fatalf("MarshalForRequest (InstallExact): %v", err)
	}
	if string(gotInstall) != string(wantInstall) {
		t.Fatal("MarshalForRequest (InstallExact) output differed from Marshal")
	}
	badReq := req
	badReq.ReceiverNode[0] = 0x99
	if _, err := resp.MarshalForRequest(badReq); err == nil {
		t.Fatal("MarshalForRequest accepted mismatched request")
	}
}
