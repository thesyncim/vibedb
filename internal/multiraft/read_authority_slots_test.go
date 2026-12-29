package multiraft

import (
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/clusterdriver"
	"github.com/thesyncim/vibedb/internal/raftauthority"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"go.etcd.io/raft/v3"
	pb "go.etcd.io/raft/v3/raftpb"
)

type atomicElapsedClock struct {
	now atomic.Int64
}

func (c *atomicElapsedClock) Now() (time.Duration, error) {
	return time.Duration(c.now.Load()), nil
}

type fakeReadAuthoritySnapshotRuntime struct {
	*fakeRuntime
	clock             *raftauthority.CheckedClock
	rawClock          *atomicElapsedClock
	token             raftauthority.AuthorityToken
	hasSecondToken    bool
	secondToken       raftauthority.AuthorityToken
	renewAt           time.Duration
	admissible        bool
	validatable       bool
	transferPending   bool
	quiesced          bool
	snapshotCalls     atomic.Int64
	validateCalls     atomic.Int64
	tokenCalls        atomic.Int64
	ensureCalls       atomic.Int64
	readOnlyCalls     atomic.Int64
	nextInstallDigest [32]byte
}

func newFakeReadAuthoritySnapshotRuntime(seed byte) *fakeReadAuthoritySnapshotRuntime {
	base := newFakeRuntime(seed)
	base.discardProposals = true
	base.status.Commit = 10
	base.status.Applied = 10
	rawClock := &atomicElapsedClock{}
	rawClock.now.Store(int64(10 * time.Second))
	checked := raftauthority.NewCheckedClock(rawClock)
	token := concurrentAuthorityToken(base, 1)
	token.StartedAt = time.Second
	token.ExpiresAt = time.Hour
	return &fakeReadAuthoritySnapshotRuntime{
		fakeRuntime: base,
		clock:       checked,
		rawClock:    rawClock,
		token:       token,
		renewAt:     45 * time.Minute,
		admissible:  true,
		validatable: true,
	}
}

func (r *fakeReadAuthoritySnapshotRuntime) ReadAuthoritySnapshot() (raftmember.ReadAuthoritySnapshot, bool) {
	r.snapshotCalls.Add(1)
	if !r.validatable || r.transferPending || r.quiesced || r.failure != nil {
		return raftmember.ReadAuthoritySnapshot{}, false
	}
	if r.status.MemberID != r.identity.MemberID || r.status.LeaderID != r.identity.MemberID ||
		r.status.RaftState != raft.StateLeader {
		return raftmember.ReadAuthoritySnapshot{}, false
	}
	return raftmember.ReadAuthoritySnapshot{
		Status:         r.status,
		Clock:          r.clock,
		Token:          r.token,
		HasSecondToken: r.hasSecondToken,
		SecondToken:    r.secondToken,
		RenewAt:        r.renewAt,
		Admissible:     r.admissible,
		Validatable:    r.validatable,
	}, true
}

func (r *fakeReadAuthoritySnapshotRuntime) Status() (raftmember.RuntimeStatus, error) {
	if r.quiesced {
		return raftmember.RuntimeStatus{}, raftmember.ErrSchemaGenerationSwap
	}
	return r.fakeRuntime.Status()
}

func (r *fakeReadAuthoritySnapshotRuntime) ReadAuthorityToken() (raftauthority.AuthorityToken, error) {
	r.tokenCalls.Add(1)
	if r.quiesced {
		return raftauthority.AuthorityToken{}, raftmember.ErrSchemaGenerationSwap
	}
	if r.transferPending {
		return raftauthority.AuthorityToken{}, raftmember.ErrAuthorityTransferPending
	}
	if !r.validatable {
		return raftauthority.AuthorityToken{}, raftauthority.ErrNotQuorum
	}
	now, err := r.clock.Now()
	if err != nil {
		return raftauthority.AuthorityToken{}, err
	}
	if now >= r.token.ExpiresAt {
		return raftauthority.AuthorityToken{}, raftauthority.ErrRoundExpired
	}
	return r.token, nil
}

func (r *fakeReadAuthoritySnapshotRuntime) ValidateReadAuthorityToken(token raftauthority.AuthorityToken) error {
	r.validateCalls.Add(1)
	if r.quiesced {
		return raftmember.ErrSchemaGenerationSwap
	}
	if r.transferPending {
		return raftmember.ErrAuthorityTransferPending
	}
	if !r.validatable {
		return raftauthority.ErrObservationStale
	}
	if token != r.token && (!r.hasSecondToken || token != r.secondToken) {
		return raftauthority.ErrObservationStale
	}
	now, err := r.clock.Now()
	if err != nil {
		return err
	}
	if now >= token.ExpiresAt {
		return raftauthority.ErrRoundExpired
	}
	return nil
}

func (r *fakeReadAuthoritySnapshotRuntime) StatusReadOnly() (raftmember.RuntimeStatus, bool, error) {
	r.readOnlyCalls.Add(1)
	if r.quiesced {
		return raftmember.RuntimeStatus{}, true, raftmember.ErrSchemaGenerationSwap
	}
	if r.transferPending {
		return raftmember.RuntimeStatus{}, false, nil
	}
	return r.status, true, nil
}

func (r *fakeReadAuthoritySnapshotRuntime) ValidateReadAuthorityTokenReadOnly(token raftauthority.AuthorityToken) error {
	return r.ValidateReadAuthorityToken(token)
}

func (r *fakeReadAuthoritySnapshotRuntime) EnsureReadAuthorityRound() error {
	r.ensureCalls.Add(1)
	return nil
}

func (r *fakeReadAuthoritySnapshotRuntime) AuthorityOutboundPending() bool {
	return false
}

func (r *fakeReadAuthoritySnapshotRuntime) PrepareLeaderTransfer(transferee uint64) (raftmember.LeaderTransferGuard, error) {
	guard, err := r.fakeRuntime.PrepareLeaderTransfer(transferee)
	if err == nil {
		r.transferPending = true
	}
	return guard, err
}

func (r *fakeReadAuthoritySnapshotRuntime) TransferLeader(guard raftmember.LeaderTransferGuard) error {
	err := r.fakeRuntime.TransferLeader(guard)
	if err == nil {
		r.transferPending = true
	}
	return err
}

func (r *fakeReadAuthoritySnapshotRuntime) CancelLeaderTransfer(guard raftmember.LeaderTransferGuard) error {
	err := r.fakeRuntime.CancelLeaderTransfer(guard)
	if err == nil {
		r.transferPending = false
	}
	return err
}

func (r *fakeReadAuthoritySnapshotRuntime) LeaderTransferPending() bool {
	return r.transferPending
}

func (r *fakeReadAuthoritySnapshotRuntime) QuiesceSQLGeneration() error {
	if err := r.fakeRuntime.QuiesceSQLGeneration(); err != nil {
		return err
	}
	r.quiesced = true
	return nil
}

func (r *fakeReadAuthoritySnapshotRuntime) InstallSQLGeneration(
	*sqldriver.Database,
	*clusterdriver.ReplicatedApply,
	clusterdriver.ReplicatedShardStoreIdentity,
	clusterdriver.ReplicatedApplyIdentity,
) error {
	r.quiesced = false
	r.identity.RelationManifestDigest = r.nextInstallDigest
	return nil
}

func TestExecutionLanePerGroupReadAuthoritySurvivesSiblingActivity(t *testing.T) {
	limits := testHostLimits()
	limits.MaxGroups = 32
	set, err := NewExecutionLanes(1, limits)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := set.Close(); err != nil {
			t.Errorf("close lanes: %v", err)
		}
	}()
	lane, err := set.OwnerLane(0)
	if err != nil {
		t.Fatal(err)
	}
	target := newFakeReadAuthoritySnapshotRuntime(1)
	if err := set.addRuntime(target); err != nil {
		t.Fatal(err)
	}
	siblings := make([]*fakeReadAuthoritySnapshotRuntime, 7)
	for i := range siblings {
		siblings[i] = newFakeReadAuthoritySnapshotRuntime(byte(i + 2))
		if err := set.addRuntime(siblings[i]); err != nil {
			t.Fatal(err)
		}
	}
	// Drain initial Add wakes for all groups.
	for {
		_, done, runErr := lane.RunOne()
		if runErr != nil {
			t.Fatal(runErr)
		}
		if !done {
			break
		}
	}

	// Prime target's read-authority slot.
	attempted, admitted, authorized, admission, err := lane.TryReadPointAdmission(
		target.identity.Group, target.identity, target.status.Term, nil,
	)
	if err != nil || !attempted || !admitted || !authorized || admission.Token != target.token {
		t.Fatalf("prime admission = (%v,%v,%v,%+v,%v)", attempted, admitted, authorized, admission, err)
	}
	validateAttempted, validateErr := lane.TryValidateReadAuthorityToken(
		target.identity.Group, target.identity.MemberID, target.identity.NodeIncarnation,
		target.status.Term, admission.Token,
	)
	if !validateAttempted || validateErr != nil {
		t.Fatalf("prime validate = (%v,%v)", validateAttempted, validateErr)
	}

	resetCounts := func() {
		target.statusCalls = 0
		target.tokenCalls.Store(0)
		target.validateCalls.Store(0)
		target.ensureCalls.Store(0)
		target.readOnlyCalls.Store(0)
		target.snapshotCalls.Store(0)
	}
	assertTargetFastPath := func(phase string) {
		t.Helper()
		resetCounts()
		allocs := testing.AllocsPerRun(50, func() {
			att, adm, auth, res, admErr := lane.TryReadPointAdmission(
				target.identity.Group, target.identity, target.status.Term, nil,
			)
			if admErr != nil || !att || !adm || !auth || res.Token != target.token {
				panic("fast-path point admission failed")
			}
			vAtt, vErr := lane.TryValidateReadAuthorityToken(
				target.identity.Group, target.identity.MemberID, target.identity.NodeIncarnation,
				target.status.Term, res.Token,
			)
			if vErr != nil || !vAtt {
				panic("fast-path token validation failed")
			}
		})
		if allocs != 0 {
			t.Fatalf("%s: expected 0 allocs/op on warm target, got %.2f", phase, allocs)
		}
		if target.statusCalls != 0 || target.tokenCalls.Load() != 0 ||
			target.validateCalls.Load() != 0 || target.ensureCalls.Load() != 0 ||
			target.readOnlyCalls.Load() != 0 || target.snapshotCalls.Load() != 0 {
			t.Fatalf("%s: target missed lock-free fast path status=%d token=%d validate=%d ensure=%d ro=%d snap=%d",
				phase, target.statusCalls, target.tokenCalls.Load(), target.validateCalls.Load(),
				target.ensureCalls.Load(), target.readOnlyCalls.Load(), target.snapshotCalls.Load())
		}
	}

	assertTargetFastPath("initial warm")

	// Queue-only operations on sibling groups AND target group must not invalidate target.
	sib := siblings[0]
	if err := lane.RequestTick(sib.identity.Group); err != nil {
		t.Fatal(err)
	}
	if _, _, err := lane.RequestTickActive(); err != nil {
		t.Fatal(err)
	}
	if err := lane.EnqueueProposal(sib.identity.Group, []byte("sib-prop")); err != nil {
		t.Fatal(err)
	}
	if err := lane.EnqueueProposal(target.identity.Group, []byte("target-prop")); err != nil {
		t.Fatal(err)
	}
	if err := lane.AdoptMessage(sib.identity.Group, &pb.Message{
		Type: pb.MsgHeartbeatResp.Enum(),
		From: protoUint64(sib.identity.MemberID + 100),
		To:   protoUint64(sib.identity.MemberID),
		Term: protoUint64(sib.status.Term),
	}); err != nil {
		t.Fatal(err)
	}
	if err := lane.AdoptMarkedMessage(sib.identity.Group, &pb.Message{
		Type: pb.MsgHeartbeatResp.Enum(),
		From: protoUint64(sib.identity.MemberID + 100),
		To:   protoUint64(sib.identity.MemberID),
		Term: protoUint64(sib.status.Term),
	}, raftmember.QuiescenceMarker{}); err != nil {
		t.Fatal(err)
	}
	if err := lane.WakeGroup(sib.identity.Group); err != nil {
		t.Fatal(err)
	}
	if err := lane.WakeGroup(target.identity.Group); err != nil {
		t.Fatal(err)
	}
	if _, err := lane.ReadAuthorityToken(sib.identity.Group); err != nil {
		t.Fatal(err)
	}
	if err := lane.ValidateReadAuthorityToken(sib.identity.Group, sib.token); err != nil {
		t.Fatal(err)
	}
	if _, err := lane.ReadAuthorityToken(target.identity.Group); err != nil {
		t.Fatal(err)
	}
	if err := lane.ValidateReadAuthorityToken(target.identity.Group, target.token); err != nil {
		t.Fatal(err)
	}
	assertTargetFastPath("after queue-only and read-only ops")

	// Drain all pending ticks/proposals/messages via RunOne; target itself runs
	// and MUST immediately republish its own fresh authority slot on RunOne exit.
	for {
		_, done, runErr := lane.RunOne()
		if runErr != nil {
			t.Fatal(runErr)
		}
		if !done {
			break
		}
	}
	for _, s := range siblings {
		s.inputs = s.inputs[:0]
	}
	target.inputs = target.inputs[:0]
	assertTargetFastPath("immediately after RunOne")

	// While a sibling group is actively executing RunOne (holding lane.mu.Lock()),
	// target must STILL serve lock-free reads with 0 runtime calls and 0 allocs.
	entered := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	sib.driveHook = func() {
		once.Do(func() { close(entered) })
		<-release
	}
	if err := lane.RequestTick(sib.identity.Group); err != nil {
		t.Fatal(err)
	}
	runErrCh := make(chan error, 1)
	go func() {
		_, _, runErr := lane.RunOne()
		runErrCh <- runErr
	}()
	<-entered
	assertTargetFastPath("while sibling holds lane.mu in RunOne")
	close(release)
	if runErr := <-runErrCh; runErr != nil {
		t.Fatal(runErr)
	}
	sib.driveHook = nil

	// Adding and removing an unrelated sibling must also preserve target's warm slot.
	ephemeral := newFakeReadAuthoritySnapshotRuntime(99)
	if err := set.addRuntime(ephemeral); err != nil {
		t.Fatal(err)
	}
	for {
		_, done, runErr := lane.RunOne()
		if runErr != nil {
			t.Fatal(runErr)
		}
		if !done {
			break
		}
	}
	assertTargetFastPath("after sibling Add")
	if err := lane.Remove(ephemeral.identity.Group); err != nil {
		t.Fatal(err)
	}
	assertTargetFastPath("after sibling Remove")
}

func TestExecutionLanePerGroupReadAuthorityImmediateRevocation(t *testing.T) {
	limits := testHostLimits()
	limits.MaxGroups = 16
	set, err := NewExecutionLanes(1, limits)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		_ = set.Close()
	}()
	lane, err := set.OwnerLane(0)
	if err != nil {
		t.Fatal(err)
	}
	target := newFakeReadAuthoritySnapshotRuntime(11)
	sibling := newFakeReadAuthoritySnapshotRuntime(12)
	if err := set.addRuntime(target); err != nil {
		t.Fatal(err)
	}
	if err := set.addRuntime(sibling); err != nil {
		t.Fatal(err)
	}
	for {
		_, done, runErr := lane.RunOne()
		if runErr != nil {
			t.Fatal(runErr)
		}
		if !done {
			break
		}
	}

	assertSiblingStillWarm := func(phase string) {
		t.Helper()
		sibling.statusCalls = 0
		sibling.tokenCalls.Store(0)
		sibling.validateCalls.Store(0)
		att, adm, auth, res, admErr := lane.TryReadPointAdmission(
			sibling.identity.Group, sibling.identity, sibling.status.Term, nil,
		)
		if admErr != nil || !att || !adm || !auth || res.Token != sibling.token {
			t.Fatalf("%s: sibling admission = (%v,%v,%v,%+v,%v)", phase, att, adm, auth, res, admErr)
		}
		vAtt, vErr := lane.TryValidateReadAuthorityToken(
			sibling.identity.Group, sibling.identity.MemberID, sibling.identity.NodeIncarnation,
			sibling.status.Term, res.Token,
		)
		if !vAtt || vErr != nil {
			t.Fatalf("%s: sibling validate = (%v,%v)", phase, vAtt, vErr)
		}
		if sibling.statusCalls != 0 || sibling.tokenCalls.Load() != 0 || sibling.validateCalls.Load() != 0 {
			t.Fatalf("%s: sibling lost lock-free fast path", phase)
		}
	}

	// 1. While target itself is inside RunOne (driveHook), target's slot MUST be
	//    invalidated so concurrent readers see busy (attempted=false), NOT stale cut.
	entered := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	target.driveHook = func() {
		once.Do(func() { close(entered) })
		<-release
	}
	if err := lane.RequestTick(target.identity.Group); err != nil {
		t.Fatal(err)
	}
	doneCh := make(chan error, 1)
	go func() {
		_, _, runErr := lane.RunOne()
		doneCh <- runErr
	}()
	<-entered
	att, adm, _, _, admErr := lane.TryReadPointAdmission(
		target.identity.Group, target.identity, target.status.Term, nil,
	)
	if att || adm || admErr != nil {
		t.Fatalf("target during own RunOne: got (%v,%v,%v), want (false,false,nil)", att, adm, admErr)
	}
	vAtt, vErr := lane.TryValidateReadAuthorityToken(
		target.identity.Group, target.identity.MemberID, target.identity.NodeIncarnation,
		target.status.Term, target.token,
	)
	if vAtt || vErr != nil {
		t.Fatalf("target validate during own RunOne: got (%v,%v), want (false,nil)", vAtt, vErr)
	}
	assertSiblingStillWarm("during target RunOne")
	close(release)
	if runErr := <-doneCh; runErr != nil {
		t.Fatal(runErr)
	}
	target.driveHook = nil

	// 2. Leader step-down in RunOne immediately revokes target's authority.
	oldToken := target.token
	oldTerm := target.status.Term
	target.tickHook = func() {
		target.status.LeaderID = target.identity.MemberID + 99
		target.status.RaftState = raft.StateFollower
	}
	if err := lane.RequestTick(target.identity.Group); err != nil {
		t.Fatal(err)
	}
	if _, _, err := lane.RunOne(); err != nil {
		t.Fatal(err)
	}
	target.tickHook = nil
	if _, adm, _, _, err := lane.TryReadPointAdmission(target.identity.Group, target.identity, oldTerm, nil); !errors.Is(err, raftmodel.ErrNotLeader) || adm {
		t.Fatalf("post-stepdown admission = (adm=%v, err=%v), want ErrNotLeader", adm, err)
	}
	if _, err := lane.TryValidateReadAuthorityToken(target.identity.Group, target.identity.MemberID, target.identity.NodeIncarnation, oldTerm, oldToken); !errors.Is(err, raftmodel.ErrNotLeader) {
		t.Fatalf("post-stepdown validate = %v, want ErrNotLeader", err)
	}
	assertSiblingStillWarm("after target step-down")

	// 3. Re-elect on higher term -> old term & old token rejected, new term works.
	target.tickHook = func() {
		target.status.Term = oldTerm + 1
		target.status.LeaderID = target.identity.MemberID
		target.status.RaftState = raft.StateLeader
		target.token = concurrentAuthorityToken(target.fakeRuntime, 2)
		target.token.StartedAt = time.Second
		target.token.ExpiresAt = time.Hour
	}
	if err := lane.RequestTick(target.identity.Group); err != nil {
		t.Fatal(err)
	}
	if _, _, err := lane.RunOne(); err != nil {
		t.Fatal(err)
	}
	target.tickHook = nil
	if _, adm, _, _, err := lane.TryReadPointAdmission(target.identity.Group, target.identity, oldTerm, nil); !errors.Is(err, raftmodel.ErrNotLeader) || adm {
		t.Fatalf("stale-term admission = (adm=%v, err=%v), want ErrNotLeader", adm, err)
	}
	if _, err := lane.TryValidateReadAuthorityToken(target.identity.Group, target.identity.MemberID, target.identity.NodeIncarnation, target.status.Term, oldToken); !errors.Is(err, raftauthority.ErrObservationStale) {
		t.Fatalf("stale-token validate = %v, want ErrObservationStale", err)
	}
	if att, adm, auth, res, err := lane.TryReadPointAdmission(target.identity.Group, target.identity, target.status.Term, nil); err != nil || !att || !adm || !auth || res.Token != target.token {
		t.Fatalf("new-term admission = (%v,%v,%v,%+v,%v)", att, adm, auth, res, err)
	}

	// 4. PrepareLeaderTransfer immediately revokes target's slot without touching sibling.
	guard, err := lane.PrepareLeaderTransfer(target.identity.Group, target.identity.MemberID+1)
	if err != nil {
		t.Fatal(err)
	}
	if att, adm, _, _, err := lane.TryReadPointAdmission(target.identity.Group, target.identity, target.status.Term, nil); err != nil || !att || adm {
		t.Fatalf("under leader transfer guard admission = (%v,%v,%v), want (true,false,nil)", att, adm, err)
	}
	if vAtt, vErr := lane.TryValidateReadAuthorityToken(target.identity.Group, target.identity.MemberID, target.identity.NodeIncarnation, target.status.Term, target.token); !vAtt || !errors.Is(vErr, raftmember.ErrAuthorityTransferPending) {
		t.Fatalf("under leader transfer guard validate = (%v,%v), want ErrAuthorityTransferPending", vAtt, vErr)
	}
	assertSiblingStillWarm("after PrepareLeaderTransfer")
	if err := lane.CancelLeaderTransfer(target.identity.Group, guard); err != nil {
		t.Fatal(err)
	}
	for {
		_, done, runErr := lane.RunOne()
		if runErr != nil {
			t.Fatal(runErr)
		}
		if !done {
			break
		}
	}

	// 5. QuiesceSQLGeneration & InstallSQLGeneration with new manifest digest.
	oldIdentity := target.identity
	target.nextInstallDigest = [32]byte{0x9c}
	if err := lane.QuiesceSQLGeneration(target.identity.Group); err != nil {
		t.Fatal(err)
	}
	if snap := set.lanes[0].readAuthoritySnap.Load(); snap != nil && snap.lookupSlot(target.identity.Group) != nil {
		t.Fatal("quiesced target still present in lock-free readAuthoritySnap table")
	}
	if _, adm, _, _, err := lane.TryReadPointAdmission(target.identity.Group, oldIdentity, target.status.Term, nil); !errors.Is(err, raftmember.ErrSchemaGenerationSwap) || adm {
		t.Fatalf("quiesced target admission = (adm=%v, err=%v), want ErrSchemaGenerationSwap", adm, err)
	}
	assertSiblingStillWarm("after QuiesceSQLGeneration")
	if err := lane.InstallSQLGeneration(
		target.identity.Group, &clusterdriver.Database{}, &clusterdriver.ReplicatedApply{},
		clusterdriver.ReplicatedShardStoreIdentity{}, clusterdriver.ReplicatedApplyIdentity{},
	); err != nil {
		t.Fatal(err)
	}
	if _, adm, _, _, err := lane.TryReadPointAdmission(target.identity.Group, oldIdentity, target.status.Term, nil); !errors.Is(err, raftmodel.ErrNotLeader) || adm {
		t.Fatalf("old identity after InstallSQLGeneration = (adm=%v, err=%v), want ErrNotLeader", adm, err)
	}
	if att, adm, auth, res, err := lane.TryReadPointAdmission(target.identity.Group, target.identity, target.status.Term, nil); err != nil || !att || !adm || !auth || res.Identity != target.identity {
		t.Fatalf("new identity after InstallSQLGeneration = (%v,%v,%v,%+v,%v)", att, adm, auth, res, err)
	}
	for {
		_, done, runErr := lane.RunOne()
		if runErr != nil {
			t.Fatal(runErr)
		}
		if !done {
			break
		}
	}

	// 6. Remove revokes target immediately without disturbing sibling.
	if err := lane.Remove(target.identity.Group); err != nil {
		t.Fatal(err)
	}
	if _, adm, _, _, err := lane.TryReadPointAdmission(target.identity.Group, target.identity, target.status.Term, nil); !errors.Is(err, ErrGroupNotFound) || adm {
		t.Fatalf("removed target admission = (adm=%v, err=%v), want ErrGroupNotFound", adm, err)
	}
	assertSiblingStillWarm("after Remove")

	// 7. lane.Close() revokes remaining sibling immediately.
	if err := lane.Close(); err != nil {
		t.Fatal(err)
	}
	if att, adm, _, _, err := lane.TryReadPointAdmission(sibling.identity.Group, sibling.identity, sibling.status.Term, nil); !att || adm || !errors.Is(err, ErrHostClosed) {
		t.Fatalf("closed lane admission = (%v,%v,%v), want (true,false,ErrHostClosed)", att, adm, err)
	}
	if vAtt, vErr := lane.TryValidateReadAuthorityToken(sibling.identity.Group, sibling.identity.MemberID, sibling.identity.NodeIncarnation, sibling.status.Term, sibling.token); !vAtt || !errors.Is(vErr, ErrHostClosed) {
		t.Fatalf("closed lane validate = (%v,%v), want (true,ErrHostClosed)", vAtt, vErr)
	}
}

func TestExecutionLanePerGroupReadAuthorityConcurrentRace(t *testing.T) {
	limits := testHostLimits()
	limits.MaxGroups = 32
	set, err := NewExecutionLanes(1, limits)
	if err != nil {
		t.Fatal(err)
	}
	lane, err := set.OwnerLane(0)
	if err != nil {
		_ = set.Close()
		t.Fatal(err)
	}
	target := newFakeReadAuthoritySnapshotRuntime(31)
	siblings := make([]*fakeReadAuthoritySnapshotRuntime, 7)
	if err := set.addRuntime(target); err != nil {
		t.Fatal(err)
	}
	for i := range siblings {
		siblings[i] = newFakeReadAuthoritySnapshotRuntime(byte(32 + i))
		if err := set.addRuntime(siblings[i]); err != nil {
			t.Fatal(err)
		}
	}
	for {
		_, done, runErr := lane.RunOne()
		if runErr != nil {
			t.Fatal(runErr)
		}
		if !done {
			break
		}
	}
	targetKey := target.identity.Group
	targetIdentity := target.identity

	var stop atomic.Bool
	var wg sync.WaitGroup
	// Concurrent readers hammering target and siblings.
	for reader := range 4 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			sib := siblings[id%len(siblings)]
			sibKey := sib.identity.Group
			sibIdentity := sib.identity
			for !stop.Load() {
				att, adm, auth, res, admErr := lane.TryReadPointAdmission(targetKey, targetIdentity, 1, nil)
				if admErr == nil && att && adm && auth {
					if res.Status.Term != 1 || res.Token.Term != 1 {
						t.Errorf("admitted mismatched term: status=%+v token=%+v", res.Status, res.Token)
						return
					}
					_, _ = lane.TryValidateReadAuthorityToken(
						targetKey, targetIdentity.MemberID, targetIdentity.NodeIncarnation,
						res.Status.Term, res.Token,
					)
				}
				att, adm, auth, res, admErr = lane.TryReadPointAdmission(sibKey, sibIdentity, 1, nil)
				if admErr == nil && att && adm && auth {
					_, _ = lane.TryValidateReadAuthorityToken(
						sibKey, sibIdentity.MemberID, sibIdentity.NodeIncarnation,
						res.Status.Term, res.Token,
					)
				}
			}
		}(reader)
	}

	// Owner loop driving ticks, proposals, RunOne, and Add/Remove churn on siblings,
	// plus term/leadership transitions on target.
	for round := range 40 {
		for _, sib := range siblings {
			_ = lane.EnqueueProposal(sib.identity.Group, []byte("payload"))
		}
		_, _, _ = lane.RequestTickActive()
		for range 8 {
			if _, done, runErr := lane.RunOne(); runErr != nil || !done {
				break
			}
		}
		if round == 15 {
			// Step down target in RunOne, then re-elect in term 2.
			target.tickHook = func() {
				target.status.Term = 2
				target.token = concurrentAuthorityToken(target.fakeRuntime, 2)
				target.token.StartedAt = time.Second
				target.token.ExpiresAt = time.Hour
			}
			_ = lane.RequestTick(targetKey)
			for {
				_, done, runErr := lane.RunOne()
				if runErr != nil || !done {
					break
				}
			}
			target.tickHook = nil
		}
		if round%10 == 5 {
			extra := newFakeReadAuthoritySnapshotRuntime(byte(120 + round))
			if addErr := set.addRuntime(extra); addErr != nil {
				t.Errorf("add extra: %v", addErr)
				break
			}
			for {
				_, done, runErr := lane.RunOne()
				if runErr != nil || !done {
					break
				}
			}
			if remErr := lane.Remove(extra.identity.Group); remErr != nil {
				t.Errorf("remove extra: %v", remErr)
				break
			}
		}
	}

	if err := set.Close(); err != nil {
		t.Fatal(err)
	}
	stop.Store(true)
	wg.Wait()
}

func BenchmarkExecutionLaneMultiGroupReadAuthorityUnderSiblingChurn(b *testing.B) {
	const groupCount = 16
	limits := testHostLimits()
	limits.MaxGroups = groupCount + 4
	set, err := NewExecutionLanes(1, limits)
	if err != nil {
		b.Fatal(err)
	}
	defer func() { _ = set.Close() }()
	lane, err := set.OwnerLane(0)
	if err != nil {
		b.Fatal(err)
	}
	members := make([]*fakeReadAuthoritySnapshotRuntime, groupCount)
	for i := range members {
		members[i] = newFakeReadAuthoritySnapshotRuntime(byte(i + 1))
		if err := set.addRuntime(members[i]); err != nil {
			b.Fatal(err)
		}
	}
	for {
		_, done, runErr := lane.RunOne()
		if runErr != nil {
			b.Fatal(runErr)
		}
		if !done {
			break
		}
	}
	target := members[0]
	targetKey := target.identity.Group
	targetIdentity := target.identity
	targetTerm := target.status.Term
	sib := members[1]
	sibKey := sib.identity.Group

	// Prime warm snapshot.
	if att, adm, auth, _, err := lane.TryReadPointAdmission(targetKey, targetIdentity, targetTerm, nil); err != nil || !att || !adm || !auth {
		b.Fatalf("prime failed: (%v,%v,%v,%v)", att, adm, auth, err)
	}

	b.Run("InterleavedSiblingTickAndRunOne", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := range b.N {
			// Periodic sibling activity (tick + RunOne every 4 reads).
			if i&3 == 0 {
				if err := lane.RequestTick(sibKey); err != nil {
					b.Fatal(err)
				}
				if _, _, err := lane.RunOne(); err != nil {
					b.Fatal(err)
				}
				sib.inputs = sib.inputs[:0]
			}
			att, adm, auth, res, admErr := lane.TryReadPointAdmission(targetKey, targetIdentity, targetTerm, nil)
			if admErr != nil || !att || !adm || !auth {
				b.Fatalf("admit failed: (%v,%v,%v,%v)", att, adm, auth, admErr)
			}
			vAtt, vErr := lane.TryValidateReadAuthorityToken(
				targetKey, targetIdentity.MemberID, targetIdentity.NodeIncarnation, targetTerm, res.Token,
			)
			if vErr != nil || !vAtt {
				b.Fatalf("validate failed: (%v,%v)", vAtt, vErr)
			}
		}
	})

	b.Run("AfterRequestTickActivePulse", func(b *testing.B) {
		// Re-prime.
		if att, adm, auth, _, err := lane.TryReadPointAdmission(targetKey, targetIdentity, targetTerm, nil); err != nil || !att || !adm || !auth {
			b.Fatalf("prime failed: (%v,%v,%v,%v)", att, adm, auth, err)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := range b.N {
			if i&7 == 0 {
				if _, _, err := lane.RequestTickActive(); err != nil {
					b.Fatal(err)
				}
			}
			att, adm, auth, res, admErr := lane.TryReadPointAdmission(targetKey, targetIdentity, targetTerm, nil)
			if admErr != nil || !att || !adm || !auth {
				b.Fatalf("admit failed: (%v,%v,%v,%v)", att, adm, auth, admErr)
			}
			vAtt, vErr := lane.TryValidateReadAuthorityToken(
				targetKey, targetIdentity.MemberID, targetIdentity.NodeIncarnation, targetTerm, res.Token,
			)
			if vErr != nil || !vAtt {
				b.Fatalf("validate failed: (%v,%v)", vAtt, vErr)
			}
		}
	})

	b.Run("ParallelReadsWithSiblingRunOne", func(b *testing.B) {
		for {
			_, done, runErr := lane.RunOne()
			if runErr != nil {
				b.Fatal(runErr)
			}
			if !done {
				break
			}
		}
		for _, m := range members {
			m.inputs = m.inputs[:0]
		}
		if att, adm, auth, _, err := lane.TryReadPointAdmission(targetKey, targetIdentity, targetTerm, nil); err != nil || !att || !adm || !auth {
			b.Fatalf("prime failed: (%v,%v,%v,%v)", att, adm, auth, err)
		}
		var stop atomic.Bool
		var admittedCount atomic.Int64
		var totalCount atomic.Int64
		done := make(chan struct{})
		go func() {
			defer close(done)
			idx := 1
			for !stop.Load() {
				s := members[idx]
				_ = lane.RequestTick(s.identity.Group)
				_, _, _ = lane.RunOne()
				s.inputs = s.inputs[:0]
				idx++
				if idx >= len(members) {
					idx = 1
				}
			}
		}()
		b.ReportAllocs()
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			var localTotal, localAdmitted int64
			for pb.Next() {
				localTotal++
				att, adm, auth, res, admErr := lane.TryReadPointAdmission(targetKey, targetIdentity, targetTerm, nil)
				if admErr != nil {
					b.Error(admErr)
					return
				}
				if att && adm && auth {
					localAdmitted++
					_, vErr := lane.TryValidateReadAuthorityToken(
						targetKey, targetIdentity.MemberID, targetIdentity.NodeIncarnation, targetTerm, res.Token,
					)
					if vErr != nil {
						b.Error(vErr)
						return
					}
				}
			}
			totalCount.Add(localTotal)
			admittedCount.Add(localAdmitted)
		})
		b.StopTimer()
		stop.Store(true)
		<-done
		if total := totalCount.Load(); total > 0 {
			b.ReportMetric(100*float64(admittedCount.Load())/float64(total), "admitted-%")
		}
	})
}

func protoUint64(v uint64) *uint64 { return &v }
