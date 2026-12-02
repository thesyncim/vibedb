package gateway

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/executionpin"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
)

// sessionlessPinFactory has no pin session for the request unless present is
// set, and counts the sessions the authority opens.
type sessionlessPinFactory struct {
	DurableRequestExecutionPinSessionFactory
	principal serviceauthz.Authority
	present   bool
	opened    int
}

func (f *sessionlessPinFactory) OpenExecutionPinSession(context.Context, DurableRequestTypedExecutionContext, ReplicatedRoute) (*NativeSession, serviceauthz.Authority, func(), error) {
	f.opened++
	return nil, f.principal, func() {}, errors.New("pin session opened")
}

func (f *sessionlessPinFactory) ExecutionPinPrincipal() serviceauthz.Authority { return f.principal }

func (f *sessionlessPinFactory) ExecutionPinSessionPresent(DurableRequestTypedExecutionContext) (bool, error) {
	return f.present, nil
}

// A request whose Create acquired its pin has no pin session: the authority
// uses this controller's live lease as read and opens no session. A pin
// session journal, a lease due for renewal, or another controller's lease
// all go through the session as before.
func TestDurableRequestPinHeldWithoutSessionOpensNone(t *testing.T) {
	execution := typedExecutionFixture(t)
	_, _, route := lifecycleRunnerFixture(t)
	execution, _ = bindTypedExecutionPin(t, execution, route)
	binding, err := BuildDurableRequestExecutionPinBinding(execution)
	if err != nil {
		t.Fatal(err)
	}
	pin, err := executionpin.DerivePinID(binding)
	if err != nil {
		t.Fatal(err)
	}
	principal := serviceauthz.Authority{Node: [16]byte{7}, Generation: 1}
	acquired := func(controller serviceauthz.Authority) executionpin.Record {
		command := executionpin.Command{Operation: executionpin.OperationAcquire, Binding: binding, PinID: pin,
			AuthorityNode: executionpin.ID(controller.Node), AuthorityGeneration: 1,
			NextController: executionpin.ID(controller.Node), NextControllerEpoch: 1, NextLeaseExpiry: testPinLeaseExpiry}
		applied := executionpin.Apply(executionpin.Record{}, false, command, 10, testPinClock(10), executionpin.Digest{1}, executionpin.Digest{2})
		if applied.Reason != executionpin.ReasonApplied {
			t.Fatal("invalid pin fixture")
		}
		return applied.Record
	}
	for _, testCase := range []struct {
		name        string
		present     bool
		now         int64
		controller  serviceauthz.Authority
		wantSession bool
	}{
		{"held lease, no session", false, 10, principal, false},
		{"session journal present", true, 10, principal, true},
		{"lease due for renewal", false, int64(testPinLeaseExpiry - durableRequestPinInitialRenewWithin), principal, true},
		{"another controller's lease", false, 10, serviceauthz.Authority{Node: [16]byte{8}, Generation: 1}, true},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			record := acquired(testCase.controller)
			client := &pendingPinReadClient{route: route, record: record}
			executor, err := NewReplicatedExecutor(client, 1, time.Second)
			if err != nil {
				t.Fatal(err)
			}
			factory := &sessionlessPinFactory{principal: principal, present: testCase.present}
			authority, err := NewNativeDurableRequestExecutionPinAuthority(executor, factory)
			if err != nil {
				t.Fatal(err)
			}
			authority.now = func() int64 { return testCase.now }
			_, acquire, lease, err := authority.AcquireOrRecover(t.Context(), execution)
			if testCase.wantSession {
				if factory.opened != 1 || err == nil {
					t.Fatalf("opened=%d err=%v, want the session path", factory.opened, err)
				}
				return
			}
			wantAcquire, _ := record.AcquireCertificate()
			wantLease, _ := record.LeaseCertificate()
			if err != nil || factory.opened != 0 || acquire != wantAcquire || lease != wantLease {
				t.Fatalf("opened=%d lease=%+v err=%v", factory.opened, lease, err)
			}
		})
	}
}

// A fused Create-and-Acquire settles the request's Create when it applied,
// was refused for the ledger budget, or has an unknown outcome; any other
// result wrote nothing, so Create is proposed alone.
func TestDurableRequestFusedCreateFallsBackOnlyWhenNothingWasWritten(t *testing.T) {
	result := func(code uint32) DurableRequestLifecycleCASResult {
		return DurableRequestLifecycleCASResult{Ledger: replicatedstate.RequestLedgerCompletionResult{ResultCode: code}}
	}
	for _, testCase := range []struct {
		name    string
		result  DurableRequestLifecycleCASResult
		err     error
		settles bool
	}{
		{"applied", result(replicatedstate.ResultApplied), nil, true},
		{"ledger budget", result(replicatedstate.ResultRequestLedgerCapacity), nil, true},
		{"unknown outcome", DurableRequestLifecycleCASResult{}, raftservice.ErrOutcomeUnknown, true},
		{"acquire refused, no head", result(replicatedstate.ResultRequestLedgerNotFound), nil, false},
		{"not this exact command", result(replicatedstate.ResultRequestLedgerConflict), nil, false},
	} {
		if got := durableRequestFusedCreateSettles(testCase.result, testCase.err); got != testCase.settles {
			t.Errorf("%s: settles=%t, want %t", testCase.name, got, testCase.settles)
		}
	}
}
