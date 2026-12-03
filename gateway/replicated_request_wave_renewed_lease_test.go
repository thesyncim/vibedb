package gateway

import (
	"context"
	"errors"
	"testing"

	"github.com/thesyncim/vibedb/internal/executionpin"
)

// renewedPinFencer reads one fixed pin record through the production fence
// check and counts its reads.
type renewedPinFencer struct {
	record executionpin.Record
	reads  int
}

func (fencer *renewedPinFencer) ValidateExecutionPinFence(
	_ context.Context,
	_ ReplicatedRoute,
	lease executionpin.LeaseCertificate,
	_ uint64,
) (ReplicatedExecutionPinReadResult, error) {
	fencer.reads++
	result := ReplicatedExecutionPinReadResult{
		Record: fencer.record, Found: true, Applied: 100, CommitClock: testPinClock(30),
	}
	if executionpin.ValidateSideEffectFence(lease, result.Record, result.Applied, result.CommitClock) != nil {
		if executionPinLeaseAdvanced(lease, result.Record, result.Applied, result.CommitClock) {
			return result, &durableExecutionPinAdvancedError{}
		}
		return ReplicatedExecutionPinReadResult{}, ErrDurableRequestConflict
	}
	return result, nil
}

// A renewal the request's driver lands while a wave is being built moves the
// lease revision only. The wave's fence adopts the renewed lease from its own
// read when it is exactly the lease the renewal installed for the same
// acquisition, controller and epoch: one read, no refresh. Any other lease,
// or no renewal proof, still sends the wave back through admission.
func TestDurableRequestWaveFenceAdoptsRenewedLeaseWithoutRereading(t *testing.T) {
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
	node := executionpin.ID{7}
	acquired := executionpin.Apply(executionpin.Record{}, false, executionpin.Command{
		Operation: executionpin.OperationAcquire, Binding: binding, PinID: pin,
		AuthorityNode: node, AuthorityGeneration: 1, NextController: node, NextControllerEpoch: 1,
		NextLeaseExpiry: 40,
	}, 10, testPinClock(10), executionpin.Digest{1}, executionpin.Digest{2})
	if acquired.Reason != executionpin.ReasonApplied {
		t.Fatalf("acquire fixture: %+v", acquired)
	}
	initial, _ := acquired.Record.LeaseCertificate()
	acquire, _ := acquired.Record.AcquireCertificate()
	acquireDigest, err := executionpin.AcquireCertificateDigest(acquire)
	if err != nil {
		t.Fatal(err)
	}
	renewed := executionpin.Apply(acquired.Record, true, executionpin.Command{
		Operation: executionpin.OperationRenew, Binding: binding, PinID: pin,
		AuthorityNode: node, AuthorityGeneration: 1, NextController: node, NextControllerEpoch: 1,
		NextLeaseExpiry:    40 + uint64(DurableRequestExecutionPinTerm),
		ExpectedController: node, ExpectedControllerEpoch: 1, ExpectedLeaseExpiry: 40,
		ExpectedLeaseRevision: 1, AcquireCertificateDigest: acquireDigest,
	}, 20, testPinClock(20), executionpin.Digest{3}, executionpin.Digest{4})
	if renewed.Reason != executionpin.ReasonApplied {
		t.Fatalf("renew fixture: %+v", renewed)
	}
	current, _ := renewed.Record.LeaseCertificate()
	if current.Revision != 2 || current.ControllerEpoch != 1 {
		t.Fatalf("renewed lease = %+v", current)
	}
	takenOver := current
	takenOver.ControllerEpoch = 2

	for _, testCase := range []struct {
		name    string
		renewed func(executionpin.LeaseCertificate) (executionpin.LeaseCertificate, bool)
		adopt   bool
	}{
		{"renewal proof", func(executionpin.LeaseCertificate) (executionpin.LeaseCertificate, bool) { return current, true }, true},
		{"no renewal", nil, false},
		{"no proof yet", func(executionpin.LeaseCertificate) (executionpin.LeaseCertificate, bool) {
			return executionpin.LeaseCertificate{}, false
		}, false},
		{"other epoch", func(executionpin.LeaseCertificate) (executionpin.LeaseCertificate, bool) { return takenOver, true }, false},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			fencer := &renewedPinFencer{record: renewed.Record}
			runner := &DurableRequestLifecycleRunner{pinFencer: fencer}
			wave := DurableRequestWave{ExecutionPinRoute: route, ExecutionPinLease: initial, Renewed: testCase.renewed}
			err := runner.fenceWaveSideEffect(context.Background(), &wave)
			if fencer.reads != 1 {
				t.Fatalf("fence read the pin %d times, want once", fencer.reads)
			}
			if testCase.adopt {
				if err != nil || wave.ExecutionPinLease != current {
					t.Fatalf("fence err=%v lease=%+v, want the renewed lease admitted", err, wave.ExecutionPinLease)
				}
				return
			}
			var advanced *durableExecutionPinAdvancedError
			if !errors.As(err, &advanced) || wave.ExecutionPinLease != initial {
				t.Fatalf("fence err=%v lease=%+v, want a fresh admission with the old lease untouched", err, wave.ExecutionPinLease)
			}
		})
	}
}
