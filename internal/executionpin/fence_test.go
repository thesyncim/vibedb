package executionpin

import (
	"testing"

	"github.com/thesyncim/vibedb/internal/hlc"
)

func TestLeaseSurvivesUnrelatedWritesRestartAndRejectsCompetingController(t *testing.T) {
	acquire := testAcquire()
	acquire.NextLeaseExpiry = testExpiry(12)
	first := Apply(Record{}, false, acquire, 10, testClock(10), testDigest(80), testDigest(81))
	if first.Reason != ReasonApplied {
		t.Fatalf("acquire = %+v", first)
	}
	lease, ok := first.Record.LeaseCertificate()
	if !ok || ValidateSideEffectFence(lease, first.Record, 11, testClock(11)) != nil {
		t.Fatal("active controller was not fenced through its live lease")
	}
	// Unrelated writes advance the applied index, not the lease: a thousand
	// later entries whose clock is still short of the expiry keep it live.
	if ValidateSideEffectFence(lease, first.Record, 1_010, hlc.Timestamp{WallTime: 12*testSecond - 1}) != nil {
		t.Fatal("unrelated applies expired a live lease")
	}
	if ValidateSideEffectFence(lease, first.Record, 11, testClock(12)) == nil {
		t.Fatal("lease authorized a side effect at its expiry")
	}

	encoded, err := AppendRecord(nil, first.Record)
	if err != nil {
		t.Fatal(err)
	}
	reopened, err := OpenRecord(encoded)
	if err != nil || ValidateSideEffectFence(lease, reopened, 11, testClock(11)) != nil {
		t.Fatalf("restart changed lease authority: %v", err)
	}

	acquireDigest, err := AcquireCertificateDigest(first.Record.mustAcquireCertificate(t))
	if err != nil {
		t.Fatal(err)
	}
	recover := acquire
	recover.Operation = OperationRecover
	recover.ExpectedController = first.Record.Controller
	recover.ExpectedControllerEpoch = first.Record.ControllerEpoch
	recover.ExpectedLeaseExpiry = first.Record.LeaseExpiry
	recover.ExpectedLeaseRevision = first.Record.LeaseRevision
	recover.NextController = testID(82)
	recover.NextControllerEpoch = first.Record.ControllerEpoch + 1
	recover.NextLeaseExpiry = testExpiry(20)
	recover.AcquireCertificateDigest = acquireDigest

	// Any number of applies short of the expiry on the replicated clock leaves
	// the takeover refused.
	tooEarly := Apply(first.Record, true, recover, 5_000,
		hlc.Timestamp{WallTime: 12*testSecond - 1, Logical: 9}, testDigest(83), testDigest(84))
	if tooEarly.Reason != ReasonTooEarly || tooEarly.Mutated {
		t.Fatalf("recovery crossed a live lease: %+v", tooEarly)
	}
	second := Apply(first.Record, true, recover, 5_001, testClock(12), testDigest(83), testDigest(84))
	if second.Reason != ReasonApplied || !second.Mutated ||
		second.Record.ControllerEpoch != first.Record.ControllerEpoch+1 {
		t.Fatalf("recovery after expiry = %+v", second)
	}
	if ValidateSideEffectFence(lease, second.Record, 5_001, testClock(12)) == nil {
		t.Fatal("superseded gateway certificate authorized a side effect")
	}
	newLease, ok := second.Record.LeaseCertificate()
	if !ok || ValidateSideEffectFence(newLease, second.Record, 5_001, testClock(13)) != nil {
		t.Fatal("recovery controller did not receive exact side-effect authority")
	}

	// Every pin-guarded transition of the superseded holder carries its old
	// epoch and is refused.
	staleRenew := acquire
	staleRenew.Operation = OperationRenew
	staleRenew.ExpectedController, staleRenew.ExpectedControllerEpoch =
		first.Record.Controller, first.Record.ControllerEpoch
	staleRenew.NextController, staleRenew.NextControllerEpoch =
		first.Record.Controller, first.Record.ControllerEpoch
	staleRenew.ExpectedLeaseExpiry = first.Record.LeaseExpiry
	staleRenew.ExpectedLeaseRevision = first.Record.LeaseRevision
	staleRenew.NextLeaseExpiry = testExpiry(17)
	staleRenew.AcquireCertificateDigest = acquireDigest
	if got := Apply(second.Record, true, staleRenew, 5_002, testClock(13), testDigest(85), testDigest(86)); got.Reason != ReasonLeaseMismatch || got.Mutated {
		t.Fatalf("stale-epoch renew = %+v", got)
	}
	staleRelease := staleRenew
	staleRelease.Operation = OperationRelease
	staleRelease.NextController, staleRelease.NextControllerEpoch, staleRelease.NextLeaseExpiry = ID{}, 0, 0
	staleRelease.PrepareTerminalDigest = testDigest(87)
	if got := Apply(second.Record, true, staleRelease, 5_003, testClock(13), testDigest(88), testDigest(89)); got.Reason != ReasonLeaseMismatch || got.Mutated {
		t.Fatalf("stale-epoch release = %+v", got)
	}
}

func TestRenewKeepsEpochOnlyWhileLiveAndExpiryIsBounded(t *testing.T) {
	acquire := testAcquire()
	first := Apply(Record{}, false, acquire, 10, testClock(10), testDigest(90), testDigest(91))
	if first.Reason != ReasonApplied {
		t.Fatalf("acquire = %+v", first)
	}
	acquireDigest, err := AcquireCertificateDigest(first.Record.mustAcquireCertificate(t))
	if err != nil {
		t.Fatal(err)
	}
	renew := acquire
	renew.Operation = OperationRenew
	renew.ExpectedController, renew.ExpectedControllerEpoch = first.Record.Controller, first.Record.ControllerEpoch
	renew.NextController, renew.NextControllerEpoch = first.Record.Controller, first.Record.ControllerEpoch
	renew.ExpectedLeaseExpiry, renew.ExpectedLeaseRevision = first.Record.LeaseExpiry, first.Record.LeaseRevision
	renew.NextLeaseExpiry = testExpiry(20)
	renew.AcquireCertificateDigest = acquireDigest
	if got := Apply(first.Record, true, renew, 11, testClock(14), testDigest(92), testDigest(93)); got.Reason != ReasonTooEarly || got.Mutated {
		t.Fatalf("renew of a lapsed lease = %+v", got)
	}
	renewed := Apply(first.Record, true, renew, 11, testClock(13), testDigest(92), testDigest(93))
	if renewed.Reason != ReasonApplied || renewed.Record.ControllerEpoch != first.Record.ControllerEpoch ||
		renewed.Record.LeaseExpiry != testExpiry(20) || renewed.Record.LeaseRevision != 2 {
		t.Fatalf("live renew = %+v", renewed)
	}

	// A requested expiry must lie strictly after the applying clock and at
	// most MaxLeaseTermNanos past it.
	for _, next := range []uint64{testExpiry(13), testExpiry(13) + MaxLeaseTermNanos + 1} {
		bounded := renew
		bounded.NextLeaseExpiry = next
		if got := Apply(first.Record, true, bounded, 11, testClock(13), testDigest(94), testDigest(95)); got.Reason != ReasonLeaseBound || got.Mutated {
			t.Fatalf("renew to %d = %+v", next, got)
		}
	}
	far := acquire
	far.NextLeaseExpiry = testExpiry(10) + MaxLeaseTermNanos + 1
	if got := Apply(Record{}, false, far, 10, testClock(10), testDigest(96), testDigest(97)); got.Reason != ReasonLeaseBound || got.Mutated {
		t.Fatalf("acquire past the term bound = %+v", got)
	}
	if got := Apply(Record{}, false, acquire, 10, hlc.Timestamp{}, testDigest(96), testDigest(97)); got.Reason != ReasonInvalid {
		t.Fatalf("acquire without a replicated clock = %+v", got)
	}
}

func (record Record) mustAcquireCertificate(t *testing.T) AcquireCertificate {
	t.Helper()
	certificate, ok := record.AcquireCertificate()
	if !ok {
		t.Fatal("missing acquire certificate")
	}
	return certificate
}
