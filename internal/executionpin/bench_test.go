package executionpin

import "testing"

func benchReleaseFixtures(b *testing.B) (Command, Record, LeaseCertificate, Completion, Digest) {
	b.Helper()
	acquire := testAcquire()
	auth1, cmd1 := testDigest(20), testDigest(21)
	acq := Apply(Record{}, false, acquire, 10, testClock(10), auth1, cmd1)
	if acq.Reason != ReasonApplied {
		b.Fatalf("acquire failed: %+v", acq)
	}
	rec := acq.Record
	lease, ok := rec.LeaseCertificate()
	if !ok {
		b.Fatal("missing lease cert")
	}
	acqCert, _ := rec.AcquireCertificate()
	acqDigest, err := AcquireCertificateDigest(acqCert)
	if err != nil {
		b.Fatal(err)
	}
	release := acquire
	release.Operation = OperationRelease
	release.ExpectedController, release.ExpectedControllerEpoch = rec.Controller, rec.ControllerEpoch
	release.ExpectedLeaseRevision = rec.LeaseRevision
	release.ExpectedLeaseExpiry = rec.LeaseExpiry
	release.NextController, release.NextControllerEpoch, release.NextLeaseExpiry = ID{}, 0, 0
	release.PrepareTerminalDigest = testDigest(31)
	release.AcquireCertificateDigest = acqDigest
	relAuth := testDigest(26)
	rel := Apply(rec, true, release, 17, testClock(17), relAuth, testDigest(27))
	if rel.Reason != ReasonApplied {
		b.Fatalf("release failed: %+v", rel)
	}
	comp, err := CompletionFromRecord(OperationRelease, rel.Record)
	if err != nil {
		b.Fatal(err)
	}
	return release, rec, lease, comp, relAuth
}

func BenchmarkValidateSideEffectFence(b *testing.B) {
	_, rec, lease, _, _ := benchReleaseFixtures(b)
	clock := testClock(11)
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		if err := ValidateSideEffectFence(lease, rec, 11, clock); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkApplyRenew(b *testing.B) {
	acquire := testAcquire()
	rec := Apply(Record{}, false, acquire, 10, testClock(10), testDigest(20), testDigest(21)).Record
	acqCert, _ := rec.AcquireCertificate()
	acqDigest, _ := AcquireCertificateDigest(acqCert)
	renew := acquire
	renew.Operation = OperationRenew
	renew.ExpectedController, renew.ExpectedControllerEpoch = rec.Controller, rec.ControllerEpoch
	renew.ExpectedLeaseRevision = rec.LeaseRevision
	renew.NextController, renew.NextControllerEpoch = rec.Controller, rec.ControllerEpoch
	renew.ExpectedLeaseExpiry, renew.NextLeaseExpiry = rec.LeaseExpiry, testExpiry(15)
	renew.AcquireCertificateDigest = acqDigest
	auth, cmdDigest := testDigest(22), testDigest(23)
	clock := testClock(11)
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		tr := Apply(rec, true, renew, 11, clock, auth, cmdDigest)
		if tr.Reason != ReasonApplied {
			b.Fatal(tr)
		}
	}
}

func BenchmarkCompletionFromRecordRelease(b *testing.B) {
	release, rec, _, _, relAuth := benchReleaseFixtures(b)
	relRec := Apply(rec, true, release, 17, testClock(17), relAuth, testDigest(27)).Record
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		if _, err := CompletionFromRecord(OperationRelease, relRec); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkAppendOpenCompletionRelease(b *testing.B) {
	_, _, _, comp, _ := benchReleaseFixtures(b)
	buf := make([]byte, 0, CompletionBytes)
	encoded, err := AppendCompletion(buf, comp)
	if err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.Run("append", func(b *testing.B) {
		for b.Loop() {
			var appendErr error
			buf, appendErr = AppendCompletion(buf[:0], comp)
			if appendErr != nil {
				b.Fatal(appendErr)
			}
		}
	})
	b.Run("open", func(b *testing.B) {
		for b.Loop() {
			if _, err := OpenCompletion(encoded); err != nil {
				b.Fatal(err)
			}
		}
	})
}

func BenchmarkValidateReleasePair(b *testing.B) {
	release, _, _, comp, relAuth := benchReleaseFixtures(b)
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		if err := ValidateReleasePair(release, comp, relAuth); err != nil {
			b.Fatal(err)
		}
	}
}
