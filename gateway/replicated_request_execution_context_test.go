package gateway

import (
	"bytes"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/executionpin"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/requestledger"
)

func TestDurableRequestTypedExecutionContextBindsWideReplay(t *testing.T) {
	key, program := durableLogicalStreamFixture(t, 4097, 3)
	measurement, pages := durableLogicalStreamBuild(t, key, program)
	reader, err := openDurableRequestRecipeStream(
		key, measurement.descriptor(), durableRequestPlanPageSource(pages),
	)
	if err != nil {
		t.Fatal(err)
	}
	home, err := requestledger.Home(key.RequestKey)
	if err != nil {
		t.Fatal(err)
	}
	recipe := DurableRequestRecipe{
		CatalogGeneration: reader.CatalogGeneration,
		Identity:          reader.Identity,
		Contract:          reader.Contract,
		Tenant:            bytes.Clone(reader.Tenant),
		KeyDigest:         reader.KeyDigest,
		RequestID:         reader.RequestID,
		RequestDigest:     reader.RequestDigest,
		TargetCount:       reader.TargetCount,
		TargetStream:      reader,
	}
	execution, err := NewDurableRequestTypedExecutionContext(
		DurableRequestLedgerHome{
			Identity: replication.Digest{1}, Point: home, TopologyGeneration: 9,
		},
		key,
		recipe,
	)
	if err != nil {
		t.Fatal(err)
	}
	for pass := 0; pass < 2; pass++ {
		if pass != 0 {
			if err = execution.Targets.Reset(); err != nil {
				t.Fatal(err)
			}
		}
		var count uint64
		for execution.Targets.Next() {
			count++
			if execution.Targets.BufferedBytes() > durableRequestReaderMaxLiveBytes {
				t.Fatalf("live bytes exceeded fixed bound")
			}
		}
		if err = execution.Targets.Err(); err != nil ||
			!execution.Targets.Complete() || count != 4097 {
			t.Fatalf("pass=%d count=%d complete=%v err=%v", pass, count, execution.Targets.Complete(), err)
		}
	}
}

func TestDurableRequestTerminalAuthorityIsStableAndContractBound(t *testing.T) {
	execution := typedExecutionFixture(t)
	_, _, route := lifecycleRunnerFixture(t)
	execution.Home.route = cloneDurableRequestRoute(route)
	commit := []byte("commit-cursor")
	abort := []byte("abort-cursor")
	execution.Recipe.Contract.CommitTerminalStateDigest = replication.Digest(
		requestledger.NextStateDigest(execution.Recipe.Contract.CommitTransitionTag, commit),
	)
	execution.Recipe.Contract.AbortTerminalStateDigest = replication.Digest(
		requestledger.NextStateDigest(execution.Recipe.Contract.AbortTransitionTag, abort),
	)
	release := terminalAuthorityRelease(t, execution)
	bindingDigest, err := executionpin.BindingDigest(release.Binding)
	if err != nil {
		t.Fatal(err)
	}
	execution.Recipe.Contract.PinDigest = replication.Digest(bindingDigest)
	key := DurableRequestAckDerivationKey{1}
	first, err := NewDurableRequestTerminalAuthority(execution, key, commit, abort, release)
	if err != nil {
		t.Fatal(err)
	}
	second, err := NewDurableRequestTerminalAuthority(execution, key, commit, abort, release)
	if err != nil || first.AckToken != second.AckToken ||
		!bytes.Equal(first.CommitCursor, commit) || !bytes.Equal(first.AbortCursor, abort) {
		t.Fatal("terminal authority was not restart-stable")
	}
	drifted := bytes.Clone(commit)
	drifted[0] ^= 1
	if _, err = NewDurableRequestTerminalAuthority(execution, key, drifted, abort, release); err == nil {
		t.Fatal("terminal cursor drift accepted")
	}
	release.Binding.RequestDigest[0] ^= 1
	if _, err = NewDurableRequestTerminalAuthority(execution, key, commit, abort, release); err == nil {
		t.Fatal("execution-pin drift accepted")
	}
}

func typedExecutionFixture(t testing.TB) DurableRequestTypedExecutionContext {
	return typedExecutionFixtureCount(t, 3)
}

func typedExecutionFixtureCount(t testing.TB, count int) DurableRequestTypedExecutionContext {
	t.Helper()
	key, program := durableLogicalStreamFixture(t, count, 3)
	measurement, pages := durableLogicalStreamBuild(t, key, program)
	reader, err := openDurableRequestRecipeStream(
		key, measurement.descriptor(), durableRequestPlanPageSource(pages),
	)
	if err != nil {
		t.Fatal(err)
	}
	home, err := requestledger.Home(key.RequestKey)
	if err != nil {
		t.Fatal(err)
	}
	execution, err := NewDurableRequestTypedExecutionContext(
		DurableRequestLedgerHome{Identity: replication.Digest{1}, Point: home}, key,
		DurableRequestRecipe{
			CatalogGeneration: reader.CatalogGeneration, Identity: reader.Identity,
			Contract: reader.Contract, Tenant: bytes.Clone(reader.Tenant),
			KeyDigest: reader.KeyDigest, RequestID: reader.RequestID,
			RequestDigest: reader.RequestDigest, TargetCount: reader.TargetCount,
			TargetStream: reader,
		},
	)
	if err != nil {
		t.Fatal(err)
	}
	return execution
}

func terminalAuthorityRelease(
	t testing.TB,
	execution DurableRequestTypedExecutionContext,
) executionpin.Command {
	t.Helper()
	binding, err := BuildDurableRequestExecutionPinBinding(execution)
	if err != nil {
		t.Fatal(err)
	}
	pin, err := executionpin.DerivePinID(binding)
	if err != nil {
		t.Fatal(err)
	}
	acquire := executionpin.AcquireCertificate{
		PinID: pin, Binding: binding, AuthorityDigest: executionpin.Digest{4},
		Applied: 1, Controller: executionpin.ID{2}, ControllerEpoch: 1,
		LeaseExpiry: testPinLeaseExpiry,
	}
	acquireDigest, err := executionpin.AcquireCertificateDigest(acquire)
	if err != nil {
		t.Fatal(err)
	}
	return executionpin.Command{
		Operation: executionpin.OperationRelease, Binding: binding, PinID: pin,
		AuthorityNode: executionpin.ID{1}, AuthorityGeneration: 1,
		ExpectedController: executionpin.ID{2}, ExpectedControllerEpoch: 1,
		ExpectedLeaseExpiry: testPinLeaseExpiry, ExpectedLeaseRevision: 1,
		AcquireCertificateDigest: acquireDigest,
	}
}

// Gateway pin fixtures read a fake commit clock as the applied index in wall
// nanoseconds, so a fixture lease expiring at testPinLeaseExpiry is live and
// not yet due for renewal at every applied index the fixtures use.
const testPinLeaseExpiry = uint64(30 * time.Second)

// testPinClock is the fixture commit clock at applied index applied.
func testPinClock(applied uint64) hlc.Timestamp { return hlc.Timestamp{WallTime: int64(applied)} }

func bindTypedExecutionPin(
	t testing.TB,
	execution DurableRequestTypedExecutionContext,
	route ReplicatedRoute,
) (DurableRequestTypedExecutionContext, executionpin.Command) {
	t.Helper()
	// Runner fixtures customize wave counts and terminal cursors before
	// binding. Seal those changes instead of retaining a stale protocol hash.
	if !validDurableRequestProtocolProgram(execution.Recipe.Contract) {
		execution.Recipe.Contract.ProtocolProgramDigest = durableRequestProtocolProgramDigest(execution.Recipe.Contract)
	}
	execution.Home.route = cloneDurableRequestRoute(route)
	binding, err := BuildDurableRequestExecutionPinBinding(execution)
	if err != nil {
		t.Fatal(err)
	}
	bindingDigest, err := executionpin.BindingDigest(binding)
	if err != nil {
		t.Fatal(err)
	}
	execution.Recipe.Contract.PinDigest = replication.Digest(bindingDigest)
	execution.Recipe.Contract.TerminalContractDigest = durableRequestTerminalContractDigest(execution.Recipe.Contract)
	release := terminalAuthorityRelease(t, execution)
	acquire := executionpin.AcquireCertificate{
		PinID: release.PinID, Binding: release.Binding, AuthorityDigest: executionpin.Digest{4},
		Applied: 1, Controller: release.ExpectedController,
		ControllerEpoch: release.ExpectedControllerEpoch,
		LeaseExpiry:     release.ExpectedLeaseExpiry,
	}
	lease := executionpin.LeaseCertificate{
		PinID: release.PinID, AcquireCertificateDigest: release.AcquireCertificateDigest,
		AuthorityDigest: executionpin.Digest{4}, Controller: release.ExpectedController,
		ControllerEpoch: release.ExpectedControllerEpoch,
		LeaseExpiry:     release.ExpectedLeaseExpiry,
		Revision:        release.ExpectedLeaseRevision, Applied: 1,
	}
	bound, err := BindDurableRequestExecutionPin(execution, route, acquire, lease)
	if err != nil {
		t.Fatal(err)
	}
	return bound, release
}

func TestDurableRequestTypedExecutionContextRejectsIdentityDrift(t *testing.T) {
	key, program := durableLogicalStreamFixture(t, 3, 3)
	measurement, pages := durableLogicalStreamBuild(t, key, program)
	reader, err := openDurableRequestRecipeStream(
		key, measurement.descriptor(), durableRequestPlanPageSource(pages),
	)
	if err != nil {
		t.Fatal(err)
	}
	home, err := requestledger.Home(key.RequestKey)
	if err != nil {
		t.Fatal(err)
	}
	recipe := DurableRequestRecipe{
		CatalogGeneration: reader.CatalogGeneration,
		Identity:          reader.Identity,
		Contract:          reader.Contract,
		Tenant:            bytes.Clone(reader.Tenant),
		KeyDigest:         reader.KeyDigest,
		RequestID:         reader.RequestID,
		RequestDigest:     reader.RequestDigest,
		TargetCount:       reader.TargetCount,
		TargetStream:      reader,
	}
	validHome := DurableRequestLedgerHome{Identity: replication.Digest{1}, Point: home}
	tests := []struct {
		name   string
		mutate func(*DurableRequestLedgerHome, *DurableRequestLedgerKey, *DurableRequestRecipe)
	}{
		{"home", func(home *DurableRequestLedgerHome, _ *DurableRequestLedgerKey, _ *DurableRequestRecipe) {
			home.Point[0] ^= 1
		}},
		{"digest", func(_ *DurableRequestLedgerHome, key *DurableRequestLedgerKey, _ *DurableRequestRecipe) {
			key.Digest[0] ^= 1
		}},
		{"request", func(_ *DurableRequestLedgerHome, _ *DurableRequestLedgerKey, recipe *DurableRequestRecipe) {
			recipe.RequestID[0] ^= 1
		}},
		{"tenant", func(_ *DurableRequestLedgerHome, _ *DurableRequestLedgerKey, recipe *DurableRequestRecipe) {
			recipe.Tenant[0] ^= 1
		}},
		{"count", func(_ *DurableRequestLedgerHome, _ *DurableRequestLedgerKey, recipe *DurableRequestRecipe) {
			recipe.TargetCount++
		}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			driftedHome, driftedKey, driftedRecipe := validHome, key, recipe
			driftedRecipe.Tenant = bytes.Clone(recipe.Tenant)
			test.mutate(&driftedHome, &driftedKey, &driftedRecipe)
			if _, err := NewDurableRequestTypedExecutionContext(
				driftedHome, driftedKey, driftedRecipe,
			); err == nil {
				t.Fatal("identity drift accepted")
			}
		})
	}
}
