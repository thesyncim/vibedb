package gateway

import (
	"errors"
	"testing"

	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/requestledger"
)

// TestDurableRequestPreviousWaveCleanupRunsOncePerDrive proves the next wave
// skips the previous wave's route-session cleanup only when the same drive
// already settled it, and that a drive without that proof (another gateway
// taking over after the release proof but before the cleanup) still runs it.
func TestDurableRequestPreviousWaveCleanupRunsOncePerDrive(t *testing.T) {
	wave, initial, route := lifecycleRunnerFixture(t)
	newRunner := func(proposer *lifecycleRunnerProposer, ledger *lifecycleRunnerLedger) *DurableRequestLifecycleRunner {
		t.Helper()
		runner, err := newDurableRequestLifecycleRunner(ledger,
			&lifecycleRunnerResolver{route: route, events: ledger.events}, proposer)
		if err != nil {
			t.Fatal(err)
		}
		return runner
	}
	newProposer := func(events *lifecycleRunnerEvents) *lifecycleRunnerProposer {
		return &lifecycleRunnerProposer{t: t, events: events, faultKind: -1,
			attempts: make(map[replication.CommandKind][][]byte)}
	}
	cleanupOrdinals := func(proposer *lifecycleRunnerProposer) []uint64 {
		ordinals := make([]uint64, len(proposer.cleanups))
		for index, pin := range proposer.cleanups {
			if pin.Phase != requestledger.RoutePinReleased {
				t.Fatalf("cleanup %d of a route pin in phase %d", index, pin.Phase)
			}
			ordinals[index] = pin.WaveOrdinal
		}
		return ordinals
	}

	t.Run("same drive", func(t *testing.T) {
		events := new(lifecycleRunnerEvents)
		ledger := &lifecycleRunnerLedger{head: initial, events: events}
		proposer := newProposer(events)
		runner := newRunner(proposer, ledger)
		first, err := runner.RunWave(t.Context(), wave)
		if err != nil {
			t.Fatal(err)
		}
		released := ledger.route
		if released.Phase != requestledger.RoutePinReleased || released.RecordDigest == (requestledger.Digest{}) ||
			first.SettledRoutePin != released.RecordDigest {
			t.Fatalf("wave 0 settled %x, released route %+v", first.SettledRoutePin, released)
		}
		// The proof is issued only after the session was retired and released.
		if got := cleanupOrdinals(proposer); len(got) != 1 || got[0] != 0 ||
			proposer.cleanups[0].RecordDigest != first.SettledRoutePin {
			t.Fatalf("wave 0 cleanups=%v", got)
		}
		next := wave
		next.Ordinal = 1
		next.SettledRoutePin = first.SettledRoutePin
		second, err := runner.RunWave(t.Context(), next)
		if err != nil {
			t.Fatal(err)
		}
		// Wave 1 cleaned only its own session: the previous one was not
		// retired or released a second time.
		if got := cleanupOrdinals(proposer); len(got) != 2 || got[1] != 1 ||
			second.SettledRoutePin != ledger.route.RecordDigest {
			t.Fatalf("same-drive cleanups=%v second=%x route=%x", got, second.SettledRoutePin, ledger.route.RecordDigest)
		}
	})

	t.Run("takeover after release proof", func(t *testing.T) {
		events := new(lifecycleRunnerEvents)
		ledger := &lifecycleRunnerLedger{head: initial, events: events}
		failing := newProposer(events)
		failing.cleanupFault = true
		// The first gateway records the release proof and dies in the session
		// cleanup, so nothing settled its route session.
		if _, err := newRunner(failing, ledger).RunWave(t.Context(), wave); !errors.Is(err, errLifecycleRunnerFault) {
			t.Fatalf("first gateway err=%v", err)
		}
		if ledger.route.Phase != requestledger.RoutePinReleased || ledger.route.WaveOrdinal != 0 {
			t.Fatalf("released route=%+v", ledger.route)
		}
		released := ledger.route.RecordDigest
		for _, proof := range []struct {
			name    string
			settled requestledger.Digest
		}{
			{"no proof", requestledger.Digest{}},
			{"another record", requestledger.Digest{0x5c}},
		} {
			takeover := newProposer(events)
			ledgerCopy := *ledger
			next := wave
			next.Ordinal = 1
			next.SettledRoutePin = proof.settled
			if _, err := newRunner(takeover, &ledgerCopy).RunWave(t.Context(), next); err != nil {
				t.Fatalf("%s: %v", proof.name, err)
			}
			got := cleanupOrdinals(takeover)
			if len(got) != 2 || got[0] != 0 || takeover.cleanups[0].RecordDigest != released || got[1] != 1 {
				t.Fatalf("%s: takeover cleanups=%v, want the previous wave's then its own", proof.name, got)
			}
		}
	})
}
