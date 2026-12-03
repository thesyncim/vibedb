package gatewayruntime

import (
	"context"
	"crypto/sha256"
	"errors"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/routegate"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
)

func dropFixtureGate(fixture dropTableRuntimeFixture) routegate.Status {
	fixture.client.mu.Lock()
	defer fixture.client.mu.Unlock()
	return fixture.client.dataGate.Status()
}

// A DDL cancelled while its drain waits for a held transaction releases the
// drain it began, although the gate never reached the caller's release list:
// the group's prepares are admitted again without the DDL being retried.
func TestSchemaDDLCancelledDuringPendingDrainReleasesIt(t *testing.T) {
	fixture := newDropTableRuntimeFixture(t, func(context.Context) error { return nil })
	fixture.client.mu.Lock()
	fixture.client.dataGate.SetHeldTransactions(1) // a prepared transaction holds the drain
	fixture.client.mu.Unlock()
	authorized, err := serviceauthz.WithAuthority(t.Context(), fixture.runtime.principal)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(authorized)
	operation := [32]byte{0x51, 0x52}
	identity, _ := gatewaySchemaDDLGateIdentity(operation, fixture.dataRoute.Group)
	done := make(chan error, 1)
	go func() {
		_, acquireErr := fixture.runtime.acquireGate(ctx, operation, fixture.dataRoute)
		done <- acquireErr
	}()
	deadline := time.Now().Add(10 * time.Second)
	for status := dropFixtureGate(fixture); status.Drain.Identity != identity ||
		status.Drain.State != routegate.DrainPending; status = dropFixtureGate(fixture) {
		if time.Now().After(deadline) {
			t.Fatalf("drain never began: %+v", status.Drain)
		}
		time.Sleep(time.Millisecond)
	}
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled acquire: %v", err)
	}
	fixture.client.mu.Lock()
	draining := fixture.client.dataGate.Draining()
	fixture.client.mu.Unlock()
	if status := dropFixtureGate(fixture); draining || status.Drain.State != routegate.DrainReleased {
		t.Fatalf("cancelled DDL left its drain: %+v", status.Drain)
	}
}

// A drain begun by a DDL that stopped before its operation record (a crash
// between BeginExclusive and the record) is found from the operation's
// journal directory and released by Recover.
func TestSchemaDDLRecoverReleasesDrainOrphanedBeforeItsOperationRecord(t *testing.T) {
	fixture := newDropTableRuntimeFixture(t, func(context.Context) error { return nil })
	ctx, err := serviceauthz.WithAuthority(t.Context(), fixture.runtime.principal)
	if err != nil {
		t.Fatal(err)
	}
	operation := [32]byte{0x61, 0x62}
	identity, binding := gatewaySchemaDDLGateIdentity(operation, fixture.dataRoute.Group)
	// What acquireGate does up to BeginExclusive, then nothing: the process
	// is gone before any release or operation record.
	session, err := fixture.runtime.openGateSession(ctx, operation, fixture.dataRoute, "acquire")
	if err != nil {
		t.Fatal(err)
	}
	if _, err = session.RouteGate(ctx, routegate.Command{Operation: routegate.OperationBeginExclusive,
		Epoch: dropFixtureGate(fixture).Epoch, Identity: identity, Binding: binding}); err != nil {
		t.Fatal(err)
	}
	if status := dropFixtureGate(fixture); status.Drain.Identity != identity || status.Drain.State != routegate.DrainActive {
		t.Fatalf("orphaned drain not in place: %+v", status.Drain)
	}
	if err = fixture.runtime.Recover(ctx); err != nil {
		t.Fatalf("Recover: %v", err)
	}
	if status := dropFixtureGate(fixture); status.Drain.State != routegate.DrainReleased {
		t.Fatalf("Recover left the orphaned drain: %+v", status.Drain)
	}
}

// The abandoned-drain release leaves a drain that a durable step of its
// operation still needs: a schema operation whose replicated record reached
// Running (past it, the source cut stays fenced until activation), and a
// table drop whose retirement is pending in the catalog (its old gates stay
// fenced until publication). The catalog that records a pending retirement
// no longer has the dropped table's descriptors, so the release finds no
// route on the group there either; the second case pins the outcome.
func TestSchemaDDLAbandonedDrainReleaseKeepsADrainItsOperationStillNeeds(t *testing.T) {
	t.Run("running schema operation", func(t *testing.T) {
		fixture := newDropTableRuntimeFixture(t, func(context.Context) error { return nil })
		ctx, err := serviceauthz.WithAuthority(t.Context(), fixture.runtime.principal)
		if err != nil {
			t.Fatal(err)
		}
		operation := [32]byte{0x71, 0x72}
		intent := []byte(`{"rollout":"test"}`)
		if err = fixture.authority.PublishOperation(ctx, 0, gateway.ReplicatedOperationRecord{
			ID: operation, Kind: gateway.ReplicatedOperationSchema, State: gateway.ReplicatedOperationRunning,
			Revision: 1, CatalogGeneration: 1, Proof: [32]byte{1},
			IntentDigest: sha256.Sum256(intent), Intent: intent,
		}); err != nil {
			t.Fatal(err)
		}
		identity, binding := gatewaySchemaDDLGateIdentity(operation, fixture.dataRoute.Group)
		session, err := fixture.runtime.openGateSession(ctx, operation, fixture.dataRoute, "acquire")
		if err != nil {
			t.Fatal(err)
		}
		if _, err = session.RouteGate(ctx, routegate.Command{Operation: routegate.OperationBeginExclusive,
			Epoch: dropFixtureGate(fixture).Epoch, Identity: identity, Binding: binding}); err != nil {
			t.Fatal(err)
		}
		if err = fixture.runtime.releaseAbandonedDrain(ctx, operation, fixture.dataRoute.Group); err != nil {
			t.Fatalf("release with a Running operation record: %v", err)
		}
		if status := dropFixtureGate(fixture); status.Drain.Identity != identity || status.Drain.State != routegate.DrainActive {
			t.Fatalf("release dropped the drain of a Running operation: %+v", status.Drain)
		}
	})
	t.Run("pending table retirement", func(t *testing.T) {
		receiverLoss := errors.New("receiver response lost after durable retirement")
		refreshed := false
		fixture := newDropTableRuntimeFixture(t, func(context.Context) error {
			if !refreshed {
				refreshed = true
				return receiverLoss
			}
			return nil
		})
		ctx, err := serviceauthz.WithAuthority(t.Context(), fixture.runtime.principal)
		if err != nil {
			t.Fatal(err)
		}
		if err = fixture.runtime.DropTable(ctx, "drop_messages", false); !errors.Is(err, receiverLoss) {
			t.Fatalf("DropTable = %v, want the receiver loss after durable retirement", err)
		}
		current, err := fixture.authority.Read(ctx)
		if err != nil {
			t.Fatal(err)
		}
		table, operation, pending := current.PendingProvisionedTableRetirement()
		if !pending || table != "drop_messages" {
			t.Fatalf("pending retirement = %q,%v", table, pending)
		}
		identity, _ := gatewaySchemaDDLGateIdentity(operation, fixture.dataRoute.Group)
		if status := dropFixtureGate(fixture); status.Drain.Identity != identity || status.Drain.State != routegate.DrainActive {
			t.Fatalf("the drop's drain is not in place: %+v", status.Drain)
		}
		if err = fixture.runtime.releaseAbandonedDrain(ctx, operation, fixture.dataRoute.Group); err != nil {
			t.Fatalf("release with a pending table retirement: %v", err)
		}
		if status := dropFixtureGate(fixture); status.Drain.Identity != identity || status.Drain.State != routegate.DrainActive {
			t.Fatalf("release dropped the drain of a pending table retirement: %+v", status.Drain)
		}
	})
}
