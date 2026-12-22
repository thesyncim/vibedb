package gatewayruntime

import (
	"context"
	"encoding/hex"
	"errors"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/thesyncim/vibedb/internal/schemainstall"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/sql/driver"
	vibejson "github.com/thesyncim/vibejson"
)

func TestSchemaRecoveryRunsOncePerEvent(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		attempts, result := 0, errors.New("a replica is down")
		gate := make(chan struct{})
		r := &schemaRecovery{ctx: ctx, attempt: func(context.Context) error { attempts++; <-gate; return result }}
		expect := func(want int) {
			t.Helper()
			synctest.Wait()
			if attempts != want {
				t.Fatalf("%d attempts, want %d", attempts, want)
			}
		}
		r.start()
		expect(1)
		gate <- struct{}{}
		time.Sleep(time.Hour) // a failed attempt isn't repeated without an event
		expect(1)

		event := r.nextEvent()
		r.start()
		<-event
		expect(2)
		r.start() // several events during an attempt make one more attempt
		r.start()
		r.request()
		expect(2)
		gate <- struct{}{}
		expect(3)
		gate <- struct{}{}
		expect(3)

		event, result = r.nextEvent(), nil
		r.request() // no event of its own
		expect(4)
		select {
		case <-event:
			t.Fatal("a request is an event")
		default:
		}
		r.start()
		gate <- struct{}{}
		expect(4) // it succeeded, so nothing is left to do
		<-event

		cancel()
		r.start()
		r.wait()
		expect(4)
	})
	var none *schemaRecovery
	none.start()
	none.request()
	none.wait()
}

// failActivation makes one member refuse to activate until it is cleared.
func failActivation(f *sequentialSchemaFixture) {
	f.onActivate = func(member uint64, _ schemainstall.Request) error {
		if member == 2 {
			return schemainstall.ErrBound
		}
		return nil
	}
}

func TestSchemaChangeWaitsForTheOpenOne(t *testing.T) {
	f := newSequentialSchemaFixture(t)
	failActivation(f)
	if err := f.runtime.Execute(t.Context(), `ALTER TABLE prisma_mig_target ADD COLUMN subtitle TEXT`); !errors.Is(err, schemainstall.ErrBound) {
		t.Fatalf("a member that refuses: %v", err)
	}
	const next = `ALTER TABLE prisma_mig_target ADD COLUMN next TEXT`
	short, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	err := f.runtime.Execute(short, next)
	var state interface{ SQLState() string }
	if !errors.As(err, &state) || state.SQLState() != "55P03" || !errors.Is(err, driver.ErrLockNotAvailable) {
		t.Fatalf("a change behind an open one, at its timeout: %v", err)
	}
	stopped, stop := context.WithCancel(t.Context())
	stop()
	if err := f.runtime.Execute(stopped, next); !errors.Is(err, context.Canceled) {
		t.Fatalf("a cancelled wait: %v", err)
	}

	// The statement goes on when an event reports that the member is back.
	recovery := &schemaRecovery{ctx: t.Context(), attempt: func(context.Context) error { return errors.New("down") }}
	f.runtime.recovery = recovery
	done := make(chan error, 1)
	waiting := make(chan struct{})
	refusals := 0
	f.onActivate = func(member uint64, _ schemainstall.Request) error {
		if member != 2 {
			return nil
		}
		if refusals++; refusals == 1 {
			close(waiting)
			return schemainstall.ErrBound
		}
		return nil
	}
	go func() { done <- f.runtime.Execute(t.Context(), next) }()
	<-waiting
	recovery.start()
	if err := <-done; err != nil {
		t.Fatalf("the change after the event: %v", err)
	}
	snap, err := f.authority.Read(t.Context())
	if err != nil || f.tableSchemaGeneration(snap) != 3 {
		t.Fatalf("schema generation %d, err %v, want both changes (3)", f.tableSchemaGeneration(snap), err)
	}
	recovery.wait()
}

// A change that another catalog publication follows is finished first: it is
// bound to the head it started from.
func TestCatalogPublicationFinishesTheOpenChange(t *testing.T) {
	f := newSequentialSchemaFixture(t)
	failActivation(f)
	if err := f.runtime.Execute(t.Context(), `ALTER TABLE prisma_mig_target ADD COLUMN subtitle TEXT`); err == nil {
		t.Fatal("the change didn't stop")
	}
	f.onActivate = nil
	lane, err := f.runtime.enterPublication(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	lane.leave()
	open, err := openSchemaOperation(t.Context(), f.authority)
	if err != nil || open {
		t.Fatalf("open=%t err=%v after the publication lane", open, err)
	}
}

// Recover runs beside statements. The change that a stopped coordinator left
// open is finished with no statement at all.
func TestSchemaRecoveryFinishesWithoutTraffic(t *testing.T) {
	f := newSequentialSchemaFixture(t)
	failActivation(f)
	if err := f.runtime.Execute(t.Context(), `CREATE INDEX i_score ON prisma_mig_target (score)`); err == nil {
		t.Fatal("the change didn't stop")
	}
	logged := make(chan string, 16)
	recovery := &schemaRecovery{ctx: t.Context(), attempt: f.runtime.Recover,
		logf: func(format string, args ...any) { logged <- format }}
	recovery.start()
	if line := <-logged; !strings.Contains(line, "finish open schema changes") {
		t.Fatal(line)
	}
	recovery.wait()
	f.onActivate = nil
	recovery.start()
	recovery.wait()
	snap, err := f.authority.Read(t.Context())
	if err != nil || f.tableSchemaGeneration(snap) != 2 {
		t.Fatalf("schema generation %d, err %v, want 2", f.tableSchemaGeneration(snap), err)
	}
	if open, err := openSchemaOperation(t.Context(), f.authority); err != nil || open {
		t.Fatalf("open=%t err=%v", open, err)
	}
}

// A node that starts tells the DDL owner. Only a member of the roster with the
// schema capability may, and the request carries no statement.
func TestOwnerSettlesOnRequest(t *testing.T) {
	fixture := runtimeForwardDDLFixture(t, func(context.Context, serviceauthz.Authority, string) error {
		t.Error("a settle request ran a statement")
		return nil
	})
	settled := 0
	fixture.owner.ddlForwardOwner.settle = func() { settled++ }
	request := gatewayDDLForwardRequest{Op: "schema_settle", Actor: hex.EncodeToString(fixture.actor.Node[:]),
		Generation: 1, Deadline: time.Now().Add(time.Minute).UnixNano()}
	send := func(peer int, request gatewayDDLForwardRequest) gatewayDDLForwardResponse {
		t.Helper()
		raw, err := vibejson.Marshal(&request)
		if err != nil {
			t.Fatal(err)
		}
		return runtimeSendRawDDL(t, fixture, peer, raw)
	}
	if got := send(1, request); got.Status == "error" || settled != 1 {
		t.Fatalf("response=%+v settled=%d", got, settled)
	}
	if got := send(3, request); got.State != "42501" {
		t.Fatalf("a node outside the roster: %+v", got)
	}
	request.SQL = "DROP TABLE things"
	if got := send(1, request); got.State != "08P01" || settled != 1 {
		t.Fatalf("with a statement: %+v settled=%d", got, settled)
	}
}
