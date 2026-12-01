package gateway

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"

	"github.com/thesyncim/vibedb/internal/nodemem"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/pgwire"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/sql/driver"
)

func nodeMemorySession() *postgresSession {
	return &postgresSession{
		authority:    serviceauthz.Authority{Node: rafttransport.NodeID{1}, Generation: 1},
		state:        driver.SessionIdle,
		flag:         new(query.CancelFlag),
		rows:         1000,
		bytes:        1 << 20,
		intermediate: 1 << 20,
		statements:   make(map[pgwire.BackendStatement]struct{}),
	}
}

func TestPostgresStatementReservesAndReleasesNodeMemory(t *testing.T) {
	ledger := nodemem.NewLedger(nodemem.PlanFor(100 << 20))
	nodemem.Install(ledger)
	defer nodemem.Install(nil)

	session := nodeMemorySession()
	st, err := session.Prepare(context.Background(), "SELECT 1 + 2")
	if err != nil {
		t.Fatal(err)
	}
	var rows pgwire.BackendRows
	if err := st.QueryInto(context.Background(), nil, &rows); err != nil {
		t.Fatal(err)
	}
	if session.memory.Active() || ledger.Query.Used() != 0 {
		t.Fatalf("statement left reservation active=%v charge=%d", session.memory.Active(), ledger.Query.Used())
	}
	if ledger.Query.Refused() != 0 {
		t.Fatal("a one-row statement was refused")
	}
}

func TestPostgresShedStatementReportsOutOfMemoryNotCancel(t *testing.T) {
	ledger := nodemem.NewLedger(nodemem.PlanFor(100 << 20))
	nodemem.Install(ledger)
	defer nodemem.Install(nil)

	session := nodeMemorySession()
	if _, err := session.beginStatement(context.Background()); err != nil {
		t.Fatal(err)
	}
	memory := session.statementMemory()
	if memory == nil {
		t.Fatal("installed ledger gave the statement no reservation")
	}
	var mark atomic.Int64
	if err := memory.Raise(&mark, 30<<20); err != nil {
		t.Fatal(err)
	}
	if shed := ledger.Observe(ledger.Plan().TripBytes() + 1); shed != 1 {
		t.Fatalf("shed %d", shed)
	}
	if !session.flag.Canceled() {
		t.Fatal("shed did not reach the session flag")
	}
	for _, cause := range []error{query.ErrCanceled, context.Canceled} {
		if err := session.statementError(cause); !errors.Is(err, nodemem.ErrQueryShed) {
			t.Fatalf("shed statement %v reported as %v", cause, err)
		}
	}
	session.endStatement()
	if session.flag.Canceled() {
		t.Fatal("session flag still canceled after the shed statement ended")
	}
	if ledger.Query.Used() != 0 {
		t.Fatalf("shed statement leaked %d bytes", ledger.Query.Used())
	}
	// The next statement starts clean.
	if _, err := session.beginStatement(context.Background()); err != nil {
		t.Fatal(err)
	}
	if session.memory.Shed() || session.statementError(query.ErrCanceled) != query.ErrCanceled {
		t.Fatal("shed state leaked into the next statement")
	}
	session.endStatement()
}
