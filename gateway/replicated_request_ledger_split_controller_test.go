package gateway

import (
	"context"
	"testing"

	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/routegate"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/store/durable"
)

func splitControllerFixture(t testing.TB) (*RequestLedgerSplitController, ledgerTransfer) {
	t.Helper()
	base, p := splitLedgerFixture(t)
	tr, err := p.prepare(base)
	if err != nil {
		t.Fatal(err)
	}
	c := &RequestLedgerSplitController{Plan: p, Session: &NativeSession{journal: &NativeSessionJournal{}, route: tr.parent.Route, proposalCapability: serviceauthz.CapabilityTopology}, Source: &replicatedstate.Machine{}, Journal: &replicatedstate.RequestLedgerSplitJournal{Left: tr.bindings[1], Right: tr.bindings[2], Table: &durable.Table{}}, Stages: [2]*durable.Table{{}, {}}, StartSuccessors: func(context.Context, *RequestLedgerSplitRoots) error { return nil }}
	s := c.Session
	s.distribution, s.shard = string(s.route.Distribution), string(s.route.Shard)
	s.tenant = []byte("tenant")
	s.clientID = replication.ID128{9}
	s.retryHome = replication.RetryHome{7}
	s.phase = nativeSessionActive
	s.epoch, s.nextSequence = 7, 1
	for side := range c.Successors {
		for i := range c.Successors[side] {
			c.Successors[side][i] = &replicatedstate.Machine{}
		}
	}
	return c, tr
}

func TestRequestLedgerSplitControllerRecovery(t *testing.T) {
	c, tr := splitControllerFixture(t)
	if err := c.validateTransfer(&tr); err != nil {
		t.Fatal(err)
	}
	if ok, err := tr.frozenSource(routegate.Status{Epoch: 1}); ok || err != nil {
		t.Fatal("new gate", err)
	}
	frozen := routegate.Status{Epoch: tr.freeze.Epoch, Drain: tr.drain()}
	if ok, err := tr.frozenSource(frozen); !ok || err != nil {
		t.Fatal("lost freeze acknowledgment", err)
	}
	for _, change := range []func(*routegate.Status){
		func(s *routegate.Status) { s.Epoch++ },
		func(s *routegate.Status) { s.Drain.Binding[0]++ },
		func(s *routegate.Status) { s.Drain.Identity[0]++ },
		func(s *routegate.Status) { s.Drain.State = routegate.DrainPending },
		func(s *routegate.Status) { s.HeldTransactions++ },
		func(s *routegate.Status) { s.ActivePins++ },
	} {
		bad := frozen
		change(&bad)
		if ok, err := tr.frozenSource(bad); ok || err == nil {
			t.Fatal("accepted conflicting drain", bad)
		}
	}
	doc, err := AppendSnapshotDocument(nil, tr.next)
	if err != nil {
		t.Fatal(err)
	}
	recovered, err := OpenSnapshotDocument(doc)
	if err != nil || !c.Plan.published(recovered) {
		t.Fatal("lost publication acknowledgment", err)
	}
	c.Plan.Left.Route.Command.SchemaGeneration++
	if c.Plan.published(recovered) {
		t.Fatal("accepted different successor")
	}
}

func TestRequestLedgerSplitControllerAdmission(t *testing.T) {
	for i, change := range []func(*RequestLedgerSplitController){
		func(c *RequestLedgerSplitController) { c.Successors[1][0] = c.Successors[0][2] },
		func(c *RequestLedgerSplitController) { c.Successors[1][0] = c.Source },
		func(c *RequestLedgerSplitController) { c.Stages[0] = c.Journal.Table },
		func(c *RequestLedgerSplitController) { c.Session.journal = nil },
		func(c *RequestLedgerSplitController) { c.Session.pending = true },
		func(c *RequestLedgerSplitController) {
			c.Session.proposalCapability = serviceauthz.CapabilityRequestLedger
		},
		func(c *RequestLedgerSplitController) { c.Journal.Left = c.Journal.Right },
		func(c *RequestLedgerSplitController) { c.StartSuccessors = nil },
	} {
		c, tr := splitControllerFixture(t)
		change(c)
		if err := c.validateTransfer(&tr); err == nil {
			t.Fatal("accepted unsafe resources", i)
		}
	}
}

func BenchmarkRequestLedgerSplitControllerResumeChecks(b *testing.B) {
	c, tr := splitControllerFixture(b)
	frozen := routegate.Status{Epoch: tr.freeze.Epoch, Drain: tr.drain()}
	b.ReportAllocs()
	for b.Loop() {
		if err := c.validateTransfer(&tr); err != nil {
			b.Fatal(err)
		}
		if ok, err := tr.frozenSource(frozen); !ok || err != nil {
			b.Fatal(err)
		}
		if !c.Plan.published(tr.next) {
			b.Fatal("publication")
		}
	}
}

func TestRequestLedgerSplitControllerRejectsForeignPending(t *testing.T) {
	c, tr := splitControllerFixture(t)
	s := c.Session
	raw, err := routegate.AppendCommand(nil, tr.freeze)
	if err != nil {
		t.Fatal(err)
	}
	header := s.commandHeader(replication.CommandRouteGate, s.epoch, s.nextSequence, s.ackThrough)
	header.RouteGate = raw
	header.Fingerprint = nativeCommandFingerprint(header)
	s.command, err = replication.AppendCommand(nil, header)
	if err != nil {
		t.Fatal(err)
	}
	s.pending = true
	if err = c.validateTransfer(&tr); err != nil {
		t.Fatal(err)
	}
	s.nextSequence++
	if err = c.validateTransfer(&tr); err == nil {
		t.Fatal("retried a different session sequence")
	}
	s.nextSequence--
	s.clientID[0]++
	if err = c.validateTransfer(&tr); err == nil {
		t.Fatal("retried another issuer's command")
	}
}

func TestLedgerHandoffPendingIdentity(t *testing.T) {
	c, tr := splitControllerFixture(t)
	a := ReplicatedCatalogAuthority{pendingOwned: true, pendingCatalog: tr.next}
	if a.pendingSplitMatches(&c.Plan) {
		t.Fatal("unrelated publication inherited split routes")
	}
	a.pendingSplitParent = c.Plan.Parent
	a.pendingSplitEpoch = c.Plan.Epoch
	if !a.pendingSplitMatches(&c.Plan) {
		t.Fatal("lost split receipt")
	}
	a.pendingSplitEpoch++
	if a.pendingSplitMatches(&c.Plan) {
		t.Fatal("wrong epoch")
	}
}
