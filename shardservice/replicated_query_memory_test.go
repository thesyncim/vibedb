package shardservice

import (
	"bytes"
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/nodemem"
	"github.com/thesyncim/vibedb/query"
)

func TestReplicatedSQLMemoryReportsShedAndReleases(t *testing.T) {
	ledger := nodemem.NewLedger(nodemem.PlanFor(100 << 20))
	nodemem.Install(ledger)
	defer nodemem.Install(nil)

	var frame replicatedSQLLease
	flag := &frame.cancel
	memory := beginReplicatedSQLMemory(&frame.memory, flag)
	if memory == nil {
		t.Fatal("installed ledger gave no reservation")
	}
	var mark atomic.Int64
	if err := memory.Raise(&mark, 30<<20); err != nil {
		t.Fatal(err)
	}
	if shed := ledger.Observe(ledger.Plan().TripBytes() + 1); shed != 1 {
		t.Fatalf("shed %d", shed)
	}
	if !flag.Canceled() {
		t.Fatal("shed did not reach the attempt's cancel flag")
	}
	err := endReplicatedSQLMemory(&frame.memory, flag, query.ErrCanceled)
	if !errors.Is(err, nodemem.ErrQueryShed) || errors.Is(err, query.ErrCanceled) {
		t.Fatalf("shed attempt error = %v", err)
	}
	if diagnostic, ok := classifySQLDiagnostic(err); !ok || diagnostic.Code != nodemem.SQLStateOutOfMemory {
		t.Fatalf("shed diagnostic = %+v, %v", diagnostic, ok)
	}
	if flag.Canceled() {
		t.Fatal("pooled flag still canceled after the attempt")
	}
	if used := ledger.Query.Used(); used != 0 {
		t.Fatalf("attempt leaked %d bytes", used)
	}
	share := &nodemem.QueryShareError{Requested: 1, Limit: 1}
	if diagnostic, ok := classifySQLDiagnostic(share); !ok || diagnostic.Code != nodemem.SQLStateOutOfMemory {
		t.Fatalf("share diagnostic = %+v, %v", diagnostic, ok)
	}
	if (replicatedSQLBudget{}).canGrow(share, 1<<30) {
		t.Fatal("a node share refusal escalated to a larger tier")
	}

	nodemem.Install(nil)
	if beginReplicatedSQLMemory(&frame.memory, flag) != nil {
		t.Fatal("no ledger still reserved")
	}
	if err := endReplicatedSQLMemory(&frame.memory, flag, query.ErrCanceled); !errors.Is(err, query.ErrCanceled) {
		t.Fatalf("inactive reservation rewrote error: %v", err)
	}
}

func TestRefusedSQLCursorReleasesCharge(t *testing.T) {
	for _, wire := range []bool{false, true} {
		for _, op := range []SQLCursorOp{SQLCursorNext, SQLCursorClose} {
			ledger := nodemem.NewLedger(nodemem.PlanFor(100 << 20))
			server := testReplicatedServer(&fakeReplicatedOwner{})
			if err := server.BindResourceAdmission(&fakeResourceAdmission{readErr: errors.New("pressure")}); err != nil {
				t.Fatal(err)
			}
			c := &sqlCursor{sql: "SELECT 1"}
			c.memory.Begin(ledger)
			var mark atomic.Int64
			if err := c.memory.Raise(&mark, 20<<20); err != nil {
				t.Fatal(err)
			}
			server.cursors.register(c)
			server.cursors.finish(c, true)
			req := &ReplicatedRequest{Operation: ReplicatedQueryLeader}
			inner := &ShardRequest{SQL: c.sql, ExecutionMode: ExecutionReadOnly, Cursor: SQLCursorRequest{Op: op, ID: c.id}}
			if op == SQLCursorNext {
				inner.Cursor.PageBytes = 4096
			}
			refuse := func() {
				var code ReplicatedRefusalCode
				if wire {
					var buf bytes.Buffer
					if err := EncodeRequest(&buf, inner); err != nil {
						t.Fatal(err)
					}
					req.Query = buf.Bytes()
					code = server.admitReplicatedResources(req)
				} else {
					code = server.admitReplicatedCall(req, inner)
				}
				if code != ReplicatedRefusalMemoryPressure {
					t.Fatal(code)
				}
			}
			req.Fence.AllocationGeneration++
			refuse()
			req.Fence = c.fence
			inner.SQL = "SELECT 2"
			refuse()
			inner.SQL = c.sql
			req.Authority.Generation++
			refuse()
			req.Authority = c.authority
			if server.cursors.Len() != 1 || ledger.Query.Used() == 0 {
				t.Fatal("foreign step closed cursor")
			}
			refuse()
			if server.cursors.Len() != 0 || ledger.Query.Used() != 0 {
				t.Fatal("leaked cursor", wire, op, ledger.Query.Used())
			}
		}
	}
}

func TestSQLCursorShedDiagnostic(t *testing.T) {
	ledger := nodemem.NewLedger(nodemem.PlanFor(100 << 20))
	var c sqlCursor
	c.memory.Begin(ledger)
	defer c.release()
	if err := c.memoryError(query.ErrCanceled); err != query.ErrCanceled {
		t.Fatal(err)
	}
	var mark atomic.Int64
	if err := c.memory.Raise(&mark, 30<<20); err != nil {
		t.Fatal(err)
	}
	if ledger.Observe(ledger.Plan().TripBytes()+1) != 1 {
		t.Fatal("not shed")
	}
	for _, cause := range []error{context.Canceled, query.ErrCanceled} {
		if d, ok := classifySQLDiagnostic(c.memoryError(cause)); !ok || d.Code != "53200" {
			t.Fatal(d, ok)
		}
	}
}

func BenchmarkRefusedSQLCursor(b *testing.B) {
	ledger := nodemem.NewLedger(nodemem.PlanFor(100 << 20))
	server := testReplicatedServer(&fakeReplicatedOwner{})
	if err := server.BindResourceAdmission(&fakeResourceAdmission{readErr: errors.New("pressure")}); err != nil {
		b.Fatal(err)
	}
	var c sqlCursor
	c.sql = "SELECT 1"
	req := &ReplicatedRequest{Operation: ReplicatedQueryLeader}
	inner := &ShardRequest{SQL: c.sql, ExecutionMode: ExecutionReadOnly, Cursor: SQLCursorRequest{Op: SQLCursorNext, PageBytes: 4096}}
	b.ReportAllocs()
	for b.Loop() {
		c.memory.Begin(ledger)
		var mark int64
		if err := c.memory.RaiseOwned(&mark, 20<<20); err != nil {
			b.Fatal(err)
		}
		server.cursors.register(&c)
		server.cursors.finish(&c, true)
		inner.Cursor.ID = c.id
		if code := server.admitReplicatedCall(req, inner); code != ReplicatedRefusalMemoryPressure || ledger.Query.Used() != 0 {
			b.Fatal(code)
		}
	}
}

// A lost Open reply leaves no ID at the gateway. No more requests or metric
// reads should be necessary to release the abandoned query's reservation.
func TestSQLCursorUnattendedExpiryReleasesCharge(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ledger := nodemem.NewLedger(nodemem.PlanFor(100 << 20))
		server := testReplicatedServer(&fakeReplicatedOwner{})
		defer server.CloseSQLCursors()
		r := &server.cursors
		open := func() *sqlCursor {
			c := &sqlCursor{sql: "SELECT 1"}
			c.memory.Begin(ledger)
			var mark int64
			if err := c.memory.RaiseOwned(&mark, 4<<20); err != nil {
				t.Fatal(err)
			}
			r.register(c)
			r.finish(c, true)
			return c
		}
		open()
		time.Sleep(DefaultSQLCursorIdle / 2)
		second := open()
		time.Sleep(DefaultSQLCursorIdle / 2)
		synctest.Wait()
		if got := ledger.Query.Used(); got != 4<<20 {
			t.Fatalf("first deadline left %d bytes, want only second cursor", got)
		}
		step := &ShardRequest{SQL: second.sql, Cursor: SQLCursorRequest{Op: SQLCursorNext, ID: second.id}}
		if c, err := r.acquire(&ReplicatedRequest{}, step); err != nil || c != second {
			t.Fatal("second cursor lost")
		}
		time.Sleep(2 * DefaultSQLCursorIdle)
		synctest.Wait()
		if got := ledger.Query.Used(); got != 4<<20 {
			t.Fatalf("busy cursor expired with charge %d", got)
		}
		r.finish(second, true)
		time.Sleep(DefaultSQLCursorIdle)
		synctest.Wait()
		if got := ledger.Query.Used(); got != 0 {
			t.Fatalf("abandoned query still holds %d bytes", got)
		}
	})
}

func TestSQLCursorCloseDuringNextReleasesCharge(t *testing.T) {
	ledger := nodemem.NewLedger(nodemem.PlanFor(100 << 20))
	server := testReplicatedServer(&fakeReplicatedOwner{})
	defer server.CloseSQLCursors()
	r := &server.cursors
	c := &sqlCursor{sql: "SELECT 1"}
	c.memory.Begin(ledger)
	var mark int64
	if err := c.memory.RaiseOwned(&mark, 4<<20); err != nil {
		t.Fatal(err)
	}
	r.register(c)
	step := &ShardRequest{SQL: "foreign", Cursor: SQLCursorRequest{Op: SQLCursorClose, ID: c.id}}
	r.remove(&ReplicatedRequest{}, step)
	r.finish(c, true)
	step.SQL, step.Cursor.Op = c.sql, SQLCursorNext
	if got, err := r.acquire(&ReplicatedRequest{}, step); err != nil || got != c {
		t.Fatal("foreign close abandoned the owner's cursor")
	}
	step.Cursor.Op = SQLCursorClose
	r.remove(&ReplicatedRequest{}, step)
	if ledger.Query.Used() == 0 {
		t.Fatal("close released a busy page")
	}
	r.finish(c, true)
	if r.Len() != 0 || ledger.Query.Used() != 0 {
		t.Fatal("cursor parked after its owner closed it")
	}
}

// A fused Next has no probe state. Returning that empty state instead of the
// pinned witness makes the transport reject a real SQL error as a bad frame.
func TestFusedSQLCursorShedCarriesPinnedWitness(t *testing.T) {
	for _, direct := range []bool{false, true} {
		ledger := nodemem.NewLedger(nodemem.PlanFor(100 << 20))
		owner := &fakeReplicatedOwner{state: testReplicatedServingState()}
		server := testReplicatedServer(owner)
		defer server.CloseSQLCursors()
		state := replicatedWireState(owner.state)
		c := &sqlCursor{sql: "SELECT 1", state: state, fence: state.Fence}
		c.memory.Begin(ledger)
		var mark int64
		if err := c.memory.RaiseOwned(&mark, 30<<20); err != nil {
			t.Fatal(err)
		}
		server.cursors.register(c)
		server.cursors.finish(c, true)
		if ledger.Observe(ledger.Plan().TripBytes()+1) != 1 {
			t.Fatal("cursor was not shed")
		}
		request := &ReplicatedRequest{Operation: ReplicatedQueryLeader, Fence: state.Fence}
		step := &ShardRequest{SQL: c.sql, Cursor: SQLCursorRequest{Op: SQLCursorNext, ID: c.id, PageBytes: 4096}}
		response := server.stepSQLCursor(t.Context(), request, step, ReplicatedMemberState{}, direct, nil)
		reply, err := semanticReplyFromExecutedResponse(response)
		if err != nil || ValidateReplicatedReply(reply) != nil || reply.SQL == nil {
			t.Fatalf("direct=%v invalid shed response: %v", direct, err)
		}
		diagnostic, ok := reply.SQL.SQLDiagnostic()
		if !ok || diagnostic.Code != nodemem.SQLStateOutOfMemory || response.State != state ||
			response.ReadApplied != state.Applied || owner.probeCalls.Load() != 0 {
			t.Fatalf("direct=%v shed diagnostic=%+v applied=%d probes=%d", direct, diagnostic, response.ReadApplied, owner.probeCalls.Load())
		}
		if server.cursors.Len() != 0 || ledger.Query.Used() != 0 {
			t.Fatal("shed cursor retained a memory charge")
		}
	}
}

func TestFusedSQLCursorCloseAndLostWitness(t *testing.T) {
	owner := &fakeReplicatedOwner{state: testReplicatedServingState()}
	server := testReplicatedServer(owner)
	defer server.CloseSQLCursors()
	state := replicatedWireState(owner.state)
	c := &sqlCursor{sql: "SELECT 1", state: state, fence: state.Fence}
	server.cursors.register(c)
	server.cursors.finish(c, true)
	request := &ReplicatedRequest{Operation: ReplicatedQueryLeader, Fence: state.Fence}
	step := &ShardRequest{SQL: c.sql, Cursor: SQLCursorRequest{Op: SQLCursorClose, ID: c.id},
		AllocationGeneration: distribution.ShardAllocationGeneration(state.Fence.AllocationGeneration),
		RoutingVersion:       distribution.RoutingVersion(state.Fence.Command.RoutingVersion),
		OwnershipEpoch:       distribution.OwnershipEpoch(state.Fence.Command.OwnershipEpoch)}
	serve := func() *ReplicatedResponse {
		return server.stepSQLCursor(t.Context(), request, step, ReplicatedMemberState{}, true, nil)
	}
	if response := serve(); !validReplicatedResponse(response) || response.State != state || owner.probeCalls.Load() != 0 {
		t.Fatalf("close: %+v", response)
	}
	step.Cursor.Op, step.Cursor.PageBytes = SQLCursorNext, 4096
	if response := serve(); !validReplicatedResponse(response) || response.sqlResult == nil ||
		response.sqlResult.ErrorKind != ErrorCursorLost || owner.probeCalls.Load() != 1 {
		t.Fatalf("missing: %+v", response)
	}
	owner.state.Status.Term++
	if response := serve(); !validReplicatedResponse(response) || response.HasState || response.Refusal != ReplicatedRefusalUnavailable {
		t.Fatalf("changed fence: %+v", response)
	}
}
