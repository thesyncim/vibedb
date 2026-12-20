package shardservice

import (
	"bytes"
	"context"
	"errors"
	"sync/atomic"
	"testing"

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
