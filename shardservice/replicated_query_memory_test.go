package shardservice

import (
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
