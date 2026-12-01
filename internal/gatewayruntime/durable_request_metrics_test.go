package gatewayruntime

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/store/durable"
)

// Every stall reason is exported as a fixed label, including zero counts.
func TestDurableRequestStallMetricExportsClosedReasonSet(t *testing.T) {
	var stalls gateway.DurableRequestStallSnapshot
	for reason := range stalls {
		stalls[reason] = uint64(reason) * 3
	}
	var buf bytes.Buffer
	writePrometheusDurableRequestMetrics(&buf, stalls)
	text := buf.String()
	samples := 0
	for _, line := range strings.Split(text, "\n") {
		if strings.HasPrefix(line, "vibedb_durable_request_stalls_total{") {
			samples++
		}
	}
	if samples != int(gateway.DurableRequestStallReasonCount)-1 ||
		!strings.Contains(text, "# TYPE vibedb_durable_request_stalls_total counter\n") {
		t.Fatalf("stall metric has %d samples:\n%s", samples, text)
	}
	for reason := gateway.DurableRequestStallNone + 1; reason < gateway.DurableRequestStallReasonCount; reason++ {
		want := fmt.Sprintf("vibedb_durable_request_stalls_total{reason=%q} %d\n", reason.String(), stalls[reason])
		if !strings.Contains(text, want) {
			t.Fatalf("missing %q in:\n%s", want, text)
		}
	}
}

// ledgerCapacityStub refuses the first execution with a request-ledger
// capacity refusal, which the ledger issues only when no head exists.
type ledgerCapacityStub struct {
	postgresWriteServiceStub
	refusals int
}

func (s *ledgerCapacityStub) ExecBatch(ctx context.Context, authority serviceauthz.Authority, id durableExecBatchIdentity, q []gateway.Query) (durableExecBatchExecuteResult, error) {
	if s.refusals > 0 {
		s.refusals--
		s.identity, s.queries = id, q
		return durableExecBatchExecuteResult{}, fmt.Errorf("gateway: durable SQL admission: %w",
			errors.Join(gateway.ErrDurableSQLAdmissionBackpressure, gateway.ErrDurableRequestCapacity))
	}
	return s.postgresWriteServiceStub.ExecBatch(ctx, authority, id, q)
}

// A capacity refusal is backpressure with a definite outcome: the writer drops
// the refused recipe, reports a retryable SQLSTATE instead of an unknown
// outcome, and the next statement reuses the unconsumed sequence.
func TestPostgreSQLWriteLedgerCapacityIsRetryableBackpressure(t *testing.T) {
	authority := serviceauthz.Authority{Generation: 1}
	authority.Node[0] = 5
	s := &ledgerCapacityStub{refusals: 1}
	w, err := openPostgresDurableWriter(filepath.Join(t.TempDir(), "writes"), authority, s)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	_, err = w.Write(t.Context(), authority, gateway.Query{SQL: "full"})
	var diagnostic interface{ SQLState() string }
	if !errors.Is(err, gateway.ErrDurableSQLAdmissionBackpressure) || errors.Is(err, durable.ErrCommitOutcomeUnknown) ||
		errors.Is(err, gateway.ErrDurableSQLNotAdmitted) || !errors.As(err, &diagnostic) || diagnostic.SQLState() != "53000" ||
		w.record.Query != nil {
		t.Fatalf("capacity refusal err=%v record=%+v", err, w.record)
	}
	first := s.identity
	if _, err = w.Write(t.Context(), authority, gateway.Query{SQL: "retry"}); err != nil {
		t.Fatal(err)
	}
	if s.identity.RequestID == first.RequestID || s.identity.IssuerSequence != first.IssuerSequence {
		t.Fatal("capacity refusal consumed its sequence or reused its nonce")
	}
}
