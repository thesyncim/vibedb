package gatewayruntime

import (
	"context"
	"errors"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
)

// reclaimedWriteService aborts the first coordinated executions with a
// durable refusal: the request was admitted, settled aborted and is
// acknowledged like any other terminal.
type reclaimedWriteService struct {
	modeWriteService
	abortCode  uint32
	aborts     int
	identities []durableExecBatchIdentity
	onAttempt  func()
}

func (s *reclaimedWriteService) ExecBatchMode(ctx context.Context, authority serviceauthz.Authority, id durableExecBatchIdentity, qs []gateway.Query, mode gateway.DurableSQLExecutionMode) (durableExecBatchExecuteResult, error) {
	result, err := s.modeWriteService.ExecBatchMode(ctx, authority, id, qs, mode)
	if err != nil || mode != gateway.DurableSQLCoordinated {
		return result, err
	}
	s.identities = append(s.identities, id)
	if s.onAttempt != nil {
		s.onAttempt()
	}
	if s.aborts > 0 {
		s.aborts--
		return result, &gateway.DurableSQLAbortError{ResultCode: s.abortCode}
	}
	return result, nil
}

// TestPostgreSQLCoordinatedWriteRetriesReclaimedAbort: a coordinated
// statement whose request a group refused at its reclaim floor aborted
// having written nothing. The writer acknowledges that outcome and
// re-plans the statement under the next identity, so the client sees one
// successful statement. Any other durable abort still reaches the client.
func TestPostgreSQLCoordinatedWriteRetriesReclaimedAbort(t *testing.T) {
	authority := serviceauthz.Authority{Node: [16]byte{1}, Generation: 1}
	const sql = "UPDATE docs SET n=n+1 WHERE id='a'" // direct-ineligible: runs coordinated
	t.Run("reclaimed", func(t *testing.T) {
		service := &reclaimedWriteService{abortCode: replicatedstate.ResultTransactionReclaimed, aborts: 2}
		writer, err := openPostgresDurableWriter(filepath.Join(t.TempDir(), "outbox"), authority, service)
		if err != nil {
			t.Fatal(err)
		}
		defer writer.Close()
		if result, err := writer.Write(t.Context(), authority, gateway.Query{SQL: sql}); err != nil || result == nil {
			t.Fatalf("write result=%v err=%v", result, err)
		}
		ids := service.identities
		if len(ids) != 3 {
			t.Fatalf("coordinated executions = %d, want two reclaimed aborts and a success", len(ids))
		}
		for i := 1; i < len(ids); i++ {
			if ids[i].IssuerSequence != ids[i-1].IssuerSequence+1 || ids[i].RequestID == ids[i-1].RequestID {
				t.Fatalf("retry did not take the next identity: %+v", ids)
			}
		}
		if writer.record.Query != nil {
			t.Fatalf("recipe retained after the statement: %+v", writer.record)
		}
	})
	// A drain refuses every begin until it ends. The statement waits for it
	// past a fixed attempt count, and reports the refusal once the statement itself ends.
	t.Run("drain", func(t *testing.T) {
		service := &reclaimedWriteService{abortCode: replicatedstate.ResultTransactionReclaimed, aborts: 10}
		writer, err := openPostgresDurableWriter(filepath.Join(t.TempDir(), "outbox"), authority, service)
		if err != nil {
			t.Fatal(err)
		}
		defer writer.Close()
		if result, err := writer.Write(t.Context(), authority, gateway.Query{SQL: sql}); err != nil || result == nil {
			t.Fatalf("write result=%v err=%v", result, err)
		}
		writer.recoveryWindow = 0 // it bounds other refusals, not this one
		service.aborts = 1 << 20
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		attempts := len(service.identities)
		service.onAttempt = func() {
			if len(service.identities) == attempts+3 {
				cancel()
			}
		}
		_, err = writer.Write(ctx, authority, gateway.Query{SQL: sql})
		if got := len(service.identities) - attempts; got != 3 {
			t.Fatalf("statement made %d attempts, want it to end when cancelled during the third", got)
		}
		if !postgresWriteReclaimed(err) || writer.record.Query != nil {
			t.Fatalf("write during an unfinished drain: err=%v recipe=%v", err, writer.record.Query)
		}
	})
	t.Run("other abort", func(t *testing.T) {
		service := &reclaimedWriteService{abortCode: replicatedstate.ResultTransactionConflict, aborts: 1}
		writer, err := openPostgresDurableWriter(filepath.Join(t.TempDir(), "outbox"), authority, service)
		if err != nil {
			t.Fatal(err)
		}
		defer writer.Close()
		_, err = writer.Write(t.Context(), authority, gateway.Query{SQL: sql})
		if code, ok := gateway.DurableSQLAbortResultCode(err); !ok || code != replicatedstate.ResultTransactionConflict ||
			!errors.Is(err, gateway.ErrDurableSQLAborted) || len(service.identities) != 1 {
			t.Fatalf("conflict abort err=%v executions=%d", err, len(service.identities))
		}
	})
}
