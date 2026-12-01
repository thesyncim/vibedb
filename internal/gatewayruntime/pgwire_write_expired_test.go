package gatewayruntime

import (
	"context"
	"errors"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/store/durable"
)

// expiredModeService settles the coordinated lane's requests as not executed
// while expired is set. The ledger admitted their sequence all the same.
type expiredModeService struct {
	modeWriteService
	expired bool
}

func (s *expiredModeService) ExecBatchMode(ctx context.Context, authority serviceauthz.Authority, id durableExecBatchIdentity, qs []gateway.Query, mode gateway.DurableSQLExecutionMode) (durableExecBatchExecuteResult, error) {
	if s.expired && mode == gateway.DurableSQLCoordinated {
		if s.lanes == nil {
			s.lanes = make(map[replication.ID128]uint64)
			s.outcomes = make(map[durableExecBatchIdentity]modeOutcome)
		}
		s.lanes[id.Reference.Installation] = id.IssuerSequence
		s.identity = id
		return durableExecBatchExecuteResult{}, postgresExpiredOutcome()
	}
	return s.modeWriteService.ExecBatchMode(ctx, authority, id, qs, mode)
}

// TestPostgreSQLWriteExpiredCoordinatedRequestAdvancesCoordinatedLane: on the
// coordinated lane an expired request advances the coordinated issuer
// sequence (not the direct one), and the next coordinated statement is
// admitted under the next coordinated sequence.
func TestPostgreSQLWriteExpiredCoordinatedRequestAdvancesCoordinatedLane(t *testing.T) {
	authority := serviceauthz.Authority{Node: [16]byte{8}, Generation: 1}
	service := &expiredModeService{expired: true}
	w, err := openPostgresDurableWriter(filepath.Join(t.TempDir(), "outbox"), authority, service)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	coordinated := gateway.Query{SQL: "UPDATE docs SET n=n+1 WHERE id='a'"}
	if _, err = w.Write(t.Context(), authority, coordinated); !errors.Is(err, gateway.ErrDurableSQLExpired) {
		t.Fatalf("expired coordinated write err=%v", err)
	}
	expired := service.identity
	if w.record.Coordinated == nil || w.record.Coordinated.Sequence != expired.IssuerSequence+1 ||
		w.record.Sequence != 1 || w.record.Query != nil {
		t.Fatalf("lanes after expiry: %+v (coordinated %+v)", w.record, w.record.Coordinated)
	}
	service.expired = false
	if _, err = w.Write(t.Context(), authority, coordinated); err != nil {
		t.Fatal(err)
	}
	if service.identity.Reference != expired.Reference || service.identity.IssuerSequence != expired.IssuerSequence+1 {
		t.Fatalf("next coordinated identity=%+v after expired %+v", service.identity, expired)
	}
}

// TestPostgreSQLDrainPreviousRetiresExpiredRecipe: the per-table writer's
// drainPrevious, run before new direct work, retires a retained recipe whose
// request has expired instead of reporting an unknown outcome.
func TestPostgreSQLDrainPreviousRetiresExpiredRecipe(t *testing.T) {
	authority := serviceauthz.Authority{Generation: 1}
	authority.Node[0] = 9
	s := &postgresWriteServiceStub{unknown: true}
	w, err := openPostgresDurableWriter(filepath.Join(t.TempDir(), "writes"), authority, s)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	if _, err = w.Write(t.Context(), authority, gateway.Query{SQL: "DELETE FROM documents WHERE id=?"}); !errors.Is(err, durable.ErrCommitOutcomeUnknown) {
		t.Fatalf("unknown=%v", err)
	}
	retained := s.identity
	if !w.needsDrain.Load() {
		t.Fatal("retained recipe does not need a drain")
	}
	s.unknown, s.expired = false, true
	if err = w.drainPrevious(t.Context()); err != nil {
		t.Fatalf("drain err=%v", err)
	}
	if w.record.Query != nil || w.record.Sequence != retained.IssuerSequence+1 || w.needsDrain.Load() {
		t.Fatalf("expired recipe not retired: %+v", w.record)
	}
}
