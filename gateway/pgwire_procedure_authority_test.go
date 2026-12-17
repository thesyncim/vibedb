package gateway

import (
	"context"
	"errors"
	"testing"

	"github.com/thesyncim/vibedb/internal/serviceauthz"
	sqlast "github.com/thesyncim/vibedb/sql"
)

type callAuthorityProbe struct {
	procedureTestStore
	observed serviceauthz.Authority
	reads    int
}

func (s *callAuthorityProbe) LoadProcedure(ctx context.Context, name string) ([]byte, error) {
	s.observed, _ = serviceauthz.FromContext(ctx)
	s.reads++
	return s.procedureTestStore.LoadProcedure(ctx, name)
}

func TestDistributedProcedureAuthorityRefresh(t *testing.T) {
	store := new(callAuthorityProbe)
	s := postgresSession{backend: &PostgreSQLBackend{ProcedureStore: store}}
	s.authority.Node[0] = 1
	s.authority.Generation = 1
	// A caller-supplied value must never override the session authority.
	foreign := s.authority
	foreign.Node[0] = 2
	ctx, err := serviceauthz.WithAuthority(t.Context(), foreign)
	if err != nil {
		t.Fatal(err)
	}
	call := &sqlast.CallStmt{Name: "absent"}
	for i := 1; i <= 2; i++ {
		s.authority.Generation = uint64(i)
		_, _, err = s.readCallDefinition(ctx, call, nil)
		if !errors.Is(err, sqlStateError{"42883", "procedure absent does not exist"}) || store.observed != s.authority || store.reads != i || s.stmtCtxActive {
			t.Fatalf("refresh %d observed %+v after %d reads: %v", i, store.observed, store.reads, err)
		}
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if _, _, err = s.readCallDefinition(canceled, call, nil); !errors.Is(err, context.Canceled) || store.reads != 2 || s.stmtCtxActive {
		t.Fatalf("canceled read: %v", err)
	}
	s.authority.Generation = 0
	if _, _, err = s.readCallDefinition(ctx, call, nil); !errors.Is(err, serviceauthz.ErrInvalidPolicy) || store.reads != 2 || s.stmtCtxActive {
		t.Fatalf("invalid authority: %v", err)
	}
}
