package gateway

import (
	"errors"
	"testing"

	"github.com/thesyncim/vibedb/internal/raftservice"
)

// A write that a topology change raced fails with the class its proof
// supports and never with XX000: 40001 when the request's source proved
// nothing was admitted (ErrDurableSQLNotAdmitted), 40003 when it may have
// applied.
func TestPostgreSQLTopologyRaceWritesNeverFailInternal(t *testing.T) {
	const update = `UPDATE messages SET body = 'x' WHERE id = 'a'`
	before, _, stepped := routeStepCatalogs(t)
	var replicas [ServingReplicaCount]ReplicatedEndpoint
	route, _ := before.ResolveReplicatedRoute("data", "all", replicas[:0])
	steppedRoute, _ := stepped.ResolveReplicatedRoute("data", "all", make([]ReplicatedEndpoint, 0, ServingReplicaCount))
	staleRoute := replicatedStaleRoute(route, steppedRoute.Command)
	for _, tc := range []struct {
		name, state string
		err         error
	}{
		{"route to another group or allocation", "40003", ErrReplicatedRoute},
		{"route to another group before admission", "40001", errors.Join(ErrDurableSQLNotAdmitted, ErrReplicatedRoute)},
		{"target route mismatch before admission", "40001", errors.Join(ErrDurableSQLNotAdmitted, ErrDurableRequestRouteMismatch)},
		{"target route mismatch after admission", "40003", ErrDurableRequestRouteMismatch},
		{"stale route before admission", "40001", errors.Join(ErrDurableSQLNotAdmitted, staleRoute)},
		{"catalog generation differs from ledger topology", "40001", errors.Join(ErrDurableSQLNotAdmitted, ErrDurableRequestConflict)},
		{"route not converged", "40001", errors.Join(ErrDurableSQLNotAdmitted, ErrReplicatedRouteNotConverged, raftservice.ErrServingFence)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server, client := newWriteClassPGServer(t, func(Query) error { return tc.err }, false, false)
			client.mu.Lock()
			client.leader = 2
			client.mu.Unlock()
			session := openSQLDiagnosticWireSession(t, server)
			if fields := sqlDiagnosticErrorFields(t, session.query(t, update)); fields['C'] != tc.state {
				t.Fatalf("fields=%q, want SQLSTATE %s", fields, tc.state)
			}
		})
	}
}
