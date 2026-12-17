package gatewayruntime

import (
	"context"
	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"testing"
)

func TestDirectCommitTenant(t *testing.T) {
	calls := 0
	check := bindDirectCommitTenant(func(ctx context.Context, view replication.CommandView, manifest [32]byte, peer gateway.ReplicatedEndpoint) (int64, bool) {
		calls++
		return 1, true
	})
	auth := serviceauthz.Authority{Node: [16]byte{7}, Generation: 1}
	ctx, err := serviceauthz.WithAuthority(t.Context(), auth)
	if err != nil {
		t.Fatal(err)
	}
	tenant, err := authenticatedIssuerTenantFor(auth)
	if err != nil {
		t.Fatal(err)
	}
	var view replication.CommandView
	view.Tenant = tenant[:]
	if _, ok := check(t.Context(), view, [32]byte{}, gateway.ReplicatedEndpoint{}); ok {
		t.Fatal("missing principal")
	}
	if rows, ok := check(ctx, view, [32]byte{}, gateway.ReplicatedEndpoint{}); !ok || rows != 1 {
		t.Fatal("same principal")
	}
	tenant[len(tenant)-1]++
	if _, ok := check(ctx, view, [32]byte{}, gateway.ReplicatedEndpoint{}); ok || calls != 1 {
		t.Fatal("foreign principal")
	}
}
