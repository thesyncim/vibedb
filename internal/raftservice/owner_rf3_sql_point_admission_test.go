package raftservice_test

import (
	"bytes"
	"context"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/shardservice"
)

// TestRF3SQLPointReadAdmitsUnderABudgetTheDocumentBoundWouldRefuse runs a
// real RF3 SQL point read on a server whose SQL frame budget (2 MiB) holds the
// first tier's reservation but not that reservation plus the relation's 4 MiB
// document bound, which the read used to charge before it started. The read
// is admitted and its located value is charged by its actual size.
func TestRF3SQLPointReadAdmitsUnderABudgetTheDocumentBoundWouldRefuse(t *testing.T) {
	cluster := newMultiGroupRF3Cluster(t, 1)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	group := cluster.groups[0].key
	if err := cluster.owners[0].Campaign(ctx, group); err != nil {
		t.Fatal(err)
	}
	leader := waitRF3Leader(t, ctx, cluster.owners[:], nil, group)
	waitRF3Applied(t, ctx, cluster.owners[:], nil, group, 2)
	live, err := cluster.owners[leader].Probe(ctx, group)
	if err != nil {
		t.Fatal(err)
	}
	const budget = 2 << 20
	server, err := shardservice.NewReplicatedServer(
		&countedQueryOwner{Owner: cluster.owners[leader], state: live}, budget, 5*time.Second,
	)
	if err != nil {
		t.Fatal(err)
	}
	client := newMultiGroupRF3RoundTripper(t, cluster)
	client.servers[leader] = server
	authority := serviceauthz.Authority{Node: rafttransport.NodeID{99}, Generation: 1}
	request := newRF3PointReadRequest(t, group, live, authority, distribution.ShardID(live.Identity.Shard), "missing")
	response, err := client.DoReplicated(ctx, cluster.route(0).Replicas[leader], request)
	if err != nil || response.Kind != shardservice.ReplicatedQueryResult ||
		shardservice.ValidateReplicatedResponse(response) != nil {
		t.Fatalf("point response=%+v err=%v", response, err)
	}
	if decoded, err := shardservice.DecodeResponse(bytes.NewReader(response.Value)); err != nil ||
		decoded == nil || decoded.Kind != shardservice.ResponseRows {
		t.Fatalf("point result=%+v err=%v", decoded, err)
	}
}
