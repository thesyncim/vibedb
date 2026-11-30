package gateway

import (
	"testing"

	"github.com/thesyncim/vibedb/distribution"
)

func TestReplicaForManifestEndpointAcceptsDataAndNativeAliasesOnly(t *testing.T) {
	route := ReplicatedRoute{Replicas: []ReplicatedEndpoint{
		{Member: 1, Endpoint: "data-1", NativeEndpoint: "data-1-native", ControlEndpoint: "data-1-control"},
		{Member: 2, Endpoint: "data-2", NativeEndpoint: "data-2-native", ControlEndpoint: "data-2-control"},
		{Member: 3, Endpoint: "data-3", NativeEndpoint: "data-3-native", ControlEndpoint: "data-3-control"},
	}}
	descriptor := ReplicatedShardDescriptor{Replicas: make([]ReplicatedReplicaDescriptor, len(route.Replicas))}
	for index, replica := range route.Replicas {
		descriptor.Replicas[index] = ReplicatedReplicaDescriptor{
			Member: replica.Member, Endpoint: distribution.EndpointID(replica.Endpoint),
			NativeEndpoint:  distribution.EndpointID(replica.NativeEndpoint),
			ControlEndpoint: distribution.EndpointID(replica.ControlEndpoint),
		}
	}
	for _, test := range []struct {
		name     string
		endpoint distribution.EndpointID
		member   uint64
		ordinal  int
	}{
		{name: "data alias", endpoint: "data-2", member: 2, ordinal: 1},
		{name: "native alias", endpoint: "data-3-native", member: 3, ordinal: 2},
		{name: "control endpoint is not a manifest alias", endpoint: "data-1-control"},
		{name: "unknown endpoint", endpoint: "data-4"},
		{name: "empty endpoint", endpoint: ""},
	} {
		t.Run(test.name, func(t *testing.T) {
			wantFound := test.member != 0
			if !wantFound {
				test.ordinal = -1
			}
			replica, ordinal, found := route.ReplicaForManifestEndpoint(test.endpoint)
			if found != wantFound || ordinal != test.ordinal || replica.Member != test.member {
				t.Fatalf("route resolve %q = member %d ordinal %d found %v, want member %d ordinal %d found %v",
					test.endpoint, replica.Member, ordinal, found, test.member, test.ordinal, wantFound)
			}
			described, ordinal, found := descriptor.ReplicaForManifestEndpoint(test.endpoint)
			if found != wantFound || ordinal != test.ordinal || described.Member != test.member {
				t.Fatalf("descriptor resolve %q = member %d ordinal %d found %v, want member %d ordinal %d found %v",
					test.endpoint, described.Member, ordinal, found, test.member, test.ordinal, wantFound)
			}
			allocations := testing.AllocsPerRun(100, func() {
				_, _, _ = route.ReplicaForManifestEndpoint(test.endpoint)
				_, _, _ = descriptor.ReplicaForManifestEndpoint(test.endpoint)
			})
			if allocations != 0 {
				t.Fatalf("resolve %q allocates %.0f times", test.endpoint, allocations)
			}
		})
	}
	var empty ReplicatedEndpoint
	if empty.NamedByManifestEndpoint("") {
		t.Fatal("an empty endpoint names a replica with empty aliases")
	}
}
