package gateway

import "github.com/thesyncim/vibedb/distribution"

// A distribution manifest names each replica of a replicated shard by one
// endpoint ID. Static RF3 manifests use the replica's data (peer) endpoint;
// certified split manifests use its native endpoint. Either alias names
// exactly that replica. The control endpoint is never a manifest alias: it
// addresses the replica's shard-control service, not its route.
//
// Every consumer that maps a manifest leader back to a replica uses this one
// rule, so a shard is resolvable regardless of which alias published it.
func manifestEndpointNamesReplica[E ~string](
	endpoint distribution.EndpointID, data, native E,
) bool {
	return endpoint != "" &&
		(string(endpoint) == string(data) || string(endpoint) == string(native))
}

// NamedByManifestEndpoint reports whether a manifest leader endpoint names
// this replica.
func (replica *ReplicatedEndpoint) NamedByManifestEndpoint(endpoint distribution.EndpointID) bool {
	return replica != nil &&
		manifestEndpointNamesReplica(endpoint, replica.Endpoint, replica.NativeEndpoint)
}

// NamedByManifestEndpoint reports whether a manifest leader endpoint names
// this replica.
func (replica *ReplicatedReplicaDescriptor) NamedByManifestEndpoint(endpoint distribution.EndpointID) bool {
	return replica != nil &&
		manifestEndpointNamesReplica(endpoint, replica.Endpoint, replica.NativeEndpoint)
}

// ReplicaForManifestEndpoint resolves a manifest leader endpoint to the
// serving replica it names and that replica's ordinal in Replicas. It does
// not consider EnrolledTarget or RetiringSource, which no serving manifest
// names.
func (route *ReplicatedRoute) ReplicaForManifestEndpoint(
	endpoint distribution.EndpointID,
) (ReplicatedEndpoint, int, bool) {
	if route == nil {
		return ReplicatedEndpoint{}, -1, false
	}
	for ordinal := range route.Replicas {
		if route.Replicas[ordinal].NamedByManifestEndpoint(endpoint) {
			return route.Replicas[ordinal], ordinal, true
		}
	}
	return ReplicatedEndpoint{}, -1, false
}

// ReplicaForManifestEndpoint resolves a manifest leader endpoint to the
// serving replica it names and that replica's ordinal in Replicas. It does
// not consider EnrolledTarget or RetiringSource, which no serving manifest
// names.
func (descriptor *ReplicatedShardDescriptor) ReplicaForManifestEndpoint(
	endpoint distribution.EndpointID,
) (ReplicatedReplicaDescriptor, int, bool) {
	if descriptor == nil {
		return ReplicatedReplicaDescriptor{}, -1, false
	}
	for ordinal := range descriptor.Replicas {
		if descriptor.Replicas[ordinal].NamedByManifestEndpoint(endpoint) {
			return descriptor.Replicas[ordinal], ordinal, true
		}
	}
	return ReplicatedReplicaDescriptor{}, -1, false
}
