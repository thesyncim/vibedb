package main

import (
	"github.com/thesyncim/vibedb/internal/gatewayruntime"
	"github.com/thesyncim/vibedb/internal/resourceguard"
)

// rf3SnapshotConcurrency is the snapshot listener's connection and handshake
// bound: replica-control source concurrency, but never below the split
// operations (capped at 8) that stream child artifacts through it.
func rf3SnapshotConcurrency(manifest rf3Manifest) int {
	return max(manifest.ReplicaControl.MaxSourceConcurrent,
		min(manifest.SplitControl.operationLimit(), 8))
}

// rf3ListenerSocketDemand is the worst-case accepted-connection descriptor
// count of every listener a serving RF3 process opens: inbound Raft peer
// streams, control, snapshot, the native service when configured, and the
// embedded gateway's listeners in serve-node. Everything else is covered by
// resourceguard.FDReserve.
func rf3ListenerSocketDemand(manifest rf3Manifest, remotePeers int, nativeConfigured bool, embedded *rf3ManifestGateway) []resourceguard.FDDemand {
	demands := []resourceguard.FDDemand{
		{Name: "RF3 peer streams", Count: rf3MaxInboundStreams(remotePeers)},
		{Name: "RF3 control connections", Count: rf3ControlMaxConnections},
		{Name: "RF3 snapshot connections", Count: rf3SnapshotConcurrency(manifest)},
	}
	if nativeConfigured {
		demands = append(demands, resourceguard.FDDemand{Name: "RF3 native connections", Count: rf3NativeMaxConnections})
	}
	if embedded != nil {
		demands = append(demands, gatewayruntime.Config{
			MaxConnections:             int(embedded.MaxConnections),
			PGListenAddress:            embedded.PGListenAddress,
			ReplicaControlManifestPath: embedded.ReplicaControlManifestPath,
		}.ListenerSocketDemand()...)
	}
	return demands
}
