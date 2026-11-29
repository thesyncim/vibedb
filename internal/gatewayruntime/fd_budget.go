package gatewayruntime

import (
	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/resourceguard"
)

// ListenerSocketDemand returns the worst-case accepted-connection descriptors
// of every listener this Config opens, with Open's defaults applied: the
// client listener (MaxConnections, default 1024), the PostgreSQL endpoint
// (PGMaxConnections, default 16) when PGListenAddress is set, and the gateway
// control listener when ReplicaControlManifestPath is set, charged at its
// manifest-validated ceiling AbsoluteMaxCatalogDrainConcurrency because the
// exact bound is only known after TLS identity load. The metrics endpoint and
// outbound shard pools are covered by resourceguard.FDReserve.
func (config Config) ListenerSocketDemand() []resourceguard.FDDemand {
	config.withDefaults()
	demands := []resourceguard.FDDemand{{Name: "client connections", Count: config.MaxConnections}}
	if config.PGListenAddress != "" {
		pg := config.PGMaxConnections
		if pg == 0 {
			pg = defaultPGMaxConnections
		}
		demands = append(demands, resourceguard.FDDemand{Name: "PostgreSQL connections", Count: pg})
	}
	if config.ReplicaControlManifestPath != "" {
		demands = append(demands, resourceguard.FDDemand{
			Name: "gateway control connections", Count: gateway.AbsoluteMaxCatalogDrainConcurrency,
		})
	}
	return demands
}
