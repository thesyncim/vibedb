//go:build !noext

package gatewayruntime

import "github.com/thesyncim/vibedb-ext/statstatements"

const (
	defaultObservabilityPeerTimeout        = statstatements.DefaultPeerTimeout
	observabilityClusterAggregationEnabled = true
)

type observabilityClusterAggregator = statstatements.ClusterAggregator

func ensureClusterAggregator(agg *observabilityClusterAggregator, cfg DebugObservabilityConfig) *observabilityClusterAggregator {
	if agg != nil {
		return agg
	}
	return statstatements.NewClusterAggregator(statstatements.ClusterAggregatorConfig{
		LocalNode:       cfg.NodeName,
		LocalStatements: cfg.Statements,
		LocalActivity:   cfg.Activity,
		Peers:           cfg.PeerGateways,
		HTTPClient:      cfg.HTTPClient,
		PeerTimeout:     cfg.PeerTimeout,
	})
}
