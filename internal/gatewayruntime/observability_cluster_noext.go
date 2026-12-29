//go:build noext

package gatewayruntime

import (
	"context"
	"strings"
	"time"

	"github.com/thesyncim/vibedb-ext/statstatements"
)

const (
	defaultObservabilityPeerTimeout        = 3 * time.Second
	observabilityClusterAggregationEnabled = false
)

type clusterStatementsResult struct {
	Statements []statstatements.StatementStat
	NodeErrors map[string]string
}

type clusterActivityResult struct {
	Activity   []statstatements.ActivityEntry
	NodeErrors map[string]string
}

// observabilityClusterAggregator provides local-only observability responses
// in noext builds, where vibedb-ext/statstatements omits peer HTTP fan-out.
type observabilityClusterAggregator struct {
	localNode       string
	localStatements *statstatements.Registry
	localActivity   statstatements.ActivityProvider
	peers           []string
}

func ensureClusterAggregator(agg *observabilityClusterAggregator, cfg DebugObservabilityConfig) *observabilityClusterAggregator {
	if agg != nil {
		return agg
	}
	return &observabilityClusterAggregator{
		localNode:       cfg.NodeName,
		localStatements: cfg.Statements,
		localActivity:   cfg.Activity,
		peers:           cfg.PeerGateways,
	}
}

func (a *observabilityClusterAggregator) CollectStatements(_ context.Context, opts statstatements.SnapshotOptions) clusterStatementsResult {
	if a == nil {
		return clusterStatementsResult{}
	}
	var stmts []statstatements.StatementStat
	if a.localStatements != nil {
		stmts = a.localStatements.Snapshot(opts)
		if a.localNode != "" {
			for i := range stmts {
				stmts[i].Nodes = []string{a.localNode}
			}
		}
	}
	return clusterStatementsResult{
		Statements: stmts,
		NodeErrors: a.peerDisabledErrors(),
	}
}

func (a *observabilityClusterAggregator) CollectActivity(ctx context.Context) clusterActivityResult {
	if a == nil {
		return clusterActivityResult{}
	}
	var activity []statstatements.ActivityEntry
	nodeErrs := a.peerDisabledErrors()
	if a.localActivity != nil {
		local, err := a.localActivity.ActivitySnapshot(ctx)
		if err != nil {
			key := a.localNode
			if key == "" {
				key = "local"
			}
			if nodeErrs == nil {
				nodeErrs = map[string]string{}
			}
			nodeErrs[key] = err.Error()
		} else {
			if a.localNode != "" {
				for i := range local {
					if local[i].Node == "" {
						local[i].Node = a.localNode
					}
				}
			}
			activity = local
		}
	}
	return clusterActivityResult{
		Activity:   activity,
		NodeErrors: nodeErrs,
	}
}

func (a *observabilityClusterAggregator) ResetCluster(_ context.Context) map[string]string {
	if a == nil {
		return nil
	}
	if a.localStatements != nil {
		a.localStatements.Reset()
	}
	return a.peerDisabledErrors()
}

func (a *observabilityClusterAggregator) peerDisabledErrors() map[string]string {
	if len(a.peers) == 0 {
		return nil
	}
	errs := make(map[string]string, len(a.peers))
	for _, p := range a.peers {
		p = strings.TrimRight(strings.TrimSpace(p), "/")
		if p != "" {
			errs[p] = "cluster aggregation is disabled in noext builds"
		}
	}
	if len(errs) == 0 {
		return nil
	}
	return errs
}
