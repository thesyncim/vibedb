//go:build !noext

package statstatements

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"
)

const (
	// DefaultPeerTimeout is the default timeout for fanning out cluster
	// observability queries to peer gateway nodes.
	DefaultPeerTimeout = 3 * time.Second

	maxPeerResponseBytes = 16 << 20 // 16 MiB safety cap per peer response
)

// MergeStatements merges pg_stat_statements snapshots collected from multiple
// gateway nodes using Chan's parallel Welford algorithm for exact combined
// mean and standard deviation.
func MergeStatements(snapshots [][]StatementStat, opts SnapshotOptions) []StatementStat {
	type mergedEntry struct {
		stat  StatementStat
		nodes map[string]struct{}
	}
	merged := make(map[statKey]*mergedEntry)

	for _, snap := range snapshots {
		for _, s := range snap {
			if s.Calls == 0 {
				continue
			}
			if opts.DBName != "" && s.DBName != opts.DBName {
				continue
			}
			if opts.UserName != "" && s.UserName != opts.UserName {
				continue
			}
			key := statKey{
				queryID:  s.QueryID,
				dbName:   s.DBName,
				userName: s.UserName,
			}

			// Reconstruct M2 if caller only populated StdDevExecTimeNs.
			inM2 := s.M2
			if inM2 == 0 && s.StdDevExecTimeNs > 0 {
				inM2 = s.StdDevExecTimeNs * s.StdDevExecTimeNs * float64(s.Calls)
			}
			inMean := s.MeanExecTimeNs
			if inMean == 0 && s.TotalExecTimeNs > 0 {
				inMean = float64(s.TotalExecTimeNs) / float64(s.Calls)
			}

			acc, ok := merged[key]
			if !ok {
				cp := s
				cp.MeanExecTimeNs = inMean
				cp.M2 = inM2
				cp.Nodes = nil
				nodeSet := make(map[string]struct{}, len(s.Nodes))
				for _, node := range s.Nodes {
					if node != "" {
						nodeSet[node] = struct{}{}
					}
				}
				merged[key] = &mergedEntry{stat: cp, nodes: nodeSet}
				continue
			}

			// Chan's parallel Welford combination of (nA, meanA, m2A) and (nB, meanB, m2B).
			nA := float64(acc.stat.Calls)
			nB := float64(s.Calls)
			nTotal := nA + nB
			delta := inMean - acc.stat.MeanExecTimeNs
			acc.stat.MeanExecTimeNs += delta * (nB / nTotal)
			acc.stat.M2 = acc.stat.M2 + inM2 + delta*delta*(nA*nB/nTotal)

			acc.stat.Calls += s.Calls
			acc.stat.Errors += s.Errors
			acc.stat.TotalExecTimeNs += s.TotalExecTimeNs
			if s.MinExecTimeNs < acc.stat.MinExecTimeNs {
				acc.stat.MinExecTimeNs = s.MinExecTimeNs
			}
			if s.MaxExecTimeNs > acc.stat.MaxExecTimeNs {
				acc.stat.MaxExecTimeNs = s.MaxExecTimeNs
			}
			acc.stat.Rows += s.Rows
			acc.stat.SharedBlksHit += s.SharedBlksHit
			acc.stat.SharedBlksRead += s.SharedBlksRead
			acc.stat.TempBlksWritten += s.TempBlksWritten
			if s.LastSeenAt.After(acc.stat.LastSeenAt) {
				acc.stat.LastSeenAt = s.LastSeenAt
			}
			if acc.stat.NormalizedQuery == "" && s.NormalizedQuery != "" {
				acc.stat.NormalizedQuery = s.NormalizedQuery
			}
			for _, node := range s.Nodes {
				if node != "" {
					acc.nodes[node] = struct{}{}
				}
			}
		}
	}

	out := make([]StatementStat, 0, len(merged))
	for _, entry := range merged {
		if entry.stat.Calls > 0 && entry.stat.M2 > 0 {
			entry.stat.StdDevExecTimeNs = math.Sqrt(entry.stat.M2 / float64(entry.stat.Calls))
		} else {
			entry.stat.StdDevExecTimeNs = 0
		}
		if len(entry.nodes) > 0 {
			nodes := make([]string, 0, len(entry.nodes))
			for node := range entry.nodes {
				nodes = append(nodes, node)
			}
			slices.Sort(nodes)
			entry.stat.Nodes = nodes
		}
		out = append(out, entry.stat)
	}
	return sortAndLimitStatements(out, opts)
}

// MergeActivity combines live session activity snapshots from multiple gateway
// nodes and returns them ordered by longest transaction/query age first.
func MergeActivity(snapshots [][]ActivityEntry) []ActivityEntry {
	total := 0
	for _, s := range snapshots {
		total += len(s)
	}
	out := make([]ActivityEntry, 0, total)
	for _, s := range snapshots {
		out = append(out, s...)
	}
	sortActivity(out)
	return out
}

// ClusterAggregatorConfig configures a ClusterAggregator.
type ClusterAggregatorConfig struct {
	LocalNode       string
	LocalStatements *Registry
	LocalActivity   ActivityProvider
	Peers           []string
	HTTPClient      *http.Client
	PeerTimeout     time.Duration
}

// ClusterStatementsResult holds merged statements across the local node and peers.
type ClusterStatementsResult struct {
	Statements []StatementStat   `json:"statements"`
	NodeErrors map[string]string `json:"node_errors,omitempty"`
}

// ClusterActivityResult holds merged live activity across the local node and peers.
type ClusterActivityResult struct {
	Activity   []ActivityEntry   `json:"activity"`
	NodeErrors map[string]string `json:"node_errors,omitempty"`
}

// ClusterAggregator fans out statement and activity queries to peer gateway
// nodes and merges them with local state.
type ClusterAggregator struct {
	localNode       string
	localStatements *Registry
	localActivity   ActivityProvider
	peers           []string
	client          *http.Client
	peerTimeout     time.Duration
}

// NewClusterAggregator constructs a ClusterAggregator.
func NewClusterAggregator(cfg ClusterAggregatorConfig) *ClusterAggregator {
	timeout := cfg.PeerTimeout
	if timeout <= 0 {
		timeout = DefaultPeerTimeout
	}
	client := cfg.HTTPClient
	if client == nil {
		client = &http.Client{Timeout: timeout}
	}
	peers := make([]string, 0, len(cfg.Peers))
	for _, p := range cfg.Peers {
		p = strings.TrimRight(strings.TrimSpace(p), "/")
		if p != "" {
			peers = append(peers, p)
		}
	}
	return &ClusterAggregator{
		localNode:       cfg.LocalNode,
		localStatements: cfg.LocalStatements,
		localActivity:   cfg.LocalActivity,
		peers:           peers,
		client:          client,
		peerTimeout:     timeout,
	}
}

type peerStatementsPayload struct {
	Node       string          `json:"node"`
	Statements []StatementStat `json:"statements"`
}

type peerActivityPayload struct {
	Node     string          `json:"node"`
	Activity []ActivityEntry `json:"activity"`
}

// CollectStatements gathers local and peer statement snapshots concurrently
// (requesting non-cluster local snapshots from each peer to avoid fan-out
// loops) and merges them using parallel Welford statistics.
func (a *ClusterAggregator) CollectStatements(ctx context.Context, opts SnapshotOptions) ClusterStatementsResult {
	if a == nil {
		return ClusterStatementsResult{}
	}
	if ctx == nil {
		ctx = context.Background()
	}

	var mu sync.Mutex
	snapshots := make([][]StatementStat, 0, 1+len(a.peers))
	nodeErrors := make(map[string]string)

	if a.localStatements != nil {
		// Fetch unfiltered limit=0 locally so cluster-wide merge is exact before sorting/limiting.
		local := a.localStatements.Snapshot(SnapshotOptions{
			DBName:   opts.DBName,
			UserName: opts.UserName,
		})
		if a.localNode != "" {
			for i := range local {
				local[i].Nodes = []string{a.localNode}
			}
		}
		snapshots = append(snapshots, local)
	}

	var wg sync.WaitGroup
	for _, peer := range a.peers {
		wg.Add(1)
		go func(baseURL string) {
			defer wg.Done()
			peerCtx, cancel := context.WithTimeout(ctx, a.peerTimeout)
			defer cancel()

			url := baseURL + "/debug/v1/stat_statements?cluster=false&limit=0"
			payload, err := fetchJSON[peerStatementsPayload](peerCtx, a.client, url)
			mu.Lock()
			defer mu.Unlock()
			if err != nil {
				nodeErrors[baseURL] = err.Error()
				return
			}
			nodeName := payload.Node
			if nodeName == "" {
				nodeName = baseURL
			}
			for i := range payload.Statements {
				if len(payload.Statements[i].Nodes) == 0 {
					payload.Statements[i].Nodes = []string{nodeName}
				}
			}
			snapshots = append(snapshots, payload.Statements)
		}(peer)
	}
	wg.Wait()

	res := ClusterStatementsResult{
		Statements: MergeStatements(snapshots, opts),
	}
	if len(nodeErrors) > 0 {
		res.NodeErrors = nodeErrors
	}
	return res
}

// CollectActivity gathers live session activity from the local gateway and all
// configured peers concurrently.
func (a *ClusterAggregator) CollectActivity(ctx context.Context) ClusterActivityResult {
	if a == nil {
		return ClusterActivityResult{}
	}
	if ctx == nil {
		ctx = context.Background()
	}

	var mu sync.Mutex
	snapshots := make([][]ActivityEntry, 0, 1+len(a.peers))
	nodeErrors := make(map[string]string)

	if a.localActivity != nil {
		local, err := a.localActivity.ActivitySnapshot(ctx)
		if err != nil {
			key := a.localNode
			if key == "" {
				key = "local"
			}
			nodeErrors[key] = err.Error()
		} else {
			if a.localNode != "" {
				for i := range local {
					if local[i].Node == "" {
						local[i].Node = a.localNode
					}
				}
			}
			snapshots = append(snapshots, local)
		}
	}

	var wg sync.WaitGroup
	for _, peer := range a.peers {
		wg.Add(1)
		go func(baseURL string) {
			defer wg.Done()
			peerCtx, cancel := context.WithTimeout(ctx, a.peerTimeout)
			defer cancel()

			url := baseURL + "/debug/v1/stat_activity?cluster=false"
			payload, err := fetchJSON[peerActivityPayload](peerCtx, a.client, url)
			mu.Lock()
			defer mu.Unlock()
			if err != nil {
				nodeErrors[baseURL] = err.Error()
				return
			}
			nodeName := payload.Node
			if nodeName == "" {
				nodeName = baseURL
			}
			for i := range payload.Activity {
				if payload.Activity[i].Node == "" {
					payload.Activity[i].Node = nodeName
				}
			}
			snapshots = append(snapshots, payload.Activity)
		}(peer)
	}
	wg.Wait()

	res := ClusterActivityResult{
		Activity: MergeActivity(snapshots),
	}
	if len(nodeErrors) > 0 {
		res.NodeErrors = nodeErrors
	}
	return res
}

// ResetCluster resets local statement statistics and issues non-recursive POST
// resets to all configured peers concurrently. Returns per-peer error map.
func (a *ClusterAggregator) ResetCluster(ctx context.Context) map[string]string {
	if a == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if a.localStatements != nil {
		a.localStatements.Reset()
	}
	if len(a.peers) == 0 {
		return nil
	}

	var mu sync.Mutex
	errs := make(map[string]string)
	var wg sync.WaitGroup
	for _, peer := range a.peers {
		wg.Add(1)
		go func(baseURL string) {
			defer wg.Done()
			peerCtx, cancel := context.WithTimeout(ctx, a.peerTimeout)
			defer cancel()
			req, err := http.NewRequestWithContext(peerCtx, http.MethodPost, baseURL+"/debug/v1/stat_statements/reset?cluster=false", nil)
			if err != nil {
				mu.Lock()
				errs[baseURL] = err.Error()
				mu.Unlock()
				return
			}
			resp, err := a.client.Do(req)
			if err != nil {
				mu.Lock()
				errs[baseURL] = err.Error()
				mu.Unlock()
				return
			}
			defer resp.Body.Close()
			_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
			if resp.StatusCode < 200 || resp.StatusCode >= 300 {
				mu.Lock()
				errs[baseURL] = fmt.Sprintf("HTTP %d", resp.StatusCode)
				mu.Unlock()
			}
		}(peer)
	}
	wg.Wait()
	if len(errs) == 0 {
		return nil
	}
	return errs
}

func fetchJSON[T any](ctx context.Context, client *http.Client, url string) (T, error) {
	var zero T
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return zero, err
	}
	resp, err := client.Do(req)
	if err != nil {
		return zero, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
		return zero, fmt.Errorf("HTTP %d", resp.StatusCode)
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxPeerResponseBytes))
	if err != nil {
		return zero, err
	}
	var out T
	if err := json.Unmarshal(body, &out); err != nil {
		return zero, err
	}
	return out, nil
}
