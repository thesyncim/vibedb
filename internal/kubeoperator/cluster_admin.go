package kubeoperator

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
)

// ShardRole identifies the Raft consensus role reported by a shard pod.
type ShardRole string

const (
	ShardRoleLeader   ShardRole = "leader"
	ShardRoleFollower ShardRole = "follower"
	ShardRoleLearner  ShardRole = "learner"
	ShardRoleUnknown  ShardRole = "unknown"
)

// ShardMemberHealth captures Raft health and replication catch-up state for one shard pod.
type ShardMemberHealth struct {
	PodName      string    `json:"podName"`
	NodeID       string    `json:"nodeID,omitempty"`
	Role         ShardRole `json:"role"`
	Healthy      bool      `json:"healthy"`
	CaughtUp     bool      `json:"caughtUp"`
	Term         uint64    `json:"term,omitempty"`
	CommitIndex  uint64    `json:"commitIndex,omitempty"`
	AppliedIndex uint64    `json:"appliedIndex,omitempty"`
	LagEntries   uint64    `json:"lagEntries,omitempty"`
	Version      string    `json:"version,omitempty"`
}

// ClusterQuorumStatus summarizes cluster-wide Raft quorum health and leader placement.
type ClusterQuorumStatus struct {
	QuorumHealthy bool                `json:"quorumHealthy"`
	LeaderPod     string              `json:"leaderPod,omitempty"`
	Term          uint64              `json:"term,omitempty"`
	TotalVoters   int                 `json:"totalVoters"`
	HealthyVoters int                 `json:"healthyVoters"`
	Members       []ShardMemberHealth `json:"members,omitempty"`
	ActiveVersion string              `json:"activeVersion,omitempty"`
	Reason        string              `json:"reason,omitempty"`
}

// BackupStatus reports the latest observed backup health from the cluster admin control plane.
type BackupStatus struct {
	Healthy        bool       `json:"healthy"`
	LastBackupTime *time.Time `json:"lastBackupTime,omitempty"`
	LastBackupURI  string     `json:"lastBackupURI,omitempty"`
	Message        string     `json:"message,omitempty"`
}

// ClusterAdminClient abstracts VibeDB's runtime control plane for Raft quorum
// verification, graceful leadership transfer/drain, membership scaling, and backup status.
type ClusterAdminClient interface {
	GetQuorumStatus(ctx context.Context, cluster *VibeDBCluster) (ClusterQuorumStatus, error)
	GetPodHealth(ctx context.Context, cluster *VibeDBCluster, podName string) (ShardMemberHealth, error)
	TransferLeadershipAndDrain(ctx context.Context, cluster *VibeDBCluster, podName string, timeout time.Duration) error
	JoinNode(ctx context.Context, cluster *VibeDBCluster, podName string) error
	DrainAndRemoveNode(ctx context.Context, cluster *VibeDBCluster, podName string, timeout time.Duration) error
	VerifyBackup(ctx context.Context, cluster *VibeDBCluster) (BackupStatus, error)
}

// HTTPClusterAdminConfig configures HTTPClusterAdminClient.
type HTTPClusterAdminConfig struct {
	// EndpointResolver maps a VibeDBCluster to its admin base URL.
	// Defaults to "<Scheme>://<name>-gateway.<namespace>.svc.cluster.local:<Port>".
	EndpointResolver func(cluster *VibeDBCluster) string
	Scheme           string
	Port             int
	BearerToken      string
	TLSConfig        *tls.Config
	Timeout          time.Duration
	HTTPClient       *http.Client
}

// HTTPClusterAdminClient talks to VibeDB's shard/gateway admin HTTP API over stdlib net/http.
type HTTPClusterAdminClient struct {
	resolve     func(cluster *VibeDBCluster) string
	bearerToken string
	client      *http.Client
}

func resolveEndpointOrDefault(resolver func(*VibeDBCluster) string, scheme string, port int) func(*VibeDBCluster) string {
	if resolver != nil {
		return resolver
	}
	if scheme == "" {
		scheme = "http"
	}
	if port <= 0 {
		port = 7401
	}
	return func(cluster *VibeDBCluster) string {
		return fmt.Sprintf("%s://%s-gateway.%s.svc.cluster.local:%d",
			scheme, cluster.Metadata.Name, cluster.Metadata.Namespace, port)
	}
}

func adminHTTPClient(client *http.Client, timeout, defaultTimeout time.Duration, tlsCfg *tls.Config) *http.Client {
	if client != nil {
		return client
	}
	if timeout <= 0 {
		timeout = defaultTimeout
	}
	transport := http.DefaultTransport.(*http.Transport).Clone()
	if tlsCfg != nil {
		transport.TLSClientConfig = tlsCfg.Clone()
	}
	return &http.Client{Transport: transport, Timeout: timeout}
}

// NewHTTPClusterAdminClient constructs an HTTPClusterAdminClient.
func NewHTTPClusterAdminClient(cfg HTTPClusterAdminConfig) *HTTPClusterAdminClient {
	return &HTTPClusterAdminClient{
		resolve:     resolveEndpointOrDefault(cfg.EndpointResolver, cfg.Scheme, cfg.Port),
		bearerToken: cfg.BearerToken,
		client:      adminHTTPClient(cfg.HTTPClient, cfg.Timeout, 30*time.Second, cfg.TLSConfig),
	}
}

func (a *HTTPClusterAdminClient) do(ctx context.Context, cluster *VibeDBCluster, method, path string, reqBody, respBody any) error {
	base := strings.TrimRight(a.resolve(cluster), "/")
	var reader io.Reader
	if reqBody != nil {
		raw, err := json.Marshal(reqBody)
		if err != nil {
			return fmt.Errorf("clusteradmin: marshal request: %w", err)
		}
		reader = bytes.NewReader(raw)
	}
	req, err := http.NewRequestWithContext(ctx, method, base+path, reader)
	if err != nil {
		return err
	}
	req.Header.Set("Accept", "application/json")
	if reqBody != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if a.bearerToken != "" {
		req.Header.Set("Authorization", "Bearer "+a.bearerToken)
	}
	resp, err := a.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	raw, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if err != nil {
		return fmt.Errorf("clusteradmin: read response: %w", err)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("clusteradmin: %s %s failed (http %d): %s", method, path, resp.StatusCode, strings.TrimSpace(string(raw)))
	}
	if respBody != nil && len(bytes.TrimSpace(raw)) > 0 {
		if err := json.Unmarshal(raw, respBody); err != nil {
			return fmt.Errorf("clusteradmin: decode response: %w", err)
		}
	}
	return nil
}

func (a *HTTPClusterAdminClient) GetQuorumStatus(ctx context.Context, cluster *VibeDBCluster) (ClusterQuorumStatus, error) {
	var out ClusterQuorumStatus
	err := a.do(ctx, cluster, http.MethodGet, "/v1/admin/quorum", nil, &out)
	return out, err
}

func (a *HTTPClusterAdminClient) GetPodHealth(ctx context.Context, cluster *VibeDBCluster, podName string) (ShardMemberHealth, error) {
	var out ShardMemberHealth
	path := fmt.Sprintf("/v1/admin/pods/%s/health", url.PathEscape(podName))
	err := a.do(ctx, cluster, http.MethodGet, path, nil, &out)
	return out, err
}

type drainRequest struct {
	PodName        string  `json:"podName,omitempty"`
	TimeoutSeconds float64 `json:"timeoutSeconds,omitempty"`
}

func (a *HTTPClusterAdminClient) TransferLeadershipAndDrain(ctx context.Context, cluster *VibeDBCluster, podName string, timeout time.Duration) error {
	path := fmt.Sprintf("/v1/admin/pods/%s/transfer-and-drain", url.PathEscape(podName))
	return a.do(ctx, cluster, http.MethodPost, path, drainRequest{
		PodName:        podName,
		TimeoutSeconds: timeout.Seconds(),
	}, nil)
}

type joinNodeRequest struct {
	PodName string `json:"podName"`
}

func (a *HTTPClusterAdminClient) JoinNode(ctx context.Context, cluster *VibeDBCluster, podName string) error {
	return a.do(ctx, cluster, http.MethodPost, "/v1/admin/nodes/join", joinNodeRequest{PodName: podName}, nil)
}

func (a *HTTPClusterAdminClient) DrainAndRemoveNode(ctx context.Context, cluster *VibeDBCluster, podName string, timeout time.Duration) error {
	return a.do(ctx, cluster, http.MethodPost, "/v1/admin/nodes/drain-and-remove", drainRequest{
		PodName:        podName,
		TimeoutSeconds: timeout.Seconds(),
	}, nil)
}

func (a *HTTPClusterAdminClient) VerifyBackup(ctx context.Context, cluster *VibeDBCluster) (BackupStatus, error) {
	var out BackupStatus
	err := a.do(ctx, cluster, http.MethodGet, "/v1/admin/backups/status", nil, &out)
	return out, err
}
