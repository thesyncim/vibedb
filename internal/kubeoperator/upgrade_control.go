package kubeoperator

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/thesyncim/vibedb/internal/clusterversion"
)

const (
	upgradeStatusPath   = "/admin/v1/upgrade/status"
	upgradePlanPath     = "/admin/v1/upgrade/plan"
	upgradePreparePath  = "/admin/v1/upgrade/prepare"
	upgradeAdvancePath  = "/admin/v1/upgrade/advance"
	upgradeFinalizePath = "/admin/v1/upgrade/finalize"

	maxUpgradeControlBodyBytes = 1 << 20
)

// UpgradeControlClient coordinates cluster-wide ActiveVersion negotiation and
// /admin/v1/upgrade/* CAS transitions alongside the operator's pod-by-pod
// rolling upgrade.
type UpgradeControlClient interface {
	// Status returns the current CAS-committed cluster upgrade state.
	Status(ctx context.Context, cluster *VibeDBCluster) (clusterversion.ClusterUpgradeState, error)
	// EnsureRolling validates a rolling upgrade plan and ensures TargetVersion
	// is locked in CAS in PhaseRolling (preparing -> rolling, or refreshing
	// observed peer states if already rolling).
	EnsureRolling(ctx context.Context, cluster *VibeDBCluster, target clusterversion.Version) (clusterversion.ClusterUpgradeState, error)
	// SyncRolling probes live peers and refreshes observed node states while
	// pods are rolling, keeping ActiveVersion pinned at N.
	SyncRolling(ctx context.Context, cluster *VibeDBCluster) (clusterversion.ClusterUpgradeState, error)
	// Finalize verifies every live peer supports target and atomically advances
	// cluster ActiveVersion -> target, enabling N+1 FeatureGate capabilities.
	Finalize(ctx context.Context, cluster *VibeDBCluster, target clusterversion.Version) (clusterversion.ClusterUpgradeState, error)
}

// HTTPUpgradeControlConfig configures HTTPUpgradeControlClient.
type HTTPUpgradeControlConfig struct {
	// EndpointResolver maps a VibeDBCluster to the coordinator admin base URL.
	// Defaults to "<Scheme>://<name>-gateway.<namespace>.svc.cluster.local:<Port>".
	EndpointResolver func(cluster *VibeDBCluster) string
	// PeerEndpointsResolver optionally supplies explicit live peer admin URLs
	// (shard + gateway pods) passed to plan/prepare/advance/finalize requests.
	PeerEndpointsResolver func(ctx context.Context, cluster *VibeDBCluster) ([]string, error)
	// GroupsResolver optionally supplies Raft group leadership topology for
	// quorum-safe plan/prepare validation.
	GroupsResolver func(ctx context.Context, cluster *VibeDBCluster) ([]clusterversion.RaftGroupTopology, error)
	StartedBy      string
	Scheme         string
	Port           int
	BearerToken    string
	TLSConfig      *tls.Config
	Timeout        time.Duration
	HTTPClient     *http.Client
}

// HTTPUpgradeControlClient speaks the /admin/v1/upgrade/* HTTP JSON protocol
// exposed by gatewayruntime.RegisterUpgradeAdminHandlers.
type HTTPUpgradeControlClient struct {
	resolve      func(cluster *VibeDBCluster) string
	resolvePeers func(ctx context.Context, cluster *VibeDBCluster) ([]string, error)
	resolveGroup func(ctx context.Context, cluster *VibeDBCluster) ([]clusterversion.RaftGroupTopology, error)
	startedBy    string
	bearerToken  string
	client       *http.Client
}

// NewHTTPUpgradeControlClient constructs an HTTPUpgradeControlClient.
func NewHTTPUpgradeControlClient(cfg HTTPUpgradeControlConfig) *HTTPUpgradeControlClient {
	scheme := cfg.Scheme
	if scheme == "" {
		scheme = "http"
	}
	port := cfg.Port
	if port <= 0 {
		port = 7401
	}
	resolve := cfg.EndpointResolver
	if resolve == nil {
		resolve = func(cluster *VibeDBCluster) string {
			return fmt.Sprintf("%s://%s-gateway.%s.svc.cluster.local:%d",
				scheme, cluster.Metadata.Name, cluster.Metadata.Namespace, port)
		}
	}
	startedBy := strings.TrimSpace(cfg.StartedBy)
	if startedBy == "" {
		startedBy = "vibedb-operator"
	}
	httpClient := cfg.HTTPClient
	if httpClient == nil {
		timeout := cfg.Timeout
		if timeout <= 0 {
			timeout = 15 * time.Second
		}
		transport := http.DefaultTransport.(*http.Transport).Clone()
		if cfg.TLSConfig != nil {
			transport.TLSClientConfig = cfg.TLSConfig.Clone()
		}
		httpClient = &http.Client{Transport: transport, Timeout: timeout}
	}
	return &HTTPUpgradeControlClient{
		resolve:      resolve,
		resolvePeers: cfg.PeerEndpointsResolver,
		resolveGroup: cfg.GroupsResolver,
		startedBy:    startedBy,
		bearerToken:  cfg.BearerToken,
		client:       httpClient,
	}
}

type wireUpgradeStatusResponse struct {
	State clusterversion.ClusterUpgradeState `json:"state"`
}

type wireUpgradePlanRequest struct {
	TargetVersion string                             `json:"target_version"`
	Endpoints     []string                           `json:"endpoints,omitempty"`
	Groups        []clusterversion.RaftGroupTopology `json:"groups,omitempty"`
}

type wireUpgradePlanResponse struct {
	State clusterversion.ClusterUpgradeState `json:"state"`
	Plan  clusterversion.RollingUpgradePlan  `json:"plan"`
}

type wireUpgradePrepareRequest struct {
	TargetVersion string                             `json:"target_version"`
	StartedBy     string                             `json:"started_by,omitempty"`
	Endpoints     []string                           `json:"endpoints,omitempty"`
	Groups        []clusterversion.RaftGroupTopology `json:"groups,omitempty"`
}

type wireUpgradeAdvanceRequest struct {
	Phase     clusterversion.UpgradePhase `json:"phase,omitempty"`
	Endpoints []string                    `json:"endpoints,omitempty"`
}

type wireUpgradeFinalizeRequest struct {
	Endpoints []string `json:"endpoints,omitempty"`
}

type wireUpgradeError struct {
	Error string `json:"error"`
	Code  string `json:"code"`
}

func (c *HTTPUpgradeControlClient) Status(ctx context.Context, cluster *VibeDBCluster) (clusterversion.ClusterUpgradeState, error) {
	var resp wireUpgradeStatusResponse
	if err := c.doJSON(ctx, cluster, http.MethodGet, upgradeStatusPath, nil, &resp); err != nil {
		return clusterversion.ClusterUpgradeState{}, err
	}
	return resp.State, nil
}

func (c *HTTPUpgradeControlClient) EnsureRolling(
	ctx context.Context,
	cluster *VibeDBCluster,
	target clusterversion.Version,
) (clusterversion.ClusterUpgradeState, error) {
	state, err := c.Status(ctx, cluster)
	if err != nil {
		return clusterversion.ClusterUpgradeState{}, err
	}
	if !target.Valid() {
		return clusterversion.ClusterUpgradeState{}, clusterversion.ErrInvalidVersion
	}
	if target.Compare(state.ActiveVersion) < 0 {
		return clusterversion.ClusterUpgradeState{}, fmt.Errorf("%w: target %s < active %s",
			clusterversion.ErrVersionDowngrade, target, state.ActiveVersion)
	}
	if target == state.ActiveVersion && !state.Phase.Active() {
		return state, nil
	}
	if !clusterversion.IsAdjacentUpgradeStep(state.ActiveVersion, target) {
		return clusterversion.ClusterUpgradeState{}, fmt.Errorf("%w: %s -> %s",
			clusterversion.ErrVersionSkip, state.ActiveVersion, target)
	}

	endpoints, groups, err := c.resolveTopology(ctx, cluster)
	if err != nil {
		return clusterversion.ClusterUpgradeState{}, err
	}

	if !state.Phase.Active() {
		var planResp wireUpgradePlanResponse
		if err := c.doJSON(ctx, cluster, http.MethodPost, upgradePlanPath, wireUpgradePlanRequest{
			TargetVersion: target.String(),
			Endpoints:     endpoints,
			Groups:        groups,
		}, &planResp); err != nil {
			return clusterversion.ClusterUpgradeState{}, err
		}
		if !planResp.Plan.Safe {
			return clusterversion.ClusterUpgradeState{}, fmt.Errorf("%w: rolling plan is not safe", clusterversion.ErrQuorumDegraded)
		}
		if err := c.doJSON(ctx, cluster, http.MethodPost, upgradePreparePath, wireUpgradePrepareRequest{
			TargetVersion: target.String(),
			StartedBy:     c.startedBy,
			Endpoints:     endpoints,
			Groups:        groups,
		}, &state); err != nil {
			return clusterversion.ClusterUpgradeState{}, err
		}
	}

	var rolled clusterversion.ClusterUpgradeState
	phase := clusterversion.UpgradePhase("")
	if state.Phase == clusterversion.PhasePreparing {
		phase = clusterversion.PhaseRolling
	}
	if err := c.doJSON(ctx, cluster, http.MethodPost, upgradeAdvancePath, wireUpgradeAdvanceRequest{
		Phase:     phase,
		Endpoints: endpoints,
	}, &rolled); err != nil {
		return clusterversion.ClusterUpgradeState{}, err
	}
	return rolled, nil
}

func (c *HTTPUpgradeControlClient) SyncRolling(
	ctx context.Context,
	cluster *VibeDBCluster,
) (clusterversion.ClusterUpgradeState, error) {
	endpoints, _, err := c.resolveTopology(ctx, cluster)
	if err != nil {
		return clusterversion.ClusterUpgradeState{}, err
	}
	var next clusterversion.ClusterUpgradeState
	if err := c.doJSON(ctx, cluster, http.MethodPost, upgradeAdvancePath, wireUpgradeAdvanceRequest{
		Endpoints: endpoints,
	}, &next); err != nil {
		return clusterversion.ClusterUpgradeState{}, err
	}
	return next, nil
}

func (c *HTTPUpgradeControlClient) Finalize(
	ctx context.Context,
	cluster *VibeDBCluster,
	target clusterversion.Version,
) (clusterversion.ClusterUpgradeState, error) {
	state, err := c.Status(ctx, cluster)
	if err != nil {
		return clusterversion.ClusterUpgradeState{}, err
	}
	if target.Compare(state.ActiveVersion) < 0 {
		return clusterversion.ClusterUpgradeState{}, fmt.Errorf("%w: target %s < active %s",
			clusterversion.ErrVersionDowngrade, target, state.ActiveVersion)
	}
	if target == state.ActiveVersion && !state.Phase.Active() {
		return state, nil
	}

	endpoints, groups, err := c.resolveTopology(ctx, cluster)
	if err != nil {
		return clusterversion.ClusterUpgradeState{}, err
	}
	if !state.Phase.Active() {
		if err := c.doJSON(ctx, cluster, http.MethodPost, upgradePreparePath, wireUpgradePrepareRequest{
			TargetVersion: target.String(),
			StartedBy:     c.startedBy,
			Endpoints:     endpoints,
			Groups:        groups,
		}, &state); err != nil {
			return clusterversion.ClusterUpgradeState{}, err
		}
	}
	if state.Phase != clusterversion.PhaseVerifying {
		if err := c.doJSON(ctx, cluster, http.MethodPost, upgradeAdvancePath, wireUpgradeAdvanceRequest{
			Phase:     clusterversion.PhaseVerifying,
			Endpoints: endpoints,
		}, &state); err != nil {
			return clusterversion.ClusterUpgradeState{}, err
		}
	}
	var finalized clusterversion.ClusterUpgradeState
	if err := c.doJSON(ctx, cluster, http.MethodPost, upgradeFinalizePath, wireUpgradeFinalizeRequest{
		Endpoints: endpoints,
	}, &finalized); err != nil {
		return clusterversion.ClusterUpgradeState{}, err
	}
	return finalized, nil
}

func (c *HTTPUpgradeControlClient) resolveTopology(
	ctx context.Context,
	cluster *VibeDBCluster,
) ([]string, []clusterversion.RaftGroupTopology, error) {
	var endpoints []string
	var groups []clusterversion.RaftGroupTopology
	if c.resolvePeers != nil {
		eps, err := c.resolvePeers(ctx, cluster)
		if err != nil {
			return nil, nil, err
		}
		endpoints = eps
	}
	if c.resolveGroup != nil {
		gs, err := c.resolveGroup(ctx, cluster)
		if err != nil {
			return nil, nil, err
		}
		groups = gs
	}
	return endpoints, groups, nil
}

func (c *HTTPUpgradeControlClient) doJSON(
	ctx context.Context,
	cluster *VibeDBCluster,
	method, path string,
	reqBody, respDst any,
) error {
	base := strings.TrimRight(c.resolve(cluster), "/")
	var reader io.Reader
	if reqBody != nil {
		raw, err := json.Marshal(reqBody)
		if err != nil {
			return fmt.Errorf("upgradecontrol: marshal %s: %w", path, err)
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
	if c.bearerToken != "" {
		req.Header.Set("Authorization", "Bearer "+c.bearerToken)
	}
	resp, err := c.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxUpgradeControlBodyBytes+1))
	if err != nil {
		return fmt.Errorf("upgradecontrol: read %s: %w", path, err)
	}
	if resp.StatusCode != http.StatusOK {
		return decodeUpgradeControlError(path, resp.StatusCode, raw)
	}
	if respDst != nil && len(bytes.TrimSpace(raw)) > 0 {
		if err := json.Unmarshal(raw, respDst); err != nil {
			return fmt.Errorf("upgradecontrol: decode %s: %w", path, err)
		}
	}
	return nil
}

func decodeUpgradeControlError(path string, statusCode int, raw []byte) error {
	var errResp wireUpgradeError
	if json.Unmarshal(raw, &errResp) == nil && errResp.Code != "" {
		sentinel := upgradeSentinelForCode(errResp.Code)
		if sentinel != nil {
			return fmt.Errorf("upgradecontrol %s (http %d): %w: %s", path, statusCode, sentinel, errResp.Error)
		}
		return fmt.Errorf("upgradecontrol %s (http %d, code=%s): %s", path, statusCode, errResp.Code, errResp.Error)
	}
	return fmt.Errorf("upgradecontrol %s failed (http %d): %s", path, statusCode, strings.TrimSpace(string(raw)))
}

func upgradeSentinelForCode(code string) error {
	switch code {
	case "invalid_version":
		return clusterversion.ErrInvalidVersion
	case "cas_conflict":
		return clusterversion.ErrUpgradeConflict
	case "invalid_transition":
		return clusterversion.ErrInvalidTransition
	case "version_downgrade":
		return clusterversion.ErrVersionDowngrade
	case "version_skip":
		return clusterversion.ErrVersionSkip
	case "peer_out_of_window":
		return clusterversion.ErrPeerOutOfWindow
	case "target_not_supported_by_all_nodes":
		return clusterversion.ErrTargetNotSupportedByAllNodes
	case "quorum_degraded":
		return clusterversion.ErrQuorumDegraded
	case "incompatible_cluster_version":
		return clusterversion.ErrIncompatibleClusterVersion
	default:
		return nil
	}
}

// WrapErrorSentinel exposes sentinel lookup for callers wrapping external upgrade errors.
func WrapUpgradeError(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, clusterversion.ErrVersionDowngrade) ||
		errors.Is(err, clusterversion.ErrVersionSkip) ||
		errors.Is(err, clusterversion.ErrQuorumDegraded) ||
		errors.Is(err, clusterversion.ErrTargetNotSupportedByAllNodes) ||
		errors.Is(err, clusterversion.ErrPeerOutOfWindow) ||
		errors.Is(err, clusterversion.ErrUpgradeConflict) ||
		errors.Is(err, clusterversion.ErrInvalidTransition) {
		return err
	}
	msg := err.Error()
	for _, code := range []string{
		"version_downgrade",
		"version_skip",
		"quorum_degraded",
		"target_not_supported_by_all_nodes",
		"peer_out_of_window",
		"cas_conflict",
		"invalid_transition",
		"incompatible_cluster_version",
		"invalid_version",
	} {
		if strings.Contains(msg, "("+code+")") {
			if sentinel := upgradeSentinelForCode(code); sentinel != nil {
				return fmt.Errorf("%w: %v", sentinel, err)
			}
		}
	}
	return err
}
