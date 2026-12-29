package kubeoperator

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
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
	startedBy := strings.TrimSpace(cfg.StartedBy)
	if startedBy == "" {
		startedBy = "vibedb-operator"
	}
	return &HTTPUpgradeControlClient{
		resolve:      resolveEndpointOrDefault(cfg.EndpointResolver, cfg.Scheme, cfg.Port),
		resolvePeers: cfg.PeerEndpointsResolver,
		resolveGroup: cfg.GroupsResolver,
		startedBy:    startedBy,
		bearerToken:  cfg.BearerToken,
		client:       adminHTTPClient(cfg.HTTPClient, cfg.Timeout, 15*time.Second, cfg.TLSConfig),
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

func (c *HTTPUpgradeControlClient) prepareUpgrade(
	ctx context.Context, cluster *VibeDBCluster, target clusterversion.Version, rolling bool,
) (clusterversion.ClusterUpgradeState, []string, bool, error) {
	state, err := c.Status(ctx, cluster)
	if err != nil {
		return state, nil, false, err
	}
	if rolling && !target.Valid() {
		return clusterversion.ClusterUpgradeState{}, nil, false, clusterversion.ErrInvalidVersion
	}
	if target.Compare(state.ActiveVersion) < 0 {
		return clusterversion.ClusterUpgradeState{}, nil, false, fmt.Errorf("%w: target %s < active %s",
			clusterversion.ErrVersionDowngrade, target, state.ActiveVersion)
	}
	if target == state.ActiveVersion && !state.Phase.Active() {
		return state, nil, true, nil
	}
	if rolling && !clusterversion.IsAdjacentUpgradeStep(state.ActiveVersion, target) {
		return clusterversion.ClusterUpgradeState{}, nil, false, fmt.Errorf("%w: %s -> %s",
			clusterversion.ErrVersionSkip, state.ActiveVersion, target)
	}
	endpoints, groups, err := c.resolveTopology(ctx, cluster)
	if err != nil {
		return clusterversion.ClusterUpgradeState{}, nil, false, err
	}
	if !state.Phase.Active() {
		if rolling {
			var planResp wireUpgradePlanResponse
			if err := c.doJSON(ctx, cluster, http.MethodPost, upgradePlanPath, wireUpgradePlanRequest{
				TargetVersion: target.String(), Endpoints: endpoints, Groups: groups,
			}, &planResp); err != nil {
				return clusterversion.ClusterUpgradeState{}, nil, false, err
			}
			if !planResp.Plan.Safe {
				return clusterversion.ClusterUpgradeState{}, nil, false, fmt.Errorf("%w: rolling plan is not safe", clusterversion.ErrQuorumDegraded)
			}
		}
		if err := c.doJSON(ctx, cluster, http.MethodPost, upgradePreparePath, wireUpgradePrepareRequest{
			TargetVersion: target.String(), StartedBy: c.startedBy, Endpoints: endpoints, Groups: groups,
		}, &state); err != nil {
			return clusterversion.ClusterUpgradeState{}, nil, false, err
		}
	}
	return state, endpoints, false, nil
}

func (c *HTTPUpgradeControlClient) EnsureRolling(
	ctx context.Context, cluster *VibeDBCluster, target clusterversion.Version,
) (clusterversion.ClusterUpgradeState, error) {
	state, endpoints, done, err := c.prepareUpgrade(ctx, cluster, target, true)
	if err != nil || done {
		return state, err
	}
	var rolled clusterversion.ClusterUpgradeState
	phase := clusterversion.UpgradePhase("")
	if state.Phase == clusterversion.PhasePreparing {
		phase = clusterversion.PhaseRolling
	}
	err = c.doJSON(ctx, cluster, http.MethodPost, upgradeAdvancePath, wireUpgradeAdvanceRequest{
		Phase: phase, Endpoints: endpoints,
	}, &rolled)
	return rolled, err
}

func (c *HTTPUpgradeControlClient) SyncRolling(
	ctx context.Context, cluster *VibeDBCluster,
) (clusterversion.ClusterUpgradeState, error) {
	endpoints, _, err := c.resolveTopology(ctx, cluster)
	if err != nil {
		return clusterversion.ClusterUpgradeState{}, err
	}
	var next clusterversion.ClusterUpgradeState
	err = c.doJSON(ctx, cluster, http.MethodPost, upgradeAdvancePath, wireUpgradeAdvanceRequest{Endpoints: endpoints}, &next)
	return next, err
}

func (c *HTTPUpgradeControlClient) Finalize(
	ctx context.Context, cluster *VibeDBCluster, target clusterversion.Version,
) (clusterversion.ClusterUpgradeState, error) {
	state, endpoints, done, err := c.prepareUpgrade(ctx, cluster, target, false)
	if err != nil || done {
		return state, err
	}
	if state.Phase != clusterversion.PhaseVerifying {
		if err := c.doJSON(ctx, cluster, http.MethodPost, upgradeAdvancePath, wireUpgradeAdvanceRequest{
			Phase: clusterversion.PhaseVerifying, Endpoints: endpoints,
		}, &state); err != nil {
			return clusterversion.ClusterUpgradeState{}, err
		}
	}
	var finalized clusterversion.ClusterUpgradeState
	err = c.doJSON(ctx, cluster, http.MethodPost, upgradeFinalizePath, wireUpgradeFinalizeRequest{Endpoints: endpoints}, &finalized)
	return finalized, err
}

func (c *HTTPUpgradeControlClient) resolveTopology(
	ctx context.Context, cluster *VibeDBCluster,
) (endpoints []string, groups []clusterversion.RaftGroupTopology, err error) {
	if c.resolvePeers != nil {
		if endpoints, err = c.resolvePeers(ctx, cluster); err != nil {
			return nil, nil, err
		}
	}
	if c.resolveGroup != nil {
		if groups, err = c.resolveGroup(ctx, cluster); err != nil {
			return nil, nil, err
		}
	}
	return endpoints, groups, nil
}

func (c *HTTPUpgradeControlClient) doJSON(
	ctx context.Context, cluster *VibeDBCluster, method, path string, reqBody, respDst any,
) error {
	fullURL := strings.TrimRight(c.resolve(cluster), "/") + path
	return doHTTPJSON(ctx, c.client, method, fullURL, "", bearerHeader(c.bearerToken),
		"application/json", maxUpgradeControlBodyBytes+1, "upgradecontrol", reqBody, respDst,
		func(code int) bool { return code == http.StatusOK },
		func(code int, raw []byte) error { return decodeUpgradeControlError(path, code, raw) })
}

func decodeUpgradeControlError(path string, statusCode int, raw []byte) error {
	var errResp wireUpgradeError
	if json.Unmarshal(raw, &errResp) == nil && errResp.Code != "" {
		if sentinel := upgradeSentinelForCode(errResp.Code); sentinel != nil {
			return fmt.Errorf("upgradecontrol %s (http %d): %w: %s", path, statusCode, sentinel, errResp.Error)
		}
		return fmt.Errorf("upgradecontrol %s (http %d, code=%s): %s", path, statusCode, errResp.Code, errResp.Error)
	}
	return fmt.Errorf("upgradecontrol %s failed (http %d): %s", path, statusCode, strings.TrimSpace(string(raw)))
}

var upgradeErrorCodes = [...]struct {
	code     string
	sentinel error
}{
	{"version_downgrade", clusterversion.ErrVersionDowngrade},
	{"version_skip", clusterversion.ErrVersionSkip},
	{"quorum_degraded", clusterversion.ErrQuorumDegraded},
	{"target_not_supported_by_all_nodes", clusterversion.ErrTargetNotSupportedByAllNodes},
	{"peer_out_of_window", clusterversion.ErrPeerOutOfWindow},
	{"cas_conflict", clusterversion.ErrUpgradeConflict},
	{"invalid_transition", clusterversion.ErrInvalidTransition},
	{"incompatible_cluster_version", clusterversion.ErrIncompatibleClusterVersion},
	{"invalid_version", clusterversion.ErrInvalidVersion},
}

func upgradeSentinelForCode(code string) error {
	for _, entry := range upgradeErrorCodes {
		if entry.code == code {
			return entry.sentinel
		}
	}
	return nil
}

// WrapUpgradeError exposes sentinel lookup for callers wrapping external upgrade errors.
func WrapUpgradeError(err error) error {
	if err == nil {
		return nil
	}
	for _, entry := range upgradeErrorCodes {
		if errors.Is(err, entry.sentinel) {
			return err
		}
	}
	msg := err.Error()
	for _, entry := range upgradeErrorCodes {
		if strings.Contains(msg, "("+entry.code+")") {
			return fmt.Errorf("%w: %v", entry.sentinel, err)
		}
	}
	return err
}
