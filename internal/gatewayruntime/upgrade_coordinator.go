package gatewayruntime

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/thesyncim/vibedb/internal/buildgate"
	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/clusterversion"
	"github.com/thesyncim/vibedb/internal/controllerlease"
	"github.com/thesyncim/vibedb/internal/storeio"
)

const (
	defaultUpgradeProbeTimeout  = 5 * time.Second
	defaultReplicatedUpgradeKey = "cluster-upgrade/state"
	maxUpgradeStateFileBytes    = 4 << 20
)

var (
	// ErrCorruptUpgradeState is returned when a persisted upgrade state file or
	// replicated record fails checksum or schema validation.
	ErrCorruptUpgradeState = errors.New("gatewayruntime: corrupt upgrade state")
)

// UpgradeStateStore provides linearizable Read and CAS persistence for
// ClusterUpgradeState across coordinator restarts and multiple frontends.
type UpgradeStateStore interface {
	Read(ctx context.Context) (clusterversion.ClusterUpgradeState, bool, error)
	CompareAndSwap(
		ctx context.Context,
		expectedGeneration uint64,
		next clusterversion.ClusterUpgradeState,
	) (swapped bool, observed clusterversion.ClusterUpgradeState, err error)
}

// MemoryUpgradeStateStore is a thread-safe in-memory UpgradeStateStore.
type MemoryUpgradeStateStore struct {
	mu      sync.Mutex
	present bool
	state   clusterversion.ClusterUpgradeState
}

// NewMemoryUpgradeStateStore creates an empty in-memory CAS store.
func NewMemoryUpgradeStateStore() *MemoryUpgradeStateStore {
	return &MemoryUpgradeStateStore{}
}

// Read returns the current persisted state, if any.
func (s *MemoryUpgradeStateStore) Read(ctx context.Context) (clusterversion.ClusterUpgradeState, bool, error) {
	if ctx != nil && ctx.Err() != nil {
		return clusterversion.ClusterUpgradeState{}, false, ctx.Err()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.present {
		return clusterversion.ClusterUpgradeState{}, false, nil
	}
	return s.state.Clone(), true, nil
}

// CompareAndSwap atomically commits next when expectedGeneration matches the
// current persisted generation (0 for initial creation). It enforces monotonic
// Generation and monotonic ActiveVersion.
func (s *MemoryUpgradeStateStore) CompareAndSwap(
	ctx context.Context,
	expectedGeneration uint64,
	next clusterversion.ClusterUpgradeState,
) (bool, clusterversion.ClusterUpgradeState, error) {
	if ctx != nil && ctx.Err() != nil {
		return false, clusterversion.ClusterUpgradeState{}, ctx.Err()
	}
	if err := next.Valid(); err != nil {
		return false, clusterversion.ClusterUpgradeState{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if expectedGeneration == 0 {
		if s.present {
			return false, s.state.Clone(), nil
		}
		if next.Generation != 1 {
			return false, clusterversion.ClusterUpgradeState{}, fmt.Errorf("%w: initial generation must be 1", clusterversion.ErrInvalidVersion)
		}
		s.state = next.Clone()
		s.present = true
		return true, next.Clone(), nil
	}
	if !s.present {
		return false, clusterversion.ClusterUpgradeState{}, nil
	}
	if s.state.Generation != expectedGeneration {
		return false, s.state.Clone(), nil
	}
	if next.Generation != expectedGeneration+1 {
		return false, s.state.Clone(), fmt.Errorf("%w: expected next generation %d, got %d",
			clusterversion.ErrUpgradeConflict, expectedGeneration+1, next.Generation)
	}
	if next.ActiveVersion.Compare(s.state.ActiveVersion) < 0 {
		return false, s.state.Clone(), fmt.Errorf("%w: store refuses active version downgrade %s -> %s",
			clusterversion.ErrVersionDowngrade, s.state.ActiveVersion, next.ActiveVersion)
	}
	s.state = next.Clone()
	return true, next.Clone(), nil
}

// FileUpgradeStateStore is a crash-safe, cross-process durable
// UpgradeStateStore backed by a checksummed file guarded by an exclusive
// advisory lock file and atomic temp-file + fsync + rename writes.
type FileUpgradeStateStore struct {
	dataPath string
	lockPath string
	dir      string
	mu       sync.Mutex
}

// NewFileUpgradeStateStore opens or creates a durable CAS store at path.
func NewFileUpgradeStateStore(path string) (*FileUpgradeStateStore, error) {
	if strings.TrimSpace(path) == "" {
		return nil, fmt.Errorf("%w: empty upgrade state file path", ErrInvalidConfig)
	}
	clean := filepath.Clean(path)
	dir := filepath.Dir(clean)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, fmt.Errorf("gatewayruntime: create upgrade state dir %q: %w", dir, err)
	}
	return &FileUpgradeStateStore{
		dataPath: clean,
		lockPath: clean + ".lock",
		dir:      dir,
	}, nil
}

func (s *FileUpgradeStateStore) withLock(fn func() error) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	lf, err := os.OpenFile(s.lockPath, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return fmt.Errorf("gatewayruntime: open upgrade state lock %q: %w", s.lockPath, err)
	}
	defer lf.Close()
	if err := storeio.LockWriter(lf); err != nil {
		return fmt.Errorf("gatewayruntime: lock upgrade state %q: %w", s.lockPath, err)
	}
	defer func() { _ = storeio.UnlockWriter(lf) }()
	return fn()
}

func encodeCheckedUpgradeState(state clusterversion.ClusterUpgradeState) ([]byte, error) {
	if err := state.Valid(); err != nil {
		return nil, err
	}
	payload, err := json.Marshal(state)
	if err != nil {
		return nil, err
	}
	sum := sha256.Sum256(payload)
	frame := make([]byte, len(payload)+len(sum))
	copy(frame, payload)
	copy(frame[len(payload):], sum[:])
	return frame, nil
}

func decodeCheckedUpgradeState(raw []byte) (clusterversion.ClusterUpgradeState, error) {
	if len(raw) <= sha256.Size || len(raw) > maxUpgradeStateFileBytes {
		return clusterversion.ClusterUpgradeState{}, fmt.Errorf("%w: invalid frame size %d", ErrCorruptUpgradeState, len(raw))
	}
	payload := raw[:len(raw)-sha256.Size]
	trailer := raw[len(raw)-sha256.Size:]
	sum := sha256.Sum256(payload)
	if !bytes.Equal(sum[:], trailer) {
		return clusterversion.ClusterUpgradeState{}, fmt.Errorf("%w: sha256 checksum mismatch", ErrCorruptUpgradeState)
	}
	var state clusterversion.ClusterUpgradeState
	if err := json.Unmarshal(payload, &state); err != nil {
		return clusterversion.ClusterUpgradeState{}, fmt.Errorf("%w: json decode: %v", ErrCorruptUpgradeState, err)
	}
	if err := state.Valid(); err != nil {
		return clusterversion.ClusterUpgradeState{}, fmt.Errorf("%w: %v", ErrCorruptUpgradeState, err)
	}
	return state, nil
}

func (s *FileUpgradeStateStore) readLocked() (clusterversion.ClusterUpgradeState, bool, error) {
	raw, err := os.ReadFile(s.dataPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return clusterversion.ClusterUpgradeState{}, false, nil
		}
		return clusterversion.ClusterUpgradeState{}, false, err
	}
	state, err := decodeCheckedUpgradeState(raw)
	if err != nil {
		return clusterversion.ClusterUpgradeState{}, false, err
	}
	return state, true, nil
}

func (s *FileUpgradeStateStore) writeLocked(state clusterversion.ClusterUpgradeState) error {
	frame, err := encodeCheckedUpgradeState(state)
	if err != nil {
		return err
	}
	tmp, err := os.CreateTemp(s.dir, ".upgrade-state-*.tmp")
	if err != nil {
		return err
	}
	tmpPath := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()
	if _, err := tmp.Write(frame); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpPath, s.dataPath); err != nil {
		return err
	}
	cleanup = false
	if d, err := os.Open(s.dir); err == nil {
		_ = d.Sync()
		_ = d.Close()
	}
	return nil
}

// Read returns the persisted state from disk.
func (s *FileUpgradeStateStore) Read(ctx context.Context) (clusterversion.ClusterUpgradeState, bool, error) {
	if ctx != nil && ctx.Err() != nil {
		return clusterversion.ClusterUpgradeState{}, false, ctx.Err()
	}
	var (
		state   clusterversion.ClusterUpgradeState
		present bool
	)
	err := s.withLock(func() error {
		var rerr error
		state, present, rerr = s.readLocked()
		return rerr
	})
	return state, present, err
}

// CompareAndSwap atomically persists next if the file's current generation
// matches expectedGeneration.
func (s *FileUpgradeStateStore) CompareAndSwap(
	ctx context.Context,
	expectedGeneration uint64,
	next clusterversion.ClusterUpgradeState,
) (bool, clusterversion.ClusterUpgradeState, error) {
	if ctx != nil && ctx.Err() != nil {
		return false, clusterversion.ClusterUpgradeState{}, ctx.Err()
	}
	if err := next.Valid(); err != nil {
		return false, clusterversion.ClusterUpgradeState{}, err
	}
	var (
		swapped  bool
		observed clusterversion.ClusterUpgradeState
	)
	err := s.withLock(func() error {
		current, exists, rerr := s.readLocked()
		if rerr != nil {
			return rerr
		}
		if expectedGeneration == 0 {
			if exists {
				observed = current
				return nil
			}
			if next.Generation != 1 {
				return fmt.Errorf("%w: initial generation must be 1", clusterversion.ErrInvalidVersion)
			}
			if werr := s.writeLocked(next); werr != nil {
				return werr
			}
			swapped = true
			observed = next.Clone()
			return nil
		}
		if !exists {
			return nil
		}
		if current.Generation != expectedGeneration {
			observed = current
			return nil
		}
		if next.Generation != expectedGeneration+1 {
			observed = current
			return fmt.Errorf("%w: expected next generation %d, got %d",
				clusterversion.ErrUpgradeConflict, expectedGeneration+1, next.Generation)
		}
		if next.ActiveVersion.Compare(current.ActiveVersion) < 0 {
			observed = current
			return fmt.Errorf("%w: store refuses active version downgrade %s -> %s",
				clusterversion.ErrVersionDowngrade, current.ActiveVersion, next.ActiveVersion)
		}
		if werr := s.writeLocked(next); werr != nil {
			return werr
		}
		swapped = true
		observed = next.Clone()
		return nil
	})
	return swapped, observed, err
}

// ReplicatedUpgradeStateStore adapts any linearizable
// controllerlease.ReplicatedCASBackend (for example the cluster control Raft
// group) into an UpgradeStateStore with SHA-256 payload integrity checks.
type ReplicatedUpgradeStateStore struct {
	backend controllerlease.ReplicatedCASBackend
	key     string
}

// NewReplicatedUpgradeStateStore creates an UpgradeStateStore backed by
// backend under key (defaulting to "cluster-upgrade/state").
func NewReplicatedUpgradeStateStore(backend controllerlease.ReplicatedCASBackend, key string) (*ReplicatedUpgradeStateStore, error) {
	if backend == nil {
		return nil, fmt.Errorf("%w: nil ReplicatedCASBackend", ErrInvalidConfig)
	}
	if strings.TrimSpace(key) == "" {
		key = defaultReplicatedUpgradeKey
	}
	return &ReplicatedUpgradeStateStore{backend: backend, key: key}, nil
}

// Read fetches and validates the replicated upgrade state record.
func (s *ReplicatedUpgradeStateStore) Read(ctx context.Context) (clusterversion.ClusterUpgradeState, bool, error) {
	if ctx != nil && ctx.Err() != nil {
		return clusterversion.ClusterUpgradeState{}, false, ctx.Err()
	}
	raw, found, err := s.backend.Get(ctx, s.key)
	if err != nil || !found {
		return clusterversion.ClusterUpgradeState{}, false, err
	}
	state, err := decodeCheckedUpgradeState(raw)
	if err != nil {
		return clusterversion.ClusterUpgradeState{}, false, err
	}
	return state, true, nil
}

// CompareAndSwap atomically updates the replicated upgrade state record.
func (s *ReplicatedUpgradeStateStore) CompareAndSwap(
	ctx context.Context,
	expectedGeneration uint64,
	next clusterversion.ClusterUpgradeState,
) (bool, clusterversion.ClusterUpgradeState, error) {
	if ctx != nil && ctx.Err() != nil {
		return false, clusterversion.ClusterUpgradeState{}, ctx.Err()
	}
	nextRaw, err := encodeCheckedUpgradeState(next)
	if err != nil {
		return false, clusterversion.ClusterUpgradeState{}, err
	}
	if expectedGeneration == 0 {
		if next.Generation != 1 {
			return false, clusterversion.ClusterUpgradeState{}, fmt.Errorf("%w: initial generation must be 1", clusterversion.ErrInvalidVersion)
		}
		swapped, currentRaw, found, cerr := s.backend.CompareAndSwap(ctx, s.key, nil, false, nextRaw)
		if cerr != nil {
			return false, clusterversion.ClusterUpgradeState{}, cerr
		}
		if swapped {
			return true, next.Clone(), nil
		}
		if !found {
			return false, clusterversion.ClusterUpgradeState{}, nil
		}
		obs, derr := decodeCheckedUpgradeState(currentRaw)
		if derr != nil {
			return false, clusterversion.ClusterUpgradeState{}, derr
		}
		return false, obs, nil
	}

	// Read current raw bytes so backend byte-CAS compares exact persisted payload.
	curRaw, found, err := s.backend.Get(ctx, s.key)
	if err != nil {
		return false, clusterversion.ClusterUpgradeState{}, err
	}
	if !found {
		return false, clusterversion.ClusterUpgradeState{}, nil
	}
	curState, err := decodeCheckedUpgradeState(curRaw)
	if err != nil {
		return false, clusterversion.ClusterUpgradeState{}, err
	}
	if curState.Generation != expectedGeneration {
		return false, curState, nil
	}
	if next.Generation != expectedGeneration+1 {
		return false, curState, fmt.Errorf("%w: expected next generation %d, got %d",
			clusterversion.ErrUpgradeConflict, expectedGeneration+1, next.Generation)
	}
	if next.ActiveVersion.Compare(curState.ActiveVersion) < 0 {
		return false, curState, fmt.Errorf("%w: store refuses active version downgrade %s -> %s",
			clusterversion.ErrVersionDowngrade, curState.ActiveVersion, next.ActiveVersion)
	}
	swapped, observedRaw, obsFound, err := s.backend.CompareAndSwap(ctx, s.key, curRaw, true, nextRaw)
	if err != nil {
		return false, clusterversion.ClusterUpgradeState{}, err
	}
	if swapped {
		return true, next.Clone(), nil
	}
	if !obsFound {
		return false, clusterversion.ClusterUpgradeState{}, nil
	}
	obsState, derr := decodeCheckedUpgradeState(observedRaw)
	if derr != nil {
		return false, clusterversion.ClusterUpgradeState{}, derr
	}
	return false, obsState, nil
}

// UpgradePeerProber retrieves a live NodeVersionReport from one peer endpoint.
type UpgradePeerProber interface {
	ProbePeer(ctx context.Context, endpoint string) (clusterversion.NodeVersionReport, error)
}

// UpgradeCoordinatorConfig configures one gatewayruntime UpgradeCoordinator.
type UpgradeCoordinatorConfig struct {
	NodeID           string
	Endpoint         string
	BuildID          string
	LocalVersion     clusterversion.NodeVersion
	LocalProfile     buildgate.Profile
	InitialActive    clusterversion.Version
	Store            UpgradeStateStore
	Prober           UpgradePeerProber
	TLSConfig        *tls.Config
	ProbeTimeout     time.Duration
	PeerEndpoints    []string
	TopologyProvider func(ctx context.Context) ([]clusterversion.RaftGroupTopology, error)
	IsDraining       func() bool
	Now              func() time.Time
}

// UpgradeStatusResponse is the canonical payload returned by
// GET /admin/v1/upgrade/status.
type UpgradeStatusResponse struct {
	LocalNode          clusterversion.NodeVersionReport    `json:"local_node"`
	State              clusterversion.ClusterUpgradeState  `json:"state"`
	EnabledFeatures    []string                            `json:"enabled_features"`
	PendingSteps       []clusterversion.RollingUpgradeStep `json:"pending_steps,omitempty"`
	Compatible         bool                                `json:"compatible"`
	NegotiatedMin      string                              `json:"negotiated_min,omitempty"`
	NegotiatedMax      string                              `json:"negotiated_max,omitempty"`
	CompatibilityError string                              `json:"compatibility_error,omitempty"`
}

// UpgradePlanRequest is the payload for POST /admin/v1/upgrade/plan.
type UpgradePlanRequest struct {
	TargetVersion string                             `json:"target_version"`
	Endpoints     []string                           `json:"endpoints,omitempty"`
	Groups        []clusterversion.RaftGroupTopology `json:"groups,omitempty"`
}

// UpgradePlanResponse is returned by POST /admin/v1/upgrade/plan.
type UpgradePlanResponse struct {
	State         clusterversion.ClusterUpgradeState `json:"state"`
	Plan          clusterversion.RollingUpgradePlan  `json:"plan"`
	Peers         []clusterversion.NodeVersionReport `json:"peers"`
	Compatible    bool                               `json:"compatible"`
	NegotiatedMin string                             `json:"negotiated_min,omitempty"`
	NegotiatedMax string                             `json:"negotiated_max,omitempty"`
}

// UpgradePrepareRequest is the payload for POST /admin/v1/upgrade/prepare.
type UpgradePrepareRequest struct {
	TargetVersion string                             `json:"target_version"`
	StartedBy     string                             `json:"started_by,omitempty"`
	Endpoints     []string                           `json:"endpoints,omitempty"`
	Groups        []clusterversion.RaftGroupTopology `json:"groups,omitempty"`
}

// UpgradeAdvanceRequest is the payload for POST /admin/v1/upgrade/advance.
type UpgradeAdvanceRequest struct {
	Phase     clusterversion.UpgradePhase `json:"phase,omitempty"`
	Endpoints []string                    `json:"endpoints,omitempty"`
}

// UpgradeFinalizeRequest is the payload for POST /admin/v1/upgrade/finalize.
type UpgradeFinalizeRequest struct {
	Endpoints []string `json:"endpoints,omitempty"`
}

// UpgradeAbortRequest is the payload for POST /admin/v1/upgrade/abort.
type UpgradeAbortRequest struct {
	Reason string `json:"reason,omitempty"`
}

// UpgradeMetricsSnapshot feeds Prometheus exposition of cluster version
// negotiation and per-state upgrade node counts.
type UpgradeMetricsSnapshot struct {
	ActiveVersion   string
	TargetVersion   string
	Phase           clusterversion.UpgradePhase
	Generation      uint64
	NodeStateCounts map[clusterversion.NodeUpgradeState]int
}

// UpgradeCoordinator orchestrates active cluster version negotiation, rolling
// upgrade planning, CAS state transitions, peer admission fencing, and live
// FeatureGate activation.
type UpgradeCoordinator struct {
	nodeID           string
	endpoint         string
	buildID          string
	localVersion     clusterversion.NodeVersion
	localProfile     buildgate.Profile
	store            UpgradeStateStore
	prober           UpgradePeerProber
	peerEndpoints    []string
	topologyProvider func(ctx context.Context) ([]clusterversion.RaftGroupTopology, error)
	isDraining       func() bool
	now              func() time.Time
	gate             *clusterversion.FeatureGate

	mu         sync.RWMutex
	localState clusterversion.NodeUpgradeState
	cached     clusterversion.ClusterUpgradeState
}

// NewUpgradeCoordinator initializes an UpgradeCoordinator backed by a durable
// CAS store. If persisted state already exists, the local binary's supported
// version window is validated against ActiveVersion (failing closed on
// downgrade or out-of-window startup) and the live FeatureGate is synchronized.
func NewUpgradeCoordinator(ctx context.Context, cfg UpgradeCoordinatorConfig) (*UpgradeCoordinator, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	nodeID := strings.TrimSpace(cfg.NodeID)
	if nodeID == "" {
		nodeID = "local"
	}
	localVer := cfg.LocalVersion
	if localVer == (clusterversion.NodeVersion{}) {
		localVer = clusterversion.LocalNodeVersion()
	}
	if !localVer.Valid() {
		return nil, fmt.Errorf("%w: invalid local version window", clusterversion.ErrInvalidVersion)
	}
	localProf := cfg.LocalProfile
	if localProf == (buildgate.Profile{}) {
		localProf = buildgate.CurrentProfile()
	}
	if !localProf.Valid() {
		return nil, buildgate.ErrInvalidProfile
	}
	store := cfg.Store
	if store == nil {
		store = NewMemoryUpgradeStateStore()
	}
	prober := cfg.Prober
	if prober == nil {
		timeout := cfg.ProbeTimeout
		if timeout <= 0 {
			timeout = defaultUpgradeProbeTimeout
		}
		prober = NewHTTPUpgradePeerProber(cfg.TLSConfig, timeout)
	}
	nowFn := cfg.Now
	if nowFn == nil {
		nowFn = func() time.Time { return time.Now().UTC() }
	}
	initActive := cfg.InitialActive
	if !initActive.Valid() {
		initActive = localVer.BinaryVersion
	}
	if initActive.Compare(localVer.MinSupported) < 0 || initActive.Compare(localVer.MaxSupported) > 0 {
		return nil, fmt.Errorf("%w: initial active %s outside local window [%s, %s]",
			clusterversion.ErrPeerOutOfWindow, initActive, localVer.MinSupported, localVer.MaxSupported)
	}

	state, found, err := store.Read(ctx)
	if err != nil {
		return nil, err
	}
	if !found {
		initial, ierr := clusterversion.InitialUpgradeState(initActive, nowFn())
		if ierr != nil {
			return nil, ierr
		}
		swapped, observed, serr := store.CompareAndSwap(ctx, 0, initial)
		if serr != nil {
			return nil, serr
		}
		if swapped {
			state = initial
		} else {
			state = observed
		}
	}

	// Enforce startup downgrade fencing & window admission against persisted ActiveVersion.
	localReport := buildNodeReport(nodeID, cfg.Endpoint, cfg.BuildID, localVer, localProf, state.ActiveVersion, clusterversion.NodeStateReady, nowFn())
	if err := clusterversion.ValidateJoiningPeer(state, localReport); err != nil {
		return nil, err
	}

	gate, err := clusterversion.NewFeatureGate(state.ActiveVersion)
	if err != nil {
		return nil, err
	}
	peers := make([]string, 0, len(cfg.PeerEndpoints))
	for _, ep := range cfg.PeerEndpoints {
		ep = strings.TrimSpace(ep)
		if ep != "" {
			peers = append(peers, ep)
		}
	}

	return &UpgradeCoordinator{
		nodeID:           nodeID,
		endpoint:         strings.TrimSpace(cfg.Endpoint),
		buildID:          strings.TrimSpace(cfg.BuildID),
		localVersion:     localVer,
		localProfile:     localProf,
		store:            store,
		prober:           prober,
		peerEndpoints:    peers,
		topologyProvider: cfg.TopologyProvider,
		isDraining:       cfg.IsDraining,
		now:              nowFn,
		gate:             gate,
		localState:       clusterversion.NodeStateReady,
		cached:           state.Clone(),
	}, nil
}

// FeatureGate returns the live atomic FeatureGate synchronized to ActiveVersion.
func (c *UpgradeCoordinator) FeatureGate() *clusterversion.FeatureGate {
	if c == nil {
		return nil
	}
	return c.gate
}

// ActiveVersion returns the current cluster ActiveVersion from the atomic gate.
func (c *UpgradeCoordinator) ActiveVersion() clusterversion.Version {
	if c == nil || c.gate == nil {
		return clusterversion.Version{}
	}
	return c.gate.ActiveVersion()
}

// SetLocalState updates the local node's advertised NodeUpgradeState (for
// example transitioning to NodeStateDraining during frontend drain).
func (c *UpgradeCoordinator) SetLocalState(st clusterversion.NodeUpgradeState) {
	if c == nil || !st.Valid() {
		return
	}
	c.mu.Lock()
	c.localState = st
	c.mu.Unlock()
}

// LocalReport returns this node's current NodeVersionReport.
func (c *UpgradeCoordinator) LocalReport() clusterversion.NodeVersionReport {
	c.mu.RLock()
	st := c.localState
	active := c.gate.ActiveVersion()
	c.mu.RUnlock()
	if c.isDraining != nil && c.isDraining() {
		st = clusterversion.NodeStateDraining
	}
	return buildNodeReport(c.nodeID, c.endpoint, c.buildID, c.localVersion, c.localProfile, active, st, c.now())
}

// Sync refreshes persisted state from the durable CAS store and monotonically
// advances the local FeatureGate if another coordinator finalized an upgrade.
func (c *UpgradeCoordinator) Sync(ctx context.Context) (clusterversion.ClusterUpgradeState, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	state, found, err := c.store.Read(ctx)
	if err != nil {
		return clusterversion.ClusterUpgradeState{}, err
	}
	if !found {
		c.mu.RLock()
		cp := c.cached.Clone()
		c.mu.RUnlock()
		return cp, nil
	}
	// Verify local binary still lies inside ActiveVersion window.
	if c.localVersion.MaxSupported.Compare(state.ActiveVersion) < 0 {
		return clusterversion.ClusterUpgradeState{}, fmt.Errorf(
			"%w: %w: local binary max %s is fenced below active %s",
			clusterversion.ErrPeerOutOfWindow, clusterversion.ErrVersionDowngrade,
			c.localVersion.MaxSupported, state.ActiveVersion,
		)
	}
	if err := c.gate.Advance(state.ActiveVersion); err != nil {
		return clusterversion.ClusterUpgradeState{}, err
	}
	c.mu.Lock()
	c.cached = state.Clone()
	c.mu.Unlock()
	return state.Clone(), nil
}

// Status returns the live status of this node and cluster upgrade workflow.
func (c *UpgradeCoordinator) Status(ctx context.Context) (UpgradeStatusResponse, error) {
	state, err := c.Sync(ctx)
	if err != nil {
		return UpgradeStatusResponse{}, err
	}
	local := c.LocalReport()
	// Merge local report into a non-mutated sorted slice copy of peer reports.
	peerSlice := make([]clusterversion.NodeVersionReport, 0, len(state.NodeVersions)+1)
	replacedLocal := false
	for i := range state.NodeVersions {
		rep := state.NodeVersions[i].Clone()
		if rep.NodeID == local.NodeID {
			rep = local
			replacedLocal = true
		}
		peerSlice = append(peerSlice, rep)
	}
	if !replacedLocal {
		peerSlice = append(peerSlice, local)
	}
	slices.SortFunc(peerSlice, func(a, b clusterversion.NodeVersionReport) int {
		return strings.Compare(a.NodeID, b.NodeID)
	})

	resp := UpgradeStatusResponse{
		LocalNode:       local,
		State:           state,
		EnabledFeatures: c.gate.EnabledFeatures(),
	}
	win, verr := clusterversion.ValidateMixedVersionCluster(state.ActiveVersion, peerSlice)
	if verr != nil {
		resp.Compatible = false
		resp.CompatibilityError = verr.Error()
	} else {
		resp.Compatible = true
		resp.NegotiatedMin = win.MinCommon.String()
		resp.NegotiatedMax = win.MaxCommon.String()
	}
	if state.Phase.Active() && state.TargetVersion != nil {
		var groups []clusterversion.RaftGroupTopology
		if c.topologyProvider != nil {
			if g, gerr := c.topologyProvider(ctx); gerr == nil {
				groups = g
			}
		}
		if plan, perr := clusterversion.BuildRollingUpgradePlan(clusterversion.RollingPlanInput{
			ActiveVersion: state.ActiveVersion,
			TargetVersion: *state.TargetVersion,
			Nodes:         peerSlice,
			Groups:        groups,
		}); perr == nil {
			resp.PendingSteps = plan.Steps
		}
	}
	return resp, nil
}

// Plan probes live peers over HTTP/TLS, validates mixed-version compatibility,
// and computes a safe one-node-at-a-time rolling upgrade plan without mutating
// CAS state.
func (c *UpgradeCoordinator) Plan(ctx context.Context, req UpgradePlanRequest) (UpgradePlanResponse, error) {
	state, err := c.Sync(ctx)
	if err != nil {
		return UpgradePlanResponse{}, err
	}
	target, err := clusterversion.ParseVersion(strings.TrimSpace(req.TargetVersion))
	if err != nil {
		return UpgradePlanResponse{}, err
	}
	peers := c.probeClusterPeers(ctx, req.Endpoints, state)
	groups := req.Groups
	if len(groups) == 0 && c.topologyProvider != nil {
		groups, err = c.topologyProvider(ctx)
		if err != nil {
			return UpgradePlanResponse{}, fmt.Errorf("read upgrade topology: %w", err)
		}
	}
	win, err := clusterversion.ValidateMixedVersionCluster(state.ActiveVersion, peers)
	if err != nil {
		return UpgradePlanResponse{}, err
	}
	plan, err := clusterversion.BuildRollingUpgradePlan(clusterversion.RollingPlanInput{
		ActiveVersion: state.ActiveVersion,
		TargetVersion: target,
		Nodes:         peers,
		Groups:        groups,
	})
	if err != nil {
		return UpgradePlanResponse{}, err
	}
	return UpgradePlanResponse{
		State:         state,
		Plan:          plan,
		Peers:         peers,
		Compatible:    true,
		NegotiatedMin: win.MinCommon.String(),
		NegotiatedMax: win.MaxCommon.String(),
	}, nil
}

// Prepare locks TargetVersion in CAS (PhasePreparing) after verifying quorum
// health and confirming every live peer supports ActiveVersion.
func (c *UpgradeCoordinator) Prepare(ctx context.Context, req UpgradePrepareRequest) (clusterversion.ClusterUpgradeState, error) {
	state, err := c.Sync(ctx)
	if err != nil {
		return clusterversion.ClusterUpgradeState{}, err
	}
	target, err := clusterversion.ParseVersion(strings.TrimSpace(req.TargetVersion))
	if err != nil {
		return clusterversion.ClusterUpgradeState{}, err
	}
	peers := c.probeClusterPeers(ctx, req.Endpoints, state)
	groups := req.Groups
	if len(groups) == 0 && c.topologyProvider != nil {
		groups, err = c.topologyProvider(ctx)
		if err != nil {
			return clusterversion.ClusterUpgradeState{}, fmt.Errorf("read upgrade topology: %w", err)
		}
	}
	// When running multi-node or with explicit Raft group topology, verify a
	// quorum-preserving drain plan exists before locking the upgrade in CAS.
	if len(peers) > 1 || len(groups) > 0 {
		if _, err := clusterversion.BuildRollingUpgradePlan(clusterversion.RollingPlanInput{
			ActiveVersion: state.ActiveVersion,
			TargetVersion: target,
			Nodes:         peers,
			Groups:        groups,
		}); err != nil {
			return clusterversion.ClusterUpgradeState{}, err
		}
	}
	startedBy := strings.TrimSpace(req.StartedBy)
	if startedBy == "" {
		startedBy = c.nodeID
	}
	next, err := state.Prepare(target, startedBy, peers, c.now())
	if err != nil {
		return clusterversion.ClusterUpgradeState{}, err
	}
	return c.commitCAS(ctx, state.Generation, next)
}

// Advance probes live peers and advances an in-progress upgrade state machine:
//   - preparing -> rolling (or directly to verifying if requested & all nodes upgraded)
//   - rolling -> verifying when all nodes support TargetVersion (otherwise refreshes rolling node reports)
//   - verifying -> refreshes verified peer reports
func (c *UpgradeCoordinator) Advance(ctx context.Context, req UpgradeAdvanceRequest) (clusterversion.ClusterUpgradeState, error) {
	state, err := c.Sync(ctx)
	if err != nil {
		return clusterversion.ClusterUpgradeState{}, err
	}
	if !state.Phase.Active() || state.TargetVersion == nil {
		return clusterversion.ClusterUpgradeState{}, fmt.Errorf("%w: no active upgrade to advance from phase %q",
			clusterversion.ErrInvalidTransition, state.Phase)
	}
	peers := c.probeClusterPeers(ctx, req.Endpoints, state)

	var next clusterversion.ClusterUpgradeState
	switch req.Phase {
	case "":
		// Auto-advance: preparing -> rolling; rolling -> verifying if all nodes support target, else refresh rolling.
		if state.Phase == clusterversion.PhasePreparing {
			next, err = state.BeginRolling(peers, c.now())
		} else {
			if verified, verr := state.MarkVerifying(peers, c.now()); verr == nil {
				next = verified
			} else if state.Phase == clusterversion.PhaseRolling {
				next, err = state.BeginRolling(peers, c.now())
			} else {
				err = verr
			}
		}
	case clusterversion.PhaseRolling:
		next, err = state.BeginRolling(peers, c.now())
	case clusterversion.PhaseVerifying:
		next, err = state.MarkVerifying(peers, c.now())
	default:
		return clusterversion.ClusterUpgradeState{}, fmt.Errorf("%w: unsupported advance target phase %q",
			clusterversion.ErrInvalidTransition, req.Phase)
	}
	if err != nil {
		return clusterversion.ClusterUpgradeState{}, err
	}
	return c.commitCAS(ctx, state.Generation, next)
}

// Finalize verifies that ALL live peers are healthy and support TargetVersion,
// atomically bumps ActiveVersion via CAS, and enables N+1 FeatureGate capabilities.
func (c *UpgradeCoordinator) Finalize(ctx context.Context, req UpgradeFinalizeRequest) (clusterversion.ClusterUpgradeState, error) {
	state, err := c.Sync(ctx)
	if err != nil {
		return clusterversion.ClusterUpgradeState{}, err
	}
	peers := c.probeClusterPeers(ctx, req.Endpoints, state)
	next, err := state.Finalize(peers, c.now())
	if err != nil {
		return clusterversion.ClusterUpgradeState{}, err
	}
	committed, err := c.commitCAS(ctx, state.Generation, next)
	if err != nil {
		return clusterversion.ClusterUpgradeState{}, err
	}
	if err := c.gate.Advance(committed.ActiveVersion); err != nil {
		return committed, err
	}
	return committed, nil
}

// Abort cleanly aborts a pre-finalize upgrade back to PhaseIdle via CAS.
func (c *UpgradeCoordinator) Abort(ctx context.Context, req UpgradeAbortRequest) (clusterversion.ClusterUpgradeState, error) {
	state, err := c.Sync(ctx)
	if err != nil {
		return clusterversion.ClusterUpgradeState{}, err
	}
	next, err := state.Abort(strings.TrimSpace(req.Reason), c.now())
	if err != nil {
		return clusterversion.ClusterUpgradeState{}, err
	}
	return c.commitCAS(ctx, state.Generation, next)
}

// AdmitPeer validates whether a joining or reconnecting peer is admitted under
// the cluster's latest CAS-committed ActiveVersion and upgrade phase.
func (c *UpgradeCoordinator) AdmitPeer(ctx context.Context, peer clusterversion.NodeVersionReport) error {
	state, err := c.Sync(ctx)
	if err != nil {
		return err
	}
	return clusterversion.ValidateJoiningPeer(state, peer)
}

// MetricsSnapshot returns current active version, target version, phase, and
// per-state node counts for Prometheus scraping.
func (c *UpgradeCoordinator) MetricsSnapshot(ctx context.Context) UpgradeMetricsSnapshot {
	state, err := c.Sync(ctx)
	if err != nil {
		c.mu.RLock()
		state = c.cached.Clone()
		c.mu.RUnlock()
	}
	counts := map[clusterversion.NodeUpgradeState]int{
		clusterversion.NodeStateReady:        0,
		clusterversion.NodeStateDraining:     0,
		clusterversion.NodeStateUpgraded:     0,
		clusterversion.NodeStateUnreachable:  0,
		clusterversion.NodeStateIncompatible: 0,
	}
	if len(state.NodeVersions) == 0 {
		local := c.LocalReport()
		counts[local.State]++
	} else {
		for _, rep := range state.NodeVersions {
			counts[rep.State]++
		}
	}
	targetStr := ""
	if state.TargetVersion != nil && state.TargetVersion.Valid() {
		targetStr = state.TargetVersion.String()
	}
	return UpgradeMetricsSnapshot{
		ActiveVersion:   state.ActiveVersion.String(),
		TargetVersion:   targetStr,
		Phase:           state.Phase,
		Generation:      state.Generation,
		NodeStateCounts: counts,
	}
}

func (c *UpgradeCoordinator) commitCAS(
	ctx context.Context,
	expectedGen uint64,
	next clusterversion.ClusterUpgradeState,
) (clusterversion.ClusterUpgradeState, error) {
	swapped, observed, err := c.store.CompareAndSwap(ctx, expectedGen, next)
	if err != nil {
		return clusterversion.ClusterUpgradeState{}, err
	}
	if !swapped {
		return clusterversion.ClusterUpgradeState{}, fmt.Errorf(
			"%w: expected generation %d, observed %d",
			clusterversion.ErrUpgradeConflict, expectedGen, observed.Generation,
		)
	}
	c.mu.Lock()
	c.cached = observed.Clone()
	c.mu.Unlock()
	return observed, nil
}

func (c *UpgradeCoordinator) probeClusterPeers(
	ctx context.Context,
	overrideEndpoints []string,
	state clusterversion.ClusterUpgradeState,
) []clusterversion.NodeVersionReport {
	endpoints := overrideEndpoints
	if len(endpoints) == 0 {
		endpoints = c.peerEndpoints
	}

	// Index known endpoint -> nodeID index from persisted state so unreachable
	// peers keep their canonical node ID when possible.
	var knownByEndpoint bytemap.Table[uint32]
	knownByEndpoint.Reserve(len(state.NodeVersions))
	for i := range state.NodeVersions {
		if ep := normalizeEndpointKey(state.NodeVersions[i].Endpoint); ep != "" {
			knownByEndpoint.PutString(ep, uint32(i))
		}
	}

	local := c.LocalReport()
	result := make([]clusterversion.NodeVersionReport, 0, len(endpoints)+1)
	var resultIdx bytemap.Table[uint32]
	resultIdx.Reserve(len(endpoints) + 1)
	resultIdx.PutString(local.NodeID, 0)
	result = append(result, local)
	localEP := normalizeEndpointKey(c.endpoint)

	var seenEP bytemap.Set
	seenEP.Reserve(len(endpoints))
	for _, rawEP := range endpoints {
		rawEP = strings.TrimSpace(rawEP)
		if rawEP == "" {
			continue
		}
		normEP := normalizeEndpointKey(rawEP)
		if !seenEP.AddString(normEP) {
			continue
		}
		if localEP != "" && normEP == localEP {
			continue
		}
		rep, err := c.prober.ProbePeer(ctx, rawEP)
		if err != nil {
			id := rawEP
			if ki, ok := knownByEndpoint.GetString(normEP); ok {
				id = state.NodeVersions[ki].NodeID
			}
			rep = clusterversion.NodeVersionReport{
				NodeID:     id,
				Endpoint:   rawEP,
				State:      clusterversion.NodeStateUnreachable,
				LastSeenAt: c.now(),
			}
			if idx, ok := resultIdx.GetString(id); ok {
				result[idx] = rep
			} else {
				resultIdx.PutString(id, uint32(len(result)))
				result = append(result, rep)
			}
			continue
		}
		if rep.NodeID == "" {
			rep.NodeID = rawEP
		}
		if rep.Endpoint == "" {
			rep.Endpoint = rawEP
		}
		if rep.LastSeenAt.IsZero() {
			rep.LastSeenAt = c.now()
		}
		if !rep.State.Valid() {
			rep.State = clusterversion.NodeStateReady
		}
		if rep.NodeID == local.NodeID {
			result[0] = local
			continue
		}
		if idx, ok := resultIdx.GetString(rep.NodeID); ok {
			result[idx] = rep
		} else {
			resultIdx.PutString(rep.NodeID, uint32(len(result)))
			result = append(result, rep)
		}
	}
	slices.SortFunc(result, func(a, b clusterversion.NodeVersionReport) int {
		return strings.Compare(a.NodeID, b.NodeID)
	})
	return result
}

func normalizeEndpointKey(ep string) string {
	ep = strings.TrimSpace(ep)
	ep = strings.TrimRight(ep, "/")
	return ep
}

func buildNodeReport(
	nodeID, endpoint, buildID string,
	ver clusterversion.NodeVersion,
	prof buildgate.Profile,
	active clusterversion.Version,
	state clusterversion.NodeUpgradeState,
	now time.Time,
) clusterversion.NodeVersionReport {
	return clusterversion.NodeVersionReport{
		NodeID:            nodeID,
		Endpoint:          endpoint,
		MinVersion:        ver.MinSupported,
		MaxVersion:        ver.MaxSupported,
		BinaryVersion:     ver.BinaryVersion,
		BuildID:           buildID,
		WireGrammarDigest: prof.WireGrammar.Hex(),
		DiskGrammarDigest: prof.DiskGrammar.Hex(),
		Capabilities:      clusterversion.EnabledFeatureNames(active),
		State:             state,
		LastSeenAt:        now.UTC(),
	}
}
