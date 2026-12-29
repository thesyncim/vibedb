package gatewayruntime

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
	UpgradeStatusPath   = "/admin/v1/upgrade/status"
	UpgradePlanPath     = "/admin/v1/upgrade/plan"
	UpgradePreparePath  = "/admin/v1/upgrade/prepare"
	UpgradeAdvancePath  = "/admin/v1/upgrade/advance"
	UpgradeFinalizePath = "/admin/v1/upgrade/finalize"
	UpgradeAbortPath    = "/admin/v1/upgrade/abort"

	maxUpgradeAdminBodyBytes = 1 << 20
)

type upgradeErrorResponse struct {
	Error string `json:"error"`
	Code  string `json:"code"`
}

// RegisterUpgradeAdminHandlers mounts the rolling-upgrade admin HTTP endpoints
// on mux:
//   - GET/HEAD /admin/v1/upgrade/status
//   - POST     /admin/v1/upgrade/plan
//   - POST     /admin/v1/upgrade/prepare
//   - POST     /admin/v1/upgrade/advance
//   - POST     /admin/v1/upgrade/finalize
//   - POST     /admin/v1/upgrade/abort
func RegisterUpgradeAdminHandlers(mux *http.ServeMux, coord *UpgradeCoordinator) {
	if mux == nil || coord == nil {
		return
	}
	mux.HandleFunc(UpgradeStatusPath, func(w http.ResponseWriter, r *http.Request) {
		if !allowObservabilityMethod(w, r) {
			return
		}
		resp, err := coord.Status(r.Context())
		if err != nil {
			writeUpgradeError(w, err)
			return
		}
		writeUpgradeJSON(w, http.StatusOK, r.Method == http.MethodHead, resp)
	})
	handleUpgradePost(mux, UpgradePlanPath, coord.Plan)
	handleUpgradePost(mux, UpgradePreparePath, coord.Prepare)
	handleUpgradePost(mux, UpgradeAdvancePath, coord.Advance)
	handleUpgradePost(mux, UpgradeFinalizePath, coord.Finalize)
	handleUpgradePost(mux, UpgradeAbortPath, coord.Abort)
}

func handleUpgradePost[Req, Resp any](mux *http.ServeMux, path string, fn func(context.Context, Req) (Resp, error)) {
	mux.HandleFunc(path, func(w http.ResponseWriter, r *http.Request) {
		if !allowHTTPMethod(w, r, http.MethodPost) {
			return
		}
		var req Req
		if err := decodeUpgradeJSONBody(r.Body, &req); err != nil {
			writeUpgradeJSON(w, http.StatusBadRequest, false, upgradeErrorResponse{
				Error: err.Error(), Code: "invalid_request",
			})
			return
		}
		resp, err := fn(r.Context(), req)
		if err != nil {
			writeUpgradeError(w, err)
			return
		}
		writeUpgradeJSON(w, http.StatusOK, false, resp)
	})
}

func allowHTTPMethod(w http.ResponseWriter, r *http.Request, allow string) bool {
	if r.Method == allow {
		return true
	}
	w.Header().Set("Allow", allow)
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(http.StatusMethodNotAllowed)
	return false
}

func decodeUpgradeJSONBody(body io.Reader, dst any) error {
	if body == nil {
		return nil
	}
	raw, err := io.ReadAll(io.LimitReader(body, maxUpgradeAdminBodyBytes+1))
	if err != nil {
		return fmt.Errorf("read request body: %w", err)
	}
	if len(raw) > maxUpgradeAdminBodyBytes {
		return fmt.Errorf("request body exceeds %d bytes", maxUpgradeAdminBodyBytes)
	}
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return nil
	}
	dec := json.NewDecoder(bytes.NewReader(trimmed))
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		return fmt.Errorf("invalid JSON payload: %w", err)
	}
	if err := dec.Decode(&struct{}{}); err != io.EOF {
		return fmt.Errorf("unexpected trailing data in JSON payload")
	}
	return nil
}

func writeJSONResponse(w http.ResponseWriter, status int, headOnly bool, payload any, errBody []byte) {
	raw, err := json.Marshal(payload)
	if err != nil {
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		w.Header().Set("Cache-Control", "no-store")
		w.WriteHeader(http.StatusInternalServerError)
		if !headOnly && len(errBody) != 0 {
			_, _ = w.Write(errBody)
		}
		return
	}
	raw = append(raw, '\n')
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	if !headOnly {
		_, _ = w.Write(raw)
	}
}

func writeUpgradeJSON(w http.ResponseWriter, status int, headOnly bool, payload any) {
	writeJSONResponse(w, status, headOnly, payload, []byte("{\"error\":\"internal encode error\",\"code\":\"internal_error\"}\n"))
}

func writeUpgradeError(w http.ResponseWriter, err error) {
	status, code := classifyUpgradeError(err)
	writeUpgradeJSON(w, status, false, upgradeErrorResponse{
		Error: err.Error(),
		Code:  code,
	})
}

func classifyUpgradeError(err error) (int, string) {
	switch {
	case errors.Is(err, clusterversion.ErrInvalidVersion):
		return http.StatusBadRequest, "invalid_version"
	case errors.Is(err, clusterversion.ErrUpgradeConflict):
		return http.StatusConflict, "cas_conflict"
	case errors.Is(err, clusterversion.ErrInvalidTransition):
		return http.StatusConflict, "invalid_transition"
	case errors.Is(err, clusterversion.ErrVersionDowngrade):
		return http.StatusPreconditionFailed, "version_downgrade"
	case errors.Is(err, clusterversion.ErrVersionSkip):
		return http.StatusPreconditionFailed, "version_skip"
	case errors.Is(err, clusterversion.ErrPeerOutOfWindow):
		return http.StatusPreconditionFailed, "peer_out_of_window"
	case errors.Is(err, clusterversion.ErrTargetNotSupportedByAllNodes):
		return http.StatusPreconditionFailed, "target_not_supported_by_all_nodes"
	case errors.Is(err, clusterversion.ErrQuorumDegraded):
		return http.StatusPreconditionFailed, "quorum_degraded"
	case errors.Is(err, clusterversion.ErrIncompatibleClusterVersion):
		return http.StatusPreconditionFailed, "incompatible_cluster_version"
	default:
		return http.StatusInternalServerError, "internal_error"
	}
}

func newUpgradeHTTPClient(tlsConfig *tls.Config, timeout, defaultTimeout time.Duration) *http.Client {
	if timeout <= 0 {
		timeout = defaultTimeout
	}
	transport := http.DefaultTransport.(*http.Transport).Clone()
	if tlsConfig != nil {
		transport.TLSClientConfig = tlsConfig.Clone()
	}
	return &http.Client{Timeout: timeout, Transport: transport}
}

// HTTPUpgradePeerProber probes peers via GET /admin/v1/upgrade/status over
// HTTP or HTTPS.
type HTTPUpgradePeerProber struct {
	client     *http.Client
	defaultTLS bool
}

// NewHTTPUpgradePeerProber creates a peer prober using optional TLS settings
// and a bounded request timeout.
func NewHTTPUpgradePeerProber(tlsConfig *tls.Config, timeout time.Duration) *HTTPUpgradePeerProber {
	return &HTTPUpgradePeerProber{
		client:     newUpgradeHTTPClient(tlsConfig, timeout, defaultUpgradeProbeTimeout),
		defaultTLS: tlsConfig != nil,
	}
}

// ProbePeer retrieves the remote peer's NodeVersionReport via its admin HTTP
// status endpoint.
func (p *HTTPUpgradePeerProber) ProbePeer(ctx context.Context, endpoint string) (clusterversion.NodeVersionReport, error) {
	var status UpgradeStatusResponse
	if err := doUpgradeJSON(ctx, p.client, p.defaultTLS, http.MethodGet, endpoint, UpgradeStatusPath, nil, &status); err != nil {
		return clusterversion.NodeVersionReport{}, err
	}
	rep := status.LocalNode
	if rep.Endpoint == "" {
		rep.Endpoint = endpoint
	}
	return rep, nil
}

// UpgradeAdminClient is a typed HTTP/TLS client for the /admin/v1/upgrade/*
// control endpoints used by CLI workflows and integration tests.
type UpgradeAdminClient struct {
	client     *http.Client
	defaultTLS bool
}

// NewUpgradeAdminClient constructs a new UpgradeAdminClient.
func NewUpgradeAdminClient(tlsConfig *tls.Config, timeout time.Duration) *UpgradeAdminClient {
	return &UpgradeAdminClient{
		client:     newUpgradeHTTPClient(tlsConfig, timeout, 10*time.Second),
		defaultTLS: tlsConfig != nil,
	}
}

// Status calls GET /admin/v1/upgrade/status on endpoint.
func (c *UpgradeAdminClient) Status(ctx context.Context, endpoint string) (UpgradeStatusResponse, error) {
	var out UpgradeStatusResponse
	return out, doUpgradeJSON(ctx, c.client, c.defaultTLS, http.MethodGet, endpoint, UpgradeStatusPath, nil, &out)
}

// Plan calls POST /admin/v1/upgrade/plan on endpoint.
func (c *UpgradeAdminClient) Plan(ctx context.Context, endpoint string, req UpgradePlanRequest) (UpgradePlanResponse, error) {
	var out UpgradePlanResponse
	return out, doUpgradeJSON(ctx, c.client, c.defaultTLS, http.MethodPost, endpoint, UpgradePlanPath, req, &out)
}

// Prepare calls POST /admin/v1/upgrade/prepare on endpoint.
func (c *UpgradeAdminClient) Prepare(ctx context.Context, endpoint string, req UpgradePrepareRequest) (clusterversion.ClusterUpgradeState, error) {
	var out clusterversion.ClusterUpgradeState
	return out, doUpgradeJSON(ctx, c.client, c.defaultTLS, http.MethodPost, endpoint, UpgradePreparePath, req, &out)
}

// Advance calls POST /admin/v1/upgrade/advance on endpoint.
func (c *UpgradeAdminClient) Advance(ctx context.Context, endpoint string, req UpgradeAdvanceRequest) (clusterversion.ClusterUpgradeState, error) {
	var out clusterversion.ClusterUpgradeState
	return out, doUpgradeJSON(ctx, c.client, c.defaultTLS, http.MethodPost, endpoint, UpgradeAdvancePath, req, &out)
}

// Finalize calls POST /admin/v1/upgrade/finalize on endpoint.
func (c *UpgradeAdminClient) Finalize(ctx context.Context, endpoint string, req UpgradeFinalizeRequest) (clusterversion.ClusterUpgradeState, error) {
	var out clusterversion.ClusterUpgradeState
	return out, doUpgradeJSON(ctx, c.client, c.defaultTLS, http.MethodPost, endpoint, UpgradeFinalizePath, req, &out)
}

// Abort calls POST /admin/v1/upgrade/abort on endpoint.
func (c *UpgradeAdminClient) Abort(ctx context.Context, endpoint string, req UpgradeAbortRequest) (clusterversion.ClusterUpgradeState, error) {
	var out clusterversion.ClusterUpgradeState
	return out, doUpgradeJSON(ctx, c.client, c.defaultTLS, http.MethodPost, endpoint, UpgradeAbortPath, req, &out)
}

func doUpgradeJSON(
	ctx context.Context,
	client *http.Client,
	defaultTLS bool,
	method, endpoint, path string,
	reqBody any,
	respDst any,
) error {
	urlStr := normalizeUpgradeURL(endpoint, defaultTLS) + path
	var bodyReader io.Reader
	if reqBody != nil {
		raw, err := json.Marshal(reqBody)
		if err != nil {
			return err
		}
		bodyReader = bytes.NewReader(raw)
	}
	req, err := http.NewRequestWithContext(ctx, method, urlStr, bodyReader)
	if err != nil {
		return err
	}
	if reqBody != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxUpgradeAdminBodyBytes+1))
	if err != nil {
		return err
	}
	if resp.StatusCode != http.StatusOK {
		var errResp upgradeErrorResponse
		if json.Unmarshal(raw, &errResp) == nil && errResp.Error != "" {
			return fmt.Errorf("%s (%s): HTTP %d", errResp.Error, errResp.Code, resp.StatusCode)
		}
		return fmt.Errorf("HTTP %d from %s: %s", resp.StatusCode, urlStr, strings.TrimSpace(string(raw)))
	}
	if respDst != nil {
		if err := json.Unmarshal(raw, respDst); err != nil {
			return fmt.Errorf("decode response from %s: %w", urlStr, err)
		}
	}
	return nil
}

func normalizeUpgradeURL(endpoint string, defaultTLS bool) string {
	ep := strings.TrimSpace(endpoint)
	ep = strings.TrimRight(ep, "/")
	if strings.HasPrefix(ep, "http://") || strings.HasPrefix(ep, "https://") {
		return ep
	}
	if defaultTLS {
		return "https://" + ep
	}
	return "http://" + ep
}
