package main

import (
	"bufio"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/thesyncim/vibedb/internal/clusterversion"
	"github.com/thesyncim/vibedb/internal/statstatements"
)

// DoctorStatus represents the severity of a single diagnostic finding or overall report.
type DoctorStatus string

const (
	DoctorOK   DoctorStatus = "OK"
	DoctorWARN DoctorStatus = "WARN"
	DoctorCRIT DoctorStatus = "CRIT"
)

// DoctorFinding is one structured health check outcome emitted by vibedb cluster doctor.
type DoctorFinding struct {
	Status      DoctorStatus `json:"status"`
	Check       string       `json:"check"`
	Target      string       `json:"target"`
	Summary     string       `json:"summary"`
	Detail      string       `json:"detail,omitempty"`
	Remediation string       `json:"remediation,omitempty"`
}

// DoctorCounts summarizes finding totals by severity.
type DoctorCounts struct {
	OK   int `json:"ok"`
	Warn int `json:"warn"`
	Crit int `json:"crit"`
}

// DoctorReport is the complete machine-readable output of vibedb cluster doctor.
type DoctorReport struct {
	Timestamp time.Time       `json:"timestamp"`
	Overall   DoctorStatus    `json:"overall"`
	ExitCode  int             `json:"exit_code"`
	Targets   []string        `json:"targets"`
	Counts    DoctorCounts    `json:"counts"`
	Findings  []DoctorFinding `json:"findings"`
}

type doctorTargetRole uint8

const (
	roleGateway doctorTargetRole = 1 << iota
	roleShard
)

type doctorTarget struct {
	URL  string
	Role doctorTargetRole
}

type doctorOptions struct {
	gateways           string
	shards             string
	endpoints          string
	clusterRoot        string
	caCert             string
	roots              string
	clientCert         string
	clientKey          string
	serverName         string
	insecureSkipVerify bool
	timeout            time.Duration
	asJSON             bool

	tlsWarnDays    int
	tlsCritDays    int
	slowTxWarn     time.Duration
	slowTxCrit     time.Duration
	errorRateWarn  float64
	errorRateCrit  float64
	memWarnPct     float64
	memCritPct     float64
	walLagWarn     time.Duration
	walLagCrit     time.Duration
	backupMaxAge   time.Duration
	leaderSkewWarn float64

	now func() time.Time
}

func runClusterDoctor(args []string) int {
	return runClusterDoctorTo(args, os.Stdout, os.Stderr)
}

func runClusterDoctorTo(args []string, stdout, stderr io.Writer) int {
	opts := doctorOptions{
		timeout:        5 * time.Second,
		tlsWarnDays:    30,
		tlsCritDays:    7,
		slowTxWarn:     5 * time.Second,
		slowTxCrit:     30 * time.Second,
		errorRateWarn:  0.05,
		errorRateCrit:  0.20,
		memWarnPct:     80,
		memCritPct:     92,
		walLagWarn:     60 * time.Second,
		walLagCrit:     300 * time.Second,
		backupMaxAge:   24 * time.Hour,
		leaderSkewWarn: 1.5,
		now:            time.Now,
	}

	fs := flag.NewFlagSet("cluster doctor", flag.ContinueOnError)
	fs.StringVar(&opts.gateways, "gateways", "", "comma-separated gateway HTTP/HTTPS observability endpoints")
	fs.StringVar(&opts.shards, "shards", "", "comma-separated shard/node HTTP/HTTPS observability endpoints")
	fs.StringVar(&opts.endpoints, "endpoints", "", "comma-separated combined gateway+shard observability endpoints")
	fs.StringVar(&opts.clusterRoot, "cluster-root", "", "optional cluster root directory (loads cluster.vibejson TLS defaults and endpoints if present)")
	fs.StringVar(&opts.caCert, "ca-cert", "", "PEM CA certificate bundle for verifying HTTPS endpoints")
	fs.StringVar(&opts.roots, "roots", "", "alias for --ca-cert matching vibedb PKI commands")
	fs.StringVar(&opts.clientCert, "cert", "", "PEM client certificate for mTLS")
	fs.StringVar(&opts.clientKey, "key", "", "PEM client private key for mTLS")
	fs.StringVar(&opts.serverName, "server-name", "", "optional TLS SNI server name override")
	fs.BoolVar(&opts.insecureSkipVerify, "insecure-skip-verify", false, "skip TLS certificate chain verification while still inspecting certificate expiry")
	fs.DurationVar(&opts.timeout, "timeout", opts.timeout, "per-endpoint HTTP probe timeout")
	fs.BoolVar(&opts.asJSON, "json", false, "emit machine-readable JSON diagnostic report")

	fs.IntVar(&opts.tlsWarnDays, "tls-warn-days", opts.tlsWarnDays, "days before TLS certificate expiry to emit WARN")
	fs.IntVar(&opts.tlsCritDays, "tls-crit-days", opts.tlsCritDays, "days before TLS certificate expiry to emit CRIT")
	fs.DurationVar(&opts.slowTxWarn, "slow-tx-warn", opts.slowTxWarn, "transaction/query age threshold for WARN")
	fs.DurationVar(&opts.slowTxCrit, "slow-tx-crit", opts.slowTxCrit, "transaction/query age threshold for CRIT")
	fs.Float64Var(&opts.errorRateWarn, "error-rate-warn", opts.errorRateWarn, "statement error ratio (0..1) for WARN")
	fs.Float64Var(&opts.errorRateCrit, "error-rate-crit", opts.errorRateCrit, "statement error ratio (0..1) for CRIT")
	fs.Float64Var(&opts.memWarnPct, "mem-warn-pct", opts.memWarnPct, "memory/page-cache utilization percent for WARN")
	fs.Float64Var(&opts.memCritPct, "mem-crit-pct", opts.memCritPct, "memory/page-cache utilization percent for CRIT")
	fs.DurationVar(&opts.walLagWarn, "wal-lag-warn", opts.walLagWarn, "WAL/PITR archive lag threshold for WARN")
	fs.DurationVar(&opts.walLagCrit, "wal-lag-crit", opts.walLagCrit, "WAL/PITR archive lag threshold for CRIT")
	fs.DurationVar(&opts.backupMaxAge, "backup-max-age", opts.backupMaxAge, "maximum age of last successful backup before WARN")
	fs.Float64Var(&opts.leaderSkewWarn, "leader-skew-warn", opts.leaderSkewWarn, "leader count ratio over cluster average before WARN")

	if !parseCommandFlags(stderr, fs, "cluster doctor", args) {
		return 2
	}
	if opts.timeout <= 0 {
		return usageError(stderr, "cluster doctor", "--timeout must be positive")
	}
	if opts.caCert == "" && opts.roots != "" {
		opts.caCert = opts.roots
	}

	targets, err := resolveDoctorTargets(&opts)
	if err != nil {
		return usageError(stderr, "cluster doctor", "%v", err)
	}
	if len(targets) == 0 {
		return usageError(stderr, "cluster doctor", "at least one target must be specified via --gateways, --shards, --endpoints, or --cluster-root")
	}

	tlsCfg, err := buildDoctorTLSConfig(opts)
	if err != nil {
		return usageError(stderr, "cluster doctor", "TLS config: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), opts.timeout*4)
	defer cancel()

	report := runDoctorDiagnostics(ctx, targets, tlsCfg, opts)
	if opts.asJSON {
		enc := json.NewEncoder(stdout)
		enc.SetIndent("", "  ")
		_ = enc.Encode(report)
	} else {
		writeDoctorReportText(stdout, report)
	}
	return report.ExitCode
}

func clusterDoctorUsage(w io.Writer) {
	fmt.Fprintln(w, "usage: vibedb cluster doctor [--gateways <url,...>] [--shards <url,...>] [--endpoints <url,...>] [--cluster-root <dir>] [--ca-cert <pem>] [--cert <pem> --key <pem>] [--insecure-skip-verify] [--timeout 5s] [--json]")
}

type doctorClusterRootEndpoints struct {
	Gateways  []string `json:"gateways,omitempty"`
	Shards    []string `json:"shards,omitempty"`
	Endpoints []string `json:"endpoints,omitempty"`
	Metrics   []string `json:"metrics_http_listens,omitempty"`
}

// doctorEndpointsName is the file in a cluster root that lists the
// observability endpoints cluster doctor --cluster-root probes.
const doctorEndpointsName = "doctor-endpoints.json"

// publishDevDoctorEndpoints records the metrics endpoints a development
// cluster serves this run in its root, so cluster doctor --cluster-root
// finds them. Without metrics endpoints it removes a record left by an
// earlier run, which named endpoints that are no longer served.
func publishDevDoctorEndpoints(root string, metrics []string) error {
	path := filepath.Join(root, doctorEndpointsName)
	if len(metrics) == 0 {
		if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
		return nil
	}
	var record doctorClusterRootEndpoints
	for _, address := range metrics {
		record.Metrics = append(record.Metrics, "http://"+address)
	}
	raw, err := json.MarshalIndent(record, "", "  ")
	if err != nil {
		return err
	}
	return replaceDevFile(path, append(raw, '\n'))
}

func resolveDoctorTargets(opts *doctorOptions) ([]doctorTarget, error) {
	hasTLS := opts.caCert != "" || opts.clientCert != "" || opts.clientKey != ""
	defaultScheme := "http"
	if hasTLS {
		defaultScheme = "https"
	}

	order := make([]string, 0)
	roles := make(map[string]doctorTargetRole)
	add := func(raw string, role doctorTargetRole) error {
		u, err := normalizeEndpointURL(raw, defaultScheme)
		if err != nil {
			return err
		}
		if _, exists := roles[u]; !exists {
			order = append(order, u)
		}
		roles[u] |= role
		return nil
	}

	if root := strings.TrimSpace(opts.clusterRoot); root != "" {
		// Load default TLS paths from cluster.vibejson if present.
		manifestPath := filepath.Join(root, "cluster.vibejson")
		if raw, err := os.ReadFile(manifestPath); err == nil {
			var m devClusterManifest
			if json.Unmarshal(raw, &m) == nil {
				if opts.caCert == "" && m.Roots != "" {
					opts.caCert = m.Roots
				}
				if opts.clientCert == "" && m.ClientCertificate != "" {
					opts.clientCert = m.ClientCertificate
				}
				if opts.clientKey == "" && m.ClientKey != "" {
					opts.clientKey = m.ClientKey
				}
			}
		}
		// Load doctor-endpoints.json, which cluster dev writes when it serves
		// metrics endpoints.
		epPath := filepath.Join(root, doctorEndpointsName)
		raw, err := os.ReadFile(epPath)
		switch {
		case errors.Is(err, os.ErrNotExist):
			if _, statErr := os.Stat(manifestPath); statErr == nil && opts.gateways == "" && opts.shards == "" && opts.endpoints == "" {
				return nil, fmt.Errorf("%s has no %s: start vibedb cluster dev with --metrics-http-listens, or pass --endpoints", root, doctorEndpointsName)
			}
		case err != nil:
			return nil, err
		default:
			var discovered doctorClusterRootEndpoints
			if err := json.Unmarshal(raw, &discovered); err != nil {
				return nil, fmt.Errorf("parse %s: %w", epPath, err)
			}
			for _, g := range discovered.Gateways {
				if err := add(g, roleGateway); err != nil {
					return nil, err
				}
			}
			for _, s := range discovered.Shards {
				if err := add(s, roleShard); err != nil {
					return nil, err
				}
			}
			for _, e := range append(discovered.Endpoints, discovered.Metrics...) {
				if err := add(e, roleGateway|roleShard); err != nil {
					return nil, err
				}
			}
		}
	}

	for _, tok := range splitCSV(opts.gateways) {
		if err := add(tok, roleGateway); err != nil {
			return nil, err
		}
	}
	for _, tok := range splitCSV(opts.shards) {
		if err := add(tok, roleShard); err != nil {
			return nil, err
		}
	}
	for _, tok := range splitCSV(opts.endpoints) {
		if err := add(tok, roleGateway|roleShard); err != nil {
			return nil, err
		}
	}

	out := make([]doctorTarget, 0, len(order))
	for _, u := range order {
		out = append(out, doctorTarget{URL: u, Role: roles[u]})
	}
	return out, nil
}

func splitCSV(s string) []string {
	if strings.TrimSpace(s) == "" {
		return nil
	}
	parts := strings.Split(s, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		p = strings.TrimSpace(p)
		if p != "" {
			out = append(out, p)
		}
	}
	return out
}

func normalizeEndpointURL(raw, defaultScheme string) (string, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return "", errors.New("empty endpoint")
	}
	if !strings.Contains(s, "://") {
		s = defaultScheme + "://" + s
	}
	parsed, err := url.Parse(s)
	if err != nil || parsed.Host == "" {
		return "", fmt.Errorf("invalid endpoint URL %q", raw)
	}
	if parsed.Scheme != "http" && parsed.Scheme != "https" {
		return "", fmt.Errorf("unsupported endpoint scheme %q in %q", parsed.Scheme, raw)
	}
	return strings.TrimRight(parsed.String(), "/"), nil
}

func buildDoctorTLSConfig(opts doctorOptions) (*tls.Config, error) {
	cfg := &tls.Config{
		MinVersion:         tls.VersionTLS12,
		InsecureSkipVerify: opts.insecureSkipVerify,
		ServerName:         opts.serverName,
	}
	if opts.caCert != "" {
		pemBytes, err := os.ReadFile(opts.caCert)
		if err != nil {
			return nil, fmt.Errorf("read CA cert %q: %w", opts.caCert, err)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(pemBytes) {
			return nil, fmt.Errorf("no valid PEM certificates found in %q", opts.caCert)
		}
		cfg.RootCAs = pool
	}
	if opts.clientCert != "" || opts.clientKey != "" {
		if opts.clientCert == "" || opts.clientKey == "" {
			return nil, errors.New("both --cert and --key must be provided for mTLS")
		}
		cert, err := tls.LoadX509KeyPair(opts.clientCert, opts.clientKey)
		if err != nil {
			return nil, fmt.Errorf("load client cert/key: %w", err)
		}
		cfg.Certificates = []tls.Certificate{cert}
	}
	return cfg, nil
}

// Per-target scraped state.

type doctorStatusPayload struct {
	Version         string                  `json:"version,omitempty"`
	MinSupported    string                  `json:"min_supported,omitempty"`
	MaxSupported    string                  `json:"max_supported,omitempty"`
	LeaderCount     *int                    `json:"leader_count,omitempty"`
	RaftGroups      []doctorRaftGroupStatus `json:"raft_groups,omitempty"`
	LastBackupTime  *time.Time              `json:"last_backup_time,omitempty"`
	LastBackupError string                  `json:"last_backup_error,omitempty"`
}

type doctorRaftGroupStatus struct {
	GroupID        string `json:"group_id"`
	Voters         int    `json:"voters"`
	HealthyVoters  int    `json:"healthy_voters"`
	HasLeader      bool   `json:"has_leader"`
	IsLeader       bool   `json:"is_leader"`
	CommittedIndex uint64 `json:"committed_index"`
	AppliedIndex   uint64 `json:"applied_index"`
}

type doctorActivityResponse struct {
	Activity []statstatements.ActivityEntry `json:"activity"`
}

type doctorStatementsResponse struct {
	Statements []statstatements.StatementStat `json:"statements"`
}

type targetProbe struct {
	target          doctorTarget
	reachable       bool
	healthzStatus   int
	healthzErr      error
	readyzStatus    int
	readyzBody      string
	readyzErr       error
	metrics         []promSample
	metricsErr      error
	status          *doctorStatusPayload
	activity        []statstatements.ActivityEntry
	activityAvail   bool
	statements      []statstatements.StatementStat
	statementsAvail bool
	peerCerts       []*x509.Certificate
	tlsDialErr      error
	isHTTPS         bool
	isLoopback      bool
}

func runDoctorDiagnostics(ctx context.Context, targets []doctorTarget, tlsCfg *tls.Config, opts doctorOptions) DoctorReport {
	now := opts.now()
	tr := &http.Transport{
		TLSClientConfig:     tlsCfg.Clone(),
		MaxIdleConns:        16,
		MaxIdleConnsPerHost: 4,
		DisableKeepAlives:   true,
	}
	defer tr.CloseIdleConnections()

	client := &http.Client{
		Transport: tr,
		Timeout:   opts.timeout,
	}

	probes := make([]targetProbe, len(targets))
	var wg sync.WaitGroup
	for i, target := range targets {
		wg.Add(1)
		go func(idx int, t doctorTarget) {
			defer wg.Done()
			probes[idx] = probeTarget(ctx, client, tlsCfg, t, opts.timeout)
		}(i, target)
	}
	wg.Wait()

	findings := make([]DoctorFinding, 0, len(targets)*7+2)

	// 1. Endpoint Reachability & Healthz/Readyz
	for _, p := range probes {
		findings = append(findings, checkEndpointHealth(p))
	}

	// 2. Raft Quorum & Group Health
	for _, p := range probes {
		if !p.reachable {
			continue
		}
		findings = append(findings, checkRaftQuorum(p))
		findings = append(findings, checkReplicaDigests(p))
	}

	// 3. Leader Balance Skew (cluster-wide)
	findings = append(findings, checkLeaderBalance(probes, opts))

	// 4. Build / Protocol Version Skew (cluster-wide)
	findings = append(findings, checkVersionSkew(probes))

	// 5. Memory & PageCache Pressure
	for _, p := range probes {
		if !p.reachable {
			continue
		}
		findings = append(findings, checkMemoryAndPageCache(p, opts))
	}

	// 6. Replication / WAL Retention & Backup Freshness
	for _, p := range probes {
		if !p.reachable {
			continue
		}
		findings = append(findings, checkWALAndBackup(p, opts, now))
	}

	// 7. TLS Certificate Expiry
	for _, p := range probes {
		findings = append(findings, checkTLSCertExpiry(p, opts, now))
	}

	// 8. Slow / Long-Running Queries & Error Rate
	for _, p := range probes {
		if !p.reachable || p.target.Role&roleGateway == 0 {
			continue
		}
		findings = append(findings, checkQueryHealth(p, opts))
	}

	report := DoctorReport{
		Timestamp: now.UTC(),
		Overall:   DoctorOK,
		ExitCode:  0,
		Targets:   make([]string, len(targets)),
		Findings:  findings,
	}
	for i, t := range targets {
		report.Targets[i] = t.URL
	}
	for _, f := range findings {
		switch f.Status {
		case DoctorOK:
			report.Counts.OK++
		case DoctorWARN:
			report.Counts.Warn++
			if report.Overall == DoctorOK {
				report.Overall = DoctorWARN
				report.ExitCode = 1
			}
		case DoctorCRIT:
			report.Counts.Crit++
			report.Overall = DoctorCRIT
			report.ExitCode = 2
		}
	}
	return report
}

func probeTarget(ctx context.Context, client *http.Client, tlsCfg *tls.Config, target doctorTarget, timeout time.Duration) targetProbe {
	p := targetProbe{target: target}
	if u, err := url.Parse(target.URL); err == nil {
		p.isHTTPS = u.Scheme == "https"
		p.isLoopback = isLoopbackHost(u.Hostname())
	}

	// 1. /healthz
	body, status, tlsState, err := doProbeGET(ctx, client, target.URL+"/healthz", 64<<10)
	p.healthzStatus = status
	p.healthzErr = err
	if tlsState != nil && len(tlsState.PeerCertificates) > 0 {
		p.peerCerts = tlsState.PeerCertificates
	}
	_ = body
	if err == nil {
		p.reachable = true
	}

	// If HTTPS and we didn't capture peer certs (e.g. cert expired/untrusted caused handshake error),
	// perform a metadata-only TLS dial to inspect the presented certificate chain's NotAfter.
	if p.isHTTPS && len(p.peerCerts) == 0 {
		certs, dialErr := inspectPeerCertificates(ctx, target.URL, tlsCfg, timeout)
		p.peerCerts = certs
		p.tlsDialErr = dialErr
	}

	if !p.reachable {
		return p
	}

	// 2. /readyz
	rBody, rStatus, _, rErr := doProbeGET(ctx, client, target.URL+"/readyz", 64<<10)
	p.readyzStatus = rStatus
	p.readyzBody = strings.TrimSpace(string(rBody))
	p.readyzErr = rErr

	// 3. /metrics
	mBody, mStatus, _, mErr := doProbeGET(ctx, client, target.URL+"/metrics", 8<<20)
	if mErr != nil {
		p.metricsErr = mErr
	} else if mStatus != http.StatusOK {
		p.metricsErr = fmt.Errorf("HTTP %d", mStatus)
	} else {
		p.metrics = parsePrometheusText(mBody)
	}

	// 4. Optional /status JSON
	if sBody, sStatus, _, sErr := doProbeGET(ctx, client, target.URL+"/status", 2<<20); sErr == nil && sStatus == http.StatusOK {
		var sp doctorStatusPayload
		if json.Unmarshal(sBody, &sp) == nil {
			p.status = &sp
		}
	}

	// 5. Gateway statement & activity endpoints
	if target.Role&roleGateway != 0 {
		if aBody, aStatus, _, aErr := doProbeGET(ctx, client, target.URL+"/debug/v1/stat_activity?cluster=false", 4<<20); aErr == nil && aStatus == http.StatusOK {
			var ar doctorActivityResponse
			if json.Unmarshal(aBody, &ar) == nil {
				p.activity = ar.Activity
				p.activityAvail = true
			}
		}
		if stBody, stStatus, _, stErr := doProbeGET(ctx, client, target.URL+"/debug/v1/stat_statements?cluster=false&sort=total_time&limit=50", 4<<20); stErr == nil && stStatus == http.StatusOK {
			var sr doctorStatementsResponse
			if json.Unmarshal(stBody, &sr) == nil {
				p.statements = sr.Statements
				p.statementsAvail = true
			}
		}
	}

	return p
}

func doProbeGET(ctx context.Context, client *http.Client, endpoint string, maxBytes int64) ([]byte, int, *tls.ConnectionState, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return nil, 0, nil, err
	}
	resp, err := client.Do(req)
	if err != nil {
		return nil, 0, nil, err
	}
	defer resp.Body.Close()
	body, readErr := io.ReadAll(io.LimitReader(resp.Body, maxBytes))
	return body, resp.StatusCode, resp.TLS, readErr
}

func inspectPeerCertificates(ctx context.Context, endpoint string, base *tls.Config, timeout time.Duration) ([]*x509.Certificate, error) {
	u, err := url.Parse(endpoint)
	if err != nil {
		return nil, err
	}
	hostPort := u.Host
	if _, _, splitErr := net.SplitHostPort(hostPort); splitErr != nil {
		hostPort = net.JoinHostPort(hostPort, "443")
	}
	cfg := &tls.Config{
		MinVersion:         tls.VersionTLS12,
		InsecureSkipVerify: true, // metadata inspection only; verification failure is surfaced in endpoint_health
		ServerName:         u.Hostname(),
	}
	if base != nil {
		if base.ServerName != "" {
			cfg.ServerName = base.ServerName
		}
		cfg.Certificates = base.Certificates
	}
	dialer := &tls.Dialer{
		NetDialer: &net.Dialer{Timeout: timeout},
		Config:    cfg,
	}
	dialCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	conn, err := dialer.DialContext(dialCtx, "tcp", hostPort)
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	tlsConn, ok := conn.(*tls.Conn)
	if !ok {
		return nil, errors.New("not a TLS connection")
	}
	return tlsConn.ConnectionState().PeerCertificates, nil
}

func isLoopbackHost(host string) bool {
	if strings.EqualFold(host, "localhost") {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

// --- Check 1: Endpoint Reachability & Healthz/Readyz ---

func checkEndpointHealth(p targetProbe) DoctorFinding {
	if p.healthzErr != nil {
		return DoctorFinding{
			Status:      DoctorCRIT,
			Check:       "endpoint_health",
			Target:      p.target.URL,
			Summary:     "endpoint unreachable",
			Detail:      p.healthzErr.Error(),
			Remediation: "verify node process liveness, network reachability, and TLS/mTLS credentials",
		}
	}
	if p.healthzStatus != http.StatusOK {
		return DoctorFinding{
			Status:      DoctorCRIT,
			Check:       "endpoint_health",
			Target:      p.target.URL,
			Summary:     fmt.Sprintf("/healthz returned HTTP %d", p.healthzStatus),
			Detail:      "node reports unhealthy or closing",
			Remediation: "inspect node logs and restart or replace the unhealthy node",
		}
	}
	if p.readyzErr != nil {
		return DoctorFinding{
			Status:      DoctorWARN,
			Check:       "endpoint_health",
			Target:      p.target.URL,
			Summary:     "/readyz probe failed",
			Detail:      p.readyzErr.Error(),
			Remediation: "check whether node is draining, starting up, or experiencing Raft unavailability",
		}
	}
	if p.readyzStatus != http.StatusOK {
		return DoctorFinding{
			Status:      DoctorWARN,
			Check:       "endpoint_health",
			Target:      p.target.URL,
			Summary:     fmt.Sprintf("/readyz returned HTTP %d (not ready)", p.readyzStatus),
			Detail:      p.readyzBody,
			Remediation: "node is live but not serving traffic; verify drain status or catalog/quorum readiness",
		}
	}
	return DoctorFinding{
		Status:  DoctorOK,
		Check:   "endpoint_health",
		Target:  p.target.URL,
		Summary: "healthz and readyz OK",
	}
}

// --- Check 2: Raft Quorum & Group Health ---

func checkRaftQuorum(p targetProbe) DoctorFinding {
	var crits []string
	var warns []string

	if v, ok := firstMetricValue(p.metrics, "vibedb_raft_groups_without_leader", "vibedb_raft_leaderless_groups"); ok && v > 0 {
		crits = append(crits, fmt.Sprintf("%.0f Raft group(s) without a leader", v))
	}
	if v, ok := firstMetricValue(p.metrics, "vibedb_raft_quorum_lost_groups", "vibedb_raft_unavailable_groups"); ok && v > 0 {
		crits = append(crits, fmt.Sprintf("%.0f Raft group(s) lost quorum", v))
	}
	if v, ok := firstMetricValue(p.metrics, "vibedb_raft_under_replicated_groups", "vibedb_raft_groups_under_replicated"); ok && v > 0 {
		warns = append(warns, fmt.Sprintf("%.0f under-replicated Raft group(s)", v))
	}
	if v, ok := firstMetricValue(p.metrics, "vibedb_txn_recovery_stuck"); ok && v > 0 {
		crits = append(crits, fmt.Sprintf("%.0f stuck durable transaction(s) in recovery", v))
	}

	// Check apply lag from explicit gauge or committed - applied delta.
	applyLag := 0.0
	hasApplyLag := false
	if v, ok := firstMetricValue(p.metrics, "vibedb_raft_apply_lag_entries"); ok {
		applyLag = v
		hasApplyLag = true
	} else {
		committed, okC := firstMetricValue(p.metrics, "vibedb_rf3_committed_entries_total")
		applied, okA := firstMetricValue(p.metrics, "vibedb_rf3_applied_entries_total")
		if okC && okA && committed > applied {
			applyLag = committed - applied
			hasApplyLag = true
		}
	}
	if hasApplyLag {
		if applyLag >= 100_000 {
			crits = append(crits, fmt.Sprintf("Raft apply stalled (lag=%.0f entries)", applyLag))
		} else if applyLag >= 10_000 {
			warns = append(warns, fmt.Sprintf("elevated Raft apply lag (%.0f entries)", applyLag))
		}
	}

	if v, ok := firstMetricValue(p.metrics, "vibedb_rf3_raft_faults_total"); ok && v > 0 {
		warns = append(warns, fmt.Sprintf("raft_faults_total=%.0f", v))
	}
	if v, ok := firstMetricValue(p.metrics, "vibedb_rf3_collection_faults_total"); ok && v > 0 {
		warns = append(warns, fmt.Sprintf("rf3_collection_faults_total=%.0f", v))
	}

	// Also inspect optional /status JSON group details.
	if p.status != nil {
		for _, g := range p.status.RaftGroups {
			quorum := g.Voters/2 + 1
			if !g.HasLeader {
				crits = append(crits, fmt.Sprintf("group %s has no leader", g.GroupID))
			} else if g.Voters > 0 && g.HealthyVoters < quorum {
				crits = append(crits, fmt.Sprintf("group %s lost quorum (%d/%d voters healthy)", g.GroupID, g.HealthyVoters, g.Voters))
			} else if g.Voters > 0 && g.HealthyVoters < g.Voters {
				warns = append(warns, fmt.Sprintf("group %s under-replicated (%d/%d voters healthy)", g.GroupID, g.HealthyVoters, g.Voters))
			}
			if g.CommittedIndex > g.AppliedIndex {
				lag := g.CommittedIndex - g.AppliedIndex
				if lag >= 100_000 {
					crits = append(crits, fmt.Sprintf("group %s apply stalled (lag=%d)", g.GroupID, lag))
				} else if lag >= 10_000 {
					warns = append(warns, fmt.Sprintf("group %s apply lag=%d", g.GroupID, lag))
				}
			}
		}
	}

	if len(crits) > 0 {
		return DoctorFinding{
			Status:      DoctorCRIT,
			Check:       "raft_quorum",
			Target:      p.target.URL,
			Summary:     "Raft quorum or apply health critical",
			Detail:      strings.Join(append(crits, warns...), "; "),
			Remediation: "check peer connectivity, disk I/O, and failed replicas; restore quorum before draining any additional nodes",
		}
	}
	if len(warns) > 0 {
		return DoctorFinding{
			Status:      DoctorWARN,
			Check:       "raft_quorum",
			Target:      p.target.URL,
			Summary:     "Raft group health degraded",
			Detail:      strings.Join(warns, "; "),
			Remediation: "inspect under-replicated peers and Raft faults; run 'vibedb cluster nodes' to verify member health",
		}
	}
	return DoctorFinding{
		Status:  DoctorOK,
		Check:   "raft_quorum",
		Target:  p.target.URL,
		Summary: "Raft quorum and apply progress healthy",
	}
}

// checkReplicaDigests reports groups whose replicas hold different rows. Each
// leader compares its replicas' digests as they apply.
func checkReplicaDigests(p targetProbe) DoctorFinding {
	finding := DoctorFinding{Status: DoctorOK, Check: "replica_digests", Target: p.target.URL,
		Summary: "no replica divergence reported"}
	divergent, known := firstMetricValue(p.metrics, "vibedb_rf3_divergent_replicas")
	undecided, _ := firstMetricValue(p.metrics, "vibedb_rf3_undecided_digest_groups")
	stale, _ := firstMetricValue(p.metrics, "vibedb_rf3_stale_digest_reports")
	age, _ := firstMetricValue(p.metrics, "vibedb_rf3_stale_digest_report_age_seconds")
	var details []string
	if divergent > 0 {
		details = append(details, fmt.Sprintf("%.0f replica(s) differ from the majority of their group", divergent))
	}
	if undecided > 0 {
		details = append(details, fmt.Sprintf("%.0f group(s) have replicas that differ, and no majority agrees", undecided))
	}
	current := len(details) != 0
	if stale > 0 {
		details = append(details, fmt.Sprintf("stale: %.0f node(s) reported replicas that differ and no longer answer, last read up to %s ago",
			stale, time.Duration(age)*time.Second))
	}
	switch {
	case !known:
		finding.Summary = "target does not export replica digests"
	case current:
		finding.Status, finding.Summary = DoctorCRIT, "replicas of a Raft group hold different rows"
		finding.Detail = strings.Join(details, "; ")
		finding.Remediation = "find the group, members and digests in the shard log ('RF3 replicas hold different rows'); keep the replicas' data for diagnosis and do not move, split or back up the group from a divergent member"
	case stale > 0:
		finding.Status, finding.Summary = DoctorWARN, "the only reports of replica divergence are stale"
		finding.Detail = strings.Join(details, "; ")
		finding.Remediation = "restore the node or its replacement: the group's new leader compares the replicas again and reports what they hold now"
	}
	return finding
}

// --- Check 3: Leader Balance Skew ---

func checkLeaderBalance(probes []targetProbe, opts doctorOptions) DoctorFinding {
	type nodeLeaders struct {
		target string
		count  int
	}
	var nodes []nodeLeaders
	total := 0

	for _, p := range probes {
		if !p.reachable {
			continue
		}
		if count, ok := extractLeaderCount(p); ok {
			nodes = append(nodes, nodeLeaders{target: p.target.URL, count: count})
			total += count
		}
	}

	if len(nodes) < 2 || total < 2 {
		return DoctorFinding{
			Status:  DoctorOK,
			Check:   "leader_balance",
			Target:  "cluster",
			Summary: "leader balance check skipped or trivially balanced",
			Detail:  fmt.Sprintf("observed %d node(s) with %d total leader(s)", len(nodes), total),
		}
	}

	minNode := nodes[0]
	maxNode := nodes[0]
	for _, nl := range nodes[1:] {
		if nl.count < minNode.count {
			minNode = nl
		}
		if nl.count > maxNode.count {
			maxNode = nl
		}
	}

	ideal := float64(total) / float64(len(nodes))
	ratio := float64(maxNode.count) / ideal
	sharePct := (float64(maxNode.count) / float64(total)) * 100
	detail := fmt.Sprintf("total_leaders=%d nodes=%d max=%d (%s, %.1f%%) min=%d (%s) skew_ratio=%.2fx",
		total, len(nodes), maxNode.count, maxNode.target, sharePct, minNode.count, minNode.target, ratio)

	// Severe concentration: one node owns 100% of leaders across >=3 nodes and >=3 groups.
	if len(nodes) >= 3 && total >= 3 && maxNode.count == total {
		return DoctorFinding{
			Status:      DoctorCRIT,
			Check:       "leader_balance",
			Target:      "cluster",
			Summary:     fmt.Sprintf("all %d Raft leaders concentrated on %s", total, maxNode.target),
			Detail:      detail,
			Remediation: "verify peer health and run 'vibedb cluster rebalance' to redistribute Raft leadership",
		}
	}
	if ratio >= opts.leaderSkewWarn && maxNode.count-minNode.count >= 2 {
		return DoctorFinding{
			Status:      DoctorWARN,
			Check:       "leader_balance",
			Target:      "cluster",
			Summary:     fmt.Sprintf("leader balance skew detected (%.1f%% on %s)", sharePct, maxNode.target),
			Detail:      detail,
			Remediation: "run 'vibedb cluster rebalance' to even out Raft leadership across nodes",
		}
	}
	return DoctorFinding{
		Status:  DoctorOK,
		Check:   "leader_balance",
		Target:  "cluster",
		Summary: "Raft leaders balanced across nodes",
		Detail:  detail,
	}
}

func extractLeaderCount(p targetProbe) (int, bool) {
	if v, ok := firstMetricValue(p.metrics, "vibedb_raft_leader_groups", "vibedb_raft_leaders"); ok {
		return int(math.Round(v)), true
	}
	// Sum boolean per-group leader gauges if exported.
	groupSeries := findMetrics(p.metrics, "vibedb_raft_group_leader")
	if len(groupSeries) > 0 {
		sum := 0
		for _, s := range groupSeries {
			if s.value >= 1 {
				sum++
			}
		}
		return sum, true
	}
	if p.status != nil {
		if p.status.LeaderCount != nil {
			return *p.status.LeaderCount, true
		}
		if len(p.status.RaftGroups) > 0 {
			sum := 0
			for _, g := range p.status.RaftGroups {
				if g.IsLeader {
					sum++
				}
			}
			return sum, true
		}
	}
	return 0, false
}

// --- Check 4: Build / Protocol Version Skew ---

func checkVersionSkew(probes []targetProbe) DoctorFinding {
	type nodeVer struct {
		target  string
		current string
		minSup  string
		maxSup  string
	}
	var observed []nodeVer
	uniqueCurrent := make(map[string]struct{})

	for _, p := range probes {
		if !p.reachable {
			continue
		}
		if series := findMetrics(p.metrics, "vibedb_cluster_binary_version_info"); len(series) > 0 {
			lbl := series[0].labels
			nv := nodeVer{
				target:  p.target.URL,
				current: lbl["current"],
				minSup:  lbl["min_supported"],
				maxSup:  lbl["max_supported"],
			}
			if nv.current != "" {
				observed = append(observed, nv)
				uniqueCurrent[nv.current] = struct{}{}
				continue
			}
		}
		if p.status != nil && p.status.Version != "" {
			observed = append(observed, nodeVer{
				target:  p.target.URL,
				current: p.status.Version,
				minSup:  p.status.MinSupported,
				maxSup:  p.status.MaxSupported,
			})
			uniqueCurrent[p.status.Version] = struct{}{}
		}
	}

	if len(observed) == 0 {
		return DoctorFinding{
			Status:  DoctorOK,
			Check:   "version_skew",
			Target:  "cluster",
			Summary: "no version metadata reported by reachable nodes",
		}
	}

	if len(uniqueCurrent) == 1 {
		return DoctorFinding{
			Status:  DoctorOK,
			Check:   "version_skew",
			Target:  "cluster",
			Summary: fmt.Sprintf("all %d node(s) running version %s", len(observed), observed[0].current),
		}
	}

	// Mixed versions detected: validate whether a compatible negotiated protocol window exists.
	var parts []string
	var parsedNodes []clusterversion.NodeVersion
	parseOK := true
	for _, nv := range observed {
		parts = append(parts, fmt.Sprintf("%s=%s", nv.target, nv.current))
		cur, errC := clusterversion.ParseVersion(nv.current)
		if errC != nil {
			parseOK = false
			continue
		}
		minV, maxV := cur, cur
		if nv.minSup != "" {
			if parsed, err := clusterversion.ParseVersion(nv.minSup); err == nil {
				minV = parsed
			}
		}
		if nv.maxSup != "" {
			if parsed, err := clusterversion.ParseVersion(nv.maxSup); err == nil {
				maxV = parsed
			}
		}
		parsedNodes = append(parsedNodes, clusterversion.NodeVersion{
			BinaryVersion: cur,
			MinSupported:  minV,
			MaxSupported:  maxV,
		})
	}
	slices.Sort(parts)

	if parseOK && len(parsedNodes) >= 2 {
		if _, err := clusterversion.Negotiate(parsedNodes); err != nil {
			return DoctorFinding{
				Status:      DoctorCRIT,
				Check:       "version_skew",
				Target:      "cluster",
				Summary:     "incompatible protocol version skew across nodes",
				Detail:      fmt.Sprintf("%v (%s)", err, strings.Join(parts, ", ")),
				Remediation: "upgrade lagging nodes immediately to a mutually compatible release; verify with 'vibedb cluster version --check-peers'",
			}
		}
	}

	return DoctorFinding{
		Status:      DoctorWARN,
		Check:       "version_skew",
		Target:      "cluster",
		Summary:     fmt.Sprintf("version skew detected (%d distinct versions across %d nodes)", len(uniqueCurrent), len(observed)),
		Detail:      strings.Join(parts, ", "),
		Remediation: "complete the rolling upgrade so all nodes converge on the target binary version",
	}
}

// --- Check 5: Memory & PageCache Pressure ---

func checkMemoryAndPageCache(p targetProbe, opts doctorOptions) DoctorFinding {
	var crits []string
	var warns []string
	var info []string

	if v, ok := metricWithLabel(p.metrics, "vibedb_resource_watermark_tripped", "kind", "memory"); ok && v >= 1 {
		crits = append(crits, "hard memory admission watermark tripped")
	}
	if v, ok := metricWithLabel(p.metrics, "vibedb_resource_watermark_tripped", "kind", "disk"); ok && v >= 1 {
		crits = append(crits, "hard free-disk watermark tripped")
	}
	if tier, ok := firstMetricValue(p.metrics, "vibedb_disk_guard_tier"); ok {
		freeBytes, hasFree := firstMetricValue(p.metrics, "vibedb_disk_guard_free_bytes")
		usedRatio, hasRatio := firstMetricValue(p.metrics, "vibedb_disk_guard_used_ratio")
		switch {
		case tier >= 2:
			crits = append(crits, formatDiskGuardFinding("disk guard hard_reserve (user writes rejected with SQLSTATE 53100)", freeBytes, hasFree, usedRatio, hasRatio))
		case tier >= 1:
			warns = append(warns, formatDiskGuardFinding("disk guard soft_pressure (bulk writes shed; reclamation triggered)", freeBytes, hasFree, usedRatio, hasRatio))
		default:
			if hasRatio {
				info = append(info, fmt.Sprintf("disk=%.1f%%", usedRatio*100))
			}
		}
	}
	if rejSamples := findMetrics(p.metrics, "vibedb_disk_guard_rejections_total"); len(rejSamples) > 0 {
		var totalRej float64
		for _, s := range rejSamples {
			totalRej += s.value
		}
		if totalRej > 0 {
			warns = append(warns, fmt.Sprintf("disk guard rejections=%.0f", totalRej))
		}
	}
	if v, ok := firstMetricValue(p.metrics, "vibedb_memory_shedding"); ok && v >= 1 {
		crits = append(crits, "node is actively shedding statements due to memory pressure")
	}

	memBytes, hasMem := firstMetricValue(p.metrics, "vibedb_resource_memory_bytes")
	memLimit, hasLimit := firstMetricValue(p.metrics,
		"vibedb_resource_memory_limit_bytes",
		"vibedb_resource_cgroup_memory_limit_bytes",
		"vibedb_memory_plan_bound_bytes",
	)
	if hasMem && hasLimit && memLimit > 0 {
		pct := (memBytes / memLimit) * 100
		info = append(info, fmt.Sprintf("mem=%.1f%% (%.0f/%.0f MiB)", pct, memBytes/(1<<20), memLimit/(1<<20)))
		if pct >= opts.memCritPct {
			crits = append(crits, fmt.Sprintf("memory utilization %.1f%% >= %.0f%%", pct, opts.memCritPct))
		} else if pct >= opts.memWarnPct {
			warns = append(warns, fmt.Sprintf("memory utilization %.1f%% >= %.0f%%", pct, opts.memWarnPct))
		}
	}

	// PageCache utilization & eviction pressure.
	pcUsed, hasPCUsed := metricWithLabel(p.metrics, "vibedb_memory_share_charged_bytes", "share", "page_cache")
	pcCap, hasPCCap := metricWithLabel(p.metrics, "vibedb_memory_share_bytes", "share", "page_cache")
	if !hasPCUsed || !hasPCCap {
		if u, okU := firstMetricValue(p.metrics, "vibedb_page_cache_used_bytes"); okU {
			if c, okC := firstMetricValue(p.metrics, "vibedb_page_cache_capacity_bytes"); okC {
				pcUsed, hasPCUsed = u, true
				pcCap, hasPCCap = c, true
			}
		}
	}
	if hasPCUsed && hasPCCap && pcCap > 0 {
		pct := (pcUsed / pcCap) * 100
		info = append(info, fmt.Sprintf("page_cache=%.1f%%", pct))
		if pct >= opts.memCritPct {
			warns = append(warns, fmt.Sprintf("page cache utilization %.1f%% >= %.0f%%", pct, opts.memCritPct))
		}
	}
	if v, ok := metricWithLabel(p.metrics, "vibedb_memory_share_refusals_total", "share", "page_cache"); ok && v > 0 {
		warns = append(warns, fmt.Sprintf("page_cache share refusals=%.0f", v))
	}
	if v, ok := firstMetricValue(p.metrics, "vibedb_memory_page_cache_grants_over_share_bytes"); ok && v > 0 {
		warns = append(warns, fmt.Sprintf("page_cache over-share grants=%.0f bytes", v))
	}
	if v, ok := firstMetricValue(p.metrics, "vibedb_page_cache_eviction_saturated"); ok && v >= 1 {
		crits = append(crits, "page cache eviction saturated")
	}
	if v, ok := metricWithLabel(p.metrics, "vibedb_resource_admission_rejections_total", "kind", "memory"); ok && v > 0 {
		warns = append(warns, fmt.Sprintf("memory admission rejections=%.0f", v))
	}
	if v, ok := firstMetricValue(p.metrics, "vibedb_memory_shed_statements_total"); ok && v > 0 {
		warns = append(warns, fmt.Sprintf("shed statements=%.0f", v))
	}

	// Open file descriptor headroom.
	if openFDs, okO := firstMetricValue(p.metrics, "vibedb_process_open_fds"); okO {
		if fdLimit, okL := firstMetricValue(p.metrics, "vibedb_process_fd_limit"); okL && fdLimit > 0 {
			fdPct := (openFDs / fdLimit) * 100
			if fdPct >= 95 {
				crits = append(crits, fmt.Sprintf("open FDs %.1f%% (%.0f/%.0f)", fdPct, openFDs, fdLimit))
			} else if fdPct >= 85 {
				warns = append(warns, fmt.Sprintf("open FDs %.1f%% (%.0f/%.0f)", fdPct, openFDs, fdLimit))
			}
		}
	}

	if len(crits) > 0 {
		return DoctorFinding{
			Status:      DoctorCRIT,
			Check:       "memory_pagecache",
			Target:      p.target.URL,
			Summary:     "critical memory or page-cache pressure",
			Detail:      strings.Join(append(crits, warns...), "; "),
			Remediation: "increase node memory budget (--node-max-memory-bytes), scale out shards, or terminate heavy queries",
		}
	}
	if len(warns) > 0 {
		return DoctorFinding{
			Status:      DoctorWARN,
			Check:       "memory_pagecache",
			Target:      p.target.URL,
			Summary:     "elevated memory or page-cache pressure",
			Detail:      strings.Join(warns, "; "),
			Remediation: "monitor page-cache eviction rate and memory share headroom; consider scaling capacity",
		}
	}
	return DoctorFinding{
		Status:  DoctorOK,
		Check:   "memory_pagecache",
		Target:  p.target.URL,
		Summary: "memory and page-cache utilization within thresholds",
		Detail:  strings.Join(info, ", "),
	}
}

func formatDiskGuardFinding(prefix string, freeBytes float64, hasFree bool, usedRatio float64, hasRatio bool) string {
	var parts []string
	if hasRatio {
		parts = append(parts, fmt.Sprintf("used=%.1f%%", usedRatio*100))
	}
	if hasFree {
		parts = append(parts, fmt.Sprintf("free=%.0f MiB", freeBytes/(1<<20)))
	}
	if len(parts) == 0 {
		return prefix
	}
	return fmt.Sprintf("%s (%s)", prefix, strings.Join(parts, ", "))
}

// --- Check 6: Replication / WAL Retention & Backup Freshness ---

func checkWALAndBackup(p targetProbe, opts doctorOptions, now time.Time) DoctorFinding {
	var crits []string
	var warns []string

	if v, ok := firstMetricValue(p.metrics, "vibedb_pitr_retention_ceiling_exceeded"); ok && v >= 1 {
		crits = append(crits, "PITR WAL retention ceiling exceeded (checkpoints released)")
	}
	if v, ok := firstMetricValue(p.metrics, "vibedb_pitr_gaps_total"); ok && v > 0 {
		crits = append(crits, fmt.Sprintf("PITR WAL archive has %.0f discontinuity gap(s)", v))
	}
	if lagSec, ok := firstMetricValue(p.metrics, "vibedb_pitr_archive_lag_seconds"); ok && lagSec > 0 {
		lag := time.Duration(lagSec * float64(time.Second))
		if lag >= opts.walLagCrit {
			crits = append(crits, fmt.Sprintf("WAL archive lag %s >= %s", lag.Truncate(time.Second), opts.walLagCrit))
		} else if lag >= opts.walLagWarn {
			warns = append(warns, fmt.Sprintf("WAL archive lag %s >= %s", lag.Truncate(time.Second), opts.walLagWarn))
		}
	}
	if v, ok := firstMetricValue(p.metrics, "vibedb_pitr_flush_failures_total"); ok && v > 0 {
		warns = append(warns, fmt.Sprintf("PITR archive flush failures=%.0f", v))
	}
	if ret, okR := firstMetricValue(p.metrics, "vibedb_pitr_retained_log_bytes"); okR {
		if ceil, okC := firstMetricValue(p.metrics, "vibedb_pitr_retention_ceiling_bytes"); okC && ceil > 0 {
			pct := (ret / ceil) * 100
			if pct >= 90 {
				crits = append(crits, fmt.Sprintf("retained WAL log %.1f%% of ceiling", pct))
			} else if pct >= 75 {
				warns = append(warns, fmt.Sprintf("retained WAL log %.1f%% of ceiling", pct))
			}
		}
	}

	// Backup freshness from Prometheus metric or /status JSON.
	if tsSec, ok := firstMetricValue(p.metrics, "vibedb_backup_last_success_timestamp_seconds"); ok && tsSec > 0 {
		lastBackup := time.Unix(int64(tsSec), 0)
		age := now.Sub(lastBackup)
		if age > 2*opts.backupMaxAge {
			crits = append(crits, fmt.Sprintf("last backup stale (%s ago, max=%s)", age.Truncate(time.Minute), opts.backupMaxAge))
		} else if age > opts.backupMaxAge {
			warns = append(warns, fmt.Sprintf("last backup aging (%s ago, max=%s)", age.Truncate(time.Minute), opts.backupMaxAge))
		}
	} else if p.status != nil && p.status.LastBackupTime != nil && !p.status.LastBackupTime.IsZero() {
		age := now.Sub(*p.status.LastBackupTime)
		if age > 2*opts.backupMaxAge {
			crits = append(crits, fmt.Sprintf("last backup stale (%s ago, max=%s)", age.Truncate(time.Minute), opts.backupMaxAge))
		} else if age > opts.backupMaxAge {
			warns = append(warns, fmt.Sprintf("last backup aging (%s ago, max=%s)", age.Truncate(time.Minute), opts.backupMaxAge))
		}
	}
	if v, ok := firstMetricValue(p.metrics, "vibedb_backup_faults_total"); ok && v > 0 {
		warns = append(warns, fmt.Sprintf("backup_faults_total=%.0f", v))
	}
	if p.status != nil && p.status.LastBackupError != "" {
		warns = append(warns, fmt.Sprintf("last backup error: %s", p.status.LastBackupError))
	}

	if len(crits) > 0 {
		return DoctorFinding{
			Status:      DoctorCRIT,
			Check:       "wal_backup",
			Target:      p.target.URL,
			Summary:     "WAL archive or backup freshness critical",
			Detail:      strings.Join(append(crits, warns...), "; "),
			Remediation: "inspect PITR archive storage with 'vibedb cluster pitr status' and take a fresh consistent backup via 'vibedb cluster backup create'",
		}
	}
	if len(warns) > 0 {
		return DoctorFinding{
			Status:      DoctorWARN,
			Check:       "wal_backup",
			Target:      p.target.URL,
			Summary:     "WAL retention or backup freshness warning",
			Detail:      strings.Join(warns, "; "),
			Remediation: "verify archive sink health and schedule a cluster backup soon",
		}
	}
	return DoctorFinding{
		Status:  DoctorOK,
		Check:   "wal_backup",
		Target:  p.target.URL,
		Summary: "WAL retention and backup freshness OK",
	}
}

// --- Check 7: TLS Certificate Expiry ---

func checkTLSCertExpiry(p targetProbe, opts doctorOptions, now time.Time) DoctorFinding {
	type certExpiry struct {
		source              string
		notBefore, notAfter time.Time // notBefore is zero when unknown
	}
	var expiries []certExpiry

	// 1. Live TLS handshake peer certificate chain (leaf + intermediates).
	for idx, cert := range p.peerCerts {
		role := "leaf"
		if idx > 0 {
			role = fmt.Sprintf("chain[%d]", idx)
		}
		cn := cert.Subject.CommonName
		if cn == "" {
			cn = role
		}
		expiries = append(expiries, certExpiry{
			source:    fmt.Sprintf("tls:%s(%s)", role, cn),
			notBefore: cert.NotBefore,
			notAfter:  cert.NotAfter,
		})
	}

	// 2. Exported Prometheus TLS expiry gauges (vibedb_tls_cert_not_after_seconds).
	for _, s := range findMetrics(p.metrics, "vibedb_tls_cert_not_after_seconds") {
		if s.value <= 0 {
			continue
		}
		src := fmt.Sprintf("metric:%s/%s", s.labels["profile"], s.labels["certificate"])
		e := certExpiry{source: src, notAfter: time.Unix(int64(s.value), 0).UTC()}
		// A node older than vibedb_tls_cert_not_before_seconds leaves the
		// lifetime unknown; the absolute thresholds then apply.
		for _, b := range findMetrics(p.metrics, "vibedb_tls_cert_not_before_seconds") {
			if b.value > 0 && b.labels["profile"] == s.labels["profile"] && b.labels["certificate"] == s.labels["certificate"] {
				e.notBefore = time.Unix(int64(b.value), 0).UTC()
			}
		}
		expiries = append(expiries, e)
	}

	if len(expiries) == 0 {
		if p.isHTTPS {
			detail := "unable to inspect TLS peer certificate chain"
			if p.tlsDialErr != nil {
				detail = p.tlsDialErr.Error()
			}
			return DoctorFinding{
				Status:      DoctorCRIT,
				Check:       "tls_cert_expiry",
				Target:      p.target.URL,
				Summary:     "TLS certificate inspection failed",
				Detail:      detail,
				Remediation: "verify TLS listener configuration and network connectivity",
			}
		}
		if !p.isLoopback {
			return DoctorFinding{
				Status:      DoctorWARN,
				Check:       "tls_cert_expiry",
				Target:      p.target.URL,
				Summary:     "non-loopback endpoint using plaintext HTTP without TLS telemetry",
				Remediation: "enable TLS/mTLS on non-loopback observability endpoints",
			}
		}
		return DoctorFinding{
			Status:  DoctorOK,
			Check:   "tls_cert_expiry",
			Target:  p.target.URL,
			Summary: "loopback plaintext endpoint (no TLS certificates to verify)",
		}
	}

	earliest := expiries[0]
	for _, e := range expiries[1:] {
		if e.notAfter.Before(earliest.notAfter) {
			earliest = e
		}
	}

	remaining := earliest.notAfter.Sub(now)
	critWindow, warnWindow := tlsExpiryWindows(earliest.notBefore, earliest.notAfter, opts)

	if remaining <= 0 {
		return DoctorFinding{
			Status:      DoctorCRIT,
			Check:       "tls_cert_expiry",
			Target:      p.target.URL,
			Summary:     fmt.Sprintf("TLS certificate EXPIRED (%s ago)", (-remaining).Truncate(time.Minute)),
			Detail:      fmt.Sprintf("%s not_after=%s", earliest.source, earliest.notAfter.Format(time.RFC3339)),
			Remediation: "rotate certificate immediately with 'vibedb cluster rotate-cert --reuse-key' and send SIGHUP to reload",
		}
	}
	if remaining < critWindow {
		return DoctorFinding{
			Status:      DoctorCRIT,
			Check:       "tls_cert_expiry",
			Target:      p.target.URL,
			Summary:     fmt.Sprintf("TLS certificate expires in %.1f days (< %s)", remaining.Hours()/24, formatDoctorDays(critWindow)),
			Detail:      fmt.Sprintf("%s not_after=%s", earliest.source, earliest.notAfter.Format(time.RFC3339)),
			Remediation: "rotate certificate urgently with 'vibedb cluster rotate-cert --reuse-key' and reload via SIGHUP",
		}
	}
	if remaining < warnWindow {
		return DoctorFinding{
			Status:      DoctorWARN,
			Check:       "tls_cert_expiry",
			Target:      p.target.URL,
			Summary:     fmt.Sprintf("TLS certificate expires in %.1f days (< %s)", remaining.Hours()/24, formatDoctorDays(warnWindow)),
			Detail:      fmt.Sprintf("%s not_after=%s", earliest.source, earliest.notAfter.Format(time.RFC3339)),
			Remediation: "schedule certificate rotation with 'vibedb cluster rotate-cert --reuse-key' and SIGHUP reload",
		}
	}
	return DoctorFinding{
		Status:  DoctorOK,
		Check:   "tls_cert_expiry",
		Target:  p.target.URL,
		Summary: fmt.Sprintf("TLS certificate valid for %.1f days", remaining.Hours()/24),
		Detail:  fmt.Sprintf("%s not_after=%s", earliest.source, earliest.notAfter.Format(time.RFC3339)),
	}
}

// tlsExpiryWindows returns the CRIT and WARN windows before notAfter. The
// --tls-crit-days and --tls-warn-days thresholds suit long-lived
// certificates; a short-lived one would sit inside them from the moment it
// was issued (the local development cluster and init-node issue 30-day
// certificates, the default WARN threshold). When the lifetime is known the
// windows are capped at the final third (WARN) and final tenth (CRIT) of it,
// the renewal point ACME clients and cert-manager use, so a certificate is
// healthy for the first two thirds of its life.
func tlsExpiryWindows(notBefore, notAfter time.Time, opts doctorOptions) (crit, warn time.Duration) {
	crit = time.Duration(opts.tlsCritDays) * 24 * time.Hour
	warn = time.Duration(opts.tlsWarnDays) * 24 * time.Hour
	if notBefore.IsZero() || !notAfter.After(notBefore) {
		return crit, warn
	}
	lifetime := notAfter.Sub(notBefore)
	return min(crit, lifetime/10), min(warn, lifetime/3)
}

func formatDoctorDays(d time.Duration) string {
	days := d.Hours() / 24
	if days == float64(int64(days)) {
		return fmt.Sprintf("%dd", int64(days))
	}
	return fmt.Sprintf("%.1fd", days)
}

// --- Check 8: Slow / Long-Running Queries & Error Rate ---

func checkQueryHealth(p targetProbe, opts doctorOptions) DoctorFinding {
	var crits []string
	var warns []string

	// Inspect active & idle-in-transaction sessions from /debug/v1/stat_activity.
	if p.activityAvail {
		for _, a := range p.activity {
			if a.State == "idle" {
				continue
			}
			ageMs := max(a.TxAgeMs, a.QueryAgeMs)
			age := time.Duration(ageMs) * time.Millisecond
			if age >= opts.slowTxCrit {
				crits = append(crits, fmt.Sprintf("pid=%d user=%s state=%q age=%s query=%q",
					a.PID, a.User, a.State, age.Truncate(time.Millisecond), truncateSnippet(a.Query, 60)))
			} else if age >= opts.slowTxWarn {
				warns = append(warns, fmt.Sprintf("pid=%d user=%s state=%q age=%s query=%q",
					a.PID, a.User, a.State, age.Truncate(time.Millisecond), truncateSnippet(a.Query, 60)))
			}
		}
	}

	// Inspect statement error rates & slow mean latency from /debug/v1/stat_statements.
	var totalCalls, totalErrors uint64
	if p.statementsAvail {
		for _, s := range p.statements {
			totalCalls += s.Calls
			totalErrors += s.Errors
			meanDur := time.Duration(s.MeanExecTimeNs)
			if s.Calls > 0 && meanDur >= opts.slowTxWarn {
				warns = append(warns, fmt.Sprintf("slow fingerprint query_id=%d mean=%s query=%q",
					s.QueryID, meanDur.Truncate(time.Millisecond), truncateSnippet(s.NormalizedQuery, 60)))
			}
		}
	} else {
		// Fallback to Prometheus statement counters when debug JSON endpoint is not mounted.
		if calls, okC := firstMetricValue(p.metrics, "vibedb_stat_statements_calls_total"); okC {
			totalCalls = uint64(calls)
		}
		if errs, okE := firstMetricValue(p.metrics, "vibedb_stat_statements_errors_total"); okE {
			totalErrors = uint64(errs)
		}
	}

	if totalCalls >= 10 {
		rate := float64(totalErrors) / float64(totalCalls)
		if rate >= opts.errorRateCrit {
			crits = append(crits, fmt.Sprintf("query error rate %.1f%% (%d/%d) >= %.0f%%", rate*100, totalErrors, totalCalls, opts.errorRateCrit*100))
		} else if rate >= opts.errorRateWarn {
			warns = append(warns, fmt.Sprintf("query error rate %.1f%% (%d/%d) >= %.0f%%", rate*100, totalErrors, totalCalls, opts.errorRateWarn*100))
		}
	}

	if aborted, ok := metricWithLabel(p.metrics, "vibedb_pgwire_sessions", "state", "idle_in_transaction_aborted"); ok && aborted > 0 {
		warns = append(warns, fmt.Sprintf("%.0f idle_in_transaction_aborted session(s)", aborted))
	}
	if dropped, ok := firstMetricValue(p.metrics, "vibedb_otel_spans_dropped_total"); ok && dropped > 0 {
		warns = append(warns, fmt.Sprintf("OTel exporter dropped %.0f span(s)", dropped))
	}

	if len(crits) > 0 {
		return DoctorFinding{
			Status:      DoctorCRIT,
			Check:       "query_health",
			Target:      p.target.URL,
			Summary:     "stuck transactions or critical query error rate detected",
			Detail:      strings.Join(append(crits, warns...), "; "),
			Remediation: "inspect '/debug/v1/stat_activity?cluster=true' and '/debug/v1/stat_statements?cluster=true'; cancel stuck sessions or address failing queries",
		}
	}
	if len(warns) > 0 {
		return DoctorFinding{
			Status:      DoctorWARN,
			Check:       "query_health",
			Target:      p.target.URL,
			Summary:     "slow queries or elevated query error rate detected",
			Detail:      strings.Join(warns, "; "),
			Remediation: "review top slow/failing fingerprints via '/debug/v1/stat_statements?sort=total_time'",
		}
	}
	return DoctorFinding{
		Status:  DoctorOK,
		Check:   "query_health",
		Target:  p.target.URL,
		Summary: "query latency, active transactions, and error rates healthy",
	}
}

func truncateSnippet(s string, maxLen int) string {
	s = strings.Join(strings.Fields(s), " ")
	if len(s) <= maxLen {
		return s
	}
	return s[:maxLen-3] + "..."
}

// --- Zero-Dependency Prometheus Text Exposition Parser ---

type promSample struct {
	name   string
	labels map[string]string
	value  float64
}

func parsePrometheusText(body []byte) []promSample {
	var samples []promSample
	scanner := bufio.NewScanner(strings.NewReader(string(body)))
	scanner.Buffer(make([]byte, 64*1024), 4*1024*1024)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" || line[0] == '#' {
			continue
		}
		if sample, ok := parsePrometheusLine(line); ok {
			samples = append(samples, sample)
		}
	}
	return samples
}

func parsePrometheusLine(line string) (promSample, bool) {
	var name string
	var labels map[string]string
	var rest string

	if brace := strings.IndexByte(line, '{'); brace >= 0 {
		name = strings.TrimSpace(line[:brace])
		closeBrace := findClosingLabelBrace(line, brace+1)
		if closeBrace < 0 {
			return promSample{}, false
		}
		labels = parsePrometheusLabels(line[brace+1 : closeBrace])
		rest = strings.TrimSpace(line[closeBrace+1:])
	} else {
		fields := strings.Fields(line)
		if len(fields) < 2 {
			return promSample{}, false
		}
		name = fields[0]
		rest = fields[1]
	}

	if name == "" || rest == "" {
		return promSample{}, false
	}
	valFields := strings.Fields(rest)
	if len(valFields) == 0 {
		return promSample{}, false
	}
	val, err := strconv.ParseFloat(valFields[0], 64)
	if err != nil {
		return promSample{}, false
	}
	return promSample{name: name, labels: labels, value: val}, true
}

func findClosingLabelBrace(line string, start int) int {
	inQuote := false
	escaped := false
	for i := start; i < len(line); i++ {
		c := line[i]
		if escaped {
			escaped = false
			continue
		}
		if c == '\\' && inQuote {
			escaped = true
			continue
		}
		if c == '"' {
			inQuote = !inQuote
			continue
		}
		if c == '}' && !inQuote {
			return i
		}
	}
	return -1
}

func parsePrometheusLabels(raw string) map[string]string {
	labels := make(map[string]string)
	i := 0
	n := len(raw)
	for i < n {
		for i < n && (raw[i] == ' ' || raw[i] == '\t' || raw[i] == ',') {
			i++
		}
		if i >= n {
			break
		}
		eq := strings.IndexByte(raw[i:], '=')
		if eq <= 0 {
			break
		}
		key := strings.TrimSpace(raw[i : i+eq])
		i += eq + 1
		for i < n && (raw[i] == ' ' || raw[i] == '\t') {
			i++
		}
		if i >= n || raw[i] != '"' {
			break
		}
		i++ // skip opening "
		var val strings.Builder
		for i < n {
			if raw[i] == '\\' && i+1 < n {
				switch raw[i+1] {
				case 'n':
					val.WriteByte('\n')
				case '\\':
					val.WriteByte('\\')
				case '"':
					val.WriteByte('"')
				default:
					val.WriteByte(raw[i+1])
				}
				i += 2
				continue
			}
			if raw[i] == '"' {
				i++
				break
			}
			val.WriteByte(raw[i])
			i++
		}
		labels[key] = val.String()
	}
	return labels
}

func findMetrics(samples []promSample, name string) []promSample {
	var out []promSample
	for _, s := range samples {
		if s.name == name {
			out = append(out, s)
		}
	}
	return out
}

func firstMetricValue(samples []promSample, names ...string) (float64, bool) {
	for _, name := range names {
		for _, s := range samples {
			if s.name == name {
				return s.value, true
			}
		}
	}
	return 0, false
}

func metricWithLabel(samples []promSample, name, labelKey, labelVal string) (float64, bool) {
	for _, s := range samples {
		if s.name == name && s.labels[labelKey] == labelVal {
			return s.value, true
		}
	}
	return 0, false
}

// --- Human-Readable Scannable Report Output ---

func writeDoctorReportText(w io.Writer, report DoctorReport) {
	fmt.Fprintf(w, "VibeDB Cluster Doctor — %s (targets=%d ok=%d warn=%d crit=%d)\n",
		report.Overall, len(report.Targets), report.Counts.OK, report.Counts.Warn, report.Counts.Crit)
	fmt.Fprintln(w, strings.Repeat("-", 78))
	for _, f := range report.Findings {
		fmt.Fprintf(w, "[%-4s] %-18s %-28s %s\n", f.Status, f.Check, f.Target, f.Summary)
		if f.Detail != "" {
			fmt.Fprintf(w, "       detail: %s\n", f.Detail)
		}
		if f.Remediation != "" && f.Status != DoctorOK {
			fmt.Fprintf(w, "       fix:    %s\n", f.Remediation)
		}
	}
}
