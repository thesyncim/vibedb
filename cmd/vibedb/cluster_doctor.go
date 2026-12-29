//go:build !norepl

package main

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"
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

	targets, err := opts.resolveTargets()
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
		if err := enc.Encode(report); err != nil {
			fmt.Fprintf(stderr, "cluster doctor: encode json: %v\n", err)
			return 1
		}
	} else {
		writeDoctorReportText(stdout, report)
	}
	return report.ExitCode
}

func clusterDoctorUsage(w io.Writer) {
	fmt.Fprintln(w, "usage: vibedb cluster doctor [--gateways <url,...>] [--shards <url,...>] [--endpoints <url,...>] [--cluster-root <dir>] [--ca-cert <pem>] [--cert <pem> --key <pem>] [--insecure-skip-verify] [--timeout 5s] [--json]")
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
