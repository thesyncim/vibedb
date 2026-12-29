//go:build !norepl

package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/thesyncim/vibedb-ext/statstatements"
)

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
