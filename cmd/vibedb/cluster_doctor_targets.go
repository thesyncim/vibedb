//go:build !norepl

package main

import (
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strings"

	"github.com/thesyncim/vibekit/bytemap"
)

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

func (opts *doctorOptions) resolveTargets() ([]doctorTarget, error) {
	hasTLS := opts.caCert != "" || opts.clientCert != "" || opts.clientKey != ""
	defaultScheme := "http"
	if hasTLS {
		defaultScheme = "https"
	}

	order := make([]string, 0)
	var roleIdx bytemap.Table[uint32]
	roles := make([]doctorTargetRole, 0)
	add := func(raw string, role doctorTargetRole) error {
		u, err := normalizeEndpointURL(raw, defaultScheme)
		if err != nil {
			return err
		}
		if idx, exists := roleIdx.GetString(u); exists {
			roles[idx] |= role
			return nil
		}
		roleIdx.PutString(u, uint32(len(roles)))
		roles = append(roles, role)
		order = append(order, u)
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

	for _, tok := range parseCSVEndpoints(opts.gateways) {
		if err := add(tok, roleGateway); err != nil {
			return nil, err
		}
	}
	for _, tok := range parseCSVEndpoints(opts.shards) {
		if err := add(tok, roleShard); err != nil {
			return nil, err
		}
	}
	for _, tok := range parseCSVEndpoints(opts.endpoints) {
		if err := add(tok, roleGateway|roleShard); err != nil {
			return nil, err
		}
	}

	out := make([]doctorTarget, 0, len(order))
	for i, u := range order {
		out = append(out, doctorTarget{URL: u, Role: roles[i]})
	}
	return out, nil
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
