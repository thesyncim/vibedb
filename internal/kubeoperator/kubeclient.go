package kubeoperator

import (
	"bufio"
	"bytes"
	"cmp"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const (
	defaultInClusterTokenPath = "/var/run/secrets/kubernetes.io/serviceaccount/token"
	defaultInClusterCAPath    = "/var/run/secrets/kubernetes.io/serviceaccount/ca.crt"
	defaultKubeRequestTimeout = 30 * time.Second
	defaultKubeUserAgent      = "vibedb-operator/v1alpha1"
	maxKubeResponseBytes      = 16 << 20
	tokenRefreshInterval      = 60 * time.Second
)

// APIError represents an unsuccessful Kubernetes API HTTP response.
type APIError struct {
	StatusCode int
	Status     K8sStatus
	Body       string
}

func (e *APIError) Error() string {
	if e.Status.Message != "" {
		return fmt.Sprintf("kubernetes api error (http %d, reason=%s): %s", e.StatusCode, e.Status.Reason, e.Status.Message)
	}
	return fmt.Sprintf("kubernetes api error (http %d): %s", e.StatusCode, strings.TrimSpace(e.Body))
}

func isAPIError(err error, code int, reason string) bool {
	var apiErr *APIError
	return errors.As(err, &apiErr) && (apiErr.StatusCode == code || (reason != "" && apiErr.Status.Reason == reason))
}

// IsNotFound reports whether err represents an HTTP 404 NotFound response.
func IsNotFound(err error) bool { return isAPIError(err, http.StatusNotFound, "NotFound") }

// IsAlreadyExists reports whether err represents an HTTP 409 AlreadyExists response.
func IsAlreadyExists(err error) bool {
	return isAPIError(err, http.StatusConflict, "AlreadyExists")
}

// IsConflict reports whether err represents an HTTP 409 Conflict response.
func IsConflict(err error) bool { return isAPIError(err, http.StatusConflict, "") }

// IsGone reports whether err represents an HTTP 410 Gone (expired resourceVersion) response.
func IsGone(err error) bool { return isAPIError(err, http.StatusGone, "Expired") }

// KubeClient defines the typed Kubernetes control-plane operations required by
// the VibeDB reconciling operator.
type KubeClient interface {
	GetCluster(ctx context.Context, namespace, name string) (*VibeDBCluster, error)
	ListClusters(ctx context.Context, namespace string) (*VibeDBClusterList, error)
	WatchClusters(ctx context.Context, namespace, resourceVersion string) (<-chan WatchEvent, error)
	UpdateCluster(ctx context.Context, cluster *VibeDBCluster) (*VibeDBCluster, error)
	UpdateClusterStatus(ctx context.Context, cluster *VibeDBCluster) (*VibeDBCluster, error)

	GetStatefulSet(ctx context.Context, namespace, name string) (*StatefulSet, error)
	ApplyStatefulSet(ctx context.Context, sts *StatefulSet) (*StatefulSet, error)
	GetDeployment(ctx context.Context, namespace, name string) (*Deployment, error)
	ApplyDeployment(ctx context.Context, dep *Deployment) (*Deployment, error)
	ApplyService(ctx context.Context, svc *Service) (*Service, error)
	ApplyConfigMap(ctx context.Context, cm *ConfigMap) (*ConfigMap, error)
	GetSecret(ctx context.Context, namespace, name string) (*Secret, error)
	ApplySecret(ctx context.Context, secret *Secret) (*Secret, error)
	ApplyPodDisruptionBudget(ctx context.Context, pdb *PodDisruptionBudget) (*PodDisruptionBudget, error)
	ApplyCronJob(ctx context.Context, cj *CronJob) (*CronJob, error)
	DeleteCronJob(ctx context.Context, namespace, name string) error

	ListPods(ctx context.Context, namespace, labelSelector string) (*PodList, error)
	DeletePod(ctx context.Context, namespace, name string, gracePeriodSeconds *int64) error

	GetLease(ctx context.Context, namespace, name string) (*Lease, error)
	CreateLease(ctx context.Context, lease *Lease) (*Lease, error)
	UpdateLease(ctx context.Context, lease *Lease) (*Lease, error)
}

// KubeClientConfig configures the zero-dependency HTTP Kubernetes REST client.
type KubeClientConfig struct {
	BaseURL            string
	BearerToken        string
	BearerTokenFile    string
	CAFile             string
	CAData             []byte
	CertFile           string
	CertData           []byte
	KeyFile            string
	KeyData            []byte
	InsecureSkipVerify bool
	RequestTimeout     time.Duration
	UserAgent          string
	HTTPClient         *http.Client
}

// LoadInClusterConfig constructs a KubeClientConfig from standard Kubernetes
// in-cluster environment variables and service account volume mounts.
func LoadInClusterConfig() (KubeClientConfig, error) {
	return loadInClusterConfigFrom(
		os.Getenv("KUBERNETES_SERVICE_HOST"),
		os.Getenv("KUBERNETES_SERVICE_PORT"),
		defaultInClusterTokenPath,
		defaultInClusterCAPath,
	)
}

func loadInClusterConfigFrom(host, port, tokenPath, caPath string) (KubeClientConfig, error) {
	if host == "" || port == "" {
		return KubeClientConfig{}, errors.New("kubeclient: KUBERNETES_SERVICE_HOST and KUBERNETES_SERVICE_PORT must be set")
	}
	tokenBytes, err := os.ReadFile(tokenPath)
	if err != nil {
		return KubeClientConfig{}, fmt.Errorf("kubeclient: read service account token: %w", err)
	}
	caBytes, err := os.ReadFile(caPath)
	if err != nil {
		return KubeClientConfig{}, fmt.Errorf("kubeclient: read service account CA: %w", err)
	}
	return KubeClientConfig{
		BaseURL:         "https://" + net.JoinHostPort(host, port),
		BearerToken:     strings.TrimSpace(string(tokenBytes)),
		BearerTokenFile: tokenPath,
		CAData:          caBytes,
		CAFile:          caPath,
		RequestTimeout:  defaultKubeRequestTimeout,
		UserAgent:       defaultKubeUserAgent,
	}, nil
}

// LoadKubeconfig reads a kubeconfig file (explicit path, $KUBECONFIG, or ~/.kube/config)
// in either JSON or standard Kubernetes YAML format without external dependencies.
func LoadKubeconfig(path string) (KubeClientConfig, error) {
	resolved := strings.TrimSpace(path)
	if resolved == "" {
		for _, candidate := range filepath.SplitList(os.Getenv("KUBECONFIG")) {
			if c := strings.TrimSpace(candidate); c != "" {
				resolved = c
				break
			}
		}
	}
	if resolved == "" {
		home, err := os.UserHomeDir()
		if err != nil {
			return KubeClientConfig{}, fmt.Errorf("kubeclient: resolve home dir: %w", err)
		}
		resolved = filepath.Join(home, ".kube", "config")
	}
	raw, err := os.ReadFile(resolved)
	if err != nil {
		return KubeClientConfig{}, fmt.Errorf("kubeclient: read kubeconfig %q: %w", resolved, err)
	}
	return parseKubeconfig(raw, filepath.Dir(resolved))
}

type kubeconfigCluster struct {
	Name    string `json:"name"`
	Cluster struct {
		Server                   string `json:"server"`
		CertificateAuthority     string `json:"certificate-authority"`
		CertificateAuthorityData string `json:"certificate-authority-data"`
		InsecureSkipTLSVerify    bool   `json:"insecure-skip-tls-verify"`
	} `json:"cluster"`
}

type kubeconfigContext struct {
	Name    string `json:"name"`
	Context struct {
		Cluster   string `json:"cluster"`
		User      string `json:"user"`
		Namespace string `json:"namespace"`
	} `json:"context"`
}

type kubeconfigUser struct {
	Name string `json:"name"`
	User struct {
		Token                 string `json:"token"`
		ClientCertificate     string `json:"client-certificate"`
		ClientCertificateData string `json:"client-certificate-data"`
		ClientKey             string `json:"client-key"`
		ClientKeyData         string `json:"client-key-data"`
	} `json:"user"`
}

type kubeconfigDoc struct {
	CurrentContext string              `json:"current-context"`
	Clusters       []kubeconfigCluster `json:"clusters"`
	Contexts       []kubeconfigContext `json:"contexts"`
	Users          []kubeconfigUser    `json:"users"`
}

func decodeBase64OrPath(baseDir, b64, path, field string) ([]byte, string, error) {
	if b64 != "" {
		raw, err := base64.StdEncoding.DecodeString(b64)
		if err != nil {
			return nil, "", fmt.Errorf("kubeclient: decode %s: %w", field, err)
		}
		return raw, "", nil
	}
	if path != "" && !filepath.IsAbs(path) && baseDir != "" {
		return nil, filepath.Join(baseDir, path), nil
	}
	return nil, path, nil
}

func parseKubeconfig(raw []byte, baseDir string) (KubeClientConfig, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return KubeClientConfig{}, errors.New("kubeclient: empty kubeconfig")
	}
	var doc kubeconfigDoc
	var err error
	if trimmed[0] == '{' {
		if err = json.Unmarshal(trimmed, &doc); err != nil {
			return KubeClientConfig{}, fmt.Errorf("kubeclient: parse JSON kubeconfig: %w", err)
		}
	} else if doc, err = parseKubeconfigYAML(trimmed); err != nil {
		return KubeClientConfig{}, err
	}
	if len(doc.Clusters) == 0 {
		return KubeClientConfig{}, errors.New("kubeclient: kubeconfig has no clusters")
	}
	var clusterName, userName string
	switch {
	case doc.CurrentContext != "":
		i := slices.IndexFunc(doc.Contexts, func(c kubeconfigContext) bool { return c.Name == doc.CurrentContext })
		if i < 0 || doc.Contexts[i].Context.Cluster == "" {
			return KubeClientConfig{}, fmt.Errorf("kubeclient: current-context %q not found", doc.CurrentContext)
		}
		clusterName, userName = doc.Contexts[i].Context.Cluster, doc.Contexts[i].Context.User
	case len(doc.Contexts) > 0:
		clusterName, userName = doc.Contexts[0].Context.Cluster, doc.Contexts[0].Context.User
	default:
		clusterName = doc.Clusters[0].Name
		if len(doc.Users) > 0 {
			userName = doc.Users[0].Name
		}
	}
	cfg := KubeClientConfig{RequestTimeout: defaultKubeRequestTimeout, UserAgent: defaultKubeUserAgent}
	ci := slices.IndexFunc(doc.Clusters, func(cl kubeconfigCluster) bool { return cl.Name == clusterName })
	if ci < 0 || doc.Clusters[ci].Cluster.Server == "" {
		return KubeClientConfig{}, fmt.Errorf("kubeclient: cluster %q missing server URL", clusterName)
	}
	cl := doc.Clusters[ci].Cluster
	cfg.BaseURL = strings.TrimRight(cl.Server, "/")
	cfg.InsecureSkipVerify = cl.InsecureSkipTLSVerify
	if cfg.CAData, cfg.CAFile, err = decodeBase64OrPath(baseDir, cl.CertificateAuthorityData, cl.CertificateAuthority, "certificate-authority-data"); err != nil {
		return KubeClientConfig{}, err
	}
	if ui := slices.IndexFunc(doc.Users, func(u kubeconfigUser) bool { return u.Name == userName }); ui >= 0 {
		u := doc.Users[ui].User
		cfg.BearerToken = u.Token
		if cfg.CertData, cfg.CertFile, err = decodeBase64OrPath(baseDir, u.ClientCertificateData, u.ClientCertificate, "client-certificate-data"); err != nil {
			return KubeClientConfig{}, err
		}
		if cfg.KeyData, cfg.KeyFile, err = decodeBase64OrPath(baseDir, u.ClientKeyData, u.ClientKey, "client-key-data"); err != nil {
			return KubeClientConfig{}, err
		}
	}
	return cfg, nil
}

// parseKubeconfigYAML parses standard Kubernetes kubeconfig YAML documents using
// pure Go stdlib without external YAML dependencies.
func parseKubeconfigYAML(raw []byte) (kubeconfigDoc, error) {
	var doc kubeconfigDoc
	scanner := bufio.NewScanner(bytes.NewReader(raw))
	scanner.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)
	var section, subSection string
	for scanner.Scan() {
		line := stripYAMLComment(scanner.Text())
		trimmed := strings.TrimSpace(line)
		if trimmed == "" || trimmed == "---" {
			continue
		}
		if len(line) == len(strings.TrimLeft(line, " ")) {
			subSection, section = "", ""
			if key, val, ok := splitYAMLKV(trimmed); ok {
				switch key {
				case "current-context":
					doc.CurrentContext = unquoteYAML(val)
				case "clusters", "contexts", "users":
					section = key
				}
			}
			continue
		}
		if trimmed == "-" || strings.HasPrefix(trimmed, "- ") {
			subSection = ""
			switch section {
			case "clusters":
				doc.Clusters = append(doc.Clusters, kubeconfigCluster{})
			case "contexts":
				doc.Contexts = append(doc.Contexts, kubeconfigContext{})
			case "users":
				doc.Users = append(doc.Users, kubeconfigUser{})
			}
			if trimmed = strings.TrimSpace(strings.TrimPrefix(trimmed, "-")); trimmed == "" {
				continue
			}
		}
		key, val, ok := splitYAMLKV(trimmed)
		if !ok {
			continue
		}
		val = unquoteYAML(val)
		singular := strings.TrimSuffix(section, "s")
		if key == singular && val == "" {
			subSection = singular
			continue
		}
		isName := key == "name" && subSection != singular
		switch {
		case section == "clusters" && len(doc.Clusters) > 0:
			c := &doc.Clusters[len(doc.Clusters)-1]
			switch {
			case isName:
				c.Name = val
			case key == "server":
				c.Cluster.Server = val
			case key == "certificate-authority":
				c.Cluster.CertificateAuthority = val
			case key == "certificate-authority-data":
				c.Cluster.CertificateAuthorityData = val
			case key == "insecure-skip-tls-verify":
				c.Cluster.InsecureSkipTLSVerify = strings.EqualFold(val, "true")
			}
		case section == "contexts" && len(doc.Contexts) > 0:
			c := &doc.Contexts[len(doc.Contexts)-1]
			switch {
			case isName:
				c.Name = val
			case key == "cluster":
				c.Context.Cluster = val
			case key == "user":
				c.Context.User = val
			case key == "namespace":
				c.Context.Namespace = val
			}
		case section == "users" && len(doc.Users) > 0:
			u := &doc.Users[len(doc.Users)-1]
			switch {
			case isName:
				u.Name = val
			case key == "token":
				u.User.Token = val
			case key == "client-certificate":
				u.User.ClientCertificate = val
			case key == "client-certificate-data":
				u.User.ClientCertificateData = val
			case key == "client-key":
				u.User.ClientKey = val
			case key == "client-key-data":
				u.User.ClientKeyData = val
			}
		}
	}
	if err := scanner.Err(); err != nil {
		return kubeconfigDoc{}, fmt.Errorf("kubeclient: scan kubeconfig: %w", err)
	}
	return doc, nil
}

func stripYAMLComment(line string) string {
	inSingle := false
	inDouble := false
	for i := 0; i < len(line); i++ {
		switch line[i] {
		case '\'':
			if !inDouble {
				inSingle = !inSingle
			}
		case '"':
			if !inSingle && (i == 0 || line[i-1] != '\\') {
				inDouble = !inDouble
			}
		case '#':
			if !inSingle && !inDouble && (i == 0 || line[i-1] == ' ' || line[i-1] == '\t') {
				return line[:i]
			}
		}
	}
	return line
}

func splitYAMLKV(s string) (key, val string, ok bool) {
	idx := strings.IndexByte(s, ':')
	if idx <= 0 {
		return "", "", false
	}
	return strings.TrimSpace(s[:idx]), strings.TrimSpace(s[idx+1:]), true
}

func unquoteYAML(v string) string {
	if len(v) >= 2 {
		if (v[0] == '"' && v[len(v)-1] == '"') || (v[0] == '\'' && v[len(v)-1] == '\'') {
			return v[1 : len(v)-1]
		}
	}
	return v
}

type bearerTokenSnapshot struct {
	token      string
	authHeader string
	loaded     time.Time
}

// HTTPKubeClient implements KubeClient over Go's standard net/http library.
type HTTPKubeClient struct {
	baseURL         string
	userAgent       string
	client          *http.Client
	watchClient     *http.Client
	bearerTokenFile string

	tokenSnap      atomic.Pointer[bearerTokenSnapshot]
	tokenRefreshMu sync.Mutex
}

// NewHTTPKubeClient builds a zero-dependency Kubernetes REST client from cfg.
func NewHTTPKubeClient(cfg KubeClientConfig) (*HTTPKubeClient, error) {
	baseURL := strings.TrimRight(strings.TrimSpace(cfg.BaseURL), "/")
	if baseURL == "" {
		return nil, errors.New("kubeclient: BaseURL is required")
	}
	if _, err := url.ParseRequestURI(baseURL); err != nil {
		return nil, fmt.Errorf("kubeclient: invalid BaseURL %q: %w", baseURL, err)
	}
	timeout := defaultKubeRequestTimeout
	if cfg.RequestTimeout > 0 {
		timeout = cfg.RequestTimeout
	}
	userAgent := cmp.Or(cfg.UserAgent, defaultKubeUserAgent)

	var stdClient, watchClient *http.Client
	if cfg.HTTPClient != nil {
		stdClient = cfg.HTTPClient
		clone := *cfg.HTTPClient
		clone.Timeout = 0
		watchClient = &clone
	} else {
		tlsCfg, err := buildTLSConfig(cfg)
		if err != nil {
			return nil, err
		}
		transport := &http.Transport{
			Proxy:                 http.ProxyFromEnvironment,
			DialContext:           (&net.Dialer{Timeout: 10 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
			TLSClientConfig:       tlsCfg,
			ForceAttemptHTTP2:     true,
			MaxIdleConns:          32,
			IdleConnTimeout:       90 * time.Second,
			TLSHandshakeTimeout:   10 * time.Second,
			ExpectContinueTimeout: 1 * time.Second,
		}
		stdClient = &http.Client{Transport: transport, Timeout: timeout}
		watchClient = &http.Client{Transport: transport, Timeout: 0}
	}

	token := strings.TrimSpace(cfg.BearerToken)
	var loaded time.Time
	if token != "" {
		loaded = time.Now()
	}
	hc := &HTTPKubeClient{
		baseURL: baseURL, userAgent: userAgent,
		client: stdClient, watchClient: watchClient, bearerTokenFile: cfg.BearerTokenFile,
	}
	hc.tokenSnap.Store(&bearerTokenSnapshot{token: token, authHeader: bearerHeader(token), loaded: loaded})
	return hc, nil
}

func readPEMOrFile(data []byte, path, label string) ([]byte, error) {
	if len(data) > 0 || path == "" {
		return data, nil
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("kubeclient: read %s %q: %w", label, path, err)
	}
	return raw, nil
}

func buildTLSConfig(cfg KubeClientConfig) (*tls.Config, error) {
	tlsCfg := &tls.Config{
		MinVersion:         tls.VersionTLS12,
		InsecureSkipVerify: cfg.InsecureSkipVerify,
	}
	caPEM, err := readPEMOrFile(cfg.CAData, cfg.CAFile, "CA file")
	if err != nil {
		return nil, err
	}
	if len(caPEM) > 0 {
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(caPEM) {
			return nil, errors.New("kubeclient: failed to parse CA certificate PEM")
		}
		tlsCfg.RootCAs = pool
	}
	certPEM, err := readPEMOrFile(cfg.CertData, cfg.CertFile, "client cert")
	if err != nil {
		return nil, err
	}
	keyPEM, err := readPEMOrFile(cfg.KeyData, cfg.KeyFile, "client key")
	if err != nil {
		return nil, err
	}
	if len(certPEM) > 0 || len(keyPEM) > 0 {
		pair, err := tls.X509KeyPair(certPEM, keyPEM)
		if err != nil {
			return nil, fmt.Errorf("kubeclient: load client keypair: %w", err)
		}
		tlsCfg.Certificates = []tls.Certificate{pair}
	}
	return tlsCfg, nil
}

func (c *HTTPKubeClient) currentAuthHeader() string {
	snap := c.tokenSnap.Load()
	if c.bearerTokenFile == "" || (snap != nil && snap.token != "" && time.Since(snap.loaded) < tokenRefreshInterval) {
		if snap == nil {
			return ""
		}
		return snap.authHeader
	}
	c.tokenRefreshMu.Lock()
	defer c.tokenRefreshMu.Unlock()
	snap = c.tokenSnap.Load()
	if snap != nil && snap.token != "" && time.Since(snap.loaded) < tokenRefreshInterval {
		return snap.authHeader
	}
	raw, err := os.ReadFile(c.bearerTokenFile)
	if err != nil {
		if snap == nil {
			return ""
		}
		return snap.authHeader
	}
	fresh := strings.TrimSpace(string(raw))
	authHeader := ""
	if fresh != "" {
		authHeader = "Bearer " + fresh
	}
	c.tokenSnap.Store(&bearerTokenSnapshot{
		token:      fresh,
		authHeader: authHeader,
		loaded:     time.Now(),
	})
	return authHeader
}

func newAuthRequest(ctx context.Context, method, fullURL, userAgent, authHeader, contentType string, body io.Reader) (*http.Request, error) {
	req, err := http.NewRequestWithContext(ctx, method, fullURL, body)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Accept", "application/json")
	if userAgent != "" {
		req.Header.Set("User-Agent", userAgent)
	}
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	if authHeader != "" {
		req.Header.Set("Authorization", authHeader)
	}
	return req, nil
}

func doHTTPJSON(
	ctx context.Context, client *http.Client, method, fullURL, userAgent, authHeader, contentType string,
	maxBytes int64, errPrefix string, reqBody, out any, okStatus func(int) bool, onErr func(int, []byte) error,
) error {
	var bodyReader io.Reader
	if reqBody != nil {
		raw, err := json.Marshal(reqBody)
		if err != nil {
			return fmt.Errorf("%s: marshal request: %w", errPrefix, err)
		}
		bodyReader = bytes.NewReader(raw)
		if contentType == "" {
			contentType = "application/json"
		}
	} else {
		contentType = ""
	}
	req, err := newAuthRequest(ctx, method, fullURL, userAgent, authHeader, contentType, bodyReader)
	if err != nil {
		return err
	}
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	respBytes, err := io.ReadAll(io.LimitReader(resp.Body, maxBytes))
	if err != nil {
		return fmt.Errorf("%s: read response: %w", errPrefix, err)
	}
	if !okStatus(resp.StatusCode) {
		return onErr(resp.StatusCode, respBytes)
	}
	if out != nil && len(bytes.TrimSpace(respBytes)) > 0 {
		if err := json.Unmarshal(respBytes, out); err != nil {
			return fmt.Errorf("%s: decode response: %w", errPrefix, err)
		}
	}
	return nil
}

func isHTTP2xx(code int) bool { return code >= 200 && code < 300 }

func bearerHeader(token string) string {
	if token == "" {
		return ""
	}
	return "Bearer " + token
}

func (c *HTTPKubeClient) doJSON(ctx context.Context, method, path, contentType string, body any, out any) error {
	return doHTTPJSON(ctx, c.client, method, c.baseURL+path, c.userAgent, c.currentAuthHeader(),
		contentType, maxKubeResponseBytes, "kubeclient", body, out, isHTTP2xx,
		func(code int, respBytes []byte) error {
			apiErr := &APIError{StatusCode: code, Body: string(respBytes)}
			_ = json.Unmarshal(respBytes, &apiErr.Status)
			return apiErr
		})
}

// createOrPatch updates an existing Kubernetes resource via merge-patch or
// creates it via POST when absent. Handles create/patch races on 409 Conflict.
func (c *HTTPKubeClient) createOrPatch(ctx context.Context, collectionPath, itemPath string, createObj, patchObj, out any) error {
	err := c.doJSON(ctx, http.MethodPatch, itemPath, "application/merge-patch+json", patchObj, out)
	if err == nil || !IsNotFound(err) {
		return err
	}
	err = c.doJSON(ctx, http.MethodPost, collectionPath, "application/json", createObj, out)
	if err != nil && IsAlreadyExists(err) {
		return c.doJSON(ctx, http.MethodPatch, itemPath, "application/merge-patch+json", patchObj, out)
	}
	return err
}

func nsPath(apiBase, resource, namespace, name string) string {
	p := fmt.Sprintf("%s/namespaces/%s/%s", apiBase, url.PathEscape(namespace), resource)
	if name != "" {
		p += "/" + url.PathEscape(name)
	}
	return p
}

var crdAPIBase = fmt.Sprintf("/apis/%s/%s", CRDGroup, CRDVersion)

func crdTablePath(namespace string) string {
	if namespace == "" {
		return crdAPIBase + "/" + CRDPlural
	}
	return nsPath(crdAPIBase, CRDPlural, namespace, "")
}

func crdItemPath(namespace, name string) string {
	return nsPath(crdAPIBase, CRDPlural, namespace, name)
}

func getResource[T any](ctx context.Context, c *HTTPKubeClient, path string) (*T, error) {
	var out T
	if err := c.doJSON(ctx, http.MethodGet, path, "", nil, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

func mutateResource[T any](ctx context.Context, c *HTTPKubeClient, method, path string, body *T) (*T, error) {
	var out T
	if err := c.doJSON(ctx, method, path, "application/json", body, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

func applyResource[T any](ctx context.Context, c *HTTPKubeClient, apiBase, resource, namespace, name string, createObj, patchObj *T) (*T, error) {
	collection := nsPath(apiBase, resource, namespace, "")
	var out T
	if err := c.createOrPatch(ctx, collection, collection+"/"+url.PathEscape(name), createObj, patchObj, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

func (c *HTTPKubeClient) GetCluster(ctx context.Context, namespace, name string) (*VibeDBCluster, error) {
	return getResource[VibeDBCluster](ctx, c, crdItemPath(namespace, name))
}

func (c *HTTPKubeClient) ListClusters(ctx context.Context, namespace string) (*VibeDBClusterList, error) {
	return getResource[VibeDBClusterList](ctx, c, crdTablePath(namespace))
}

// WatchClusters opens an NDJSON streaming watch on VibeDBCluster objects with
// bookmark support. The returned channel closes cleanly when the stream ends or
// ctx is canceled.
func (c *HTTPKubeClient) WatchClusters(ctx context.Context, namespace, resourceVersion string) (<-chan WatchEvent, error) {
	q := url.Values{}
	q.Set("watch", "true")
	q.Set("allowWatchBookmarks", "true")
	if resourceVersion != "" {
		q.Set("resourceVersion", resourceVersion)
	}
	reqURL := c.baseURL + crdTablePath(namespace) + "?" + q.Encode()
	req, err := newAuthRequest(ctx, http.MethodGet, reqURL, c.userAgent, c.currentAuthHeader(), "", nil)
	if err != nil {
		return nil, err
	}
	resp, err := c.watchClient.Do(req)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		defer resp.Body.Close()
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
		apiErr := &APIError{StatusCode: resp.StatusCode, Body: string(body)}
		_ = json.Unmarshal(body, &apiErr.Status)
		return nil, apiErr
	}

	events := make(chan WatchEvent, 16)
	stopClose := context.AfterFunc(ctx, func() {
		_ = resp.Body.Close()
	})
	go func() {
		defer close(events)
		defer stopClose()
		defer resp.Body.Close()

		dec := json.NewDecoder(resp.Body)
		for {
			var ev WatchEvent
			if err := dec.Decode(&ev); err != nil {
				if errors.Is(err, io.EOF) || ctx.Err() != nil {
					return
				}
				select {
				case events <- WatchEvent{Type: WatchError, Err: err}:
				case <-ctx.Done():
				}
				return
			}
			if ev.Type == WatchError {
				var st K8sStatus
				if err := json.Unmarshal(ev.Object, &st); err == nil {
					ev.Status = &st
					ev.Err = &APIError{StatusCode: st.Code, Status: st}
				}
			} else if len(ev.Object) > 0 {
				var cl VibeDBCluster
				if err := json.Unmarshal(ev.Object, &cl); err == nil {
					ev.Cluster = &cl
				}
			}
			select {
			case events <- ev:
			case <-ctx.Done():
				return
			}
		}
	}()
	return events, nil
}

func (c *HTTPKubeClient) UpdateCluster(ctx context.Context, cluster *VibeDBCluster) (*VibeDBCluster, error) {
	return mutateResource(ctx, c, http.MethodPut, crdItemPath(cluster.Metadata.Namespace, cluster.Metadata.Name), cluster)
}

func (c *HTTPKubeClient) UpdateClusterStatus(ctx context.Context, cluster *VibeDBCluster) (*VibeDBCluster, error) {
	return mutateResource(ctx, c, http.MethodPut, crdItemPath(cluster.Metadata.Namespace, cluster.Metadata.Name)+"/status", cluster)
}

func (c *HTTPKubeClient) GetStatefulSet(ctx context.Context, namespace, name string) (*StatefulSet, error) {
	return getResource[StatefulSet](ctx, c, nsPath("/apis/apps/v1", "statefulsets", namespace, name))
}

func (c *HTTPKubeClient) ApplyStatefulSet(ctx context.Context, sts *StatefulSet) (*StatefulSet, error) {
	// VolumeClaimTemplates is immutable on existing StatefulSets; omit it from merge patches.
	patchCopy := *sts
	patchCopy.Spec.VolumeClaimTemplates = nil
	return applyResource(ctx, c, "/apis/apps/v1", "statefulsets", sts.Metadata.Namespace, sts.Metadata.Name, sts, &patchCopy)
}

func (c *HTTPKubeClient) GetDeployment(ctx context.Context, namespace, name string) (*Deployment, error) {
	return getResource[Deployment](ctx, c, nsPath("/apis/apps/v1", "deployments", namespace, name))
}

func (c *HTTPKubeClient) ApplyDeployment(ctx context.Context, dep *Deployment) (*Deployment, error) {
	return applyResource(ctx, c, "/apis/apps/v1", "deployments", dep.Metadata.Namespace, dep.Metadata.Name, dep, dep)
}

func (c *HTTPKubeClient) ApplyService(ctx context.Context, svc *Service) (*Service, error) {
	patchCopy := *svc
	if patchCopy.Spec.ClusterIP != "None" {
		patchCopy.Spec.ClusterIP = ""
	}
	return applyResource(ctx, c, "/api/v1", "services", svc.Metadata.Namespace, svc.Metadata.Name, svc, &patchCopy)
}

func (c *HTTPKubeClient) ApplyConfigMap(ctx context.Context, cm *ConfigMap) (*ConfigMap, error) {
	return applyResource(ctx, c, "/api/v1", "configmaps", cm.Metadata.Namespace, cm.Metadata.Name, cm, cm)
}

func (c *HTTPKubeClient) GetSecret(ctx context.Context, namespace, name string) (*Secret, error) {
	return getResource[Secret](ctx, c, nsPath("/api/v1", "secrets", namespace, name))
}

func (c *HTTPKubeClient) ApplySecret(ctx context.Context, secret *Secret) (*Secret, error) {
	return applyResource(ctx, c, "/api/v1", "secrets", secret.Metadata.Namespace, secret.Metadata.Name, secret, secret)
}

func (c *HTTPKubeClient) ApplyPodDisruptionBudget(ctx context.Context, pdb *PodDisruptionBudget) (*PodDisruptionBudget, error) {
	return applyResource(ctx, c, "/apis/policy/v1", "poddisruptionbudgets", pdb.Metadata.Namespace, pdb.Metadata.Name, pdb, pdb)
}

func (c *HTTPKubeClient) ApplyCronJob(ctx context.Context, cj *CronJob) (*CronJob, error) {
	return applyResource(ctx, c, "/apis/batch/v1", "cronjobs", cj.Metadata.Namespace, cj.Metadata.Name, cj, cj)
}

func (c *HTTPKubeClient) DeleteCronJob(ctx context.Context, namespace, name string) error {
	return c.doJSON(ctx, http.MethodDelete, nsPath("/apis/batch/v1", "cronjobs", namespace, name), "", nil, nil)
}

func (c *HTTPKubeClient) ListPods(ctx context.Context, namespace, labelSelector string) (*PodList, error) {
	path := nsPath("/api/v1", "pods", namespace, "")
	if labelSelector != "" {
		path += "?labelSelector=" + url.QueryEscape(labelSelector)
	}
	return getResource[PodList](ctx, c, path)
}

func (c *HTTPKubeClient) DeletePod(ctx context.Context, namespace, name string, gracePeriodSeconds *int64) error {
	path := nsPath("/api/v1", "pods", namespace, name)
	if gracePeriodSeconds != nil {
		path += "?gracePeriodSeconds=" + strconv.FormatInt(*gracePeriodSeconds, 10)
	}
	return c.doJSON(ctx, http.MethodDelete, path, "", nil, nil)
}

func (c *HTTPKubeClient) GetLease(ctx context.Context, namespace, name string) (*Lease, error) {
	return getResource[Lease](ctx, c, nsPath("/apis/coordination.k8s.io/v1", "leases", namespace, name))
}

func (c *HTTPKubeClient) CreateLease(ctx context.Context, lease *Lease) (*Lease, error) {
	return mutateResource(ctx, c, http.MethodPost, nsPath("/apis/coordination.k8s.io/v1", "leases", lease.Metadata.Namespace, ""), lease)
}

func (c *HTTPKubeClient) UpdateLease(ctx context.Context, lease *Lease) (*Lease, error) {
	return mutateResource(ctx, c, http.MethodPut, nsPath("/apis/coordination.k8s.io/v1", "leases", lease.Metadata.Namespace, lease.Metadata.Name), lease)
}
