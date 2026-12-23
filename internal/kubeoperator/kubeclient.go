package kubeoperator

import (
	"bufio"
	"bytes"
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

// IsNotFound reports whether err represents an HTTP 404 NotFound response.
func IsNotFound(err error) bool {
	var apiErr *APIError
	return errors.As(err, &apiErr) && (apiErr.StatusCode == http.StatusNotFound || apiErr.Status.Reason == "NotFound")
}

// IsAlreadyExists reports whether err represents an HTTP 409 AlreadyExists response.
func IsAlreadyExists(err error) bool {
	var apiErr *APIError
	return errors.As(err, &apiErr) && (apiErr.StatusCode == http.StatusConflict || apiErr.Status.Reason == "AlreadyExists")
}

// IsConflict reports whether err represents an HTTP 409 Conflict response.
func IsConflict(err error) bool {
	var apiErr *APIError
	return errors.As(err, &apiErr) && apiErr.StatusCode == http.StatusConflict
}

// IsGone reports whether err represents an HTTP 410 Gone (expired resourceVersion) response.
func IsGone(err error) bool {
	var apiErr *APIError
	return errors.As(err, &apiErr) && (apiErr.StatusCode == http.StatusGone || apiErr.Status.Reason == "Expired")
}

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
		if env := os.Getenv("KUBECONFIG"); env != "" {
			for _, candidate := range filepath.SplitList(env) {
				if strings.TrimSpace(candidate) != "" {
					resolved = strings.TrimSpace(candidate)
					break
				}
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

type kubeconfigDoc struct {
	CurrentContext string `json:"current-context"`
	Clusters       []struct {
		Name    string `json:"name"`
		Cluster struct {
			Server                   string `json:"server"`
			CertificateAuthority     string `json:"certificate-authority"`
			CertificateAuthorityData string `json:"certificate-authority-data"`
			InsecureSkipTLSVerify    bool   `json:"insecure-skip-tls-verify"`
		} `json:"cluster"`
	} `json:"clusters"`
	Contexts []struct {
		Name    string `json:"name"`
		Context struct {
			Cluster   string `json:"cluster"`
			User      string `json:"user"`
			Namespace string `json:"namespace"`
		} `json:"context"`
	} `json:"contexts"`
	Users []struct {
		Name string `json:"name"`
		User struct {
			Token                 string `json:"token"`
			ClientCertificate     string `json:"client-certificate"`
			ClientCertificateData string `json:"client-certificate-data"`
			ClientKey             string `json:"client-key"`
			ClientKeyData         string `json:"client-key-data"`
		} `json:"user"`
	} `json:"users"`
}

func parseKubeconfig(raw []byte, baseDir string) (KubeClientConfig, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return KubeClientConfig{}, errors.New("kubeclient: empty kubeconfig")
	}
	var doc kubeconfigDoc
	if trimmed[0] == '{' {
		if err := json.Unmarshal(trimmed, &doc); err != nil {
			return KubeClientConfig{}, fmt.Errorf("kubeclient: parse JSON kubeconfig: %w", err)
		}
	} else {
		var err error
		doc, err = parseKubeconfigYAML(trimmed)
		if err != nil {
			return KubeClientConfig{}, err
		}
	}
	if len(doc.Clusters) == 0 {
		return KubeClientConfig{}, errors.New("kubeclient: kubeconfig has no clusters")
	}
	var clusterName, userName string
	if doc.CurrentContext != "" {
		for _, ctx := range doc.Contexts {
			if ctx.Name == doc.CurrentContext {
				clusterName = ctx.Context.Cluster
				userName = ctx.Context.User
				break
			}
		}
		if clusterName == "" {
			return KubeClientConfig{}, fmt.Errorf("kubeclient: current-context %q not found", doc.CurrentContext)
		}
	} else if len(doc.Contexts) > 0 {
		clusterName = doc.Contexts[0].Context.Cluster
		userName = doc.Contexts[0].Context.User
	} else {
		clusterName = doc.Clusters[0].Name
		if len(doc.Users) > 0 {
			userName = doc.Users[0].Name
		}
	}

	cfg := KubeClientConfig{
		RequestTimeout: defaultKubeRequestTimeout,
		UserAgent:      defaultKubeUserAgent,
	}
	foundCluster := false
	for _, cl := range doc.Clusters {
		if cl.Name == clusterName {
			foundCluster = true
			cfg.BaseURL = strings.TrimRight(cl.Cluster.Server, "/")
			cfg.InsecureSkipVerify = cl.Cluster.InsecureSkipTLSVerify
			if cl.Cluster.CertificateAuthorityData != "" {
				ca, err := base64.StdEncoding.DecodeString(cl.Cluster.CertificateAuthorityData)
				if err != nil {
					return KubeClientConfig{}, fmt.Errorf("kubeclient: decode certificate-authority-data: %w", err)
				}
				cfg.CAData = ca
			} else if cl.Cluster.CertificateAuthority != "" {
				cfg.CAFile = resolveRelativePath(baseDir, cl.Cluster.CertificateAuthority)
			}
			break
		}
	}
	if !foundCluster || cfg.BaseURL == "" {
		return KubeClientConfig{}, fmt.Errorf("kubeclient: cluster %q missing server URL", clusterName)
	}
	for _, u := range doc.Users {
		if u.Name == userName {
			cfg.BearerToken = u.User.Token
			if u.User.ClientCertificateData != "" {
				cert, err := base64.StdEncoding.DecodeString(u.User.ClientCertificateData)
				if err != nil {
					return KubeClientConfig{}, fmt.Errorf("kubeclient: decode client-certificate-data: %w", err)
				}
				cfg.CertData = cert
			} else if u.User.ClientCertificate != "" {
				cfg.CertFile = resolveRelativePath(baseDir, u.User.ClientCertificate)
			}
			if u.User.ClientKeyData != "" {
				key, err := base64.StdEncoding.DecodeString(u.User.ClientKeyData)
				if err != nil {
					return KubeClientConfig{}, fmt.Errorf("kubeclient: decode client-key-data: %w", err)
				}
				cfg.KeyData = key
			} else if u.User.ClientKey != "" {
				cfg.KeyFile = resolveRelativePath(baseDir, u.User.ClientKey)
			}
			break
		}
	}
	return cfg, nil
}

func resolveRelativePath(baseDir, target string) string {
	if target == "" || filepath.IsAbs(target) || baseDir == "" {
		return target
	}
	return filepath.Join(baseDir, target)
}

// parseKubeconfigYAML parses standard Kubernetes kubeconfig YAML documents using
// pure Go stdlib without external YAML dependencies.
func parseKubeconfigYAML(raw []byte) (kubeconfigDoc, error) {
	var doc kubeconfigDoc
	scanner := bufio.NewScanner(bytes.NewReader(raw))
	scanner.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)

	var section string
	var subSection string
	for scanner.Scan() {
		line := stripYAMLComment(scanner.Text())
		trimmed := strings.TrimSpace(line)
		if trimmed == "" || trimmed == "---" {
			continue
		}
		indent := len(line) - len(strings.TrimLeft(line, " "))
		if indent == 0 {
			subSection = ""
			key, val, ok := splitYAMLKV(trimmed)
			if !ok {
				continue
			}
			switch key {
			case "current-context":
				doc.CurrentContext = unquoteYAML(val)
				section = ""
			case "clusters", "contexts", "users":
				section = key
			default:
				section = ""
			}
			continue
		}
		isItem := strings.HasPrefix(trimmed, "- ") || trimmed == "-"
		if isItem {
			rest := strings.TrimSpace(strings.TrimPrefix(trimmed, "-"))
			switch section {
			case "clusters":
				doc.Clusters = append(doc.Clusters, struct {
					Name    string `json:"name"`
					Cluster struct {
						Server                   string `json:"server"`
						CertificateAuthority     string `json:"certificate-authority"`
						CertificateAuthorityData string `json:"certificate-authority-data"`
						InsecureSkipTLSVerify    bool   `json:"insecure-skip-tls-verify"`
					} `json:"cluster"`
				}{})
			case "contexts":
				doc.Contexts = append(doc.Contexts, struct {
					Name    string `json:"name"`
					Context struct {
						Cluster   string `json:"cluster"`
						User      string `json:"user"`
						Namespace string `json:"namespace"`
					} `json:"context"`
				}{})
			case "users":
				doc.Users = append(doc.Users, struct {
					Name string `json:"name"`
					User struct {
						Token                 string `json:"token"`
						ClientCertificate     string `json:"client-certificate"`
						ClientCertificateData string `json:"client-certificate-data"`
						ClientKey             string `json:"client-key"`
						ClientKeyData         string `json:"client-key-data"`
					} `json:"user"`
				}{})
			}
			subSection = ""
			if rest == "" {
				continue
			}
			trimmed = rest
		}
		key, val, ok := splitYAMLKV(trimmed)
		if !ok {
			continue
		}
		val = unquoteYAML(val)
		switch section {
		case "clusters":
			if len(doc.Clusters) == 0 {
				continue
			}
			cur := &doc.Clusters[len(doc.Clusters)-1]
			if key == "cluster" && val == "" {
				subSection = "cluster"
				continue
			}
			if key == "name" && subSection != "cluster" {
				cur.Name = val
			} else if subSection == "cluster" || key == "server" || strings.HasPrefix(key, "certificate-authority") || key == "insecure-skip-tls-verify" {
				switch key {
				case "server":
					cur.Cluster.Server = val
				case "certificate-authority":
					cur.Cluster.CertificateAuthority = val
				case "certificate-authority-data":
					cur.Cluster.CertificateAuthorityData = val
				case "insecure-skip-tls-verify":
					cur.Cluster.InsecureSkipTLSVerify = strings.EqualFold(val, "true")
				}
			}
		case "contexts":
			if len(doc.Contexts) == 0 {
				continue
			}
			cur := &doc.Contexts[len(doc.Contexts)-1]
			if key == "context" && val == "" {
				subSection = "context"
				continue
			}
			if key == "name" && subSection != "context" {
				cur.Name = val
			} else {
				switch key {
				case "cluster":
					cur.Context.Cluster = val
				case "user":
					cur.Context.User = val
				case "namespace":
					cur.Context.Namespace = val
				}
			}
		case "users":
			if len(doc.Users) == 0 {
				continue
			}
			cur := &doc.Users[len(doc.Users)-1]
			if key == "user" && val == "" {
				subSection = "user"
				continue
			}
			if key == "name" && subSection != "user" {
				cur.Name = val
			} else {
				switch key {
				case "token":
					cur.User.Token = val
				case "client-certificate":
					cur.User.ClientCertificate = val
				case "client-certificate-data":
					cur.User.ClientCertificateData = val
				case "client-key":
					cur.User.ClientKey = val
				case "client-key-data":
					cur.User.ClientKeyData = val
				}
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
	timeout := cfg.RequestTimeout
	if timeout <= 0 {
		timeout = defaultKubeRequestTimeout
	}
	userAgent := cfg.UserAgent
	if userAgent == "" {
		userAgent = defaultKubeUserAgent
	}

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
	authHeader := ""
	if token != "" {
		loaded = time.Now()
		authHeader = "Bearer " + token
	}
	hc := &HTTPKubeClient{
		baseURL:         baseURL,
		userAgent:       userAgent,
		client:          stdClient,
		watchClient:     watchClient,
		bearerTokenFile: cfg.BearerTokenFile,
	}
	hc.tokenSnap.Store(&bearerTokenSnapshot{
		token:      token,
		authHeader: authHeader,
		loaded:     loaded,
	})
	return hc, nil
}

func buildTLSConfig(cfg KubeClientConfig) (*tls.Config, error) {
	tlsCfg := &tls.Config{
		MinVersion:         tls.VersionTLS12,
		InsecureSkipVerify: cfg.InsecureSkipVerify,
	}
	caPEM := cfg.CAData
	if len(caPEM) == 0 && cfg.CAFile != "" {
		var err error
		caPEM, err = os.ReadFile(cfg.CAFile)
		if err != nil {
			return nil, fmt.Errorf("kubeclient: read CA file %q: %w", cfg.CAFile, err)
		}
	}
	if len(caPEM) > 0 {
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(caPEM) {
			return nil, errors.New("kubeclient: failed to parse CA certificate PEM")
		}
		tlsCfg.RootCAs = pool
	}
	certPEM := cfg.CertData
	if len(certPEM) == 0 && cfg.CertFile != "" {
		var err error
		certPEM, err = os.ReadFile(cfg.CertFile)
		if err != nil {
			return nil, fmt.Errorf("kubeclient: read client cert %q: %w", cfg.CertFile, err)
		}
	}
	keyPEM := cfg.KeyData
	if len(keyPEM) == 0 && cfg.KeyFile != "" {
		var err error
		keyPEM, err = os.ReadFile(cfg.KeyFile)
		if err != nil {
			return nil, fmt.Errorf("kubeclient: read client key %q: %w", cfg.KeyFile, err)
		}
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

func (c *HTTPKubeClient) doJSON(ctx context.Context, method, path, contentType string, body any, out any) error {
	var bodyReader io.Reader
	if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			return fmt.Errorf("kubeclient: marshal request: %w", err)
		}
		bodyReader = bytes.NewReader(raw)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.baseURL+path, bodyReader)
	if err != nil {
		return err
	}
	req.Header.Set("Accept", "application/json")
	req.Header.Set("User-Agent", c.userAgent)
	if body != nil {
		if contentType == "" {
			contentType = "application/json"
		}
		req.Header.Set("Content-Type", contentType)
	}
	if auth := c.currentAuthHeader(); auth != "" {
		req.Header.Set("Authorization", auth)
	}
	resp, err := c.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	respBytes, err := io.ReadAll(io.LimitReader(resp.Body, maxKubeResponseBytes))
	if err != nil {
		return fmt.Errorf("kubeclient: read response: %w", err)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		apiErr := &APIError{StatusCode: resp.StatusCode, Body: string(respBytes)}
		_ = json.Unmarshal(respBytes, &apiErr.Status)
		return apiErr
	}
	if out != nil && len(bytes.TrimSpace(respBytes)) > 0 {
		if err := json.Unmarshal(respBytes, out); err != nil {
			return fmt.Errorf("kubeclient: decode response: %w", err)
		}
	}
	return nil
}

// createOrPatch updates an existing Kubernetes resource via merge-patch or
// creates it via POST when absent. Handles create/patch races on 409 Conflict.
func (c *HTTPKubeClient) createOrPatch(ctx context.Context, collectionPath, itemPath string, createObj, patchObj, out any) error {
	err := c.doJSON(ctx, http.MethodPatch, itemPath, "application/merge-patch+json", patchObj, out)
	if err == nil {
		return nil
	}
	if !IsNotFound(err) {
		return err
	}
	err = c.doJSON(ctx, http.MethodPost, collectionPath, "application/json", createObj, out)
	if err == nil {
		return nil
	}
	if IsAlreadyExists(err) {
		return c.doJSON(ctx, http.MethodPatch, itemPath, "application/merge-patch+json", patchObj, out)
	}
	return err
}

func crdTablePath(namespace string) string {
	if namespace == "" {
		return fmt.Sprintf("/apis/%s/%s/%s", CRDGroup, CRDVersion, CRDPlural)
	}
	return fmt.Sprintf("/apis/%s/%s/namespaces/%s/%s", CRDGroup, CRDVersion, url.PathEscape(namespace), CRDPlural)
}

func crdItemPath(namespace, name string) string {
	return fmt.Sprintf("/apis/%s/%s/namespaces/%s/%s/%s",
		CRDGroup, CRDVersion, url.PathEscape(namespace), CRDPlural, url.PathEscape(name))
}

func (c *HTTPKubeClient) GetCluster(ctx context.Context, namespace, name string) (*VibeDBCluster, error) {
	var out VibeDBCluster
	if err := c.doJSON(ctx, http.MethodGet, crdItemPath(namespace, name), "", nil, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

func (c *HTTPKubeClient) ListClusters(ctx context.Context, namespace string) (*VibeDBClusterList, error) {
	var out VibeDBClusterList
	if err := c.doJSON(ctx, http.MethodGet, crdTablePath(namespace), "", nil, &out); err != nil {
		return nil, err
	}
	return &out, nil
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
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, reqURL, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Accept", "application/json")
	req.Header.Set("User-Agent", c.userAgent)
	if auth := c.currentAuthHeader(); auth != "" {
		req.Header.Set("Authorization", auth)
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
	var out VibeDBCluster
	path := crdItemPath(cluster.Metadata.Namespace, cluster.Metadata.Name)
	if err := c.doJSON(ctx, http.MethodPut, path, "application/json", cluster, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

func (c *HTTPKubeClient) UpdateClusterStatus(ctx context.Context, cluster *VibeDBCluster) (*VibeDBCluster, error) {
	var out VibeDBCluster
	path := crdItemPath(cluster.Metadata.Namespace, cluster.Metadata.Name) + "/status"
	if err := c.doJSON(ctx, http.MethodPut, path, "application/json", cluster, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

func (c *HTTPKubeClient) GetStatefulSet(ctx context.Context, namespace, name string) (*StatefulSet, error) {
	var out StatefulSet
	path := fmt.Sprintf("/apis/apps/v1/namespaces/%s/statefulsets/%s", url.PathEscape(namespace), url.PathEscape(name))
	if err := c.doJSON(ctx, http.MethodGet, path, "", nil, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

func (c *HTTPKubeClient) ApplyStatefulSet(ctx context.Context, sts *StatefulSet) (*StatefulSet, error) {
	ns := url.PathEscape(sts.Metadata.Namespace)
	name := url.PathEscape(sts.Metadata.Name)
	collection := fmt.Sprintf("/apis/apps/v1/namespaces/%s/statefulsets", ns)
	item := collection + "/" + name
	// VolumeClaimTemplates is immutable on existing StatefulSets; omit it from merge patches.
	patchCopy := *sts
	patchCopy.Spec.VolumeClaimTemplates = nil
	var out StatefulSet
	if err := c.createOrPatch(ctx, collection, item, sts, &patchCopy, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

func (c *HTTPKubeClient) GetDeployment(ctx context.Context, namespace, name string) (*Deployment, error) {
	var out Deployment
	path := fmt.Sprintf("/apis/apps/v1/namespaces/%s/deployments/%s", url.PathEscape(namespace), url.PathEscape(name))
	if err := c.doJSON(ctx, http.MethodGet, path, "", nil, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

func (c *HTTPKubeClient) ApplyDeployment(ctx context.Context, dep *Deployment) (*Deployment, error) {
	ns := url.PathEscape(dep.Metadata.Namespace)
	name := url.PathEscape(dep.Metadata.Name)
	collection := fmt.Sprintf("/apis/apps/v1/namespaces/%s/deployments", ns)
	item := collection + "/" + name
	var out Deployment
	if err := c.createOrPatch(ctx, collection, item, dep, dep, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

func (c *HTTPKubeClient) ApplyService(ctx context.Context, svc *Service) (*Service, error) {
	ns := url.PathEscape(svc.Metadata.Namespace)
	name := url.PathEscape(svc.Metadata.Name)
	collection := fmt.Sprintf("/api/v1/namespaces/%s/services", ns)
	item := collection + "/" + name
	patchCopy := *svc
	if patchCopy.Spec.ClusterIP != "None" {
		patchCopy.Spec.ClusterIP = ""
	}
	var out Service
	if err := c.createOrPatch(ctx, collection, item, svc, &patchCopy, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

func (c *HTTPKubeClient) ApplyConfigMap(ctx context.Context, cm *ConfigMap) (*ConfigMap, error) {
	ns := url.PathEscape(cm.Metadata.Namespace)
	name := url.PathEscape(cm.Metadata.Name)
	collection := fmt.Sprintf("/api/v1/namespaces/%s/configmaps", ns)
	item := collection + "/" + name
	var out ConfigMap
	if err := c.createOrPatch(ctx, collection, item, cm, cm, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

func (c *HTTPKubeClient) GetSecret(ctx context.Context, namespace, name string) (*Secret, error) {
	var out Secret
	path := fmt.Sprintf("/api/v1/namespaces/%s/secrets/%s", url.PathEscape(namespace), url.PathEscape(name))
	if err := c.doJSON(ctx, http.MethodGet, path, "", nil, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

func (c *HTTPKubeClient) ApplySecret(ctx context.Context, secret *Secret) (*Secret, error) {
	ns := url.PathEscape(secret.Metadata.Namespace)
	name := url.PathEscape(secret.Metadata.Name)
	collection := fmt.Sprintf("/api/v1/namespaces/%s/secrets", ns)
	item := collection + "/" + name
	var out Secret
	if err := c.createOrPatch(ctx, collection, item, secret, secret, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

func (c *HTTPKubeClient) ApplyPodDisruptionBudget(ctx context.Context, pdb *PodDisruptionBudget) (*PodDisruptionBudget, error) {
	ns := url.PathEscape(pdb.Metadata.Namespace)
	name := url.PathEscape(pdb.Metadata.Name)
	collection := fmt.Sprintf("/apis/policy/v1/namespaces/%s/poddisruptionbudgets", ns)
	item := collection + "/" + name
	var out PodDisruptionBudget
	if err := c.createOrPatch(ctx, collection, item, pdb, pdb, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

func (c *HTTPKubeClient) ApplyCronJob(ctx context.Context, cj *CronJob) (*CronJob, error) {
	ns := url.PathEscape(cj.Metadata.Namespace)
	name := url.PathEscape(cj.Metadata.Name)
	collection := fmt.Sprintf("/apis/batch/v1/namespaces/%s/cronjobs", ns)
	item := collection + "/" + name
	var out CronJob
	if err := c.createOrPatch(ctx, collection, item, cj, cj, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

func (c *HTTPKubeClient) DeleteCronJob(ctx context.Context, namespace, name string) error {
	path := fmt.Sprintf("/apis/batch/v1/namespaces/%s/cronjobs/%s", url.PathEscape(namespace), url.PathEscape(name))
	return c.doJSON(ctx, http.MethodDelete, path, "", nil, nil)
}

func (c *HTTPKubeClient) ListPods(ctx context.Context, namespace, labelSelector string) (*PodList, error) {
	path := fmt.Sprintf("/api/v1/namespaces/%s/pods", url.PathEscape(namespace))
	if labelSelector != "" {
		path += "?labelSelector=" + url.QueryEscape(labelSelector)
	}
	var out PodList
	if err := c.doJSON(ctx, http.MethodGet, path, "", nil, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

func (c *HTTPKubeClient) DeletePod(ctx context.Context, namespace, name string, gracePeriodSeconds *int64) error {
	path := fmt.Sprintf("/api/v1/namespaces/%s/pods/%s", url.PathEscape(namespace), url.PathEscape(name))
	if gracePeriodSeconds != nil {
		path += "?gracePeriodSeconds=" + strconv.FormatInt(*gracePeriodSeconds, 10)
	}
	return c.doJSON(ctx, http.MethodDelete, path, "", nil, nil)
}

func (c *HTTPKubeClient) GetLease(ctx context.Context, namespace, name string) (*Lease, error) {
	var out Lease
	path := fmt.Sprintf("/apis/coordination.k8s.io/v1/namespaces/%s/leases/%s", url.PathEscape(namespace), url.PathEscape(name))
	if err := c.doJSON(ctx, http.MethodGet, path, "", nil, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

func (c *HTTPKubeClient) CreateLease(ctx context.Context, lease *Lease) (*Lease, error) {
	var out Lease
	path := fmt.Sprintf("/apis/coordination.k8s.io/v1/namespaces/%s/leases", url.PathEscape(lease.Metadata.Namespace))
	if err := c.doJSON(ctx, http.MethodPost, path, "application/json", lease, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

func (c *HTTPKubeClient) UpdateLease(ctx context.Context, lease *Lease) (*Lease, error) {
	var out Lease
	path := fmt.Sprintf("/apis/coordination.k8s.io/v1/namespaces/%s/leases/%s",
		url.PathEscape(lease.Metadata.Namespace), url.PathEscape(lease.Metadata.Name))
	if err := c.doJSON(ctx, http.MethodPut, path, "application/json", lease, &out); err != nil {
		return nil, err
	}
	return &out, nil
}
