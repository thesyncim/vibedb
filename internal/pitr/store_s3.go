package pitr

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"crypto/x509"
	"encoding/hex"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"math"
	"math/rand/v2"
	"net"
	"net/http"
	"net/url"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"time"
)

const (
	emptyPayloadSHA256 = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
	s3ServiceName      = "s3"
	sigV4Algorithm     = "AWS4-HMAC-SHA256"
	sigV4Terminator    = "aws4_request"

	// DefaultS3RequestTimeout bounds end-to-end S3 HTTP requests when
	// S3Config.RequestTimeout is zero.
	DefaultS3RequestTimeout = 60 * time.Second
	// DefaultS3DialTimeout bounds TCP connection establishment.
	DefaultS3DialTimeout = 10 * time.Second
	// DefaultS3TLSHandshakeTimeout bounds TLS handshakes.
	DefaultS3TLSHandshakeTimeout = 10 * time.Second
	// DefaultS3ResponseHeaderTimeout bounds waiting for response headers.
	DefaultS3ResponseHeaderTimeout = 30 * time.Second
	// DefaultS3IdleConnTimeout bounds idle keep-alive connections.
	DefaultS3IdleConnTimeout = 90 * time.Second
	// DefaultS3MaxIdleConns bounds total pooled idle connections in the default transport.
	DefaultS3MaxIdleConns = 64
	// DefaultS3MaxIdleConnsPerHost bounds pooled idle connections per S3 host
	// (preventing Go's default of 2 from causing constant TCP+TLS re-handshakes).
	DefaultS3MaxIdleConnsPerHost = 64
	// DefaultS3MaxAttempts is the total number of attempts (initial + retries)
	// for retryable S3 failures when S3Config.MaxAttempts is zero.
	DefaultS3MaxAttempts = 4
	// DefaultS3RetryBaseBackoff is the initial exponential backoff duration when
	// S3Config.RetryBaseBackoff is zero.
	DefaultS3RetryBaseBackoff = 100 * time.Millisecond
	// DefaultS3RetryMaxBackoff caps exponential backoff and Retry-After waits.
	DefaultS3RetryMaxBackoff = 5 * time.Second
	// DefaultS3MaxGetBytes caps S3 GET response bodies so a misbehaving endpoint
	// cannot OOM the process. Sized above DefaultMaxDecompressedSize (64 MiB)
	// plus framing overhead.
	DefaultS3MaxGetBytes int64 = DefaultMaxDecompressedSize + 1<<20
	// DefaultS3MaxListBytes caps a single ListObjectsV2 XML response page (16 MiB).
	DefaultS3MaxListBytes int64 = 16 << 20
	// s3MaxErrorDrainBytes caps body draining on error or empty-body responses.
	s3MaxErrorDrainBytes int64 = 64 << 10
)

// S3Config configures a pure-Go AWS SigV4 S3-compatible ObjectStore.
type S3Config struct {
	Endpoint              string
	Region                string
	Bucket                string
	Prefix                string
	AccessKeyID           string
	SecretAccessKey       string
	SessionToken          string
	UsePathStyle          bool
	Transport             http.RoundTripper
	Now                   func() time.Time
	RequestTimeout        time.Duration
	ResponseHeaderTimeout time.Duration
	MaxGetBytes           int64
	MaxListBytes          int64
	MaxAttempts           int
	RetryBaseBackoff      time.Duration
	RetryMaxBackoff       time.Duration
	// Optional resilience controls (zero values preserve default behavior).
	Retry          RetryPolicy
	BytesPerSecond int64
	BurstBytes     int64
	MaxConcurrency int
}

type sigV4KeyCacheEntry struct {
	dateStamp string
	key       [sha256.Size]byte
}

// S3Store is a pure-Go, zero-external-dependency S3-compatible ObjectStore
// implementing AWS Signature Version 4 (SigV4).
type S3Store struct {
	endpoint         *url.URL
	region           string
	bucket           string
	prefix           string
	accessKeyID      string
	secretAccessKey  string
	sessionToken     string
	usePathStyle     bool
	client           *http.Client
	now              func() time.Time
	sleep            func(context.Context, time.Duration) error
	requestTimeout   time.Duration
	maxGetBytes      int64
	maxListBytes     int64
	maxAttempts      int
	retryBaseBackoff time.Duration
	retryMaxBackoff  time.Duration
	signingKey       atomic.Pointer[sigV4KeyCacheEntry]
	limiter          *RateLimiter
	sem              chan struct{}
}

// NewS3Store validates cfg and creates a new S3Store.
func NewS3Store(cfg S3Config) (*S3Store, error) {
	if strings.TrimSpace(cfg.Endpoint) == "" {
		return nil, fmt.Errorf("pitr: s3 endpoint is required")
	}
	if strings.TrimSpace(cfg.Region) == "" {
		return nil, fmt.Errorf("pitr: s3 region is required")
	}
	if strings.TrimSpace(cfg.Bucket) == "" {
		return nil, fmt.Errorf("pitr: s3 bucket is required")
	}
	if strings.ContainsAny(cfg.Bucket, "/\\\x00 \t\r\n") || cfg.Bucket == "." || cfg.Bucket == ".." {
		return nil, fmt.Errorf("%w: invalid s3 bucket %q", ErrInvalidKey, cfg.Bucket)
	}
	if strings.TrimSpace(cfg.AccessKeyID) == "" || strings.TrimSpace(cfg.SecretAccessKey) == "" {
		return nil, fmt.Errorf("pitr: s3 credentials are required")
	}
	if cfg.Prefix != "" {
		if err := ValidatePrefix(cfg.Prefix); err != nil {
			return nil, fmt.Errorf("pitr: invalid s3 prefix: %w", err)
		}
	}

	rawEndpoint := strings.TrimSpace(cfg.Endpoint)
	if !strings.Contains(rawEndpoint, "://") {
		rawEndpoint = "https://" + rawEndpoint
	}
	parsed, err := url.Parse(rawEndpoint)
	if err != nil || parsed.Host == "" {
		return nil, fmt.Errorf("pitr: invalid s3 endpoint %q", cfg.Endpoint)
	}
	parsed.Path = strings.TrimSuffix(parsed.Path, "/")

	transport := cfg.Transport
	if transport == nil {
		respHeaderTimeout := cfg.ResponseHeaderTimeout
		if respHeaderTimeout <= 0 {
			respHeaderTimeout = DefaultS3ResponseHeaderTimeout
		}
		transport = &http.Transport{
			Proxy: http.ProxyFromEnvironment,
			DialContext: (&net.Dialer{
				Timeout:   DefaultS3DialTimeout,
				KeepAlive: 30 * time.Second,
			}).DialContext,
			ForceAttemptHTTP2:     true,
			MaxIdleConns:          DefaultS3MaxIdleConns,
			MaxIdleConnsPerHost:   DefaultS3MaxIdleConnsPerHost,
			IdleConnTimeout:       DefaultS3IdleConnTimeout,
			TLSHandshakeTimeout:   DefaultS3TLSHandshakeTimeout,
			ExpectContinueTimeout: 1 * time.Second,
			ResponseHeaderTimeout: respHeaderTimeout,
		}
	}
	reqTimeout := cfg.RequestTimeout
	if reqTimeout <= 0 {
		reqTimeout = DefaultS3RequestTimeout
	}
	maxGetBytes := cfg.MaxGetBytes
	if maxGetBytes <= 0 {
		maxGetBytes = DefaultS3MaxGetBytes
	}
	maxListBytes := cfg.MaxListBytes
	if maxListBytes <= 0 {
		maxListBytes = DefaultS3MaxListBytes
	}
	maxAttempts := cfg.MaxAttempts
	if maxAttempts <= 0 && cfg.Retry.MaxAttempts > 0 {
		maxAttempts = cfg.Retry.MaxAttempts
	}
	if maxAttempts <= 0 {
		maxAttempts = DefaultS3MaxAttempts
	}
	retryBaseBackoff := cfg.RetryBaseBackoff
	if retryBaseBackoff <= 0 && cfg.Retry.InitialDelay > 0 {
		retryBaseBackoff = cfg.Retry.InitialDelay
	}
	if retryBaseBackoff <= 0 {
		retryBaseBackoff = DefaultS3RetryBaseBackoff
	}
	retryMaxBackoff := cfg.RetryMaxBackoff
	if retryMaxBackoff <= 0 && cfg.Retry.MaxDelay > 0 {
		retryMaxBackoff = cfg.Retry.MaxDelay
	}
	if retryMaxBackoff <= 0 {
		retryMaxBackoff = DefaultS3RetryMaxBackoff
	}
	if retryBaseBackoff > retryMaxBackoff {
		retryMaxBackoff = retryBaseBackoff
	}
	nowFn := cfg.Now
	if nowFn == nil {
		nowFn = func() time.Time { return time.Now().UTC() }
	}

	prefix := cfg.Prefix
	if prefix != "" && !strings.HasSuffix(prefix, "/") {
		prefix += "/"
	}

	var sem chan struct{}
	if cfg.MaxConcurrency > 0 {
		c := cfg.MaxConcurrency
		if c > maxStoreConcurrency {
			c = maxStoreConcurrency
		}
		sem = make(chan struct{}, c)
	}

	return &S3Store{
		endpoint:        parsed,
		region:          cfg.Region,
		bucket:          cfg.Bucket,
		prefix:          prefix,
		accessKeyID:     cfg.AccessKeyID,
		secretAccessKey: cfg.SecretAccessKey,
		sessionToken:    cfg.SessionToken,
		usePathStyle:    cfg.UsePathStyle,
		client: &http.Client{
			Transport: transport,
			Timeout:   reqTimeout,
		},
		now:              nowFn,
		sleep:            sleepContext,
		requestTimeout:   reqTimeout,
		maxGetBytes:      maxGetBytes,
		maxListBytes:     maxListBytes,
		maxAttempts:      maxAttempts,
		retryBaseBackoff: retryBaseBackoff,
		retryMaxBackoff:  retryMaxBackoff,
		limiter:          NewRateLimiter(cfg.BytesPerSecond, cfg.BurstBytes),
		sem:              sem,
	}, nil
}

func (s *S3Store) acquire(ctx context.Context) (func(), error) {
	if s.sem == nil {
		if ctx != nil {
			return func() {}, ctx.Err()
		}
		return func() {}, nil
	}
	select {
	case s.sem <- struct{}{}:
		return func() { <-s.sem }, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (s *S3Store) fullKey(key string) string {
	if s.prefix == "" {
		return key
	}
	return s.prefix + key
}

func (s *S3Store) stripPrefix(full string) (string, bool) {
	if s.prefix == "" {
		return full, true
	}
	if !strings.HasPrefix(full, s.prefix) {
		return "", false
	}
	return strings.TrimPrefix(full, s.prefix), true
}

func (s *S3Store) buildURL(objectKey string, query url.Values) (*url.URL, string) {
	u := *s.endpoint
	var pathBuilder strings.Builder
	if s.usePathStyle {
		if u.Path != "" {
			pathBuilder.WriteString(u.Path)
		}
		pathBuilder.WriteByte('/')
		pathBuilder.WriteString(s.bucket)
		if objectKey != "" {
			pathBuilder.WriteByte('/')
			pathBuilder.WriteString(objectKey)
		}
	} else {
		u.Host = s.bucket + "." + u.Host
		if u.Path != "" {
			pathBuilder.WriteString(u.Path)
		}
		pathBuilder.WriteByte('/')
		if objectKey != "" {
			pathBuilder.WriteString(objectKey)
		}
	}
	rawPath := pathBuilder.String()
	u.Path = rawPath
	u.RawPath = awsURIEncode(rawPath, false)
	if len(query) > 0 {
		u.RawQuery = canonicalQueryString(query)
	} else {
		u.RawQuery = ""
	}
	return &u, rawPath
}

func (s *S3Store) getSigningKey(dateStamp string) []byte {
	if cached := s.signingKey.Load(); cached != nil && cached.dateStamp == dateStamp {
		return cached.key[:]
	}
	derived := deriveSigV4SigningKey(s.secretAccessKey, dateStamp, s.region, s3ServiceName)
	entry := &sigV4KeyCacheEntry{dateStamp: dateStamp}
	copy(entry.key[:], derived)
	s.signingKey.Store(entry)
	return entry.key[:]
}

func (s *S3Store) newSignedRequest(ctx context.Context, method, objectKey string, query url.Values, body []byte, precomputedSHA256 string) (*http.Request, error) {
	u, rawPath := s.buildURL(objectKey, query)

	var bodyReader io.Reader
	payloadHash := emptyPayloadSHA256
	if precomputedSHA256 != "" {
		if !isValidSHA256Hex(precomputedSHA256) {
			return nil, fmt.Errorf("%w: invalid precomputed sha256 digest", ErrCorrupted)
		}
		if len(body) > 0 {
			bodyReader = bytes.NewReader(body)
			payloadHash = precomputedSHA256
		} else if precomputedSHA256 != emptyPayloadSHA256 {
			return nil, fmt.Errorf("%w: precomputed sha256 does not match empty payload", ErrCorrupted)
		}
	} else if len(body) > 0 {
		bodyReader = bytes.NewReader(body)
		sum := sha256.Sum256(body)
		payloadHash = hex.EncodeToString(sum[:])
	}

	req, err := http.NewRequestWithContext(ctx, method, u.String(), bodyReader)
	if err != nil {
		return nil, err
	}
	req.URL.Path = rawPath
	req.URL.RawPath = awsURIEncode(rawPath, false)
	req.Host = u.Host
	if len(body) > 0 {
		req.ContentLength = int64(len(body))
	}
	if s.sessionToken != "" {
		req.Header.Set("X-Amz-Security-Token", s.sessionToken)
	}

	now := s.now().UTC()
	dateStamp := now.Format("20060102")
	signingKey := s.getSigningKey(dateStamp)
	signV4WithKey(req, payloadHash, s.accessKeyID, signingKey, s.region, now, dateStamp)
	return req, nil
}

func isRetryableS3Status(code int) bool {
	switch code {
	case http.StatusTooManyRequests,
		http.StatusInternalServerError,
		http.StatusBadGateway,
		http.StatusServiceUnavailable,
		http.StatusGatewayTimeout:
		return true
	default:
		return false
	}
}

func isRetryableS3Error(ctx context.Context, err error) bool {
	if err == nil || ctx.Err() != nil {
		return false
	}
	if errors.Is(err, context.Canceled) {
		return false
	}
	var (
		unknownAuth x509.UnknownAuthorityError
		certInvalid x509.CertificateInvalidError
		hostErr     x509.HostnameError
	)
	if errors.As(err, &unknownAuth) || errors.As(err, &certInvalid) || errors.As(err, &hostErr) {
		return false
	}
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return true
	}
	if errors.Is(err, syscall.ECONNRESET) ||
		errors.Is(err, syscall.ECONNREFUSED) ||
		errors.Is(err, syscall.EPIPE) ||
		errors.Is(err, syscall.ECONNABORTED) ||
		errors.Is(err, syscall.ETIMEDOUT) {
		return true
	}
	var netErr net.Error
	return errors.As(err, &netErr)
}

func parseRetryAfter(raw string, now time.Time) (time.Duration, bool) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return 0, false
	}
	if secs, err := strconv.Atoi(raw); err == nil {
		if secs <= 0 {
			return 0, true
		}
		if int64(secs) > math.MaxInt64/int64(time.Second) {
			return time.Duration(math.MaxInt64), true
		}
		return time.Duration(secs) * time.Second, true
	}
	if t, err := http.ParseTime(raw); err == nil {
		d := t.Sub(now)
		if d < 0 {
			d = 0
		}
		return d, true
	}
	return 0, false
}

func sleepContext(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (s *S3Store) retryDelay(attempt int, retryAfterHeader string) time.Duration {
	if d, ok := parseRetryAfter(retryAfterHeader, s.now().UTC()); ok {
		if d > s.retryMaxBackoff {
			return s.retryMaxBackoff
		}
		return d
	}
	base := s.retryBaseBackoff
	maxD := s.retryMaxBackoff
	if base <= 0 {
		return 0
	}
	delay := base
	for i := 0; i < attempt; i++ {
		if delay >= maxD/2 {
			delay = maxD
			break
		}
		delay *= 2
	}
	if delay > maxD {
		delay = maxD
	}
	quarter := delay / 4
	if quarter > 0 {
		delay = delay - quarter + time.Duration(rand.Int64N(int64(quarter)+1))
	}
	return delay
}

// doWithRetry executes an idempotent S3 HTTP request with bounded exponential
// backoff, Retry-After handling, and fresh SigV4 signing on every attempt.
// handleResp must always close resp.Body and returns (retryable, err).
func (s *S3Store) doWithRetry(
	ctx context.Context,
	op, key, method, objectKey string,
	query url.Values,
	body []byte,
	precomputedSHA256 string,
	handleResp func(*http.Response) (retryable bool, err error),
) error {
	payloadHash := precomputedSHA256
	if payloadHash == "" && len(body) > 0 {
		sum := sha256.Sum256(body)
		payloadHash = hex.EncodeToString(sum[:])
	}

	opCtx, cancel := context.WithTimeout(ctx, s.requestTimeout)
	defer cancel()

	opLower := strings.ToLower(op)
	for attempt := 0; attempt < s.maxAttempts; attempt++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		req, err := s.newSignedRequest(opCtx, method, objectKey, query, body, payloadHash)
		if err != nil {
			return fmt.Errorf("pitr: s3 %s request: %w", opLower, err)
		}
		resp, err := s.client.Do(req)
		if err != nil {
			if attempt+1 < s.maxAttempts && isRetryableS3Error(opCtx, err) {
				delay := s.retryDelay(attempt, "")
				if sleepErr := s.sleep(opCtx, delay); sleepErr != nil {
					if ctx.Err() != nil {
						return ctx.Err()
					}
					return fmt.Errorf("pitr: s3 %s %q: %w", opLower, key, err)
				}
				continue
			}
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return fmt.Errorf("pitr: s3 %s %q: %w", opLower, key, err)
		}

		if isRetryableS3Status(resp.StatusCode) {
			statusErr := s3StatusError(op, key, resp)
			retryAfter := resp.Header.Get("Retry-After")
			drainAndClose(resp.Body)
			if attempt+1 < s.maxAttempts && opCtx.Err() == nil {
				delay := s.retryDelay(attempt, retryAfter)
				if sleepErr := s.sleep(opCtx, delay); sleepErr != nil {
					if ctx.Err() != nil {
						return ctx.Err()
					}
					return statusErr
				}
				continue
			}
			return statusErr
		}

		retryable, handleErr := handleResp(resp)
		if handleErr == nil {
			return nil
		}
		if retryable && attempt+1 < s.maxAttempts && isRetryableS3Error(opCtx, handleErr) {
			delay := s.retryDelay(attempt, "")
			if sleepErr := s.sleep(opCtx, delay); sleepErr != nil {
				if ctx.Err() != nil {
					return ctx.Err()
				}
				return handleErr
			}
			continue
		}
		return handleErr
	}
	return fmt.Errorf("pitr: s3 %s %q: exhausted %d attempts", opLower, key, s.maxAttempts)
}

func (s *S3Store) Put(ctx context.Context, key string, data []byte) error {
	return s.PutWithSHA256(ctx, key, data, "")
}

// PutWithSHA256 uploads data to key using a caller-provided lowercase hex SHA-256
// digest for X-Amz-Content-Sha256, avoiding redundant hashing of the PUT body.
func (s *S3Store) PutWithSHA256(ctx context.Context, key string, data []byte, sha256HexDigest string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := ValidateKey(key); err != nil {
		return err
	}
	release, err := s.acquire(ctx)
	if err != nil {
		return err
	}
	defer release()
	if err := s.limiter.WaitN(ctx, len(data)); err != nil {
		return err
	}
	return s.doWithRetry(ctx, "PUT", key, http.MethodPut, s.fullKey(key), nil, data, sha256HexDigest, func(resp *http.Response) (bool, error) {
		defer drainAndClose(resp.Body)
		if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusCreated && resp.StatusCode != http.StatusNoContent {
			return false, s3StatusError("PUT", key, resp)
		}
		return false, nil
	})
}

func (s *S3Store) Get(ctx context.Context, key string) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := ValidateKey(key); err != nil {
		return nil, err
	}
	release, err := s.acquire(ctx)
	if err != nil {
		return nil, err
	}
	defer release()
	var out []byte
	err = s.doWithRetry(ctx, "GET", key, http.MethodGet, s.fullKey(key), nil, nil, "", func(resp *http.Response) (bool, error) {
		if resp.StatusCode == http.StatusNotFound {
			drainAndClose(resp.Body)
			return false, ErrNotFound
		}
		if resp.StatusCode != http.StatusOK {
			err := s3StatusError("GET", key, resp)
			drainAndClose(resp.Body)
			return false, err
		}
		data, readErr := readBoundedBody(resp.Body, responseContentLength(resp), s.maxGetBytes)
		_ = resp.Body.Close()
		if readErr != nil {
			return !errors.Is(readErr, ErrCorrupted), fmt.Errorf("pitr: s3 read body %q: %w", key, readErr)
		}
		out = data
		return false, nil
	})
	if err != nil {
		return nil, err
	}
	if err := s.limiter.WaitN(ctx, len(out)); err != nil {
		return nil, err
	}
	return out, nil
}

// Open implements StreamingObjectStore over an HTTP GET response stream so
// callers can scrub or restore large blobs with bounded memory.
func (s *S3Store) Open(ctx context.Context, key string) (io.ReadCloser, ObjectInfo, error) {
	if err := ctx.Err(); err != nil {
		return nil, ObjectInfo{}, err
	}
	if err := ValidateKey(key); err != nil {
		return nil, ObjectInfo{}, err
	}
	release, err := s.acquire(ctx)
	if err != nil {
		return nil, ObjectInfo{}, err
	}
	var resp *http.Response
	for attempt := 0; attempt < s.maxAttempts; attempt++ {
		if err := ctx.Err(); err != nil {
			release()
			return nil, ObjectInfo{}, err
		}
		req, reqErr := s.newSignedRequest(ctx, http.MethodGet, s.fullKey(key), nil, nil, "")
		if reqErr != nil {
			release()
			return nil, ObjectInfo{}, fmt.Errorf("pitr: s3 get request: %w", reqErr)
		}
		r, doErr := s.client.Do(req)
		if doErr != nil {
			if attempt+1 < s.maxAttempts && isRetryableS3Error(ctx, doErr) {
				if sleepErr := s.sleep(ctx, s.retryDelay(attempt, "")); sleepErr != nil {
					release()
					return nil, ObjectInfo{}, ctx.Err()
				}
				continue
			}
			release()
			if ctx.Err() != nil {
				return nil, ObjectInfo{}, ctx.Err()
			}
			return nil, ObjectInfo{}, fmt.Errorf("pitr: s3 get %q: %w", key, doErr)
		}
		if isRetryableS3Status(r.StatusCode) {
			statusErr := s3StatusError("GET", key, r)
			retryAfter := r.Header.Get("Retry-After")
			drainAndClose(r.Body)
			if attempt+1 < s.maxAttempts && ctx.Err() == nil {
				if sleepErr := s.sleep(ctx, s.retryDelay(attempt, retryAfter)); sleepErr != nil {
					release()
					if ctx.Err() != nil {
						return nil, ObjectInfo{}, ctx.Err()
					}
					return nil, ObjectInfo{}, statusErr
				}
				continue
			}
			release()
			return nil, ObjectInfo{}, statusErr
		}
		if r.StatusCode == http.StatusNotFound {
			drainAndClose(r.Body)
			release()
			return nil, ObjectInfo{}, ErrNotFound
		}
		if r.StatusCode != http.StatusOK {
			statusErr := s3StatusError("GET", key, r)
			drainAndClose(r.Body)
			release()
			return nil, ObjectInfo{}, statusErr
		}
		resp = r
		break
	}
	if resp == nil {
		release()
		return nil, ObjectInfo{}, fmt.Errorf("pitr: s3 get %q: exhausted %d attempts", key, s.maxAttempts)
	}
	var size int64
	if cl := resp.Header.Get("Content-Length"); cl != "" {
		if parsedSize, parseErr := strconv.ParseInt(cl, 10, 64); parseErr == nil && parsedSize >= 0 {
			size = parsedSize
		}
	} else if resp.ContentLength >= 0 {
		size = resp.ContentLength
	}
	var modTime time.Time
	if lm := resp.Header.Get("Last-Modified"); lm != "" {
		if t, parseErr := http.ParseTime(lm); parseErr == nil {
			modTime = t.UTC()
		}
	}
	info := ObjectInfo{
		Key:     key,
		Size:    size,
		ETag:    strings.Trim(resp.Header.Get("ETag"), "\""),
		ModTime: modTime,
	}
	rc := &resilientStreamCloser{
		inner:   &throttledReadCloser{ctx: ctx, inner: resp.Body, limiter: s.limiter},
		release: release,
	}
	return rc, info, nil
}

func (s *S3Store) Head(ctx context.Context, key string) (ObjectInfo, error) {
	if err := ctx.Err(); err != nil {
		return ObjectInfo{}, err
	}
	if err := ValidateKey(key); err != nil {
		return ObjectInfo{}, err
	}
	release, err := s.acquire(ctx)
	if err != nil {
		return ObjectInfo{}, err
	}
	defer release()
	var info ObjectInfo
	err = s.doWithRetry(ctx, "HEAD", key, http.MethodHead, s.fullKey(key), nil, nil, "", func(resp *http.Response) (bool, error) {
		defer drainAndClose(resp.Body)
		if resp.StatusCode == http.StatusNotFound {
			return false, ErrNotFound
		}
		if resp.StatusCode != http.StatusOK {
			return false, s3StatusError("HEAD", key, resp)
		}

		var size int64
		if cl := resp.Header.Get("Content-Length"); cl != "" {
			parsedSize, err := strconv.ParseInt(cl, 10, 64)
			if err == nil && parsedSize >= 0 {
				size = parsedSize
			}
		} else if resp.ContentLength >= 0 {
			size = resp.ContentLength
		}
		var modTime time.Time
		if lm := resp.Header.Get("Last-Modified"); lm != "" {
			if t, err := http.ParseTime(lm); err == nil {
				modTime = t.UTC()
			}
		}
		info = ObjectInfo{
			Key:     key,
			Size:    size,
			ETag:    strings.Trim(resp.Header.Get("ETag"), "\""),
			ModTime: modTime,
		}
		return false, nil
	})
	if err != nil {
		return ObjectInfo{}, err
	}
	return info, nil
}

func (s *S3Store) Delete(ctx context.Context, key string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := ValidateKey(key); err != nil {
		return err
	}
	release, err := s.acquire(ctx)
	if err != nil {
		return err
	}
	defer release()
	return s.doWithRetry(ctx, "DELETE", key, http.MethodDelete, s.fullKey(key), nil, nil, "", func(resp *http.Response) (bool, error) {
		defer drainAndClose(resp.Body)
		if resp.StatusCode == http.StatusOK || resp.StatusCode == http.StatusNoContent || resp.StatusCode == http.StatusNotFound {
			return false, nil
		}
		return false, s3StatusError("DELETE", key, resp)
	})
}

type listBucketResultXML struct {
	XMLName               xml.Name        `xml:"ListBucketResult"`
	IsTruncated           bool            `xml:"IsTruncated"`
	NextContinuationToken string          `xml:"NextContinuationToken"`
	Contents              []s3ObjectEntry `xml:"Contents"`
}

type s3ObjectEntry struct {
	Key          string `xml:"Key"`
	LastModified string `xml:"LastModified"`
	ETag         string `xml:"ETag"`
	Size         int64  `xml:"Size"`
}

func (s *S3Store) List(ctx context.Context, prefix string) ([]ObjectInfo, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := ValidatePrefix(prefix); err != nil {
		return nil, err
	}

	fullPrefix := s.fullKey(prefix)
	var results []ObjectInfo
	var continuationToken string

	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		q := url.Values{}
		q.Set("list-type", "2")
		if fullPrefix != "" {
			q.Set("prefix", fullPrefix)
		}
		if continuationToken != "" {
			q.Set("continuation-token", continuationToken)
		}

		release, err := s.acquire(ctx)
		if err != nil {
			return nil, err
		}
		var body []byte
		err = s.doWithRetry(ctx, "LIST", prefix, http.MethodGet, "", q, nil, "", func(resp *http.Response) (bool, error) {
			if resp.StatusCode != http.StatusOK {
				err := s3StatusError("LIST", prefix, resp)
				drainAndClose(resp.Body)
				return false, err
			}
			data, readErr := readBoundedBody(resp.Body, responseContentLength(resp), s.maxListBytes)
			_ = resp.Body.Close()
			if readErr != nil {
				return !errors.Is(readErr, ErrCorrupted), fmt.Errorf("pitr: s3 list read body: %w", readErr)
			}
			body = data
			return false, nil
		})
		release()
		if err != nil {
			return nil, err
		}

		var parsed listBucketResultXML
		if err := xml.Unmarshal(body, &parsed); err != nil {
			return nil, fmt.Errorf("pitr: s3 list decode xml: %w", err)
		}
		for _, item := range parsed.Contents {
			relKey, ok := s.stripPrefix(item.Key)
			if !ok || relKey == "" {
				continue
			}
			var modTime time.Time
			if item.LastModified != "" {
				if t, err := time.Parse(time.RFC3339Nano, item.LastModified); err == nil {
					modTime = t.UTC()
				} else if t, err := http.ParseTime(item.LastModified); err == nil {
					modTime = t.UTC()
				}
			}
			results = append(results, ObjectInfo{
				Key:     relKey,
				Size:    item.Size,
				ETag:    strings.Trim(item.ETag, "\""),
				ModTime: modTime,
			})
		}

		if !parsed.IsTruncated {
			break
		}
		if parsed.NextContinuationToken == "" || parsed.NextContinuationToken == continuationToken {
			return nil, fmt.Errorf("pitr: s3 list truncated without advancing continuation token")
		}
		continuationToken = parsed.NextContinuationToken
	}

	sort.Slice(results, func(i, j int) bool {
		return results[i].Key < results[j].Key
	})
	return results, nil
}

func drainAndClose(body io.ReadCloser) {
	if body == nil {
		return
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(body, s3MaxErrorDrainBytes))
	_ = body.Close()
}

func responseContentLength(resp *http.Response) int64 {
	if resp == nil {
		return -1
	}
	if resp.ContentLength >= 0 {
		return resp.ContentLength
	}
	if cl := strings.TrimSpace(resp.Header.Get("Content-Length")); cl != "" {
		if n, err := strconv.ParseInt(cl, 10, 64); err == nil && n >= 0 {
			return n
		}
	}
	return -1
}

func readBoundedBody(r io.Reader, contentLength, maxBytes int64) ([]byte, error) {
	if contentLength > maxBytes {
		return nil, fmt.Errorf("%w: response content-length %d exceeds limit %d bytes", ErrCorrupted, contentLength, maxBytes)
	}
	data, err := io.ReadAll(io.LimitReader(r, maxBytes+1))
	if err != nil {
		return nil, err
	}
	if int64(len(data)) > maxBytes {
		return nil, fmt.Errorf("%w: response body exceeds limit %d bytes", ErrCorrupted, maxBytes)
	}
	return data, nil
}

func s3StatusError(op, key string, resp *http.Response) error {
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
	return &s3HTTPStatusError{
		Op:         op,
		Key:        key,
		StatusCode: resp.StatusCode,
		Message:    strings.TrimSpace(string(body)),
	}
}

// signV4 signs req in-place using AWS Signature Version 4 for service "s3".
func signV4(req *http.Request, payloadHash, accessKey, secretKey, region string, now time.Time) {
	now = now.UTC()
	dateStamp := now.Format("20060102")
	signingKey := deriveSigV4SigningKey(secretKey, dateStamp, region, s3ServiceName)
	signV4WithKey(req, payloadHash, accessKey, signingKey, region, now, dateStamp)
}

type s3Header struct {
	key  string
	vals []string
}

func appendCollapsedHeaderVal(dst []byte, s string) []byte {
	s = strings.TrimSpace(s)
	inSpace := false
	for i := range len(s) {
		c := s[i]
		if c == ' ' || c == '\t' {
			if !inSpace {
				dst = append(dst, ' ')
				inSpace = true
			}
			continue
		}
		inSpace = false
		dst = append(dst, c)
	}
	return dst
}

func lowerHeaderKey(k string) string {
	for i := range len(k) {
		if k[i] >= 'A' && k[i] <= 'Z' {
			return strings.ToLower(k)
		}
	}
	return k
}

func signV4WithKey(req *http.Request, payloadHash, accessKey string, signingKey []byte, region string, now time.Time, dateStamp string) {
	var dateBuf [16]byte
	amzDate := string(now.AppendFormat(dateBuf[:0], "20060102T150405Z"))

	req.Header.Set("X-Amz-Date", amzDate)
	req.Header.Set("X-Amz-Content-Sha256", payloadHash)

	host := req.Host
	if host == "" {
		host = req.URL.Host
	}

	canonicalURI := awsURIEncode(req.URL.Path, false)
	if canonicalURI == "" {
		canonicalURI = "/"
	}
	canonicalQuery := canonicalQueryString(req.URL.Query())

	var hdrBuf [8]s3Header
	var hostVal [1]string
	hostVal[0] = host
	headers := hdrBuf[:0]
	headers = append(headers, s3Header{key: "host", vals: hostVal[:]})
	for k, vals := range req.Header {
		lk := lowerHeaderKey(k)
		if lk == "authorization" || lk == "host" {
			continue
		}
		headers = append(headers, s3Header{key: lk, vals: vals})
	}
	slices.SortFunc(headers, func(a, b s3Header) int {
		return strings.Compare(a.key, b.key)
	})

	var reqBuf [512]byte
	creq := reqBuf[:0]
	creq = append(creq, req.Method...)
	creq = append(creq, '\n')
	creq = append(creq, canonicalURI...)
	creq = append(creq, '\n')
	creq = append(creq, canonicalQuery...)
	creq = append(creq, '\n')

	for i := 0; i < len(headers); {
		key := headers[i].key
		creq = append(creq, key...)
		creq = append(creq, ':')
		first := true
		for i < len(headers) && headers[i].key == key {
			for _, v := range headers[i].vals {
				if !first {
					creq = append(creq, ',')
				}
				first = false
				creq = appendCollapsedHeaderVal(creq, v)
			}
			i++
		}
		creq = append(creq, '\n')
	}
	creq = append(creq, '\n')

	signedStart := len(creq)
	firstKey := true
	for i := 0; i < len(headers); {
		key := headers[i].key
		if !firstKey {
			creq = append(creq, ';')
		}
		firstKey = false
		creq = append(creq, key...)
		for i < len(headers) && headers[i].key == key {
			i++
		}
	}
	signedEnd := len(creq)
	creq = append(creq, '\n')
	creq = append(creq, payloadHash...)

	canonicalReqSum := sha256.Sum256(creq)
	signedHeaders := creq[signedStart:signedEnd]

	var stsBuf [256]byte
	sts := stsBuf[:0]
	sts = append(sts, sigV4Algorithm...)
	sts = append(sts, '\n')
	sts = append(sts, amzDate...)
	sts = append(sts, '\n')
	scopeStart := len(sts)
	sts = append(sts, dateStamp...)
	sts = append(sts, '/')
	sts = append(sts, region...)
	sts = append(sts, '/')
	sts = append(sts, s3ServiceName...)
	sts = append(sts, '/')
	sts = append(sts, sigV4Terminator...)
	scopeEnd := len(sts)
	sts = append(sts, '\n')
	sts = hex.AppendEncode(sts, canonicalReqSum[:])

	mac := hmac.New(sha256.New, signingKey)
	_, _ = mac.Write(sts)
	var sigBuf [32]byte
	sig := mac.Sum(sigBuf[:0])

	var authBuf [256]byte
	auth := authBuf[:0]
	auth = append(auth, sigV4Algorithm...)
	auth = append(auth, " Credential="...)
	auth = append(auth, accessKey...)
	auth = append(auth, '/')
	auth = append(auth, sts[scopeStart:scopeEnd]...)
	auth = append(auth, ", SignedHeaders="...)
	auth = append(auth, signedHeaders...)
	auth = append(auth, ", Signature="...)
	auth = hex.AppendEncode(auth, sig)
	req.Header.Set("Authorization", string(auth))
}

func deriveSigV4SigningKey(secretKey, dateStamp, region, service string) []byte {
	kDate := hmacSHA256([]byte("AWS4"+secretKey), []byte(dateStamp))
	kRegion := hmacSHA256(kDate, []byte(region))
	kService := hmacSHA256(kRegion, []byte(service))
	return hmacSHA256(kService, []byte(sigV4Terminator))
}

func hmacSHA256(key, data []byte) []byte {
	mac := hmac.New(sha256.New, key)
	_, _ = mac.Write(data)
	return mac.Sum(nil)
}

func canonicalQueryString(q url.Values) string {
	if len(q) == 0 {
		return ""
	}
	type pair struct {
		k string
		v string
	}
	pairs := make([]pair, 0, len(q))
	for k, vals := range q {
		ek := awsURIEncode(k, true)
		if len(vals) == 0 {
			pairs = append(pairs, pair{k: ek, v: ""})
			continue
		}
		for _, v := range vals {
			pairs = append(pairs, pair{k: ek, v: awsURIEncode(v, true)})
		}
	}
	sort.Slice(pairs, func(i, j int) bool {
		if pairs[i].k != pairs[j].k {
			return pairs[i].k < pairs[j].k
		}
		return pairs[i].v < pairs[j].v
	})
	var b strings.Builder
	for i, p := range pairs {
		if i > 0 {
			b.WriteByte('&')
		}
		b.WriteString(p.k)
		b.WriteByte('=')
		b.WriteString(p.v)
	}
	return b.String()
}

func awsURIEncode(s string, encodeSlash bool) string {
	const hexDigits = "0123456789ABCDEF"
	var b strings.Builder
	b.Grow(len(s))
	for i := 0; i < len(s); i++ {
		c := s[i]
		if (c >= 'A' && c <= 'Z') ||
			(c >= 'a' && c <= 'z') ||
			(c >= '0' && c <= '9') ||
			c == '-' || c == '_' || c == '.' || c == '~' ||
			(!encodeSlash && c == '/') {
			b.WriteByte(c)
			continue
		}
		b.WriteByte('%')
		b.WriteByte(hexDigits[c>>4])
		b.WriteByte(hexDigits[c&0x0F])
	}
	return b.String()
}
