package pitr

import (
	"context"
	"crypto/sha256"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/thesyncim/vibedb/internal/ratelimit"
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
	limiter          *ratelimit.Bandwidth
	sem              storeSlots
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
		limiter:          ratelimit.NewBandwidth(cfg.BytesPerSecond, cfg.BurstBytes),
		sem:              newStoreSlots(cfg.MaxConcurrency),
	}, nil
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
	if err := s.sem.acquire(ctx); err != nil {
		return err
	}
	defer s.sem.release()
	if !s.limiter.WaitBytes(ctx, len(data)) {
		return ctx.Err()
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
	if err := s.sem.acquire(ctx); err != nil {
		return nil, err
	}
	defer s.sem.release()
	var out []byte
	err := s.doWithRetry(ctx, "GET", key, http.MethodGet, s.fullKey(key), nil, nil, "", func(resp *http.Response) (bool, error) {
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
	if !s.limiter.WaitBytes(ctx, len(out)) {
		return nil, ctx.Err()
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
	if err := s.sem.acquire(ctx); err != nil {
		return nil, ObjectInfo{}, err
	}
	resp, err := s.openResponse(ctx, key)
	if err != nil {
		s.sem.release()
		return nil, ObjectInfo{}, err
	}
	return &storeStream{
		throttledReader: throttledReader{ctx: ctx, inner: resp.Body, limiter: s.limiter},
		slots:           s.sem,
	}, s3ObjectInfo(key, resp), nil
}

// The successful response body outlives Open. Keep its request bound to the
// caller's context for the entire stream.
func (s *S3Store) openResponse(ctx context.Context, key string) (*http.Response, error) {
	for attempt := 0; attempt < s.maxAttempts; attempt++ {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		req, reqErr := s.newSignedRequest(ctx, http.MethodGet, s.fullKey(key), nil, nil, "")
		if reqErr != nil {
			return nil, fmt.Errorf("pitr: s3 get request: %w", reqErr)
		}
		r, doErr := s.client.Do(req)
		if doErr != nil {
			if attempt+1 < s.maxAttempts && isRetryableS3Error(ctx, doErr) {
				if sleepErr := s.sleep(ctx, s.retryDelay(attempt, "")); sleepErr != nil {
					return nil, sleepErr
				}
				continue
			}
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			return nil, fmt.Errorf("pitr: s3 get %q: %w", key, doErr)
		}
		if isRetryableS3Status(r.StatusCode) {
			statusErr := s3StatusError("GET", key, r)
			retryAfter := r.Header.Get("Retry-After")
			drainAndClose(r.Body)
			if attempt+1 < s.maxAttempts && ctx.Err() == nil {
				if sleepErr := s.sleep(ctx, s.retryDelay(attempt, retryAfter)); sleepErr != nil {
					if ctx.Err() != nil {
						return nil, ctx.Err()
					}
					return nil, statusErr
				}
				continue
			}
			return nil, statusErr
		}
		if r.StatusCode == http.StatusNotFound {
			drainAndClose(r.Body)
			return nil, ErrNotFound
		}
		if r.StatusCode != http.StatusOK {
			statusErr := s3StatusError("GET", key, r)
			drainAndClose(r.Body)
			return nil, statusErr
		}
		return r, nil
	}
	return nil, fmt.Errorf("pitr: s3 get %q: exhausted %d attempts", key, s.maxAttempts)
}

func s3ObjectInfo(key string, resp *http.Response) ObjectInfo {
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
	return ObjectInfo{
		Key:     key,
		Size:    size,
		ETag:    strings.Trim(resp.Header.Get("ETag"), "\""),
		ModTime: modTime,
	}
}

func (s *S3Store) Head(ctx context.Context, key string) (ObjectInfo, error) {
	if err := ctx.Err(); err != nil {
		return ObjectInfo{}, err
	}
	if err := ValidateKey(key); err != nil {
		return ObjectInfo{}, err
	}
	if err := s.sem.acquire(ctx); err != nil {
		return ObjectInfo{}, err
	}
	defer s.sem.release()
	var info ObjectInfo
	err := s.doWithRetry(ctx, "HEAD", key, http.MethodHead, s.fullKey(key), nil, nil, "", func(resp *http.Response) (bool, error) {
		defer drainAndClose(resp.Body)
		if resp.StatusCode == http.StatusNotFound {
			return false, ErrNotFound
		}
		if resp.StatusCode != http.StatusOK {
			return false, s3StatusError("HEAD", key, resp)
		}

		info = s3ObjectInfo(key, resp)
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
	if err := s.sem.acquire(ctx); err != nil {
		return err
	}
	defer s.sem.release()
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

		if err := s.sem.acquire(ctx); err != nil {
			return nil, err
		}
		var body []byte
		err := s.doWithRetry(ctx, "LIST", prefix, http.MethodGet, "", q, nil, "", func(resp *http.Response) (bool, error) {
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
		s.sem.release()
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

	slices.SortFunc(results, compareObjectKeys)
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
