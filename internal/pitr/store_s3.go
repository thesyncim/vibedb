package pitr

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/xml"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
)

const (
	emptyPayloadSHA256 = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
	s3ServiceName      = "s3"
	sigV4Algorithm     = "AWS4-HMAC-SHA256"
	sigV4Terminator    = "aws4_request"
)

// S3Config configures a pure-Go AWS SigV4 S3-compatible ObjectStore.
type S3Config struct {
	Endpoint        string
	Region          string
	Bucket          string
	Prefix          string
	AccessKeyID     string
	SecretAccessKey string
	SessionToken    string
	UsePathStyle    bool
	Transport       http.RoundTripper
	Now             func() time.Time
	// Optional resilience controls (zero values keep default direct behavior).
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
	endpoint        *url.URL
	region          string
	bucket          string
	prefix          string
	accessKeyID     string
	secretAccessKey string
	sessionToken    string
	usePathStyle    bool
	client          *http.Client
	now             func() time.Time
	signingKey      atomic.Pointer[sigV4KeyCacheEntry]
	retry           RetryPolicy
	limiter         *RateLimiter
	sem             chan struct{}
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
		transport = http.DefaultTransport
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
		client:          &http.Client{Transport: transport},
		now:             nowFn,
		retry:           cfg.Retry,
		limiter:         NewRateLimiter(cfg.BytesPerSecond, cfg.BurstBytes),
		sem:             sem,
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
	return Retry(ctx, s.retry, func(_ int) error {
		if err := s.limiter.WaitN(ctx, len(data)); err != nil {
			return err
		}
		req, err := s.newSignedRequest(ctx, http.MethodPut, s.fullKey(key), nil, data, sha256HexDigest)
		if err != nil {
			return fmt.Errorf("pitr: s3 put request: %w", err)
		}
		resp, err := s.client.Do(req)
		if err != nil {
			return fmt.Errorf("pitr: s3 put %q: %w", key, err)
		}
		defer func() {
			_, _ = io.Copy(io.Discard, resp.Body)
			_ = resp.Body.Close()
		}()
		if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusCreated && resp.StatusCode != http.StatusNoContent {
			return s3StatusError("PUT", key, resp)
		}
		return nil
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
	err = Retry(ctx, s.retry, func(_ int) error {
		req, err := s.newSignedRequest(ctx, http.MethodGet, s.fullKey(key), nil, nil, "")
		if err != nil {
			return fmt.Errorf("pitr: s3 get request: %w", err)
		}
		resp, err := s.client.Do(req)
		if err != nil {
			return fmt.Errorf("pitr: s3 get %q: %w", key, err)
		}
		defer func() {
			_ = resp.Body.Close()
		}()
		if resp.StatusCode == http.StatusNotFound {
			_, _ = io.Copy(io.Discard, resp.Body)
			return ErrNotFound
		}
		if resp.StatusCode != http.StatusOK {
			err := s3StatusError("GET", key, resp)
			_, _ = io.Copy(io.Discard, resp.Body)
			return err
		}
		data, err := io.ReadAll(resp.Body)
		if err != nil {
			return fmt.Errorf("pitr: s3 read body %q: %w", key, err)
		}
		if err := s.limiter.WaitN(ctx, len(data)); err != nil {
			return err
		}
		out = data
		return nil
	})
	return out, err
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
	err = Retry(ctx, s.retry, func(_ int) error {
		req, err := s.newSignedRequest(ctx, http.MethodGet, s.fullKey(key), nil, nil, "")
		if err != nil {
			return fmt.Errorf("pitr: s3 get request: %w", err)
		}
		r, err := s.client.Do(req)
		if err != nil {
			return fmt.Errorf("pitr: s3 get %q: %w", key, err)
		}
		if r.StatusCode == http.StatusNotFound {
			_, _ = io.Copy(io.Discard, r.Body)
			_ = r.Body.Close()
			return ErrNotFound
		}
		if r.StatusCode != http.StatusOK {
			statusErr := s3StatusError("GET", key, r)
			_, _ = io.Copy(io.Discard, r.Body)
			_ = r.Body.Close()
			return statusErr
		}
		resp = r
		return nil
	})
	if err != nil {
		release()
		return nil, ObjectInfo{}, err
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
	err = Retry(ctx, s.retry, func(_ int) error {
		req, err := s.newSignedRequest(ctx, http.MethodHead, s.fullKey(key), nil, nil, "")
		if err != nil {
			return fmt.Errorf("pitr: s3 head request: %w", err)
		}
		resp, err := s.client.Do(req)
		if err != nil {
			return fmt.Errorf("pitr: s3 head %q: %w", key, err)
		}
		defer func() {
			_, _ = io.Copy(io.Discard, resp.Body)
			_ = resp.Body.Close()
		}()
		if resp.StatusCode == http.StatusNotFound {
			return ErrNotFound
		}
		if resp.StatusCode != http.StatusOK {
			return s3StatusError("HEAD", key, resp)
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
		return nil
	})
	return info, err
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
	return Retry(ctx, s.retry, func(_ int) error {
		req, err := s.newSignedRequest(ctx, http.MethodDelete, s.fullKey(key), nil, nil, "")
		if err != nil {
			return fmt.Errorf("pitr: s3 delete request: %w", err)
		}
		resp, err := s.client.Do(req)
		if err != nil {
			return fmt.Errorf("pitr: s3 delete %q: %w", key, err)
		}
		defer func() {
			_, _ = io.Copy(io.Discard, resp.Body)
			_ = resp.Body.Close()
		}()
		if resp.StatusCode == http.StatusOK || resp.StatusCode == http.StatusNoContent || resp.StatusCode == http.StatusNotFound {
			return nil
		}
		return s3StatusError("DELETE", key, resp)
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

		var parsed listBucketResultXML
		err := Retry(ctx, s.retry, func(_ int) error {
			req, err := s.newSignedRequest(ctx, http.MethodGet, "", q, nil, "")
			if err != nil {
				return fmt.Errorf("pitr: s3 list request: %w", err)
			}
			resp, err := s.client.Do(req)
			if err != nil {
				return fmt.Errorf("pitr: s3 list prefix %q: %w", prefix, err)
			}
			body, readErr := io.ReadAll(io.LimitReader(resp.Body, 64<<20))
			_ = resp.Body.Close()
			if readErr != nil {
				return fmt.Errorf("pitr: s3 list read body: %w", readErr)
			}
			if resp.StatusCode != http.StatusOK {
				return &s3HTTPStatusError{
					Op:         "LIST",
					Key:        prefix,
					StatusCode: resp.StatusCode,
					Message:    strings.TrimSpace(string(body)),
				}
			}
			var decoded listBucketResultXML
			if err := xml.Unmarshal(body, &decoded); err != nil {
				return fmt.Errorf("pitr: s3 list decode xml: %w", err)
			}
			parsed = decoded
			return nil
		})
		if err != nil {
			return nil, err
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

func signV4WithKey(req *http.Request, payloadHash, accessKey string, signingKey []byte, region string, now time.Time, dateStamp string) {
	amzDate := now.Format("20060102T150405Z")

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

	headerMap := make(map[string][]string, len(req.Header)+1)
	headerMap["host"] = []string{host}
	for k, vals := range req.Header {
		lk := strings.ToLower(k)
		if lk == "authorization" || lk == "host" {
			continue
		}
		headerMap[lk] = append(headerMap[lk], vals...)
	}

	headerNames := make([]string, 0, len(headerMap))
	for k := range headerMap {
		headerNames = append(headerNames, k)
	}
	sort.Strings(headerNames)

	var canonicalHeaders strings.Builder
	for _, name := range headerNames {
		canonicalHeaders.WriteString(name)
		canonicalHeaders.WriteByte(':')
		vals := headerMap[name]
		for i, v := range vals {
			if i > 0 {
				canonicalHeaders.WriteByte(',')
			}
			canonicalHeaders.WriteString(collapseSpaces(strings.TrimSpace(v)))
		}
		canonicalHeaders.WriteByte('\n')
	}
	signedHeaders := strings.Join(headerNames, ";")

	canonicalRequest := strings.Join([]string{
		req.Method,
		canonicalURI,
		canonicalQuery,
		canonicalHeaders.String(),
		signedHeaders,
		payloadHash,
	}, "\n")

	canonicalReqSum := sha256.Sum256([]byte(canonicalRequest))
	credentialScope := dateStamp + "/" + region + "/" + s3ServiceName + "/" + sigV4Terminator
	stringToSign := strings.Join([]string{
		sigV4Algorithm,
		amzDate,
		credentialScope,
		hex.EncodeToString(canonicalReqSum[:]),
	}, "\n")

	signature := hex.EncodeToString(hmacSHA256(signingKey, []byte(stringToSign)))

	authHeader := fmt.Sprintf("%s Credential=%s/%s, SignedHeaders=%s, Signature=%s",
		sigV4Algorithm, accessKey, credentialScope, signedHeaders, signature)
	req.Header.Set("Authorization", authHeader)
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

func collapseSpaces(s string) string {
	var b strings.Builder
	b.Grow(len(s))
	inSpace := false
	for i := 0; i < len(s); i++ {
		if s[i] == ' ' || s[i] == '\t' {
			if !inSpace {
				b.WriteByte(' ')
				inSpace = true
			}
			continue
		}
		inSpace = false
		b.WriteByte(s[i])
	}
	return b.String()
}
