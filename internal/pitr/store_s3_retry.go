package pitr

import (
	"context"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"math"
	"math/rand/v2"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/thesyncim/vibedb/internal/ratelimit"
)

func isRetryableS3Status(code int) bool {
	return code == http.StatusTooManyRequests ||
		code == http.StatusInternalServerError ||
		code == http.StatusBadGateway ||
		code == http.StatusServiceUnavailable ||
		code == http.StatusGatewayTimeout
}

func isRetryableS3Error(ctx context.Context, err error) bool {
	if err == nil || ctx.Err() != nil || errors.Is(err, context.Canceled) {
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
	return errors.Is(err, syscall.ECONNABORTED) || ratelimit.TransientIO(err)
}

func parseRetryAfter(raw string, now time.Time) (time.Duration, bool) {
	if raw = strings.TrimSpace(raw); raw == "" {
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
		return max(t.Sub(now), 0), true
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
		return min(d, s.retryMaxBackoff)
	}
	if s.retryBaseBackoff <= 0 {
		return 0
	}
	delay := min(s.retryBaseBackoff, s.retryMaxBackoff)
	for range attempt {
		delay += min(delay, s.retryMaxBackoff-delay)
	}
	if quarter := delay / 4; quarter > 0 {
		delay = delay - quarter + time.Duration(rand.Int64N(int64(quarter)+1))
	}
	return delay
}

// doWithRetry executes an idempotent S3 HTTP request with bounded exponential
// backoff, Retry-After handling, and fresh SigV4 signing on every attempt.
// handleResp owns closing resp.Body and returns (retryable, err). When
// keepCallerCtx is true, the request stays bound to ctx so a streaming body
// returned by handleResp may outlive the call.
func (s *S3Store) doWithRetry(
	ctx context.Context,
	keepCallerCtx bool,
	op, key, method, objectKey string,
	query url.Values,
	body []byte,
	precomputedSHA256 string,
	handleResp func(*http.Response) (retryable bool, err error),
) error {
	var opBuf [64]byte
	opLower := appendLowerASCII(opBuf[:0], op)
	payloadHash, err := resolvePayloadSHA256(body, precomputedSHA256)
	if err != nil {
		return fmt.Errorf("pitr: s3 %s request: %w", opLower, err)
	}

	opCtx := ctx
	if !keepCallerCtx {
		var cancel context.CancelFunc
		opCtx, cancel = context.WithTimeout(ctx, s.requestTimeout)
		defer cancel()
	}

	waitRetry := func(attempt int, retryAfter string, fallback error) error {
		if sleepErr := s.sleep(opCtx, s.retryDelay(attempt, retryAfter)); sleepErr != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return fallback
		}
		return nil
	}

	for attempt := 0; attempt < s.maxAttempts; attempt++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		req, reqErr := s.newSignedRequest(opCtx, method, objectKey, query, body, payloadHash)
		if reqErr != nil {
			return fmt.Errorf("pitr: s3 %s request: %w", opLower, reqErr)
		}
		resp, doErr := s.client.Do(req)
		if doErr != nil {
			fallback := fmt.Errorf("pitr: s3 %s %q: %w", opLower, key, doErr)
			if attempt+1 < s.maxAttempts && isRetryableS3Error(opCtx, doErr) {
				if err := waitRetry(attempt, "", fallback); err != nil {
					return err
				}
				continue
			}
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return fallback
		}
		if isRetryableS3Status(resp.StatusCode) {
			statusErr := s3StatusError(op, key, resp)
			retryAfter := resp.Header.Get("Retry-After")
			drainAndClose(resp.Body)
			if attempt+1 < s.maxAttempts && opCtx.Err() == nil {
				if err := waitRetry(attempt, retryAfter, statusErr); err != nil {
					return err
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
			if err := waitRetry(attempt, "", handleErr); err != nil {
				return err
			}
			continue
		}
		return handleErr
	}
	return fmt.Errorf("pitr: s3 %s %q: exhausted %d attempts", opLower, key, s.maxAttempts)
}

type s3HTTPStatusError struct {
	Op         string
	Key        string
	StatusCode int
	Message    string
}

func (e *s3HTTPStatusError) Error() string {
	var number [20]byte
	code := strconv.AppendInt(number[:0], int64(e.StatusCode), 10)
	sep := ""
	if e.Message != "" {
		sep = ": "
	}
	return "pitr: s3 " + e.Op + " \"" + e.Key + "\": HTTP " + string(code) + sep + e.Message
}

func (e *s3HTTPStatusError) retryable() bool {
	return e.StatusCode == 408 || e.StatusCode == 429 || (e.StatusCode >= 500 && e.StatusCode <= 599)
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
