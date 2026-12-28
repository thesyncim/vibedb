package pitr

import (
	"context"
	"crypto/sha256"
	"crypto/x509"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"math"
	"math/rand/v2"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"syscall"
	"time"
)

func lowerASCIIInto(dst []byte, s string) []byte {
	n := min(len(dst), len(s))
	for i := range n {
		c := s[i]
		if c >= 'A' && c <= 'Z' {
			c += 'a' - 'A'
		}
		dst[i] = c
	}
	return dst[:n]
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

	for attempt := 0; attempt < s.maxAttempts; attempt++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		req, err := s.newSignedRequest(opCtx, method, objectKey, query, body, payloadHash)
		if err != nil {
			var opBuf [64]byte
			return fmt.Errorf("pitr: s3 %s request: %w", lowerASCIIInto(opBuf[:], op), err)
		}
		resp, err := s.client.Do(req)
		if err != nil {
			if attempt+1 < s.maxAttempts && isRetryableS3Error(opCtx, err) {
				delay := s.retryDelay(attempt, "")
				if sleepErr := s.sleep(opCtx, delay); sleepErr != nil {
					if ctx.Err() != nil {
						return ctx.Err()
					}
					var opBuf [64]byte
					return fmt.Errorf("pitr: s3 %s %q: %w", lowerASCIIInto(opBuf[:], op), key, err)
				}
				continue
			}
			if ctx.Err() != nil {
				return ctx.Err()
			}
			var opBuf [64]byte
			return fmt.Errorf("pitr: s3 %s %q: %w", lowerASCIIInto(opBuf[:], op), key, err)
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
	var opBuf [64]byte
	return fmt.Errorf("pitr: s3 %s %q: exhausted %d attempts", lowerASCIIInto(opBuf[:], op), key, s.maxAttempts)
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
