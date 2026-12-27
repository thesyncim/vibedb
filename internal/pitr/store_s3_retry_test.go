package pitr

import (
	"bytes"
	"context"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

type countingReader struct {
	r    io.Reader
	read int64
}

func (c *countingReader) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	c.read += int64(n)
	return n, err
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (fn roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) { return fn(req) }

func TestS3StoreBoundsAndTimeouts(t *testing.T) {
	t.Run("DefaultTimeoutsConfigured", func(t *testing.T) {
		s, err := NewS3Store(S3Config{
			Endpoint:        "http://127.0.0.1:9000",
			Region:          "us-east-1",
			Bucket:          "bkt",
			AccessKeyID:     "AKIA",
			SecretAccessKey: "SECRET",
			UsePathStyle:    true,
		})
		if err != nil {
			t.Fatal(err)
		}
		if s.client.Timeout <= 0 {
			t.Fatalf("default client.Timeout = %v, want > 0", s.client.Timeout)
		}
		tr, ok := s.client.Transport.(*http.Transport)
		if !ok {
			t.Fatalf("default Transport = %T, want *http.Transport", s.client.Transport)
		}
		if tr.ResponseHeaderTimeout <= 0 || tr.TLSHandshakeTimeout <= 0 || tr.IdleConnTimeout <= 0 {
			t.Fatalf("default transport missing timeouts: respHdr=%v tls=%v idle=%v",
				tr.ResponseHeaderTimeout, tr.TLSHandshakeTimeout, tr.IdleConnTimeout)
		}
		if tr.MaxIdleConns != DefaultS3MaxIdleConns || tr.MaxIdleConnsPerHost != DefaultS3MaxIdleConnsPerHost {
			t.Fatalf("default transport idle conn limits: MaxIdleConns=%d MaxIdleConnsPerHost=%d, want %d/%d",
				tr.MaxIdleConns, tr.MaxIdleConnsPerHost, DefaultS3MaxIdleConns, DefaultS3MaxIdleConnsPerHost)
		}
	})

	t.Run("RejectsOversizedGetByContentLength", func(t *testing.T) {
		body := &countingReader{r: bytes.NewReader(bytes.Repeat([]byte("x"), 2048))}
		s, err := NewS3Store(S3Config{
			Endpoint:        "http://127.0.0.1:9000",
			Region:          "us-east-1",
			Bucket:          "bkt",
			AccessKeyID:     "AKIA",
			SecretAccessKey: "SECRET",
			UsePathStyle:    true,
			MaxGetBytes:     512,
			Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
				return &http.Response{
					StatusCode:    http.StatusOK,
					ContentLength: 2048,
					Header:        http.Header{"Content-Length": []string{"2048"}},
					Body:          io.NopCloser(body),
				}, nil
			}),
		})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := s.Get(context.Background(), "wal/huge.wal"); !errors.Is(err, ErrCorrupted) {
			t.Fatalf("oversized Get (Content-Length) err = %v, want ErrCorrupted", err)
		}
		if body.read != 0 {
			t.Fatalf("oversized Content-Length read %d body bytes, want 0", body.read)
		}
	})

	t.Run("RejectsOversizedGetByLimitReader", func(t *testing.T) {
		body := &countingReader{r: bytes.NewReader(bytes.Repeat([]byte("y"), 4096))}
		s, err := NewS3Store(S3Config{
			Endpoint:        "http://127.0.0.1:9000",
			Region:          "us-east-1",
			Bucket:          "bkt",
			AccessKeyID:     "AKIA",
			SecretAccessKey: "SECRET",
			UsePathStyle:    true,
			MaxGetBytes:     512,
			Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
				return &http.Response{
					StatusCode:    http.StatusOK,
					ContentLength: -1,
					Header:        http.Header{},
					Body:          io.NopCloser(body),
				}, nil
			}),
		})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := s.Get(context.Background(), "wal/stream.wal"); !errors.Is(err, ErrCorrupted) {
			t.Fatalf("oversized Get (streamed) err = %v, want ErrCorrupted", err)
		}
		if body.read > 513 {
			t.Fatalf("streamed oversized Get read %d bytes, want <= 513", body.read)
		}
	})

	t.Run("RejectsOversizedListXML", func(t *testing.T) {
		s, err := NewS3Store(S3Config{
			Endpoint:        "http://127.0.0.1:9000",
			Region:          "us-east-1",
			Bucket:          "bkt",
			AccessKeyID:     "AKIA",
			SecretAccessKey: "SECRET",
			UsePathStyle:    true,
			MaxListBytes:    256,
			Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
				payload := strings.Repeat("a", 1024)
				return &http.Response{
					StatusCode:    http.StatusOK,
					ContentLength: -1,
					Header:        http.Header{},
					Body:          io.NopCloser(strings.NewReader(payload)),
				}, nil
			}),
		})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := s.List(context.Background(), "wal/"); !errors.Is(err, ErrCorrupted) {
			t.Fatalf("oversized List err = %v, want ErrCorrupted", err)
		}
	})

	t.Run("CapsErrorBodyDrain", func(t *testing.T) {
		body := &countingReader{r: bytes.NewReader(bytes.Repeat([]byte("E"), 512<<10))}
		s, err := NewS3Store(S3Config{
			Endpoint:        "http://127.0.0.1:9000",
			Region:          "us-east-1",
			Bucket:          "bkt",
			AccessKeyID:     "AKIA",
			SecretAccessKey: "SECRET",
			UsePathStyle:    true,
			MaxAttempts:     1,
			Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
				return &http.Response{
					StatusCode:    http.StatusInternalServerError,
					ContentLength: 512 << 10,
					Header:        http.Header{},
					Body:          io.NopCloser(body),
				}, nil
			}),
		})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := s.Get(context.Background(), "wal/err.wal"); err == nil {
			t.Fatal("expected error on HTTP 500")
		}
		if body.read > s3MaxErrorDrainBytes+4096 {
			t.Fatalf("error body drain read %d bytes, want <= %d", body.read, s3MaxErrorDrainBytes+4096)
		}
	})

	t.Run("HonorsRequestTimeout", func(t *testing.T) {
		s, err := NewS3Store(S3Config{
			Endpoint:        "http://127.0.0.1:9000",
			Region:          "us-east-1",
			Bucket:          "bkt",
			AccessKeyID:     "AKIA",
			SecretAccessKey: "SECRET",
			UsePathStyle:    true,
			RequestTimeout:  50 * time.Millisecond,
			Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
				<-req.Context().Done()
				return nil, req.Context().Err()
			}),
		})
		if err != nil {
			t.Fatal(err)
		}
		start := time.Now()
		_, err = s.Get(context.Background(), "wal/slow.wal")
		if err == nil {
			t.Fatal("expected timeout error from hanging endpoint")
		}
		if elapsed := time.Since(start); elapsed > 2*time.Second {
			t.Fatalf("request timeout took %v, want prompt failure around 50ms", elapsed)
		}
	})
}

func TestS3StoreRetryResilience(t *testing.T) {
	t.Run("RetriesTransientStatusesAndResignsSigV4", func(t *testing.T) {
		ctx := context.Background()
		baseTr := newMockS3Transport("retry-bkt", true, 2)

		var (
			mu         sync.Mutex
			clock      = time.Date(2026, 8, 1, 10, 0, 0, 0, time.UTC)
			failCodes  []int
			seenDates  []string
			seenAuths  []string
			sleepCalls []time.Duration
		)

		wrappedTr := roundTripFunc(func(req *http.Request) (*http.Response, error) {
			mu.Lock()
			seenDates = append(seenDates, req.Header.Get("X-Amz-Date"))
			seenAuths = append(seenAuths, req.Header.Get("Authorization"))
			var injected int
			if len(failCodes) > 0 {
				injected = failCodes[0]
				failCodes = failCodes[1:]
			}
			mu.Unlock()
			if injected != 0 {
				return mockHTTPResp(injected, nil, fmt.Sprintf("transient-%d", injected)), nil
			}
			return baseTr.RoundTrip(req)
		})

		store, err := NewS3Store(S3Config{
			Endpoint:         "http://127.0.0.1:9000",
			Region:           "us-east-1",
			Bucket:           "retry-bkt",
			AccessKeyID:      "AKIA",
			SecretAccessKey:  "SECRET",
			UsePathStyle:     true,
			Transport:        wrappedTr,
			MaxAttempts:      4,
			RetryBaseBackoff: 10 * time.Millisecond,
			RetryMaxBackoff:  1 * time.Second,
			Now: func() time.Time {
				mu.Lock()
				defer mu.Unlock()
				clock = clock.Add(time.Second)
				return clock
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		store.sleep = func(ctx context.Context, d time.Duration) error {
			mu.Lock()
			sleepCalls = append(sleepCalls, d)
			mu.Unlock()
			return ctx.Err()
		}

		resetObs := func(codes ...int) {
			mu.Lock()
			failCodes = append([]int(nil), codes...)
			seenDates = nil
			seenAuths = nil
			sleepCalls = nil
			mu.Unlock()
		}

		// 1. PUT recovers after 429 -> 503 -> 500 with rewound body and fresh SigV4 timestamp per attempt.
		resetObs(http.StatusTooManyRequests, http.StatusServiceUnavailable, http.StatusInternalServerError)
		payload := []byte("important-wal-segment-bytes")
		if err := store.Put(ctx, "wal/seg-1.wal", payload); err != nil {
			t.Fatalf("Put retry failed: %v", err)
		}
		if len(seenDates) != 4 || len(sleepCalls) != 3 {
			t.Fatalf("Put attempts=%d sleeps=%d, want 4/3", len(seenDates), len(sleepCalls))
		}
		for i := 1; i < len(seenDates); i++ {
			if seenDates[i] == seenDates[i-1] || seenAuths[i] == seenAuths[i-1] {
				t.Fatalf("attempt %d did not re-sign SigV4 with fresh timestamp: dates=%v", i, seenDates)
			}
		}

		// 2. GET recovers after 502 -> 504.
		resetObs(http.StatusBadGateway, http.StatusGatewayTimeout)
		got, err := store.Get(ctx, "wal/seg-1.wal")
		if err != nil || !bytes.Equal(got, payload) {
			t.Fatalf("Get retry = (%q, %v), want %q", got, err, payload)
		}
		if len(seenDates) != 3 {
			t.Fatalf("Get attempts = %d, want 3", len(seenDates))
		}

		// 3. HEAD recovers after 503.
		resetObs(http.StatusServiceUnavailable)
		info, err := store.Head(ctx, "wal/seg-1.wal")
		if err != nil || info.Size != int64(len(payload)) {
			t.Fatalf("Head retry = (%+v, %v)", info, err)
		}
		if len(seenDates) != 2 {
			t.Fatalf("Head attempts = %d, want 2", len(seenDates))
		}

		// 4. Paginated LIST recovers when page 2 fails with 429 then 503.
		resetObs()
		for i := 2; i <= 4; i++ {
			if err := store.Put(ctx, fmt.Sprintf("wal/seg-%d.wal", i), payload); err != nil {
				t.Fatal(err)
			}
		}
		// 0 means pass page 1; then page 2 fails 429, 503, then succeeds.
		resetObs(0, http.StatusTooManyRequests, http.StatusServiceUnavailable)
		objs, err := store.List(ctx, "wal/")
		if err != nil || len(objs) != 4 {
			t.Fatalf("List retry = (%d objs, %v), want 4", len(objs), err)
		}
		if len(seenDates) != 4 {
			t.Fatalf("List total HTTP attempts = %d, want 4", len(seenDates))
		}

		// 5. DELETE recovers after 500.
		resetObs(http.StatusInternalServerError)
		if err := store.Delete(ctx, "wal/seg-1.wal"); err != nil {
			t.Fatalf("Delete retry failed: %v", err)
		}
		if len(seenDates) != 2 {
			t.Fatalf("Delete attempts = %d, want 2", len(seenDates))
		}
	})

	t.Run("HonorsRetryAfterSecondsHTTPDateAndCap", func(t *testing.T) {
		ctx := context.Background()
		fixedNow := time.Date(2026, 8, 1, 12, 0, 0, 0, time.UTC)

		var (
			attempt    int
			sleepCalls []time.Duration
		)
		headers := []http.Header{
			{"Retry-After": {"2"}},
			{"Retry-After": {fixedNow.Add(3 * time.Second).Format(http.TimeFormat)}},
			{"Retry-After": {"99999"}}, // must be capped at RetryMaxBackoff (4s)
		}
		store, err := NewS3Store(S3Config{
			Endpoint:         "http://127.0.0.1:9000",
			Region:           "us-east-1",
			Bucket:           "bkt",
			AccessKeyID:      "AKIA",
			SecretAccessKey:  "SECRET",
			UsePathStyle:     true,
			MaxAttempts:      4,
			RetryBaseBackoff: 10 * time.Millisecond,
			RetryMaxBackoff:  4 * time.Second,
			Now:              func() time.Time { return fixedNow },
			Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
				idx := attempt
				attempt++
				if idx < len(headers) {
					return mockHTTPResp(http.StatusTooManyRequests, headers[idx], "slow down"), nil
				}
				return mockHTTPResp(http.StatusOK, nil, "ok-after-retry-after"), nil
			}),
		})
		if err != nil {
			t.Fatal(err)
		}
		store.sleep = func(ctx context.Context, d time.Duration) error {
			sleepCalls = append(sleepCalls, d)
			return ctx.Err()
		}

		got, err := store.Get(ctx, "wal/ra.wal")
		if err != nil || string(got) != "ok-after-retry-after" {
			t.Fatalf("Get = (%q, %v)", got, err)
		}
		wantSleeps := []time.Duration{2 * time.Second, 3 * time.Second, 4 * time.Second}
		if len(sleepCalls) != len(wantSleeps) {
			t.Fatalf("sleeps = %v, want %v", sleepCalls, wantSleeps)
		}
		for i := range wantSleeps {
			if sleepCalls[i] != wantSleeps[i] {
				t.Fatalf("sleep[%d] = %v, want %v", i, sleepCalls[i], wantSleeps[i])
			}
		}
	})

	t.Run("NeverRetries4xxClientErrors", func(t *testing.T) {
		ctx := context.Background()
		for _, status := range []int{http.StatusBadRequest, http.StatusForbidden, http.StatusNotFound} {
			var attempts atomic.Int32
			store, err := NewS3Store(S3Config{
				Endpoint:         "http://127.0.0.1:9000",
				Region:           "us-east-1",
				Bucket:           "bkt",
				AccessKeyID:      "AKIA",
				SecretAccessKey:  "SECRET",
				UsePathStyle:     true,
				MaxAttempts:      4,
				RetryBaseBackoff: time.Millisecond,
				Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
					attempts.Add(1)
					return mockHTTPResp(status, nil, "client-error"), nil
				}),
			})
			if err != nil {
				t.Fatal(err)
			}
			_, err = store.Get(ctx, "wal/client-err.wal")
			if err == nil {
				t.Fatalf("status %d: expected error", status)
			}
			if status == http.StatusNotFound && !errors.Is(err, ErrNotFound) {
				t.Fatalf("404 err = %v, want ErrNotFound", err)
			}
			if got := attempts.Load(); got != 1 {
				t.Fatalf("status %d made %d attempts, want exactly 1 (no retry on 4xx)", status, got)
			}
		}
	})

	t.Run("RetriesTransientNetworkErrorsNotTLS", func(t *testing.T) {
		ctx := context.Background()

		// Transient ECONNRESET and mid-stream UnexpectedEOF both recover.
		var attempts atomic.Int32
		store, err := NewS3Store(S3Config{
			Endpoint:         "http://127.0.0.1:9000",
			Region:           "us-east-1",
			Bucket:           "bkt",
			AccessKeyID:      "AKIA",
			SecretAccessKey:  "SECRET",
			UsePathStyle:     true,
			MaxAttempts:      4,
			RetryBaseBackoff: time.Millisecond,
			Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
				n := attempts.Add(1)
				switch n {
				case 1:
					return nil, syscall.ECONNRESET
				case 2:
					return &http.Response{
						StatusCode:    http.StatusOK,
						ContentLength: -1,
						Header:        http.Header{},
						Body: io.NopCloser(errReader{
							err: io.ErrUnexpectedEOF,
						}),
					}, nil
				default:
					return mockHTTPResp(http.StatusOK, nil, "recovered-net"), nil
				}
			}),
		})
		if err != nil {
			t.Fatal(err)
		}
		got, err := store.Get(ctx, "wal/net.wal")
		if err != nil || string(got) != "recovered-net" {
			t.Fatalf("transient network retry = (%q, %v)", got, err)
		}
		if attempts.Load() != 3 {
			t.Fatalf("transient network attempts = %d, want 3", attempts.Load())
		}

		// Permanent TLS x509 error must NOT be retried.
		var tlsAttempts atomic.Int32
		tlsStore, err := NewS3Store(S3Config{
			Endpoint:         "https://127.0.0.1:9000",
			Region:           "us-east-1",
			Bucket:           "bkt",
			AccessKeyID:      "AKIA",
			SecretAccessKey:  "SECRET",
			UsePathStyle:     true,
			MaxAttempts:      4,
			RetryBaseBackoff: time.Millisecond,
			Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
				tlsAttempts.Add(1)
				return nil, x509.UnknownAuthorityError{}
			}),
		})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := tlsStore.Get(ctx, "wal/tls.wal"); err == nil {
			t.Fatal("expected TLS error")
		}
		if tlsAttempts.Load() != 1 {
			t.Fatalf("TLS error attempts = %d, want 1", tlsAttempts.Load())
		}
	})

	t.Run("RespectsContextCancelDuringBackoffAndExhaustsAttempts", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		var attempts atomic.Int32
		store, err := NewS3Store(S3Config{
			Endpoint:         "http://127.0.0.1:9000",
			Region:           "us-east-1",
			Bucket:           "bkt",
			AccessKeyID:      "AKIA",
			SecretAccessKey:  "SECRET",
			UsePathStyle:     true,
			MaxAttempts:      4,
			RetryBaseBackoff: 5 * time.Second,
			RetryMaxBackoff:  5 * time.Second,
			Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
				if attempts.Add(1) == 1 {
					go func() {
						time.Sleep(15 * time.Millisecond)
						cancel()
					}()
				}
				return mockHTTPResp(http.StatusServiceUnavailable, nil, "busy"), nil
			}),
		})
		if err != nil {
			t.Fatal(err)
		}
		start := time.Now()
		_, err = store.Get(ctx, "wal/cancel.wal")
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("canceled backoff err = %v, want context.Canceled", err)
		}
		if time.Since(start) > 2*time.Second {
			t.Fatalf("canceled backoff waited too long: %v", time.Since(start))
		}

		// Exhausting all 4 attempts returns the HTTP 503 error.
		var exhaustAttempts atomic.Int32
		exhaustStore, err := NewS3Store(S3Config{
			Endpoint:         "http://127.0.0.1:9000",
			Region:           "us-east-1",
			Bucket:           "bkt",
			AccessKeyID:      "AKIA",
			SecretAccessKey:  "SECRET",
			UsePathStyle:     true,
			MaxAttempts:      4,
			RetryBaseBackoff: time.Millisecond,
			Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
				exhaustAttempts.Add(1)
				return mockHTTPResp(http.StatusServiceUnavailable, nil, "still-down"), nil
			}),
		})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := exhaustStore.Get(context.Background(), "wal/down.wal"); err == nil || !strings.Contains(err.Error(), "503") {
			t.Fatalf("exhausted attempts err = %v, want HTTP 503", err)
		}
		if exhaustAttempts.Load() != 4 {
			t.Fatalf("exhausted attempts = %d, want 4", exhaustAttempts.Load())
		}
	})
}

type errReader struct{ err error }

func (e errReader) Read([]byte) (int, error) { return 0, e.err }

func TestParseRetryAfterOverflowClamped(t *testing.T) {
	d, ok := parseRetryAfter("99999999999999", time.Unix(0, 0))
	if !ok || d != time.Duration(math.MaxInt64) {
		t.Fatalf("parseRetryAfter overflow = (%v, %v), want (%v, true)", d, ok, time.Duration(math.MaxInt64))
	}
}
