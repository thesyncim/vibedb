package pitr

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

func runObjectStoreConformanceSuite(t *testing.T, newStore func(t *testing.T) ObjectStore) {
	t.Helper()

	t.Run("CRUDAndList", func(t *testing.T) {
		ctx := context.Background()
		s := newStore(t)

		// Missing key returns ErrNotFound.
		if _, err := s.Get(ctx, "wal/missing.wal"); !errors.Is(err, ErrNotFound) {
			t.Fatalf("Get missing: got %v, want ErrNotFound", err)
		}
		if _, err := s.Head(ctx, "wal/missing.wal"); !errors.Is(err, ErrNotFound) {
			t.Fatalf("Head missing: got %v, want ErrNotFound", err)
		}
		// Delete on missing key is idempotent.
		if err := s.Delete(ctx, "wal/missing.wal"); err != nil {
			t.Fatalf("Delete missing: %v", err)
		}

		// Put and Get.
		items := map[string][]byte{
			"wal/002.wal":     []byte("segment-two"),
			"wal/001.wal":     []byte("segment-one-longer"),
			"backups/b1.json": []byte(`{"id":"b1"}`),
			"blobs/sha256/aa": {},
		}
		for k, v := range items {
			if err := s.Put(ctx, k, v); err != nil {
				t.Fatalf("Put %q: %v", k, err)
			}
		}

		for k, want := range items {
			got, err := s.Get(ctx, k)
			if err != nil {
				t.Fatalf("Get %q: %v", k, err)
			}
			if !bytes.Equal(got, want) {
				t.Fatalf("Get %q: got %q, want %q", k, got, want)
			}
			info, err := s.Head(ctx, k)
			if err != nil {
				t.Fatalf("Head %q: %v", k, err)
			}
			if info.Key != k || info.Size != int64(len(want)) {
				t.Fatalf("Head %q: got %+v, want size %d", k, info, len(want))
			}
		}

		// Overwrite existing key.
		if err := s.Put(ctx, "wal/001.wal", []byte("updated")); err != nil {
			t.Fatalf("Put overwrite: %v", err)
		}
		got, err := s.Get(ctx, "wal/001.wal")
		if err != nil || string(got) != "updated" {
			t.Fatalf("Get after overwrite: got %q, err=%v", got, err)
		}

		// List with prefix.
		walList, err := s.List(ctx, "wal/")
		if err != nil {
			t.Fatalf("List wal/: %v", err)
		}
		if len(walList) != 2 || walList[0].Key != "wal/001.wal" || walList[1].Key != "wal/002.wal" {
			t.Fatalf("List wal/: got %+v", walList)
		}

		// List all with empty prefix.
		all, err := s.List(ctx, "")
		if err != nil {
			t.Fatalf("List all: %v", err)
		}
		if len(all) != 4 {
			t.Fatalf("List all: got %d items, want 4", len(all))
		}
		for i := 1; i < len(all); i++ {
			if all[i-1].Key >= all[i].Key {
				t.Fatalf("List not sorted: %+v", all)
			}
		}

		// Directory prefix key behaves consistently across all stores (not found on Get/Head, no-op on Delete).
		if _, err := s.Get(ctx, "wal"); !errors.Is(err, ErrNotFound) {
			t.Fatalf("Get directory prefix: got %v, want ErrNotFound", err)
		}
		if _, err := s.Head(ctx, "wal"); !errors.Is(err, ErrNotFound) {
			t.Fatalf("Head directory prefix: got %v, want ErrNotFound", err)
		}
		if err := s.Delete(ctx, "wal"); err != nil {
			t.Fatalf("Delete directory prefix: got %v, want nil", err)
		}
		// Existing object under wal/ must still be intact.
		if _, err := s.Get(ctx, "wal/002.wal"); err != nil {
			t.Fatalf("Get wal/002.wal after deleting prefix: %v", err)
		}

		// Delete and confirm gone.
		if err := s.Delete(ctx, "wal/001.wal"); err != nil {
			t.Fatalf("Delete: %v", err)
		}
		if _, err := s.Get(ctx, "wal/001.wal"); !errors.Is(err, ErrNotFound) {
			t.Fatalf("Get after delete: got %v, want ErrNotFound", err)
		}
	})

	t.Run("PathTraversalRejected", func(t *testing.T) {
		ctx := context.Background()
		s := newStore(t)

		badKeys := []string{
			"",
			"/",
			"/etc/passwd",
			"wal/",
			"..",
			"../secret",
			"wal/../../secret",
			"wal/./001.wal",
			"wal//001.wal",
			"wal\\001.wal",
			"wal/001\x00.wal",
		}
		for _, k := range badKeys {
			if err := s.Put(ctx, k, []byte("x")); !errors.Is(err, ErrInvalidKey) {
				t.Errorf("Put(%q): got %v, want ErrInvalidKey", k, err)
			}
			if _, err := s.Get(ctx, k); !errors.Is(err, ErrInvalidKey) {
				t.Errorf("Get(%q): got %v, want ErrInvalidKey", k, err)
			}
			if _, err := s.Head(ctx, k); !errors.Is(err, ErrInvalidKey) {
				t.Errorf("Head(%q): got %v, want ErrInvalidKey", k, err)
			}
			if err := s.Delete(ctx, k); !errors.Is(err, ErrInvalidKey) {
				t.Errorf("Delete(%q): got %v, want ErrInvalidKey", k, err)
			}
		}

		badPrefixes := []string{
			"/",
			"/wal/",
			"../wal/",
			"wal/../other/",
			"wal//",
			"wal\\sub/",
			"wal\x00/",
		}
		for _, p := range badPrefixes {
			if _, err := s.List(ctx, p); !errors.Is(err, ErrInvalidKey) {
				t.Errorf("List(%q): got %v, want ErrInvalidKey", p, err)
			}
		}
	})

	t.Run("ContextCanceled", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		s := newStore(t)

		if err := s.Put(ctx, "a/b", []byte("x")); !errors.Is(err, context.Canceled) {
			t.Fatalf("Put canceled: got %v", err)
		}
		if _, err := s.Get(ctx, "a/b"); !errors.Is(err, context.Canceled) {
			t.Fatalf("Get canceled: got %v", err)
		}
		if _, err := s.Head(ctx, "a/b"); !errors.Is(err, context.Canceled) {
			t.Fatalf("Head canceled: got %v", err)
		}
		if err := s.Delete(ctx, "a/b"); !errors.Is(err, context.Canceled) {
			t.Fatalf("Delete canceled: got %v", err)
		}
		if _, err := s.List(ctx, ""); !errors.Is(err, context.Canceled) {
			t.Fatalf("List canceled: got %v", err)
		}
	})

	t.Run("ConcurrentAccess", func(t *testing.T) {
		ctx := context.Background()
		s := newStore(t)

		var wg sync.WaitGroup
		for g := 0; g < 8; g++ {
			g := g
			wg.Add(1)
			go func() {
				defer wg.Done()
				for i := 0; i < 20; i++ {
					key := fmt.Sprintf("workers/g%d/item-%02d", g, i)
					payload := []byte(fmt.Sprintf("payload-%d-%d", g, i))
					if err := s.Put(ctx, key, payload); err != nil {
						t.Errorf("Put %q: %v", key, err)
						return
					}
					got, err := s.Get(ctx, key)
					if err != nil {
						t.Errorf("Get %q: %v", key, err)
						return
					}
					if !bytes.Equal(got, payload) {
						t.Errorf("Get %q mismatch: got %q, want %q", key, got, payload)
						return
					}
					if _, err := s.Head(ctx, key); err != nil {
						t.Errorf("Head %q: %v", key, err)
						return
					}
				}
			}()
		}
		wg.Wait()

		objs, err := s.List(ctx, "workers/")
		if err != nil {
			t.Fatalf("List workers/: %v", err)
		}
		if len(objs) != 160 {
			t.Fatalf("List workers/: got %d, want 160", len(objs))
		}
	})
}

func TestMemoryStore(t *testing.T) {
	runObjectStoreConformanceSuite(t, func(t *testing.T) ObjectStore {
		return NewMemoryStore()
	})
}

func TestFileStore(t *testing.T) {
	runObjectStoreConformanceSuite(t, func(t *testing.T) ObjectStore {
		fs, err := NewFileStore(t.TempDir())
		if err != nil {
			t.Fatalf("NewFileStore: %v", err)
		}
		return fs
	})

	// Verify no temp files are left behind after Put.
	dir := t.TempDir()
	fs, err := NewFileStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	if err := fs.Put(context.Background(), "nested/dir/file.bin", []byte("hello")); err != nil {
		t.Fatal(err)
	}
	entries, err := os.ReadDir(filepath.Join(dir, "nested", "dir"))
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 1 || entries[0].Name() != "file.bin" {
		t.Fatalf("unexpected directory entries: %+v", entries)
	}
}

// mockS3Transport implements an in-memory S3 HTTP server via http.RoundTripper
// (no sockets opened), supporting PUT/GET/HEAD/DELETE and paginated ListObjectsV2.
type mockS3Transport struct {
	mu              sync.Mutex
	bucket          string
	usePathStyle    bool
	pageSize        int
	objects         map[string][]byte
	lastAuthHeaders []string
	failNextStatus  int
}

func newMockS3Transport(bucket string, usePathStyle bool, pageSize int) *mockS3Transport {
	return &mockS3Transport{
		bucket:       bucket,
		usePathStyle: usePathStyle,
		pageSize:     pageSize,
		objects:      make(map[string][]byte),
	}
}

func (m *mockS3Transport) RoundTrip(req *http.Request) (*http.Response, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	auth := req.Header.Get("Authorization")
	if !strings.HasPrefix(auth, "AWS4-HMAC-SHA256 Credential=") {
		return mockHTTPResp(http.StatusForbidden, nil, "missing sigv4 auth"), nil
	}
	if req.Header.Get("X-Amz-Date") == "" || req.Header.Get("X-Amz-Content-Sha256") == "" {
		return mockHTTPResp(http.StatusBadRequest, nil, "missing amz headers"), nil
	}
	m.lastAuthHeaders = append(m.lastAuthHeaders, auth)

	if m.failNextStatus != 0 {
		code := m.failNextStatus
		m.failNextStatus = 0
		return mockHTTPResp(code, nil, "injected error"), nil
	}

	// Verify bucket addressing.
	key := strings.TrimPrefix(req.URL.Path, "/")
	if m.usePathStyle {
		prefix := m.bucket + "/"
		if key == m.bucket {
			key = ""
		} else if strings.HasPrefix(key, prefix) {
			key = strings.TrimPrefix(key, prefix)
		} else {
			return mockHTTPResp(http.StatusNotFound, nil, "wrong path-style bucket"), nil
		}
	} else {
		if !strings.HasPrefix(req.Host, m.bucket+".") {
			return mockHTTPResp(http.StatusNotFound, nil, "wrong virtual-host bucket"), nil
		}
	}

	// ListObjectsV2.
	if req.Method == http.MethodGet && req.URL.Query().Get("list-type") == "2" {
		pfx := req.URL.Query().Get("prefix")
		token := req.URL.Query().Get("continuation-token")
		var keys []string
		for k := range m.objects {
			if strings.HasPrefix(k, pfx) {
				keys = append(keys, k)
			}
		}
		sort.Strings(keys)

		start := 0
		if token != "" {
			idx, err := strconv.Atoi(token)
			if err == nil && idx >= 0 && idx <= len(keys) {
				start = idx
			}
		}
		end := len(keys)
		isTruncated := false
		nextToken := ""
		if m.pageSize > 0 && end-start > m.pageSize {
			end = start + m.pageSize
			isTruncated = true
			nextToken = strconv.Itoa(end)
		}

		var xmlBuf strings.Builder
		xmlBuf.WriteString(`<?xml version="1.0" encoding="UTF-8"?><ListBucketResult>`)
		xmlBuf.WriteString(fmt.Sprintf(`<IsTruncated>%v</IsTruncated>`, isTruncated))
		if nextToken != "" {
			xmlBuf.WriteString(fmt.Sprintf(`<NextContinuationToken>%s</NextContinuationToken>`, nextToken))
		}
		for _, k := range keys[start:end] {
			data := m.objects[k]
			sum := sha256.Sum256(data)
			xmlBuf.WriteString(fmt.Sprintf(
				`<Contents><Key>%s</Key><LastModified>2026-01-01T00:00:00Z</LastModified><ETag>"%s"</ETag><Size>%d</Size></Contents>`,
				k, hex.EncodeToString(sum[:]), len(data),
			))
		}
		xmlBuf.WriteString(`</ListBucketResult>`)
		return mockHTTPResp(http.StatusOK, http.Header{"Content-Type": {"application/xml"}}, xmlBuf.String()), nil
	}

	switch req.Method {
	case http.MethodPut:
		var body []byte
		if req.Body != nil {
			var err error
			body, err = io.ReadAll(req.Body)
			if err != nil {
				return nil, err
			}
		}
		sum := sha256.Sum256(body)
		if gotHash := req.Header.Get("X-Amz-Content-Sha256"); gotHash != hex.EncodeToString(sum[:]) {
			return mockHTTPResp(http.StatusBadRequest, nil, "x-amz-content-sha256 mismatch"), nil
		}
		m.objects[key] = body
		return mockHTTPResp(http.StatusOK, nil, ""), nil

	case http.MethodGet:
		data, ok := m.objects[key]
		if !ok {
			return mockHTTPResp(http.StatusNotFound, nil, "NoSuchKey"), nil
		}
		return mockHTTPResp(http.StatusOK, nil, string(data)), nil

	case http.MethodHead:
		data, ok := m.objects[key]
		if !ok {
			return mockHTTPResp(http.StatusNotFound, nil, ""), nil
		}
		sum := sha256.Sum256(data)
		hdr := http.Header{
			"Content-Length": {strconv.Itoa(len(data))},
			"Last-Modified":  {time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC).Format(http.TimeFormat)},
		}
		hdr.Set("ETag", `"`+hex.EncodeToString(sum[:])+`"`)
		return mockHTTPResp(http.StatusOK, hdr, ""), nil

	case http.MethodDelete:
		delete(m.objects, key)
		return mockHTTPResp(http.StatusNoContent, nil, ""), nil

	default:
		return mockHTTPResp(http.StatusMethodNotAllowed, nil, "unsupported method"), nil
	}
}

func mockHTTPResp(status int, hdr http.Header, body string) *http.Response {
	if hdr == nil {
		hdr = make(http.Header)
	}
	return &http.Response{
		StatusCode:    status,
		Header:        hdr,
		Body:          io.NopCloser(strings.NewReader(body)),
		ContentLength: int64(len(body)),
	}
}

func TestS3StoreVirtualHostAndPathStyle(t *testing.T) {
	t.Run("VirtualHost", func(t *testing.T) {
		runObjectStoreConformanceSuite(t, func(t *testing.T) ObjectStore {
			tr := newMockS3Transport("vibedb-backups", false, 2) // small pageSize exercises pagination!
			store, err := NewS3Store(S3Config{
				Endpoint:        "https://s3.us-east-1.amazonaws.com",
				Region:          "us-east-1",
				Bucket:          "vibedb-backups",
				Prefix:          "cluster-a",
				AccessKeyID:     "AKIAIOSFODNN7EXAMPLE",
				SecretAccessKey: "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
				SessionToken:    "test-session-token",
				UsePathStyle:    false,
				Transport:       tr,
			})
			if err != nil {
				t.Fatalf("NewS3Store: %v", err)
			}
			return store
		})
	})

	t.Run("PathStyleMinIO", func(t *testing.T) {
		runObjectStoreConformanceSuite(t, func(t *testing.T) ObjectStore {
			tr := newMockS3Transport("pitr-bucket", true, 3)
			store, err := NewS3Store(S3Config{
				Endpoint:        "http://127.0.0.1:9000",
				Region:          "us-east-1",
				Bucket:          "pitr-bucket",
				AccessKeyID:     "minioadmin",
				SecretAccessKey: "minioadmin",
				UsePathStyle:    true,
				Transport:       tr,
			})
			if err != nil {
				t.Fatalf("NewS3Store: %v", err)
			}
			return store
		})
	})

	t.Run("ErrorHandlingAndPagination", func(t *testing.T) {
		ctx := context.Background()
		tr := newMockS3Transport("bkt", true, 2)
		store, err := NewS3Store(S3Config{
			Endpoint:         "http://127.0.0.1:9000",
			Region:           "us-east-1",
			Bucket:           "bkt",
			AccessKeyID:      "ak",
			SecretAccessKey:  "sk",
			UsePathStyle:     true,
			Transport:        tr,
			RetryBaseBackoff: time.Millisecond,
		})
		if err != nil {
			t.Fatal(err)
		}

		// Populate 5 items so pageSize=2 forces 3 paginated ListObjectsV2 requests.
		for i := 0; i < 5; i++ {
			if err := store.Put(ctx, fmt.Sprintf("wal/seg-%02d.wal", i), []byte("data")); err != nil {
				t.Fatal(err)
			}
		}
		list, err := store.List(ctx, "wal/")
		if err != nil {
			t.Fatalf("paginated List: %v", err)
		}
		if len(list) != 5 {
			t.Fatalf("paginated List: got %d, want 5", len(list))
		}

		// Single transient 500 recovers automatically via retry.
		tr.failNextStatus = http.StatusInternalServerError
		if got, err := store.Get(ctx, "wal/seg-00.wal"); err != nil || string(got) != "data" {
			t.Fatalf("expected transient 500 to recover via retry, got (%q, %v)", got, err)
		}

		// Non-retryable 403 error propagates immediately without retry.
		tr.failNextStatus = http.StatusForbidden
		if _, err := store.Get(ctx, "wal/seg-00.wal"); err == nil || errors.Is(err, ErrNotFound) {
			t.Fatalf("expected 403 error, got %v", err)
		}

		// Special URL characters in keys (+, %, space, $) round-trip cleanly.
		specialKey := "wal/seg 1+2%20$foo.wal"
		if err := store.Put(ctx, specialKey, []byte("special-payload")); err != nil {
			t.Fatalf("Put special key: %v", err)
		}
		gotSpecial, err := store.Get(ctx, specialKey)
		if err != nil || string(gotSpecial) != "special-payload" {
			t.Fatalf("Get special key: got %q, err=%v", gotSpecial, err)
		}
		if info, err := store.Head(ctx, specialKey); err != nil || info.Size != int64(len("special-payload")) {
			t.Fatalf("Head special key: info=%+v err=%v", info, err)
		}
		if err := store.Delete(ctx, specialKey); err != nil {
			t.Fatalf("Delete special key: %v", err)
		}

		// Invalid bucket names are rejected.
		for _, badBucket := range []string{"../evil", "a/b", "bad bucket", ".."} {
			if _, err := NewS3Store(S3Config{
				Endpoint:        "http://127.0.0.1:9000",
				Region:          "us-east-1",
				Bucket:          badBucket,
				AccessKeyID:     "ak",
				SecretAccessKey: "sk",
				UsePathStyle:    true,
				Transport:       tr,
			}); !errors.Is(err, ErrInvalidKey) {
				t.Errorf("NewS3Store(bucket=%q): got %v, want ErrInvalidKey", badBucket, err)
			}
		}
	})
}

// TestS3SigV4OfficialAWSVectors verifies our SigV4 signer against the official
// AWS S3 Signature Version 4 documentation test vectors.
// signV4 signs req in-place using AWS Signature Version 4 for service "s3".
func signV4(req *http.Request, payloadHash, accessKey, secretKey, region string, now time.Time) {
	now = now.UTC()
	dateStamp := now.Format("20060102")
	signingKey := deriveSigV4SigningKey(secretKey, dateStamp, region, s3ServiceName)
	signV4WithKey(req, payloadHash, accessKey, signingKey, region, now, dateStamp)
}

func TestS3SigV4OfficialAWSVectors(t *testing.T) {
	const (
		accessKey = "AKIAIOSFODNN7EXAMPLE"
		secretKey = "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY"
		region    = "us-east-1"
	)
	fixedTime := time.Date(2013, 5, 24, 0, 0, 0, 0, time.UTC)

	t.Run("GETObjectVector", func(t *testing.T) {
		req, err := http.NewRequest(http.MethodGet, "https://examplebucket.s3.amazonaws.com/test.txt", nil)
		if err != nil {
			t.Fatal(err)
		}
		req.Host = "examplebucket.s3.amazonaws.com"
		req.Header.Set("Host", "examplebucket.s3.amazonaws.com") // must not duplicate host in canonical headers
		req.Header.Set("Range", "bytes=0-9")

		signV4(req, emptyPayloadSHA256, accessKey, secretKey, region, fixedTime)

		want := "AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE/20130524/us-east-1/s3/aws4_request, SignedHeaders=host;range;x-amz-content-sha256;x-amz-date, Signature=f0e8bdb87c964420e857bd35b5d6ed310bd44f0170aba48dd91039c6036bdb41"
		if got := req.Header.Get("Authorization"); got != want {
			t.Fatalf("GET SigV4 mismatch:\n got: %s\nwant: %s", got, want)
		}
	})

	t.Run("PUTObjectVector", func(t *testing.T) {
		payload := []byte("Welcome to Amazon S3.")
		sum := sha256.Sum256(payload)
		payloadHash := hex.EncodeToString(sum[:])

		req, err := http.NewRequest(http.MethodPut, "https://examplebucket.s3.amazonaws.com/test$file.text", bytes.NewReader(payload))
		if err != nil {
			t.Fatal(err)
		}
		req.Host = "examplebucket.s3.amazonaws.com"
		req.Header.Set("Date", "Fri, 24 May 2013 00:00:00 GMT")
		req.Header.Set("X-Amz-Storage-Class", "REDUCED_REDUNDANCY")

		signV4(req, payloadHash, accessKey, secretKey, region, fixedTime)

		want := "AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE/20130524/us-east-1/s3/aws4_request, SignedHeaders=date;host;x-amz-content-sha256;x-amz-date;x-amz-storage-class, Signature=98ad721746da40c64f1a55b78f14c238d841ea1380cd77a1b5971af0ece108bd"
		if got := req.Header.Get("Authorization"); got != want {
			t.Fatalf("PUT SigV4 mismatch:\n got: %s\nwant: %s", got, want)
		}
	})
}

func TestS3SigV4SigningKeyCacheAndPutWithSHA256(t *testing.T) {
	ctx := context.Background()
	tr := newMockS3Transport("cache-bkt", true, 10)

	var clockMu sync.Mutex
	curTime := time.Date(2026, 6, 15, 10, 0, 0, 0, time.UTC)
	store, err := NewS3Store(S3Config{
		Endpoint:        "http://127.0.0.1:9000",
		Region:          "us-east-1",
		Bucket:          "cache-bkt",
		AccessKeyID:     "ak",
		SecretAccessKey: "sk",
		UsePathStyle:    true,
		Transport:       tr,
		Now: func() time.Time {
			clockMu.Lock()
			defer clockMu.Unlock()
			return curTime
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	// Precomputed SHA-256 PUT succeeds and populates daily key cache.
	payload := []byte("prehashed-s3-payload-content")
	sumHex := sha256Hex(payload)
	if err := store.PutWithSHA256(ctx, "wal/seg1.wal", payload, sumHex); err != nil {
		t.Fatalf("PutWithSHA256: %v", err)
	}
	entryDay1 := store.signingKey.Load()
	if entryDay1 == nil || entryDay1.dateStamp != "20260615" {
		t.Fatalf("expected cached signing key for 20260615, got %+v", entryDay1)
	}

	// Subsequent same-day requests reuse the exact same cached key pointer.
	if _, err := store.Get(ctx, "wal/seg1.wal"); err != nil {
		t.Fatalf("Get: %v", err)
	}
	if _, err := store.Head(ctx, "wal/seg1.wal"); err != nil {
		t.Fatalf("Head: %v", err)
	}
	if got := store.signingKey.Load(); got != entryDay1 {
		t.Fatalf("expected same-day requests to reuse cached signing key pointer")
	}

	// Day rollover refreshes the cached signing key.
	clockMu.Lock()
	curTime = time.Date(2026, 6, 16, 0, 0, 1, 0, time.UTC)
	clockMu.Unlock()

	if _, err := store.Head(ctx, "wal/seg1.wal"); err != nil {
		t.Fatalf("Head after day rollover: %v", err)
	}
	entryDay2 := store.signingKey.Load()
	if entryDay2 == nil || entryDay2 == entryDay1 || entryDay2.dateStamp != "20260616" {
		t.Fatalf("expected refreshed signing key for 20260616, got %+v", entryDay2)
	}

	// Invalid precomputed SHA-256 rejected fail-closed.
	if err := store.PutWithSHA256(ctx, "wal/bad.wal", payload, "not-a-sha256"); !errors.Is(err, ErrCorrupted) {
		t.Fatalf("invalid precomputed sha256: got %v, want ErrCorrupted", err)
	}
	// Empty payload with non-empty-hash rejected fail-closed.
	if err := store.PutWithSHA256(ctx, "wal/empty.wal", nil, sumHex); !errors.Is(err, ErrCorrupted) {
		t.Fatalf("empty payload with wrong sha256: got %v, want ErrCorrupted", err)
	}
	// Empty payload with exact emptyPayloadSHA256 succeeds.
	if err := store.PutWithSHA256(ctx, "wal/empty.wal", nil, emptyPayloadSHA256); err != nil {
		t.Fatalf("empty payload with emptyPayloadSHA256: %v", err)
	}

	// MemoryStore.PutWithSHA256 enforces the same fail-closed empty-payload digest check.
	mem := NewMemoryStore()
	if err := mem.PutWithSHA256(ctx, "wal/empty.wal", nil, sumHex); !errors.Is(err, ErrCorrupted) {
		t.Fatalf("MemoryStore empty payload with wrong sha256: got %v, want ErrCorrupted", err)
	}
	if err := mem.PutWithSHA256(ctx, "wal/empty.wal", nil, emptyPayloadSHA256); err != nil {
		t.Fatalf("MemoryStore empty payload with emptyPayloadSHA256: %v", err)
	}
}

func TestFileStoreMaxGetBytesAndOrphanTempCleanup(t *testing.T) {
	t.Run("RejectsOversizedFile", func(t *testing.T) {
		ctx := context.Background()
		dir := t.TempDir()
		fs, err := NewFileStore(dir)
		if err != nil {
			t.Fatal(err)
		}
		if fs.MaxGetBytes != DefaultFileMaxGetBytes {
			t.Fatalf("default FileStore.MaxGetBytes = %d, want %d", fs.MaxGetBytes, DefaultFileMaxGetBytes)
		}
		fs.MaxGetBytes = 512

		exact := bytes.Repeat([]byte("a"), 512)
		if err := fs.Put(ctx, "wal/exact.wal", exact); err != nil {
			t.Fatal(err)
		}
		got, err := fs.Get(ctx, "wal/exact.wal")
		if err != nil || !bytes.Equal(got, exact) {
			t.Fatalf("exact-limit Get failed: len=%d err=%v", len(got), err)
		}

		oversized := bytes.Repeat([]byte("b"), 513)
		if err := fs.Put(ctx, "wal/oversized.wal", oversized); err != nil {
			t.Fatal(err)
		}
		if _, err := fs.Get(ctx, "wal/oversized.wal"); !errors.Is(err, ErrCorrupted) {
			t.Fatalf("oversized FileStore.Get err = %v, want ErrCorrupted", err)
		}
	})

	t.Run("OrphanTempCleanupAndPruneIntegration", func(t *testing.T) {
		ctx := context.Background()
		dir := t.TempDir()
		fs, err := NewFileStore(dir)
		if err != nil {
			t.Fatal(err)
		}

		// Store a real object so nested wal/ directory exists.
		if err := fs.Put(ctx, "wal/real.wal", []byte("real-data")); err != nil {
			t.Fatal(err)
		}
		stale1 := filepath.Join(dir, fileStoreTempPrefix+"stale-root")
		stale2 := filepath.Join(dir, "wal", fileStoreTempPrefix+"stale-nested")
		fresh := filepath.Join(dir, "wal", fileStoreTempPrefix+"fresh-writer")
		for _, p := range []string{stale1, stale2, fresh} {
			if err := os.WriteFile(p, []byte("partial"), 0o600); err != nil {
				t.Fatal(err)
			}
		}
		oldTime := time.Now().Add(-2 * time.Hour)
		if err := os.Chtimes(stale1, oldTime, oldTime); err != nil {
			t.Fatal(err)
		}
		if err := os.Chtimes(stale2, oldTime, oldTime); err != nil {
			t.Fatal(err)
		}

		// PruneBefore sweeps stale orphan temp files while sparing fresh ones and real objects.
		pruneRes, err := PruneBefore(ctx, fs, 0)
		if err != nil {
			t.Fatalf("PruneBefore: %v", err)
		}
		if pruneRes.DeletedTempFiles != 2 {
			t.Fatalf("PruneBefore DeletedTempFiles = %d, want 2", pruneRes.DeletedTempFiles)
		}
		for _, gone := range []string{stale1, stale2} {
			if _, statErr := os.Stat(gone); !errors.Is(statErr, os.ErrNotExist) {
				t.Fatalf("expected stale orphan %q to be deleted, statErr=%v", gone, statErr)
			}
		}
		if _, statErr := os.Stat(fresh); statErr != nil {
			t.Fatalf("expected fresh temp file %q to survive, statErr=%v", fresh, statErr)
		}
		if got, err := fs.Get(ctx, "wal/real.wal"); err != nil || string(got) != "real-data" {
			t.Fatalf("real object damaged: got=%q err=%v", got, err)
		}

		// Explicit CleanOrphanTempFiles(ctx, 0) removes remaining non-active temp file.
		removed, err := fs.CleanOrphanTempFiles(ctx, 0)
		if err != nil || removed != 1 {
			t.Fatalf("CleanOrphanTempFiles(0) = (%d, %v), want (1, nil)", removed, err)
		}
		if _, statErr := os.Stat(fresh); !errors.Is(statErr, os.ErrNotExist) {
			t.Fatalf("expected %q to be removed by minAge=0 cleanup, statErr=%v", fresh, statErr)
		}
	})

	t.Run("ConcurrentPutSafeAgainstOrphanCleanup", func(t *testing.T) {
		ctx := context.Background()
		fs, err := NewFileStore(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		var wg sync.WaitGroup
		stop := make(chan struct{})
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
					if _, err := fs.CleanOrphanTempFiles(ctx, 0); err != nil {
						t.Errorf("CleanOrphanTempFiles(0): %v", err)
						return
					}
				}
			}
		}()

		var writers sync.WaitGroup
		for g := 0; g < 4; g++ {
			g := g
			writers.Add(1)
			go func() {
				defer writers.Done()
				for i := 0; i < 25; i++ {
					key := fmt.Sprintf("wal/g%d-%03d.wal", g, i)
					val := bytes.Repeat([]byte{byte(g + i)}, 256)
					if err := fs.Put(ctx, key, val); err != nil {
						t.Errorf("Put(%q) raced with orphan cleanup: %v", key, err)
						return
					}
					got, err := fs.Get(ctx, key)
					if err != nil || !bytes.Equal(got, val) {
						t.Errorf("Get(%q) mismatch after Put: err=%v", key, err)
						return
					}
				}
			}()
		}
		writers.Wait()
		close(stop)
		wg.Wait()
	})
}

func BenchmarkS3SignV4Cached(b *testing.B) {
	fixedTime := time.Date(2026, 6, 15, 12, 0, 0, 0, time.UTC)
	store, err := NewS3Store(S3Config{
		Endpoint:        "http://127.0.0.1:9000",
		Region:          "us-east-1",
		Bucket:          "bench-bkt",
		AccessKeyID:     "AKIAIOSFODNN7EXAMPLE",
		SecretAccessKey: "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
		UsePathStyle:    true,
		Now:             func() time.Time { return fixedTime },
	})
	if err != nil {
		b.Fatal(err)
	}
	payload := bytes.Repeat([]byte("a"), 16*1024)
	precomputed := sha256Hex(payload)
	ctx := context.Background()

	// Warm up daily signing key cache.
	if _, err := store.newSignedRequest(ctx, http.MethodPut, "wal/seg.wal", nil, payload, precomputed); err != nil {
		b.Fatal(err)
	}

	b.Run("PrehashedCachedKey", func(b *testing.B) {
		b.SetBytes(int64(len(payload)))
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if _, err := store.newSignedRequest(ctx, http.MethodPut, "wal/seg.wal", nil, payload, precomputed); err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("RehashCachedKey", func(b *testing.B) {
		b.SetBytes(int64(len(payload)))
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if _, err := store.newSignedRequest(ctx, http.MethodPut, "wal/seg.wal", nil, payload, ""); err != nil {
				b.Fatal(err)
			}
		}
	})
}

func TestSweepTempFilesPreservesActiveTemp(t *testing.T) {
	fs, err := NewFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	dir := filepath.Join(fs.root, "wal")
	if err := os.MkdirAll(dir, 0o750); err != nil {
		t.Fatal(err)
	}
	tmp, activePath, err := fs.createActiveTemp(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		_ = tmp.Close()
		fs.unregisterActiveTemp(activePath)
	}()
	stalePath := filepath.Join(dir, fileStoreTempPrefix+"stale")
	if err := os.WriteFile(stalePath, []byte("orphan"), 0o600); err != nil {
		t.Fatal(err)
	}
	deleted, _, err := fs.SweepTempFiles(context.Background())
	if err != nil || deleted != 1 {
		t.Fatalf("SweepTempFiles = (%d, %v), want (1, nil)", deleted, err)
	}
	if _, err := os.Stat(activePath); err != nil {
		t.Fatalf("active temp file was deleted: %v", err)
	}
	if _, err := os.Stat(stalePath); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("stale temp file survived: %v", err)
	}
}

func TestArchiveBaseBackupRepairsSameSizeCorruptETag(t *testing.T) {
	ctx := context.Background()
	mem := newMockS3Transport("repair-bkt", true, 0)
	s, err := NewS3Store(S3Config{
		Endpoint:        "http://127.0.0.1:9000",
		Region:          "us-east-1",
		Bucket:          "repair-bkt",
		AccessKeyID:     "AKIA",
		SecretAccessKey: "SECRET",
		UsePathStyle:    true,
		Transport:       mem,
	})
	if err != nil {
		t.Fatal(err)
	}
	good := []byte("valid-backup-payload")
	digest := sha256Hex(good)
	// Seed same-size corrupted bytes so Head returns matching Size but mismatched SHA-256 ETag.
	corrupt := bytes.Repeat([]byte("X"), len(good))
	mem.mu.Lock()
	mem.objects[blobObjectKey(digest)] = corrupt
	mem.mu.Unlock()
	arch := NewArchiver(s)
	m, err := arch.ArchiveBaseBackup(ctx, "b1", 1, 100, []ArtifactInput{{Path: "data.vdb", Data: good}})
	if err != nil {
		t.Fatal(err)
	}
	if m.NewChunkCount != 1 || m.ReusedChunkCount != 0 {
		t.Fatalf("expected corrupt same-size blob repair (new=1 reused=0), got new=%d reused=%d", m.NewChunkCount, m.ReusedChunkCount)
	}
	got, err := s.Get(ctx, blobObjectKey(digest))
	if err != nil || !bytes.Equal(got, good) {
		t.Fatalf("blob not repaired: err=%v got=%q", err, got)
	}
}
