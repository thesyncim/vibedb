package controllerlease

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"
)

type memCASBackend struct {
	mu   sync.Mutex
	data map[string][]byte
}

func newMemCASBackend() *memCASBackend {
	return &memCASBackend{data: make(map[string][]byte)}
}

func (m *memCASBackend) Get(ctx context.Context, key string) ([]byte, bool, error) {
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	v, ok := m.data[key]
	if !ok {
		return nil, false, nil
	}
	return bytes.Clone(v), true, nil
}

func (m *memCASBackend) CompareAndSwap(
	ctx context.Context,
	key string,
	expected []byte,
	expectedPresent bool,
	next []byte,
) (bool, []byte, bool, error) {
	if err := ctx.Err(); err != nil {
		return false, nil, false, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	cur, ok := m.data[key]
	if expectedPresent != ok || (ok && !bytes.Equal(cur, expected)) {
		if !ok {
			return false, nil, false, nil
		}
		return false, bytes.Clone(cur), true, nil
	}
	m.data[key] = bytes.Clone(next)
	return true, bytes.Clone(next), true, nil
}

func TestReplicatedStoreFailoverAndChecksumGuard(t *testing.T) {
	ctx := context.Background()
	backend := newMemCASBackend()
	store, err := NewReplicatedStore(backend, "leases/")
	if err != nil {
		t.Fatalf("NewReplicatedStore: %v", err)
	}

	now := time.Unix(1_700_000_000, 0)
	clock := func() time.Time { return now }

	e1, err := NewElector(store, Config{Key: "split-controller", Holder: "gw-a", LeaseTTL: 5 * time.Second, Clock: clock})
	if err != nil {
		t.Fatalf("NewElector 1: %v", err)
	}
	e2, err := NewElector(store, Config{Key: "split-controller", Holder: "gw-b", LeaseTTL: 5 * time.Second, Clock: clock})
	if err != nil {
		t.Fatalf("NewElector 2: %v", err)
	}

	if _, _, err := e1.Step(ctx); err != nil {
		t.Fatalf("e1.Step: %v", err)
	}
	if epoch, ok := e1.Lease(); !ok || epoch != 1 {
		t.Fatalf("e1 lease = (%d, %v), want (1, true)", epoch, ok)
	}
	if _, _, err := e2.Step(ctx); err != nil {
		t.Fatalf("e2.Step: %v", err)
	}
	if _, ok := e2.Lease(); ok {
		t.Fatal("e2 acquired lease while e1 was live")
	}

	// Expire e1 and hand off cleanly to e2 at Epoch 2.
	now = now.Add(6 * time.Second)
	if _, ok := e1.Lease(); ok {
		t.Fatal("e1 still reported valid after TTL expiry")
	}
	if _, _, err := e2.Step(ctx); err != nil {
		t.Fatalf("e2.Step failover: %v", err)
	}
	if epoch, ok := e2.Lease(); !ok || epoch != 2 {
		t.Fatalf("e2 failover lease = (%d, %v), want (2, true)", epoch, ok)
	}

	// Corrupt underlying bytes -> Read must fail closed with ErrInvalidRecord.
	backend.mu.Lock()
	backend.data["leases/split-controller"][0] ^= 0xff
	backend.mu.Unlock()
	if _, _, err := store.Read(ctx, "split-controller"); !errors.Is(err, ErrInvalidRecord) {
		t.Fatalf("corrupt Read err = %v, want ErrInvalidRecord", err)
	}
}

type roundTripHandler struct{ handler http.Handler }

func (rt roundTripHandler) RoundTrip(req *http.Request) (*http.Response, error) {
	rec := httptest.NewRecorder()
	rt.handler.ServeHTTP(rec, req)
	resp := rec.Result()
	if resp.Body == nil {
		resp.Body = io.NopCloser(bytes.NewReader(nil))
	}
	return resp, nil
}

func TestHTTPStoreMultiFrontendElection(t *testing.T) {
	ctx := context.Background()
	backing := NewMemoryStore()
	client := &http.Client{Transport: roundTripHandler{handler: HTTPHandler(backing)}}
	store, err := NewHTTPStore("http://controller-lease.internal", client)
	if err != nil {
		t.Fatalf("NewHTTPStore: %v", err)
	}

	now := time.Unix(1_700_000_000, 0)
	clock := func() time.Time { return now }
	e1, err := NewElector(store, Config{Key: "rebalance", Holder: "host-1", LeaseTTL: 10 * time.Second, Clock: clock})
	if err != nil {
		t.Fatalf("NewElector 1: %v", err)
	}
	e2, err := NewElector(store, Config{Key: "rebalance", Holder: "host-2", LeaseTTL: 10 * time.Second, Clock: clock})
	if err != nil {
		t.Fatalf("NewElector 2: %v", err)
	}

	if _, _, err := e1.Step(ctx); err != nil {
		t.Fatalf("e1.Step: %v", err)
	}
	if epoch, ok := e1.Lease(); !ok || epoch != 1 {
		t.Fatalf("e1 lease = (%d, %v), want (1, true)", epoch, ok)
	}
	if _, _, err := e2.Step(ctx); err != nil {
		t.Fatalf("e2.Step: %v", err)
	}
	if _, ok := e2.Lease(); ok {
		t.Fatal("e2 unexpectedly acquired active lease")
	}

	// Graceful release allows immediate handoff to host-2 at Epoch 2.
	if err := e1.Release(ctx); err != nil {
		t.Fatalf("e1.Release: %v", err)
	}
	if _, _, err := e2.Step(ctx); err != nil {
		t.Fatalf("e2.Step after release: %v", err)
	}
	if epoch, ok := e2.Lease(); !ok || epoch != 2 {
		t.Fatalf("e2 lease after release = (%d, %v), want (2, true)", epoch, ok)
	}
}

func TestHTTPStoreRejectsMalformedCASAndOversizedResponses(t *testing.T) {
	backing := NewMemoryStore()
	handler := HTTPHandler(backing)

	nextFrame, err := encodeCheckedLease(LeaseRecord{
		Holder: "gw-a", Epoch: 1, ExpiresAtUnixNano: time.Now().Add(time.Minute).UnixNano(),
	})
	if err != nil {
		t.Fatal(err)
	}

	// Invalid presence flag (raw[0] == 2) must be rejected.
	badFlag := append([]byte{2, 0, 0, 0, 0}, nextFrame...)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/lease/cas?key=k", bytes.NewReader(badFlag)))
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("bad flag status = %d, want 400", rec.Code)
	}

	// expectedPresent == false with non-zero expLen must be rejected.
	badLen := append([]byte{0, 0, 0, 0, 1, 0xff}, nextFrame...)
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/lease/cas?key=k", bytes.NewReader(badLen)))
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("non-zero expLen with absent flag status = %d, want 400", rec.Code)
	}

	// Oversized HTTP responses must fail closed with ErrInvalidRecord.
	oversized := roundTripHandler{handler: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(bytes.Repeat([]byte{'A'}, maxLeaseHTTPBodyBytes+64))
	})}
	store, err := NewHTTPStore("http://controller-lease.internal", &http.Client{Transport: oversized})
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := store.Read(context.Background(), "k"); !errors.Is(err, ErrInvalidRecord) {
		t.Fatalf("oversized Read err = %v, want ErrInvalidRecord", err)
	}
	if _, _, err := store.CompareAndSwap(context.Background(), "k", nil, LeaseRecord{
		Holder: "gw-a", Epoch: 1, ExpiresAtUnixNano: time.Now().Add(time.Minute).UnixNano(),
	}); !errors.Is(err, ErrInvalidRecord) {
		t.Fatalf("oversized CAS err = %v, want ErrInvalidRecord", err)
	}
}
