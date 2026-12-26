package controllerlease

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"slices"
	"strings"
)

// ReplicatedCASBackend is the minimal linearizable byte-CAS contract required
// to host controller leases across multiple frontends without a shared POSIX
// filesystem (for example, backed by the replicated catalog/control Raft group
// or a dedicated consensus KV service).
type ReplicatedCASBackend interface {
	// Get returns the current raw bytes stored under key, or (nil, false, nil)
	// if key does not exist.
	Get(ctx context.Context, key string) (value []byte, found bool, err error)

	// CompareAndSwap atomically replaces key with next if and only if:
	//   - expectedPresent == false and key does not currently exist, OR
	//   - expectedPresent == true and key exists with bytes equal to expected.
	//
	// Returns (true, next, true, nil) on success, or (false, current, found, nil)
	// when the precondition did not match.
	CompareAndSwap(
		ctx context.Context,
		key string,
		expected []byte,
		expectedPresent bool,
		next []byte,
	) (swapped bool, current []byte, currentPresent bool, err error)
}

// ReplicatedStore implements Store over any linearizable ReplicatedCASBackend.
// Every value is encoded with the canonical binary LeaseRecord format plus a
// trailing 32-byte SHA-256 checksum (matching FileStore's corruption contract)
// so torn or tampered payloads fail closed with ErrInvalidRecord.
type ReplicatedStore struct {
	backend ReplicatedCASBackend
	prefix  string
}

// NewReplicatedStore wraps backend as a controllerlease.Store. If prefix is
// empty, keys are namespaced under "controller-lease/".
func NewReplicatedStore(backend ReplicatedCASBackend, prefix string) (*ReplicatedStore, error) {
	if backend == nil {
		return nil, fmt.Errorf("%w: nil ReplicatedCASBackend", ErrInvalidConfig)
	}
	if prefix == "" {
		prefix = "controller-lease/"
	}
	return &ReplicatedStore{backend: backend, prefix: prefix}, nil
}

func (s *ReplicatedStore) fullKey(key string) string {
	return s.prefix + key
}

func appendCheckedLease(dst []byte, rec LeaseRecord) ([]byte, error) {
	if !rec.Valid() {
		return dst, ErrInvalidRecord
	}
	start := len(dst)
	dst = slices.Grow(dst, 19+len(rec.Holder)+sha256.Size)
	dst, err := rec.AppendBinary(dst)
	if err != nil {
		return dst[:start], err
	}
	sum := sha256.Sum256(dst[start:])
	return append(dst, sum[:]...), nil
}

func encodeCheckedLease(rec LeaseRecord) ([]byte, error) {
	return appendCheckedLease(nil, rec)
}

func decodeCheckedLease(raw []byte) (LeaseRecord, error) {
	if len(raw) < sha256.Size+19 {
		return LeaseRecord{}, fmt.Errorf("%w: truncated replicated lease frame (%d bytes)", ErrInvalidRecord, len(raw))
	}
	payload := raw[:len(raw)-sha256.Size]
	trailer := raw[len(raw)-sha256.Size:]
	sum := sha256.Sum256(payload)
	if !bytes.Equal(sum[:], trailer) {
		return LeaseRecord{}, fmt.Errorf("%w: replicated lease checksum mismatch", ErrInvalidRecord)
	}
	return UnmarshalBinary(payload)
}

// Read implements Store.
func (s *ReplicatedStore) Read(ctx context.Context, key string) (LeaseRecord, bool, error) {
	if err := ctx.Err(); err != nil {
		return LeaseRecord{}, false, err
	}
	if key == "" {
		return LeaseRecord{}, false, ErrInvalidConfig
	}
	raw, found, err := s.backend.Get(ctx, s.fullKey(key))
	if err != nil || !found {
		return LeaseRecord{}, false, err
	}
	rec, err := decodeCheckedLease(raw)
	if err != nil {
		return LeaseRecord{}, false, err
	}
	return rec, true, nil
}

// CompareAndSwap implements Store.
func (s *ReplicatedStore) CompareAndSwap(
	ctx context.Context,
	key string,
	expected *LeaseRecord,
	next LeaseRecord,
) (bool, LeaseRecord, error) {
	if err := ctx.Err(); err != nil {
		return false, LeaseRecord{}, err
	}
	if key == "" {
		return false, LeaseRecord{}, ErrInvalidConfig
	}
	nextFrame, err := encodeCheckedLease(next)
	if err != nil {
		return false, LeaseRecord{}, err
	}
	var expectedFrame []byte
	expectedPresent := expected != nil
	if expectedPresent {
		expectedFrame, err = encodeCheckedLease(*expected)
		if err != nil {
			return false, LeaseRecord{}, err
		}
	}
	swapped, currentFrame, currentPresent, err := s.backend.CompareAndSwap(
		ctx, s.fullKey(key), expectedFrame, expectedPresent, nextFrame,
	)
	if err != nil {
		return false, LeaseRecord{}, err
	}
	if swapped {
		return true, next, nil
	}
	if !currentPresent {
		return false, LeaseRecord{}, nil
	}
	current, err := decodeCheckedLease(currentFrame)
	if err != nil {
		return false, LeaseRecord{}, err
	}
	return false, current, nil
}

const maxLeaseHTTPBodyBytes = 4096

// HTTPHandler serves a Store over HTTP so multi-host HA frontends can share
// a linearizable lease service (e.g., hosted on the control/catalog leader).
//
// Endpoints:
//   - GET  /v1/lease?key=<k> : returns 200 + checked binary frame, or 404 if absent.
//   - POST /v1/lease/cas?key=<k> : body is [expectedPresent:1][expectedLen:4][expected][next];
//     returns 200 + next frame on swap, or 409 + [currentPresent:1][current] on mismatch.
func HTTPHandler(store Store) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/v1/lease", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		key := r.URL.Query().Get("key")
		if key == "" {
			http.Error(w, "missing key", http.StatusBadRequest)
			return
		}
		rec, exists, err := store.Read(r.Context(), key)
		if err != nil {
			status := http.StatusInternalServerError
			if errors.Is(err, ErrInvalidRecord) {
				status = http.StatusUnprocessableEntity
			}
			http.Error(w, err.Error(), status)
			return
		}
		if !exists {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		frame, err := encodeCheckedLease(rec)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/octet-stream")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(frame)
	})
	mux.HandleFunc("/v1/lease/cas", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		key := r.URL.Query().Get("key")
		if key == "" {
			http.Error(w, "missing key", http.StatusBadRequest)
			return
		}
		var body bytes.Buffer
		if _, err := body.ReadFrom(http.MaxBytesReader(w, r.Body, maxLeaseHTTPBodyBytes)); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		raw := body.Bytes()
		if len(raw) < 5 {
			http.Error(w, "short cas body", http.StatusBadRequest)
			return
		}
		if raw[0] > 1 {
			http.Error(w, "invalid expected presence flag", http.StatusBadRequest)
			return
		}
		expectedPresent := raw[0] == 1
		expLen := binary.BigEndian.Uint32(raw[1:5])
		if (!expectedPresent && expLen != 0) || uint64(expLen) > uint64(len(raw)-5) {
			http.Error(w, "invalid expected length", http.StatusBadRequest)
			return
		}
		var expected *LeaseRecord
		if expectedPresent {
			rec, err := decodeCheckedLease(raw[5 : 5+int(expLen)])
			if err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			expected = &rec
		}
		nextRec, err := decodeCheckedLease(raw[5+int(expLen):])
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		swapped, current, err := store.CompareAndSwap(r.Context(), key, expected, nextRec)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/octet-stream")
		if swapped {
			frame, err := encodeCheckedLease(nextRec)
			if err != nil {
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(frame)
			return
		}
		if current.Valid() {
			var stack [1 + 19 + maxHolderBytes + sha256.Size]byte
			stack[0] = 1
			out, err := appendCheckedLease(stack[:1], current)
			if err != nil {
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}
			w.WriteHeader(http.StatusConflict)
			_, _ = w.Write(out)
			return
		}
		w.WriteHeader(http.StatusConflict)
		_, _ = w.Write([]byte{0})
	})
	return mux
}

// HTTPStore connects a frontend's controllerlease.Elector to a remote
// HTTPHandler-backed lease store for multi-host HA leader election.
type HTTPStore struct {
	baseURL string
	client  *http.Client
}

// NewHTTPStore creates a remote Store targeting baseURL (for example,
// "https://control.internal:9443"). If client is nil, http.DefaultClient is used.
func NewHTTPStore(baseURL string, client *http.Client) (*HTTPStore, error) {
	trimmed := strings.TrimRight(strings.TrimSpace(baseURL), "/")
	if trimmed == "" {
		return nil, fmt.Errorf("%w: empty HTTPStore baseURL", ErrInvalidConfig)
	}
	u, err := url.Parse(trimmed)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return nil, fmt.Errorf("%w: invalid HTTPStore baseURL %q", ErrInvalidConfig, baseURL)
	}
	if client == nil {
		client = http.DefaultClient
	}
	return &HTTPStore{baseURL: trimmed, client: client}, nil
}

// Read implements Store.
func (s *HTTPStore) Read(ctx context.Context, key string) (LeaseRecord, bool, error) {
	if key == "" {
		return LeaseRecord{}, false, ErrInvalidConfig
	}
	endpoint := s.baseURL + "/v1/lease?key=" + url.QueryEscape(key)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return LeaseRecord{}, false, err
	}
	resp, err := s.client.Do(req)
	if err != nil {
		return LeaseRecord{}, false, err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusNotFound {
		return LeaseRecord{}, false, nil
	}
	var body bytes.Buffer
	if _, err := body.ReadFrom(io.LimitReader(resp.Body, maxLeaseHTTPBodyBytes+1)); err != nil {
		return LeaseRecord{}, false, err
	}
	if body.Len() > maxLeaseHTTPBodyBytes {
		return LeaseRecord{}, false, fmt.Errorf("%w: remote read body exceeds limit", ErrInvalidRecord)
	}
	if resp.StatusCode != http.StatusOK {
		return LeaseRecord{}, false, fmt.Errorf("controllerlease: remote read HTTP %d: %s", resp.StatusCode, strings.TrimSpace(body.String()))
	}
	rec, err := decodeCheckedLease(body.Bytes())
	if err != nil {
		return LeaseRecord{}, false, err
	}
	return rec, true, nil
}

// CompareAndSwap implements Store.
func (s *HTTPStore) CompareAndSwap(
	ctx context.Context,
	key string,
	expected *LeaseRecord,
	next LeaseRecord,
) (bool, LeaseRecord, error) {
	if key == "" {
		return false, LeaseRecord{}, ErrInvalidConfig
	}
	nextFrame, err := encodeCheckedLease(next)
	if err != nil {
		return false, LeaseRecord{}, err
	}
	var expectedFrame []byte
	var expectedFlag byte
	if expected != nil {
		expectedFlag = 1
		expectedFrame, err = encodeCheckedLease(*expected)
		if err != nil {
			return false, LeaseRecord{}, err
		}
	}
	payload := make([]byte, 5+len(expectedFrame)+len(nextFrame))
	payload[0] = expectedFlag
	binary.BigEndian.PutUint32(payload[1:5], uint32(len(expectedFrame)))
	copy(payload[5:], expectedFrame)
	copy(payload[5+len(expectedFrame):], nextFrame)

	endpoint := s.baseURL + "/v1/lease/cas?key=" + url.QueryEscape(key)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(payload))
	if err != nil {
		return false, LeaseRecord{}, err
	}
	req.Header.Set("Content-Type", "application/octet-stream")
	resp, err := s.client.Do(req)
	if err != nil {
		return false, LeaseRecord{}, err
	}
	defer resp.Body.Close()
	var body bytes.Buffer
	if _, err := body.ReadFrom(io.LimitReader(resp.Body, maxLeaseHTTPBodyBytes+1)); err != nil {
		return false, LeaseRecord{}, err
	}
	if body.Len() > maxLeaseHTTPBodyBytes {
		return false, LeaseRecord{}, fmt.Errorf("%w: remote cas body exceeds limit", ErrInvalidRecord)
	}
	switch resp.StatusCode {
	case http.StatusOK:
		rec, err := decodeCheckedLease(body.Bytes())
		if err != nil {
			return false, LeaseRecord{}, err
		}
		return true, rec, nil
	case http.StatusConflict:
		raw := body.Bytes()
		if len(raw) == 0 || raw[0] == 0 {
			return false, LeaseRecord{}, nil
		}
		rec, err := decodeCheckedLease(raw[1:])
		if err != nil {
			return false, LeaseRecord{}, err
		}
		return false, rec, nil
	default:
		return false, LeaseRecord{}, fmt.Errorf("controllerlease: remote cas HTTP %d: %s", resp.StatusCode, strings.TrimSpace(body.String()))
	}
}
