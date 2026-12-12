package clusterrestore

import (
	"bytes"
	"context"
	"errors"
	"io"
	"runtime"
	"sync/atomic"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/clusterbackup"
)

type flakyRestoreInstaller struct {
	failTimes int32
	calls     atomic.Int32
	inner     *testInstaller
}

func (f *flakyRestoreInstaller) Install(ctx context.Context, op Operation, ordinal uint32, r io.Reader) (RootWitness, error) {
	if f.calls.Add(1) <= f.failTimes {
		_, _ = io.CopyN(io.Discard, r, 64)
		return RootWitness{}, clusterbackup.ErrTransientIO
	}
	return f.inner.Install(ctx, op, ordinal, r)
}

type payloadActivationSource struct {
	operation Operation
	payloads  [][]byte
	opens     atomic.Int32
}

func (s *payloadActivationSource) permit() clusterbackup.RestoreStagingPermit {
	return s.operation.Permit
}
func (s *payloadActivationSource) certificate(digest [32]byte) (clusterbackup.Certificate, error) {
	if digest != s.operation.Certificate.Digest {
		return clusterbackup.Certificate{}, ErrActivation
	}
	return s.operation.Certificate, nil
}
func (s *payloadActivationSource) openArtifact(digest [32]byte, ordinal int) (io.ReadCloser, error) {
	if digest != s.operation.Certificate.Digest || ordinal < 0 || ordinal >= len(s.payloads) {
		return nil, ErrActivation
	}
	s.opens.Add(1)
	return io.NopCloser(bytes.NewReader(s.payloads[ordinal])), nil
}

func TestActivateSupportsThrottlingAndTransientIORetries(t *testing.T) {
	baseGoroutines := runtime.NumGoroutine()
	operation := restoreOperationFixture(t, 2)
	payloads := [][]byte{
		bytes.Repeat([]byte("restore-group-0-"), 1024),
		bytes.Repeat([]byte("restore-group-1-"), 1024),
	}
	source := &payloadActivationSource{operation: operation, payloads: payloads}
	flaky := &flakyRestoreInstaller{
		failTimes: 2,
		inner:     &testInstaller{},
	}
	catalog := &testCatalog{}

	start := time.Now()
	servingPermit, err := activateFromSource(t.Context(), Options{
		Root:           privateRoot(t),
		Operation:      operation,
		Installer:      flaky,
		Catalog:        catalog,
		BytesPerSecond: 1 << 20, // 1 MiB/s
		BurstBytes:     8 << 10,
		Retry: clusterbackup.RetryPolicy{
			MaxAttempts:  4,
			InitialDelay: 2 * time.Millisecond,
			MaxDelay:     10 * time.Millisecond,
			Jitter:       0.2,
		},
	}, source)
	if err != nil {
		t.Fatalf("activateFromSource with transient retries + throttle: %v", err)
	}
	if servingPermit.Groups != 2 || flaky.calls.Load() != 4 || flaky.inner.calls != 2 {
		t.Fatalf("servingPermit=%+v calls=%d inner=%d", servingPermit, flaky.calls.Load(), flaky.inner.calls)
	}
	if time.Since(start) < 10*time.Millisecond {
		t.Fatalf("expected throttling + backoff delay, elapsed=%v", time.Since(start))
	}

	// Verify canceled context aborts cleanly without leaking goroutines.
	cancelCtx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := activateFromSource(cancelCtx, Options{
		Root:      privateRoot(t),
		Operation: operation,
		Installer: &testInstaller{},
		Catalog:   &testCatalog{},
	}, source); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled activateFromSource err=%v, want context.Canceled", err)
	}

	deadline := time.Now().Add(2 * time.Second)
	for {
		runtime.GC()
		if runtime.NumGoroutine() <= baseGoroutines+2 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("goroutine leak: baseline=%d current=%d", baseGoroutines, runtime.NumGoroutine())
		}
		time.Sleep(10 * time.Millisecond)
	}
}
