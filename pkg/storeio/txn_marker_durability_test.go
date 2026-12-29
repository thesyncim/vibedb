package storeio

import (
	"errors"
	"io"
	"syscall"
	"testing"
)

func TestTxnMarkerSyncFailsAfterLostBuffer(t *testing.T) {
	for _, tc := range []struct {
		name  string
		phase TxnMarkerFaultPhase
		want  error
	}{
		{name: "short-write", phase: TxnMarkerFaultTornAppend, want: io.ErrShortWrite},
		{name: "enospc", phase: TxnMarkerFaultENOSPCAppend, want: syscall.ENOSPC},
		{name: "eio", phase: TxnMarkerFaultAppendError, want: syscall.EIO},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m, _ := createTestTxnMarker(t, 64*TxnMarkerMinSectorSize)
			defer m.Close()
			if err := m.SetBufferedWrites(true); err != nil {
				t.Fatalf("SetBufferedWrites(true): %v", err)
			}
			refs := testTxnTableRefs(1)
			if _, err := m.AppendDecision(1, refs); err != nil {
				t.Fatalf("AppendDecision(1): %v", err)
			}
			beforeCursor := m.Cursor()
			beforeSeq := m.NextSequence()

			fm := NewFaultTxnMarker(m)
			fm.Program(TxnMarkerFaultPlan{Phase: tc.phase})
			if err := m.Flush(); !errors.Is(err, tc.want) {
				t.Fatalf("Flush = %v, want %v", err, tc.want)
			}

			// Every subsequent Sync, Flush, SetBufferedWrites(false), and append
			// must continue returning the sticky error instead of confirming the
			// dropped buffered decision.
			for range 2 {
				if err := m.Sync(); !errors.Is(err, tc.want) {
					t.Fatalf("Sync after lost buffer = %v, want %v", err, tc.want)
				}
				if err := m.Flush(); !errors.Is(err, tc.want) {
					t.Fatalf("Flush after lost buffer = %v, want %v", err, tc.want)
				}
			}
			if err := m.SetBufferedWrites(false); !errors.Is(err, tc.want) {
				t.Fatalf("SetBufferedWrites(false) after lost buffer = %v, want %v", err, tc.want)
			}
			if _, err := m.AppendDecision(2, refs); !errors.Is(err, tc.want) {
				t.Fatalf("AppendDecision after lost buffer = %v, want %v", err, tc.want)
			}
			if _, err := m.AppendRetirement([16]byte{9}); !errors.Is(err, tc.want) {
				t.Fatalf("AppendRetirement after lost buffer = %v, want %v", err, tc.want)
			}
			if m.Cursor() != beforeCursor || m.NextSequence() != beforeSeq {
				t.Fatalf("failed appends advanced state: cursor %d -> %d, seq %d -> %d",
					beforeCursor, m.Cursor(), beforeSeq, m.NextSequence())
			}

			// A failed Recycle must keep writeBufErr sticky.
			fm.Program(TxnMarkerFaultPlan{Phase: TxnMarkerFaultSyncError})
			if err := m.Recycle(2); !errors.Is(err, syscall.EIO) {
				t.Fatalf("failed Recycle = %v, want EIO", err)
			}
			if err := m.Sync(); !errors.Is(err, tc.want) {
				t.Fatalf("Sync after failed Recycle = %v, want %v", err, tc.want)
			}

			// A successful Recycle publishes a new epoch and clears the sticky error.
			fm.Program(TxnMarkerFaultPlan{Phase: TxnMarkerFaultNone})
			if err := m.Recycle(2); err != nil {
				t.Fatalf("Recycle(2): %v", err)
			}
			if _, err := m.AppendDecision(1, refs); err != nil {
				t.Fatalf("AppendDecision after Recycle: %v", err)
			}
			if err := m.Sync(); err != nil {
				t.Fatalf("Sync after Recycle: %v", err)
			}
		})
	}
}

func TestTxnMarkerRecycleAtRecoveryAnchorPreservesStickyErrorOnFailure(t *testing.T) {
	m, _ := createTestTxnMarker(t, 16*TxnMarkerMinSectorSize)
	defer m.Close()
	if err := m.SetBufferedWrites(true); err != nil {
		t.Fatalf("SetBufferedWrites(true): %v", err)
	}
	if _, err := m.AppendDecision(1, testTxnTableRefs(1)); err != nil {
		t.Fatalf("AppendDecision: %v", err)
	}

	fm := NewFaultTxnMarker(m)
	fm.Program(TxnMarkerFaultPlan{Phase: TxnMarkerFaultRecoveryInvalidateError})
	anchor := TxnMarkerRecoveryAnchor{
		MarkerID:     m.Header().MarkerID,
		Epoch:        m.Header().Epoch + 1,
		BaseSequence: m.Header().BaseSequence,
	}
	if err := m.RecycleAtRecoveryAnchor(anchor); !errors.Is(err, syscall.EIO) {
		t.Fatalf("RecycleAtRecoveryAnchor = %v, want EIO", err)
	}
	fm.Program(TxnMarkerFaultPlan{Phase: TxnMarkerFaultNone})
	if err := m.Sync(); !errors.Is(err, syscall.EIO) {
		t.Fatalf("Sync after failed recovery invalidation = %v, want EIO", err)
	}
}

func TestTxnMarkerBufferedDirectEncodeAndScanScratch(t *testing.T) {
	m, path := createTestTxnMarker(t, 64*TxnMarkerMinSectorSize)
	if err := m.SetBufferedWrites(true); err != nil {
		t.Fatalf("SetBufferedWrites(true): %v", err)
	}

	counts := []int{1, 4, 2, 8, 3}
	for i, count := range counts {
		refs := testTxnTableRefs(count)
		if _, err := m.AppendDecision(uint64(i+1), refs); err != nil {
			t.Fatalf("AppendDecision(%d): %v", i+1, err)
		}
	}
	if err := m.Sync(); err != nil {
		t.Fatalf("Sync: %v", err)
	}
	markerID := m.Header().MarkerID
	if err := m.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	reopened, decisions, err := OpenTxnMarker(path, TxnMarkerOptions{})
	if err != nil {
		t.Fatalf("OpenTxnMarker: %v", err)
	}
	defer reopened.Close()
	for i, count := range counts {
		got, ok := decisions.Lookup(markerID, 1, uint64(i+1))
		if !ok || len(got) != count {
			t.Fatalf("Lookup(%d) = %d targets (ok=%t), want %d", i+1, len(got), ok, count)
		}
		want := testTxnTableRefs(count)
		for j := range want {
			if got[j] != want[j] {
				t.Fatalf("decision %d target %d mismatch: got %+v, want %+v", i+1, j, got[j], want[j])
			}
		}
	}
}
