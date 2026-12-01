package raftstore

import (
	"errors"
	"math/rand/v2"
	"os"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibedb/internal/raftmodel"
	pb "go.etcd.io/raft/v3/raftpb"
)

// admissionTestStore uses production-valid bounds small enough that the
// randomized test closes admission on the record bound (small Readys) or on
// the live-byte bound (large Readys).
func admissionTestStore(t *testing.T) *Store {
	t.Helper()
	options := testOptions()
	options.MaxRecordBytes = MinimumReadyRecordBytes
	options.MaxLiveBytes = 2 * MinimumReadyLiveBytes
	options.MaxFileBytes = HeaderBytes + MaxSnapshotBaseRecordBytes + 3*int64(MinimumReadyRecordBytes)
	options.MaxFileBytes = (options.MaxFileBytes + recordDamageGranule - 1) &^ (recordDamageGranule - 1)
	options.MaxEntries = 3 * MaxReadyEntries
	options.MaxRecords = 48
	path := filepath.Join(t.TempDir(), "admission.wal")
	store, err := Create(path, testIdentity(), testKey(), testBootstrap(), options)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	store.options.ops.sync = func(*os.File) error { return nil }
	return store
}

// checkAdmissionInvariant asserts, under the store lock, that durable usage
// plus in-flight reservations fit every preallocated bound, and that the
// lock-free mirror equals the committed state.
func checkAdmissionInvariant(t *testing.T, store *Store) {
	t.Helper()
	store.mu.RLock()
	defer store.mu.RUnlock()
	inFlight := store.InFlightReadyReservations()
	options := store.options
	records := int64(store.current.recordSequence)
	live := store.image.liveBytes
	entries := int64(len(store.image.entries))
	if records+inFlight.records > int64(options.maxRecords) ||
		store.current.walEnd+inFlight.recordBytes > options.maxFileBytes ||
		live+inFlight.liveBytes > options.maxLiveBytes ||
		entries+inFlight.entries > int64(options.maxEntries) {
		t.Fatalf("admission invariant broken: records=%d walEnd=%d live=%d entries=%d inFlight=%+v",
			records, store.current.walEnd, live, entries, inFlight)
	}
	admission := &store.admission
	if admission.published.Load() && (admission.records.Load() != records ||
		admission.walEnd.Load() != store.current.walEnd || admission.liveBytes.Load() != live ||
		admission.entries.Load() != entries) {
		t.Fatal("lock-free admission mirror diverged from the committed WAL state")
	}
}

type admittedReady struct {
	batch       raftmodel.PersistBatch
	reservation ReadyReservation
}

// TestPipelinedAdmissionInvariantUnderRandomCaptures interleaves admissions,
// reservations, grouped persists, and outcome-unknown barrier failures with
// exact retry, in random order, until admission closes with nothing in flight.
// Every admitted Ready must persist, durable usage plus in-flight reservations
// must stay within every bound after each step, and with nothing in flight
// admission must agree with ReserveReady.
func TestPipelinedAdmissionInvariantUnderRandomCaptures(t *testing.T) {
	for seed := uint64(1); seed <= 8; seed++ {
		store := admissionTestStore(t)
		incarnation, err := store.BeginIncarnation()
		if err != nil {
			t.Fatal(err)
		}
		rng := rand.New(rand.NewPCG(seed, 0x5eed))
		// Odd seeds use small Readys and close on the record bound; even seeds
		// use large ones and close on the live-byte bound.
		data := make([]byte, 1<<20)
		if seed%2 == 0 {
			data = make([]byte, 24<<20)
		}
		var inFlight []admittedReady
		readyID, nextIndex := uint64(1), uint64(2)
		persisted, full := 0, false
		persist := func() {
			count := 1 + rng.IntN(min(len(inFlight), MaxPersistGroupBatches))
			batches := make([]raftmodel.PersistBatch, count)
			for index := range batches {
				batches[index] = inFlight[index].batch
			}
			synced := false
			for _, batch := range batches {
				synced = synced || batch.MustSync
			}
			if synced && rng.IntN(5) == 0 {
				// The barrier outcome is unknown: the group stays pinned and
				// its reservations stay held until the exact retry returns.
				originalBarrier := testRecordBarrier(store)
				store.options.ops.recordBarrier = func(file *os.File) error {
					if err := originalBarrier(file); err != nil {
						return err
					}
					return errors.New("injected barrier outcome")
				}
				err := store.PersistGroup(batches)
				store.options.ops.recordBarrier = originalBarrier
				if !errors.Is(err, ErrPersistenceUnknown) {
					t.Fatalf("seed %d: injected barrier failure = %v", seed, err)
				}
				checkAdmissionInvariant(t, store)
			}
			if err := store.PersistGroup(batches); err != nil {
				t.Fatalf("seed %d: admitted group of %d failed: %v", seed, count, err)
			}
			for index := range batches {
				store.ReleaseReadyReservation(inFlight[index].reservation)
			}
			inFlight = inFlight[count:]
			persisted += count
		}
		for steps := 0; !full || len(inFlight) != 0; steps++ {
			if steps > 10_000 {
				t.Fatalf("seed %d: no convergence", seed)
			}
			if full || (len(inFlight) != 0 && rng.IntN(3) == 0) {
				persist()
				checkAdmissionInvariant(t, store)
				continue
			}
			admitErr := store.AdmitPipelinedReady()
			if len(inFlight) == 0 && errors.Is(admitErr, ErrFull) != errors.Is(store.ReserveReady(), ErrFull) {
				t.Fatalf("seed %d: idle admission %v disagrees with ReserveReady", seed, admitErr)
			}
			if err := admitErr; err != nil {
				if !errors.Is(err, ErrFull) {
					t.Fatal(err)
				}
				if len(inFlight) == 0 {
					full = true
				} else {
					persist()
				}
				checkAdmissionInvariant(t, store)
				continue
			}
			batch := raftmodel.PersistBatch{NodeIncarnation: incarnation, ReadyID: readyID, MustSync: true}
			readyID++
			switch rng.IntN(4) {
			case 0:
				// Commit-only notification: reserved, but writes no record.
				batch.HardState = hard(1, 1)
				batch.MustSync = false
			default:
				entries := make([]*pb.Entry, 1+rng.IntN(64))
				for index := range entries {
					size := rng.IntN(len(data) / len(entries))
					entries[index] = entry(nextIndex, 1, "")
					entries[index].Data = data[:size]
					nextIndex++
				}
				batch.Entries = entries
			}
			reservation, err := store.ReserveCapturedReady(batch)
			if err != nil {
				t.Fatal(err)
			}
			inFlight = append(inFlight, admittedReady{batch: batch, reservation: reservation})
			checkAdmissionInvariant(t, store)
		}
		if persisted == 0 {
			t.Fatalf("seed %d persisted nothing", seed)
		}
		if residual := store.InFlightReadyReservations(); residual != (ReadyReservation{}) {
			t.Fatalf("seed %d: residual reservation %+v", seed, residual)
		}
	}
}

// TestPipelinedReservationSurvivesUnknownPersistOutcome keeps a reservation
// across an outcome-unknown group failure: the exact retry still charges the
// WAL, so the reservation is released only after the retry returns.
func TestPipelinedReservationSurvivesUnknownPersistOutcome(t *testing.T) {
	store := admissionTestStore(t)
	incarnation, err := store.BeginIncarnation()
	if err != nil {
		t.Fatal(err)
	}
	if err := store.AdmitPipelinedReady(); err != nil {
		t.Fatal(err)
	}
	batch := raftmodel.PersistBatch{NodeIncarnation: incarnation, ReadyID: 1, MustSync: true,
		HardState: hard(1, 1), Entries: []*pb.Entry{entry(2, 1, "payload")}}
	reservation, err := store.ReserveCapturedReady(batch)
	if err != nil {
		t.Fatal(err)
	}
	originalBarrier := testRecordBarrier(store)
	store.options.ops.recordBarrier = func(file *os.File) error {
		if err := originalBarrier(file); err != nil {
			return err
		}
		return errors.New("injected barrier outcome")
	}
	if err := store.PersistGroup([]raftmodel.PersistBatch{batch}); !errors.Is(err, ErrPersistenceUnknown) {
		t.Fatalf("injected failure = %v", err)
	}
	checkAdmissionInvariant(t, store)
	if store.InFlightReadyReservations() != reservation {
		t.Fatal("reservation changed across an unknown outcome")
	}
	store.options.ops.recordBarrier = originalBarrier
	if err := store.PersistGroup([]raftmodel.PersistBatch{batch}); err != nil {
		t.Fatalf("exact retry: %v", err)
	}
	checkAdmissionInvariant(t, store)
	store.ReleaseReadyReservation(reservation)
	if store.InFlightReadyReservations() != (ReadyReservation{}) {
		t.Fatal("released reservation still in flight")
	}
	checkAdmissionInvariant(t, store)
}

// TestPipelinedReservationNeverUndercountsPersistedRecord checks that the
// reservation covers what PersistGroup charges for the same batch: exactly in
// records, live bytes, and entries, and up to the longest key ID in bytes.
func TestPipelinedReservationNeverUndercountsPersistedRecord(t *testing.T) {
	store := admissionTestStore(t)
	incarnation, err := store.BeginIncarnation()
	if err != nil {
		t.Fatal(err)
	}
	batch := raftmodel.PersistBatch{NodeIncarnation: incarnation, ReadyID: 1, MustSync: true,
		HardState: hard(1, 1), Entries: []*pb.Entry{entry(2, 1, "a"), entry(3, 1, "bcdef")}}
	reservation, err := store.ReserveCapturedReady(batch)
	if err != nil {
		t.Fatal(err)
	}
	store.mu.RLock()
	beforeEnd, beforeRecords := store.current.walEnd, store.current.recordSequence
	beforeLive, beforeEntries := store.image.liveBytes, len(store.image.entries)
	store.mu.RUnlock()
	if err := store.PersistGroup([]raftmodel.PersistBatch{batch}); err != nil {
		t.Fatal(err)
	}
	store.mu.RLock()
	charged := ReadyReservation{
		records:     int64(store.current.recordSequence - beforeRecords),
		recordBytes: store.current.walEnd - beforeEnd,
		liveBytes:   store.image.liveBytes - beforeLive,
		entries:     int64(len(store.image.entries) - beforeEntries),
	}
	store.mu.RUnlock()
	store.ReleaseReadyReservation(reservation)
	if charged.records != reservation.records || charged.liveBytes != reservation.liveBytes ||
		charged.entries != reservation.entries || charged.recordBytes > reservation.recordBytes ||
		reservation.recordBytes-charged.recordBytes > MaxKeyIDBytes+recordDamageGranule {
		t.Fatalf("charged %+v, reserved %+v", charged, reservation)
	}
}

func TestPipelinedAdmissionAllocatesNothing(t *testing.T) {
	store := admissionTestStore(t)
	incarnation, err := store.BeginIncarnation()
	if err != nil {
		t.Fatal(err)
	}
	batch := raftmodel.PersistBatch{NodeIncarnation: incarnation, ReadyID: 1, MustSync: true,
		HardState: hard(1, 1), Entries: []*pb.Entry{entry(2, 1, "payload")}}
	allocs := testing.AllocsPerRun(100, func() {
		if err := store.AdmitPipelinedReady(); err != nil {
			t.Fatal(err)
		}
		reservation, err := store.ReserveCapturedReady(batch)
		if err != nil {
			t.Fatal(err)
		}
		store.ReleaseReadyReservation(reservation)
	})
	if allocs != 0 {
		t.Fatalf("admission allocations = %v", allocs)
	}
}
