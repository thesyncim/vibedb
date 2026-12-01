package raftstore

import (
	"sync/atomic"

	"github.com/thesyncim/vibedb/internal/raftmodel"
)

// ReadyReservation is the WAL usage one captured Ready may add when it is
// persisted: one record, its encoded record bytes (sized for the longest key
// ID), the live footprint of its entries, and its entry count. It is computed
// from the batch without encoding it. PersistGroup never charges a Ready more
// than its reservation in any dimension: a volatile commit-only Ready writes
// no record, and a conflicting suffix replacement removes live bytes and
// entries before adding the reserved ones.
type ReadyReservation struct {
	records     int64
	recordBytes int64
	liveBytes   int64
	entries     int64
}

// readyAdmission is the lock-free pipelined admission state. The durable
// fields mirror the committed generation under Store.mu and are republished
// before every write-locked Store method returns; the in-flight fields hold
// the reservations of captured Readys whose records have not yet been
// persisted.
//
// Invariant: for every bound (records, WAL bytes, live bytes, entries),
// durable usage plus in-flight reservations never exceeds the preallocated
// capacity. AdmitPipelinedReady admits a capture only while one maximal Ready
// still fits beside the in-flight reservations, and a captured Ready's
// reservation is no larger than a maximal Ready, so PersistGroup cannot fail an
// admitted Ready for lack of capacity in any bound (ErrFull for records and
// bytes, ErrBounds for live bytes and entries). Raft cannot be asked for a
// Ready's size before accepting it, so the gate is one maximal Ready and only
// the reservation is per-Ready.
//
// Ordering: a persist publishes its durable increase before returning, and its
// reservation is released only after that return. A reader loads in-flight
// before durable, so it may count a completed Ready twice but never zero times.
type readyAdmission struct {
	published   atomic.Bool
	records     atomic.Int64
	walEnd      atomic.Int64
	liveBytes   atomic.Int64
	entries     atomic.Int64
	inRecords   atomic.Int64
	inBytes     atomic.Int64
	inLiveBytes atomic.Int64
	inEntries   atomic.Int64
}

// publishAdmissionLocked mirrors the committed usage for lock-free admission.
// The caller holds Store.mu.
func (store *Store) publishAdmissionLocked() {
	admission := &store.admission
	admission.records.Store(int64(store.current.recordSequence))
	admission.walEnd.Store(store.current.walEnd)
	admission.liveBytes.Store(store.image.liveBytes)
	admission.entries.Store(int64(len(store.image.entries)))
	admission.published.Store(true)
}

func (store *Store) ensureAdmissionPublished() {
	if store.admission.published.Load() {
		return
	}
	store.mu.RLock()
	store.publishAdmissionLocked()
	store.mu.RUnlock()
}

// AdmitPipelinedReady reports whether one more maximal Ready fits the current
// generation beside every in-flight reservation. It takes no lock and does not
// allocate; a pipelined owner calls it before each Ready capture and follows a
// successful capture with ReserveCapturedReady before admitting another. With
// no Ready in flight it agrees with ReserveReady. ErrFull is the existing
// pressure signal: in-flight completions or WAL maintenance restore headroom.
func (store *Store) AdmitPipelinedReady() error {
	if store == nil {
		return ErrClosed
	}
	store.ensureAdmissionPublished()
	admission := &store.admission
	options := &store.options
	inRecords := admission.inRecords.Load()
	inBytes := admission.inBytes.Load()
	inLive := admission.inLiveBytes.Load()
	inEntries := admission.inEntries.Load()
	requiredLive := int64(MinimumReadyLiveBytes)
	if options.maxLiveBytes < requiredLive {
		requiredLive = options.maxLiveBytes
	}
	requiredEntries := int64(MaxReadyEntries)
	if int64(options.maxEntries) < requiredEntries {
		requiredEntries = int64(options.maxEntries)
	}
	if int64(options.maxRecords)-admission.records.Load()-inRecords < 1 ||
		options.maxFileBytes-admission.walEnd.Load()-inBytes < int64(options.maxRecordBytes) ||
		options.maxLiveBytes-admission.liveBytes.Load()-inLive < requiredLive ||
		int64(options.maxEntries)-admission.entries.Load()-inEntries < requiredEntries {
		return ErrFull
	}
	return nil
}

// ReserveCapturedReady computes the reservation of a captured Ready from
// its batch, without encoding it, and adds it to the in-flight usage. The
// caller must have been admitted by AdmitPipelinedReady for this capture and
// must release the reservation once the Ready's persist has returned, or when
// it abandons the Ready.
func (store *Store) ReserveCapturedReady(batch raftmodel.PersistBatch) (ReadyReservation, error) {
	if store == nil {
		return ReadyReservation{}, ErrClosed
	}
	if isEmptyHardState(batch.HardState) && len(batch.Entries) == 0 {
		return ReadyReservation{}, nil
	}
	if len(batch.Entries) > MaxReadyEntries {
		return ReadyReservation{}, ErrBounds
	}
	payloadBytes, err := readyPayloadSize(batch)
	if err != nil {
		return ReadyReservation{}, err
	}
	// Size the record for the longest key ID so a generation adopted while
	// the Ready is in flight cannot grow it past its reservation. A record
	// above maxRecordBytes is rejected by PersistGroup as ErrBounds before it
	// can use headroom, so the reservation never exceeds one maximal Ready.
	recordBytes, ok := readyRecordSize(payloadBytes, MaxKeyIDBytes)
	if !ok {
		return ReadyReservation{}, ErrBounds
	}
	recordBytes = min(recordBytes, store.options.maxRecordBytes)
	reservation := ReadyReservation{
		records: 1, recordBytes: int64(recordBytes),
		liveBytes: entriesFootprint(batch.Entries), entries: int64(len(batch.Entries)),
	}
	store.addReservation(reservation, 1)
	return reservation, nil
}

// InFlightReadyReservations reports the sum of reservations not yet released.
func (store *Store) InFlightReadyReservations() ReadyReservation {
	if store == nil {
		return ReadyReservation{}
	}
	admission := &store.admission
	return ReadyReservation{
		records: admission.inRecords.Load(), recordBytes: admission.inBytes.Load(),
		liveBytes: admission.inLiveBytes.Load(), entries: admission.inEntries.Load(),
	}
}

// ReleaseReadyReservation returns a reservation taken by ReserveCapturedReady.
func (store *Store) ReleaseReadyReservation(reservation ReadyReservation) {
	if store == nil || reservation == (ReadyReservation{}) {
		return
	}
	store.addReservation(reservation, -1)
}

func (store *Store) addReservation(reservation ReadyReservation, sign int64) {
	admission := &store.admission
	admission.inRecords.Add(sign * reservation.records)
	admission.inBytes.Add(sign * reservation.recordBytes)
	admission.inLiveBytes.Add(sign * reservation.liveBytes)
	admission.inEntries.Add(sign * reservation.entries)
}

// Add returns the dimension-wise sum of two reservations.
func (reservation ReadyReservation) Add(other ReadyReservation) ReadyReservation {
	return ReadyReservation{
		records:     reservation.records + other.records,
		recordBytes: reservation.recordBytes + other.recordBytes,
		liveBytes:   reservation.liveBytes + other.liveBytes,
		entries:     reservation.entries + other.entries,
	}
}

// Sub returns the dimension-wise difference of two reservations.
func (reservation ReadyReservation) Sub(other ReadyReservation) ReadyReservation {
	return ReadyReservation{
		records:     reservation.records - other.records,
		recordBytes: reservation.recordBytes - other.recordBytes,
		liveBytes:   reservation.liveBytes - other.liveBytes,
		entries:     reservation.entries - other.entries,
	}
}
