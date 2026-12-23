package storeio

import "sync"

// Keep one record-sized replay buffer, independently of append scratch. A large
// or hostile record can still be decoded under the journal's existing bound,
// but cannot make every idle journal retain its maximum physical capacity.
const recoveryReplayRetainedBytes = 4 << 20
const recoveryReplayRetainedEntries = 16384

type recoveryReplayScratch struct {
	mu       sync.Mutex
	buffer   []byte
	entries  []RecoveryBatchEntry
	vjwRaw   []byte
	vjwArena []byte
	closed   bool
}

func (s *recoveryReplayScratch) take() []byte {
	s.mu.Lock()
	buffer := s.buffer
	s.buffer = nil
	s.mu.Unlock()
	return buffer[:0]
}

func (s *recoveryReplayScratch) takeEntries() []RecoveryBatchEntry {
	s.mu.Lock()
	entries := s.entries
	s.entries = nil
	s.mu.Unlock()
	return entries[:0]
}

func (s *recoveryReplayScratch) takeVJW() vjwDecodeScratch {
	s.mu.Lock()
	sc := vjwDecodeScratch{raw: s.vjwRaw[:0], arena: s.vjwArena[:0]}
	s.vjwRaw = nil
	s.vjwArena = nil
	s.mu.Unlock()
	return sc
}

func (s *recoveryReplayScratch) put(buffer []byte) {
	if cap(buffer) == 0 || cap(buffer) > recoveryReplayRetainedBytes {
		return
	}
	s.mu.Lock()
	// The active replay owns its buffer exclusively, including across callbacks.
	// Nested/concurrent replay therefore gets independent storage. On return only
	// the larger bounded buffer remains cached; no list accumulates per replay.
	if !s.closed && cap(buffer) > cap(s.buffer) {
		s.buffer = buffer[:0]
	}
	s.mu.Unlock()
}

func (s *recoveryReplayScratch) putEntries(entries []RecoveryBatchEntry) {
	if cap(entries) == 0 || cap(entries) > recoveryReplayRetainedEntries {
		return
	}
	clear(entries[:cap(entries)])
	s.mu.Lock()
	if !s.closed && cap(entries) > cap(s.entries) {
		s.entries = entries[:0]
	}
	s.mu.Unlock()
}

func (s *recoveryReplayScratch) putVJW(sc vjwDecodeScratch) {
	s.mu.Lock()
	if !s.closed {
		if cap(sc.raw) > cap(s.vjwRaw) && cap(sc.raw) <= recoveryReplayRetainedBytes {
			s.vjwRaw = sc.raw[:0]
		}
		if cap(sc.arena) > cap(s.vjwArena) && cap(sc.arena) <= recoveryReplayRetainedBytes {
			s.vjwArena = sc.arena[:0]
		}
	}
	s.mu.Unlock()
}

func (s *recoveryReplayScratch) close() {
	s.mu.Lock()
	s.closed = true
	s.buffer = nil
	s.entries = nil
	s.vjwRaw = nil
	s.vjwArena = nil
	s.mu.Unlock()
}
