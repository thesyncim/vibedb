package clusterdriver

import (
	"sync"

	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

type stubBatchReadStoreOps struct {
	sqldriver.DriverStoreOps
	mu     sync.RWMutex
	closed bool
	slots  map[string]any
}

func newStubBatchReadStoreOps() *stubBatchReadStoreOps {
	return &stubBatchReadStoreOps{slots: make(map[string]any)}
}

func (s *stubBatchReadStoreOps) Lock()    { s.mu.Lock() }
func (s *stubBatchReadStoreOps) Unlock()  { s.mu.Unlock() }
func (s *stubBatchReadStoreOps) RLock()   { s.mu.RLock() }
func (s *stubBatchReadStoreOps) RUnlock() { s.mu.RUnlock() }
func (s *stubBatchReadStoreOps) Closed() bool {
	return s.closed
}
func (s *stubBatchReadStoreOps) GetClusterSlot(key string) any {
	return s.slots[key]
}
func (s *stubBatchReadStoreOps) SetClusterSlot(key string, val any) {
	if s.slots == nil {
		s.slots = make(map[string]any)
	}
	s.slots[key] = val
}
