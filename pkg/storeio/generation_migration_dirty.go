package storeio

import (
	"errors"
	"fmt"
	"sync"

	"github.com/thesyncim/vibemem/genlease"
)

// ErrGenerationMigrationStarved reports that bounded reconciliation exhausted
// its configured round budget while dirty work remained.
var ErrGenerationMigrationStarved = genlease.ErrReconcileStarved

// GenerationMigrationReconcileStats summarizes work performed by Reconcile.
type GenerationMigrationReconcileStats = genlease.ReconcileStats

// GenerationMigrationDirtySet wraps genlease.DirtySet with canonical
// publication-descriptor decoding and storeio error mapping. mu serializes
// multi-key ObservePublication calls against Drain without heap-allocating
// iterator closures.
type GenerationMigrationDirtySet struct {
	mu    sync.Mutex
	inner *genlease.DirtySet
}

func mapDirtyErr(err error) error {
	if errors.Is(err, genlease.ErrDirtySetFull) {
		return ErrQueueFull
	}
	if errors.Is(err, genlease.ErrInvalidArgument) {
		return fmt.Errorf("%w: %v", ErrInvalidWrite, err)
	}
	return err
}

// NewGenerationMigrationDirtySet allocates a bounded coalescing dirty set.
func NewGenerationMigrationDirtySet(capacity int) (*GenerationMigrationDirtySet, error) {
	ds, err := genlease.NewDirtySet(capacity)
	if err != nil {
		return nil, mapDirtyErr(err)
	}
	return &GenerationMigrationDirtySet{inner: ds}, nil
}

// Mark coalesces one source identity without allocating.
func (s *GenerationMigrationDirtySet) Mark(id uint64, generation uint64) error {
	if s == nil {
		return fmt.Errorf("%w: migration dirty mark", ErrInvalidWrite)
	}
	s.mu.Lock()
	err := s.inner.Mark(id, generation)
	s.mu.Unlock()
	return mapDirtyErr(err)
}

// MarkTopology conservatively requests a complete rooted revalidation.
func (s *GenerationMigrationDirtySet) MarkTopology(generation uint64) error {
	if s == nil {
		return fmt.Errorf("%w: migration topology mark", ErrInvalidWrite)
	}
	s.mu.Lock()
	err := s.inner.MarkTopology(generation)
	s.mu.Unlock()
	return mapDirtyErr(err)
}

// ObservePublication returns a required committer observer mapping each
// canonical mutation key to its immutable source-leaf identity.
func (s *GenerationMigrationDirtySet) ObservePublication(
	route func(key []byte) (uint64, bool),
) func(uint64, []byte) error {
	return func(generation uint64, descriptor []byte) error {
		if s == nil || route == nil || generation == 0 {
			return fmt.Errorf("%w: migration publication observer", ErrInvalidWrite)
		}
		view, err := OpenPublicationDescriptor(descriptor)
		if err != nil {
			return err
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		mutations := 0
		for {
			mutation, ok, err := view.Next()
			if err != nil {
				return err
			}
			if !ok {
				break
			}
			mutations++
			id, ok := route(mutation.Key)
			if !ok {
				return fmt.Errorf("%w: migration publication route", ErrInvalidWrite)
			}
			if err := s.inner.Mark(id, generation); err != nil {
				return mapDirtyErr(err)
			}
		}
		if mutations == 0 {
			return mapDirtyErr(s.inner.MarkTopology(generation))
		}
		return nil
	}
}

// Drain appends the current coalesced identities into caller-owned dst.
func (s *GenerationMigrationDirtySet) Drain(dst []uint64) ([]uint64, uint64, bool) {
	if s == nil {
		return dst, 0, false
	}
	s.mu.Lock()
	ids, generation, topology := s.inner.Drain(dst)
	s.mu.Unlock()
	return ids, generation, topology
}

// Capacity returns the fixed entry capacity of the dirty set.
func (s *GenerationMigrationDirtySet) Capacity() int {
	if s == nil {
		return 0
	}
	return s.inner.Capacity()
}

// Reconcile drains bounded dirty rounds outside the final writer fence.
func (s *GenerationMigrationDirtySet) Reconcile(
	maxRounds int,
	scratch []uint64,
	recopy func(id uint64) error,
	revalidateTopology func() error,
) (GenerationMigrationReconcileStats, error) {
	var stats GenerationMigrationReconcileStats
	if s == nil || maxRounds < 1 || cap(scratch) < s.Capacity() ||
		recopy == nil || revalidateTopology == nil {
		return stats, fmt.Errorf("%w: migration reconcile", ErrInvalidWrite)
	}
	for round := 0; round < maxRounds; round++ {
		ids, generation, topology := s.Drain(scratch[:0])
		if generation > stats.ObservedGeneration {
			stats.ObservedGeneration = generation
		}
		if len(ids) == 0 && !topology {
			return stats, nil
		}
		stats.Rounds++
		if topology {
			if err := revalidateTopology(); err != nil {
				return stats, err
			}
			stats.TopologyRevalidations++
		}
		for _, id := range ids {
			if err := recopy(id); err != nil {
				return stats, err
			}
			stats.Recopied++
		}
	}
	ids, _, topology := s.Drain(scratch[:0])
	if len(ids) != 0 || topology {
		gen := max(stats.ObservedGeneration, 1)
		for _, id := range ids {
			if err := s.Mark(id, gen); err != nil {
				return stats, errors.Join(ErrGenerationMigrationStarved, err)
			}
		}
		if topology {
			if err := s.MarkTopology(gen); err != nil {
				return stats, errors.Join(ErrGenerationMigrationStarved, err)
			}
		}
		return stats, ErrGenerationMigrationStarved
	}
	return stats, nil
}
