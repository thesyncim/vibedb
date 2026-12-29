package storeio

import (
	"errors"
	"fmt"

	"github.com/thesyncim/vibemem/genlease"
)

var (
	// ErrLeaseCapacity applies bounded backpressure when every configured
	// snapshot-generation lease is active.
	ErrLeaseCapacity = genlease.ErrLeaseCapacity
	// ErrGenerationLeasesClosed reports acquisition after shutdown starts.
	ErrGenerationLeasesClosed = genlease.ErrClosed
	// ErrLeasesActive reports an attempted close while readers still protect
	// generations and their physical extents.
	ErrLeasesActive = genlease.ErrLeasesActive
	// ErrRetiredExtentCapacity reports that reclamation metadata reached its
	// configured bound before readers or recovery roots released old extents.
	ErrRetiredExtentCapacity = errors.New("vibedb: Store retired extent capacity exhausted")
)

// GenerationLeaseOptions fixes snapshot tracking memory at construction.
type GenerationLeaseOptions = genlease.Options

// GenerationLeaseStats is an O(configured lease slots) accounting snapshot.
type GenerationLeaseStats = genlease.Stats

// GenerationLeases owns a fixed-capacity snapshot table backed by lazily
// allocated 4 KiB blocks in github.com/thesyncim/vibemem/genlease.
type GenerationLeases = genlease.Leases

// GenerationLease is a single-owner snapshot token.
type GenerationLease = genlease.Lease

// NewGenerationLeases creates a bounded lease table backed by vibemem/genlease.
func NewGenerationLeases(options GenerationLeaseOptions) (*GenerationLeases, error) {
	leases, err := genlease.New(options)
	if errors.Is(err, genlease.ErrInvalidArgument) {
		return nil, fmt.Errorf("%w: maximum leases %d", ErrInvalidWrite, options.MaxLeases)
	}
	return leases, err
}

func generationSuccessor(generation uint64) uint64 {
	if generation == ^uint64(0) {
		return generation
	}
	return generation + 1
}
