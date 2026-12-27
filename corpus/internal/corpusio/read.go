package corpusio

import (
	"errors"
	"fmt"

	"github.com/thesyncim/vibedb/internal/storeio"
)

// OpenConfig holds the common policy for reading mapped files. Format-specific
// validation options stay with the format.
type OpenConfig struct {
	PanicOnFault bool
}

func DefaultOpenConfig() OpenConfig { return OpenConfig{PanicOnFault: true} }

// StoreErrors associates a file format's sentinels with the corresponding
// storeio errors. Both causes remain available to errors.Is.
type StoreErrors struct {
	TooLarge, Closed, Fault, Corrupt error
	// WrapMapped preserves recfile's wrapping of callback errors even when
	// they already contain a format sentinel.
	WrapMapped bool
}

// WithRegion runs fn with a pin, optionally converting mapped faults.
// With fault handling disabled, callback errors pass through unchanged.
func (e *StoreErrors) WithRegion(region *storeio.MmapRegion, guard bool, fn func() error) error {
	if guard {
		return e.MapStoreIOErr(storeio.WithPanicOnFaultRegion(region, fn))
	}
	if !region.Pin() {
		return e.Closed
	}
	defer region.Unpin()
	return fn()
}

// MapStoreIOErr translates store errors without disturbing unrelated errors.
func (e *StoreErrors) MapStoreIOErr(err error) error {
	if err == nil {
		return nil
	}
	return e.translate(err)
}

func (e *StoreErrors) translate(err error) error {
	if !e.WrapMapped && (errors.Is(err, e.Fault) || errors.Is(err, e.Closed) ||
		errors.Is(err, e.TooLarge) || errors.Is(err, e.Corrupt)) {
		return err
	}
	var target error
	switch {
	case errors.Is(err, storeio.ErrTooLarge):
		target = e.TooLarge
	case errors.Is(err, storeio.ErrSealedClosed):
		target = e.Closed
	case errors.Is(err, storeio.ErrMappedFault):
		target = e.Fault
	case errors.Is(err, storeio.ErrSealedCorrupt):
		target = e.Corrupt
	default:
		return err
	}
	return fmt.Errorf("%w: %w", target, err)
}
