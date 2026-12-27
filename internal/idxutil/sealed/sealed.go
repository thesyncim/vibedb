// Package sealed shares the storeio-specific parts of the vector sidecars.
// Keeping this separate lets in-memory dictionaries depend only on idxutil.
package sealed

import (
	"errors"
	"fmt"

	"github.com/thesyncim/vibedb/internal/storeio"
)

// MapStoreIOErr preserves the original storeio error and the index format's
// sentinel. Size, lifecycle and ordinal errors retain their original identity.
func MapStoreIOErr(err, badMagic, badVersion, checksumMismatch, corruptFile error) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, storeio.ErrSealedBadMagic):
		return fmt.Errorf("%w: %w", badMagic, err)
	case errors.Is(err, storeio.ErrSealedBadVersion):
		return fmt.Errorf("%w: %w", badVersion, err)
	case errors.Is(err, storeio.ErrSealedChecksum):
		return fmt.Errorf("%w: %w", checksumMismatch, err)
	case errors.Is(err, storeio.ErrTooLarge),
		errors.Is(err, storeio.ErrOrdinalSpaceMismatch),
		errors.Is(err, storeio.ErrSealedEndianUnsupported),
		errors.Is(err, storeio.ErrSealedClosed),
		errors.Is(err, storeio.ErrInvalidOrdinalMeta):
		return err
	case errors.Is(err, storeio.ErrSealedCorrupt), errors.Is(err, storeio.ErrSealedMisaligned), errors.Is(err, storeio.ErrMappedFault):
		return fmt.Errorf("%w: %w", corruptFile, err)
	default:
		return err
	}
}

// WithOrdinalView exposes the read-only slices only while the region is
// pinned. The callback must not retain either slice beyond the call.
func WithOrdinalView(c *storeio.SealedContainerV2, table *storeio.OrdinalTable, deleted []uint64, deletedCount int, fn func([]uint64, []uint64) error) error {
	if c == nil || !c.Region().Pin() {
		return storeio.ErrSealedClosed
	}
	defer c.Region().Unpin()
	if deletedCount == 0 {
		deleted = nil
	}
	return fn(table.ExternalIDs(), deleted)
}

// OrdinalSnapshot copies the table while pinned so the result survives Close.
func OrdinalSnapshot(c *storeio.SealedContainerV2, table *storeio.OrdinalTable, deleted []uint64, deletedCount int) ([]uint64, []uint64) {
	if c == nil || !c.Region().Pin() {
		return nil, nil
	}
	defer c.Region().Unpin()
	ids := copyWords(table.ExternalIDs())
	if deletedCount == 0 {
		return ids, nil
	}
	return ids, copyWords(deleted)
}

func copyWords(src []uint64) []uint64 {
	if len(src) == 0 {
		return nil
	}
	dst := make([]uint64, len(src))
	copy(dst, src)
	return dst
}
