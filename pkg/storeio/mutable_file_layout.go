package storeio

import (
	"fmt"

	"github.com/thesyncim/vibecodec/storeframe"
)

const (
	// MaterializationJournalSize preserves the fixed 4-KiB reserved slot size
	// in the mutable file prefix so DataStart stays compatible with existing
	// format-0 files after retirement of the in-place undo capsule writer.
	MaterializationJournalSize = storeframe.MaterializationJournalSize
)

// MutableStoreFileLayout is the allocator-excluded prefix of a mutable Store
// page file, shared with github.com/thesyncim/vibecodec/storeframe.
type MutableStoreFileLayout = storeframe.MutableStoreFileLayout

// MutableStoreLayout returns the authoritative fixed layout for a mutable
// Store page file. No PageRef or free extent may start below DataStart.
func MutableStoreLayout(pageSize uint32) (MutableStoreFileLayout, error) {
	layout, err := storeframe.MutableStoreLayout(pageSize)
	if err != nil {
		return MutableStoreFileLayout{}, fmt.Errorf(
			"%w: mutable Store page size=%d", ErrInvalidWrite, pageSize,
		)
	}
	return layout, nil
}
