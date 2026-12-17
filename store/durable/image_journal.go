package durable

import (
	"errors"
	"os"

	"github.com/thesyncim/vibedb/internal/dbimage"
	"github.com/thesyncim/vibedb/internal/storeio"
)

// InstallImage copies a closed checkpoint and creates its fresh journal in
// a private staging directory. Never synthesize a journal for existing data.
func InstallImage(path string, image dbimage.File, buf []byte, options Options) error {
	if _, err := os.Lstat(path); !errors.Is(err, os.ErrNotExist) {
		return errors.Join(os.ErrExist, err)
	}
	if err := image.Install(path, buf); err != nil {
		return err
	}
	o, err := NormalizeOptions(options)
	if err != nil {
		return err
	}
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	geom, err := storeio.DiscoverMutableInlineBootstrap(f)
	if err != nil {
		return err
	}
	root, _, _, err := storeio.RecoverInlineStateRoot(f, geom.PageSize, make([]byte, geom.MaxPageSize))
	if err != nil {
		return err
	}
	if _, err = os.Lstat(RecoveryJournalPath(path)); !errors.Is(err, os.ErrNotExist) {
		return errors.Join(os.ErrExist, err)
	}
	header := recoveryJournalHeaderFor(root.StoreID, root.State.JournalID, root.PageSize,
		o.MaxKeyBytes, o.InlineValueBytes,
		recoveryJournalInitialDocumentBytes(o.Durability, o.InlineValueBytes, o.MaxDocumentBytes),
		root.Generation, 0, o.SealedRecoveryJournalBytes, o.PortableSealedCapacity)
	return createSiblingRecoveryJournal(path, header)
}
