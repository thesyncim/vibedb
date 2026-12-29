package replread

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"

	"github.com/thesyncim/vibedb/internal/dbimage"
	"github.com/thesyncim/vibedb/internal/imageblock"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/store/durable"
)

// VerifyImageFile checks a checkpointed table file with durable.Verify and
// computes its streaming SHA-256 digest using buf.
func VerifyImageFile(name, path string, buf []byte) ([32]byte, error) {
	f, err := os.Open(path)
	if err != nil {
		return [32]byte{}, err
	}
	report, err := durable.Verify(f)
	if err = errors.Join(err, f.Close()); err != nil {
		return [32]byte{}, err
	}
	if !report.OK() {
		if len(report.Findings) > 0 {
			return [32]byte{}, fmt.Errorf("invalid table %q: %v", name, report.Findings[0])
		}
		return [32]byte{}, fmt.Errorf("invalid table %q", name)
	}
	return dbimage.Digest(path, buf)
}

// InstallBootstrapImage validates the bootstrap profile and installs the
// imported image file into the target storage slot.
func InstallBootstrapImage(
	path string,
	relationCount uint16,
	walBacked bool,
	userStorage string,
	validStorage bool,
	sealedRecoveryJournalBytes uint64,
	maxBatchDocs int,
	maxBatchBytes int,
	image dbimage.File,
	mismatchErr error,
) error {
	if relationCount != 1 || !walBacked || !validStorage {
		return mismatchErr
	}
	dst := filepath.Join(path+".tables", userStorage+".vjc")
	opts := durable.Options{
		Durability:                 durable.DurabilitySync,
		SealedRecoveryJournalBytes: sealedRecoveryJournalBytes,
		PortableSealedCapacity:     true,
		MaxBatchDocuments:          maxBatchDocs,
		MaxBatchBytes:              maxBatchBytes,
	}
	block := imageblock.Borrow()
	defer block.Release()
	return durable.InstallImage(dst, image, block[:], opts)
}

// VerifyFreshBootstrapVector validates the exact root vector and every inline
// member superblock of a newly bootstrapped WAL-backed replica directory.
func VerifyFreshBootstrapVector(
	dir string,
	systemStorage string,
	relations []RelationDescriptor,
	captureStorage string,
	validStorage func(string) bool,
	mismatchErr error,
) error {
	vector, err := durable.ReadExactRootVector(filepath.Join(dir, durable.ExactRootVectorFilename))
	if err != nil || vector.Cut.Applied != 1 {
		return errors.Join(err, mismatchErr)
	}
	block := imageblock.Borrow()
	defer block.Release()
	scratch := block[:]
	check := func(name, storage string) error {
		if !validStorage(storage) {
			return mismatchErr
		}
		hash := sha256.Sum256([]byte(name))
		for _, m := range vector.Members {
			if m.NameDigest != hash {
				continue
			}
			if m.Root.State.MaxPageSize > storeio.MaxPhysicalPageSize {
				return mismatchErr
			}
			scratch = slices.Grow(scratch[:0], int(m.Root.State.MaxPageSize))
			f, e := os.Open(filepath.Join(dir, storage+".vjc"))
			if e != nil {
				return e
			}
			return errors.Join(storeio.ValidateInlineSuperblockForRecovery(f, m.Root, scratch[:cap(scratch)]), f.Close())
		}
		return mismatchErr
	}
	if err = check(replicatedstate.SystemTableName, systemStorage); err == nil {
		for _, r := range relations {
			if err = check(r.Table, r.Storage); err != nil {
				break
			}
		}
	}
	count := 1 + len(relations)
	if err == nil && len(vector.Members) > count {
		count++
		err = check(replicatedstate.TransitionCaptureTableName, captureStorage)
	}
	if count != len(vector.Members) {
		err = mismatchErr
	}
	return err
}
