package schemacat

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"io"
	"os"

	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/schemachange"
	"github.com/thesyncim/vibedb/store/durable"
)

// ReadDiscard reads and authenticates DiscardName under root.
func ReadDiscard(root *os.Root, conflictErr error) (DiscardRecord, bool, error) {
	var d DiscardRecord
	f, err := OpenRegular(root, DiscardName, os.O_RDONLY, conflictErr)
	if os.IsNotExist(err) {
		return d, false, nil
	}
	if err != nil {
		return d, false, err
	}
	defer f.Close()
	var raw [105]byte
	n, err := io.ReadFull(f, raw[:])
	if n != 104 || !errors.Is(err, io.ErrUnexpectedEOF) || sha256.Sum256(raw[:72]) != [32]byte(raw[72:104]) {
		return d, false, conflictErr
	}
	d.Operation = [32]byte(raw[:32])
	d.Header = [32]byte(raw[32:64])
	d.Generation = binary.BigEndian.Uint64(raw[64:72])
	return d, true, nil
}

// EncodeDiscard encodes d with its trailing SHA-256 digest.
func EncodeDiscard(d DiscardRecord) [104]byte {
	var buf [104]byte
	copy(buf[:], d.Operation[:])
	copy(buf[32:], d.Header[:])
	binary.BigEndian.PutUint64(buf[64:], d.Generation)
	sum := sha256.Sum256(buf[:72])
	copy(buf[72:], sum[:])
	return buf
}

// DiscardHost exposes the narrow driver operations required to discard an
// unfinalized online schema shadow and its capture backlog.
type DiscardHost interface {
	LockShadow(ctx context.Context) (*os.Root, func(), error)
	Lock()
	Unlock()
	CheckLocked() error
	CheckActivationBaseLocked() error
	Path() string
	DataDir() string
	SchemaGeneration() (uint64, bool)
	CaptureTable() *durable.Table
	SchemaCapture() *schemachange.SourceCapture
	SetSchemaCapture(*schemachange.SourceCapture)
	AttachTransitionCaptureTarget(target replicatedstate.TransitionCaptureTarget) error
	DiscardUnpublishedCapture(capture *schemachange.SourceCapture, header [32]byte, generation uint64) (bool, error)
	ReadShadowRecord(root *os.Root) (op [32]byte, sourceGen uint64, capture schemachange.CaptureConfig, catalog []byte, found bool, matchesRetired func(path string) (bool, error), err error)
	HasBuildForOp(root *os.Root, op [32]byte) (bool, error)
	RemoveReservedImagesForCatalog(dataDir string, catalog []byte) error
	ShadowFault(stage string) error
	SyncDir(path string) error
	SyncHook(path string) error
	ConflictError() error
}

// DiscardShadow writes the durable discard marker before removing private
// target images and discarding unpublished capture rows.
func DiscardShadow(ctx context.Context, op [32]byte, host DiscardHost) error {
	conflictErr := host.ConflictError()
	if op == ([32]byte{}) {
		return conflictErr
	}
	root, unlock, err := host.LockShadow(ctx)
	if err != nil {
		return err
	}
	defer unlock()
	host.Lock()
	defer host.Unlock()
	if err := host.CheckLocked(); err != nil {
		return err
	}
	if err := host.CheckActivationBaseLocked(); err != nil {
		return err
	}
	d, pending, err := ReadDiscard(root, conflictErr)
	if err != nil {
		return err
	}
	if pending {
		if d.Operation != op {
			return conflictErr
		}
		return FinishDiscardLocked(root, d, host)
	}
	shadowOp, shadowGen, shadowCapture, shadowCatalog, found, matchesRetired, err := host.ReadShadowRecord(root)
	if err != nil {
		return err
	}
	if found && shadowOp != op {
		return conflictErr
	}
	if built, err := host.HasBuildForOp(root, op); err != nil || built {
		return errors.Join(err, conflictErr)
	}
	capture := host.SchemaCapture()
	if capture == nil {
		if found {
			if tbl := host.CaptureTable(); tbl != nil && tbl.Len() != 0 {
				return conflictErr
			}
			if gen, ok := host.SchemaGeneration(); !ok || gen != shadowGen {
				return conflictErr
			}
			if retired, err := matchesRetired(host.Path()); err != nil || retired {
				return errors.Join(err, conflictErr)
			}
			if err := host.RemoveReservedImagesForCatalog(host.DataDir(), shadowCatalog); err != nil {
				return err
			}
			if err := root.Remove(ShadowName); err != nil {
				return err
			}
		}
		return SyncNamespaceDirectory(root, ".")
	}
	config := capture.Configuration()
	if config.Operation != op || found && shadowCapture != config {
		return conflictErr
	}
	var key [8]byte
	header, ok, err := host.CaptureTable().AppendRaw(nil, key[:])
	if err != nil || !ok {
		return errors.Join(err, conflictErr)
	}
	d = DiscardRecord{Operation: op, Header: sha256.Sum256(header), Generation: config.SchemaGeneration}
	buf := EncodeDiscard(d)
	if err := WriteLineageFile(host.DataDir(), DiscardName, buf[:], host.SyncDir, host.SyncHook); err != nil {
		return err
	}
	return FinishDiscardLocked(root, d, host)
}

// FinishDiscardLocked completes an already-persisted discard marker.
func FinishDiscardLocked(root *os.Root, d DiscardRecord, host DiscardHost) error {
	conflictErr := host.ConflictError()
	if gen, ok := host.SchemaGeneration(); d.Generation == 0 || !ok || gen != d.Generation {
		return conflictErr
	}
	shadowOp, shadowGen, _, shadowCatalog, found, _, err := host.ReadShadowRecord(root)
	if err != nil {
		return err
	}
	if found {
		if shadowOp != d.Operation || shadowGen != d.Generation {
			return conflictErr
		}
		if err := host.RemoveReservedImagesForCatalog(host.DataDir(), shadowCatalog); err != nil {
			return err
		}
	}
	if table := host.CaptureTable(); table != nil && table.Len() != 0 {
		if err := host.AttachTransitionCaptureTarget(replicatedstate.TransitionCaptureTarget{
			Name:  replicatedstate.TransitionCaptureTableName,
			Table: table,
		}); err != nil {
			return err
		}
		for {
			done, err := host.DiscardUnpublishedCapture(host.SchemaCapture(), d.Header, d.Generation)
			if err != nil {
				return err
			}
			host.SetSchemaCapture(nil)
			if err := host.ShadowFault("discard-batch"); err != nil {
				return err
			}
			if done {
				break
			}
		}
	}
	if found {
		if err := root.Remove(ShadowName); err != nil {
			return err
		}
	}
	if err := SyncNamespaceDirectory(root, "."); err != nil {
		return err
	}
	if err := root.Remove(DiscardName); err != nil {
		return err
	}
	return SyncNamespaceDirectory(root, ".")
}
