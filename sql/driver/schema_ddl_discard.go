//go:build !norepl

package driver

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"io"
	"os"

	"github.com/thesyncim/vibedb/internal/replicatedstate"
)

const discardName = ".schema-ddl-discard"

type discardRecord struct {
	Operation, Header [32]byte
	Generation        uint64
}

func readDiscard(root *os.Root) (discardRecord, bool, error) {
	var d discardRecord
	f, err := openSchemaDDLRegular(root, discardName, os.O_RDONLY)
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
		return d, false, ErrReplicatedSchemaDDLConflict
	}
	d.Operation = [32]byte(raw[:32])
	d.Header = [32]byte(raw[32:64])
	d.Generation = binary.BigEndian.Uint64(raw[64:72])
	return d, true, nil
}

// DiscardReplicatedSchemaDDLShadow is valid only before finalization. A
// durable marker fences restart before any private storage is unlinked.
func (a *ReplicatedApply) DiscardReplicatedSchemaDDLShadow(ctx context.Context, op [32]byte) error {
	if op == ([32]byte{}) {
		return ErrReplicatedSchemaDDLConflict
	}
	root, unlock, err := a.lockSchemaDDLShadow(ctx)
	if err != nil {
		return err
	}
	defer unlock()
	a.database.mu.Lock()
	defer a.database.mu.Unlock()
	if err := a.checkLocked(); err != nil {
		return err
	}
	if err := a.checkActivationBaseLocked(); err != nil {
		return err
	}
	d, pending, err := readDiscard(root)
	if err != nil {
		return err
	}
	if pending {
		if d.Operation != op {
			return ErrReplicatedSchemaDDLConflict
		}
		return a.finishDiscardLocked(root, d)
	}
	shadow, found, err := readSchemaDDLShadowRecord(root)
	if err != nil {
		return err
	}
	if found && shadow.Shadow.Operation != op {
		return ErrReplicatedSchemaDDLConflict
	}
	prior, built, err := readSchemaDDLBuildRecord(root)
	if err != nil || built && prior.Operation == op {
		return errors.Join(err, ErrReplicatedSchemaDDLConflict)
	}
	if a.schemaCapture == nil {
		if found {
			if a.database.replicatedCaptureTable != nil && a.database.replicatedCaptureTable.Len() != 0 {
				return ErrReplicatedSchemaDDLConflict
			}
			if a.database.catalog.ReplicatedShardStore == nil || a.database.catalog.ReplicatedShardStore.RelationSchemaGeneration != shadow.SourceGeneration {
				return ErrReplicatedSchemaDDLConflict
			}
			if lineage, selected, err := selectedSchemaLineage(a.database.path); err != nil || selected && schemaShadowMatchesRetiredLineage(shadow, lineage) {
				return errors.Join(err, ErrReplicatedSchemaDDLConflict)
			}
			target, _, err := openReplicatedSchemaCatalogImage(shadow.Shadow.Catalog)
			if err != nil {
				return err
			}
			if err := removeReservedSchemaDDLImages(a.database.dataDir, target); err != nil {
				return err
			}
			if err := root.Remove(schemaDDLShadowName); err != nil {
				return err
			}
		}
		return syncSchemaNamespaceDirectory(root, ".")
	}
	config := a.schemaCapture.Configuration()
	if config.Operation != op || found && shadow.Capture != config {
		return ErrReplicatedSchemaDDLConflict
	}
	var key [8]byte
	header, ok, err := a.database.replicatedCaptureTable.AppendRaw(nil, key[:])
	if err != nil || !ok {
		return errors.Join(err, ErrReplicatedSchemaDDLConflict)
	}
	d = discardRecord{op, sha256.Sum256(header), config.SchemaGeneration}
	var buf [104]byte
	copy(buf[:], op[:])
	copy(buf[32:], d.Header[:])
	binary.BigEndian.PutUint64(buf[64:], d.Generation)
	sum := sha256.Sum256(buf[:72])
	copy(buf[72:], sum[:])
	if err := writeSchemaLineageFile(a.database.dataDir, discardName, buf[:]); err != nil {
		return err
	}
	return a.finishDiscardLocked(root, d)
}

func (a *ReplicatedApply) finishDiscardLocked(root *os.Root, d discardRecord) error {
	if d.Generation == 0 || a.database.catalog.ReplicatedShardStore == nil || a.database.catalog.ReplicatedShardStore.RelationSchemaGeneration != d.Generation {
		return ErrReplicatedSchemaDDLConflict
	}
	record, found, err := readSchemaDDLShadowRecord(root)
	if err != nil {
		return err
	}
	if found {
		if record.Shadow.Operation != d.Operation || record.SourceGeneration != d.Generation {
			return ErrReplicatedSchemaDDLConflict
		}
		target, _, err := openReplicatedSchemaCatalogImage(record.Shadow.Catalog)
		if err != nil {
			return err
		}
		if err := removeReservedSchemaDDLImages(a.database.dataDir, target); err != nil {
			return err
		}
	}
	if table := a.database.replicatedCaptureTable; table != nil && table.Len() != 0 {
		if err := a.machine.AttachTransitionCaptureTarget(replicatedstate.TransitionCaptureTarget{Name: replicatedstate.TransitionCaptureTableName, Table: table}); err != nil {
			return err
		}
		for {
			done, err := a.machine.DiscardUnpublishedCapture(a.schemaCapture, d.Header, d.Generation)
			if err != nil {
				return err
			}
			a.schemaCapture = nil
			if err := schemaDDLShadowFault("discard-batch"); err != nil {
				return err
			}
			if done {
				break
			}
		}
	}
	if found {
		if err := root.Remove(schemaDDLShadowName); err != nil {
			return err
		}
	}
	if err := syncSchemaNamespaceDirectory(root, "."); err != nil {
		return err
	}
	if err := root.Remove(discardName); err != nil {
		return err
	}
	return syncSchemaNamespaceDirectory(root, ".")
}
