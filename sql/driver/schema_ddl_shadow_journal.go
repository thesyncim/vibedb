//go:build !norepl

package driver

import (
	"os"

	"github.com/thesyncim/vibedb/internal/repldriver/schemaddl"
)

// Cold-path fault seam; never consulted by source mutation/apply.
var schemaDDLShadowFaultHook func(string) error

func schemaDDLShadowFault(stage string) error {
	if schemaDDLShadowFaultHook != nil {
		return schemaDDLShadowFaultHook(stage)
	}
	return nil
}

func validateSchemaDDLShadowRecord(r schemaDDLShadowRecord) error {
	return schemaddl.ValidateShadowRecord(r, func(raw []byte) (uint64, error) {
		image, err := ValidateReplicatedSchemaCatalogImage(raw)
		if err != nil {
			return 0, err
		}
		return image.SchemaGeneration, nil
	}, ErrReplicatedSchemaDDLConflict)
}

func readSchemaDDLShadowRecord(root *os.Root) (schemaDDLShadowRecord, bool, error) {
	return readSchemaDDLRecord(root, schemaDDLShadowName, schemaDDLShadowDomain, validateSchemaDDLShadowRecord)
}

func writeSchemaDDLShadowRecord(root *os.Root, record schemaDDLShadowRecord) error {
	return writeSchemaDDLRecord(root, schemaDDLShadowName, schemaDDLShadowDomain, record, validateSchemaDDLShadowRecord)
}

func rejectMutableSchemaShadow(directory string) error {
	return schemaddl.RejectMutableShadow(schemaDDLHost{}, directory)
}

// ObserveReplicatedSchemaDDLShadow reports whether the one retained online
// build slot belongs to operation. It is a read-only dispatch hint; finalizing
// still reauthenticates the complete shadow record and capture stream.
func (a *ReplicatedApply) ObserveReplicatedSchemaDDLShadow(operation [32]byte) (bool, error) {
	return schemaddl.ObserveSchemaDDLShadow(a.schemaDDLHost(), operation)
}
