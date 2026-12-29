//go:build !norepl

package driver

import (
	"context"

	"github.com/thesyncim/vibedb/internal/repldriver/schemaddl"
	"github.com/thesyncim/vibedb/internal/schemachange"
)

func schemaCaptureMatchesRetiredLineage(config schemachange.CaptureConfig, lineage replicatedSchemaLineage) bool {
	return schemaddl.SchemaCaptureMatchesTransition(config, lineage.activation.command)
}

func schemaCaptureMatchesTransition(config schemachange.CaptureConfig, command []byte) bool {
	return schemaddl.SchemaCaptureMatchesTransition(config, command)
}

func schemaShadowMatchesRetiredLineage(shadow schemaDDLShadowRecord, lineage replicatedSchemaLineage) bool {
	return schemaddl.SchemaShadowMatchesRetiredLineage(shadow, schemaddl.LineageView{
		Command:       lineage.activation.command,
		Catalog:       lineage.catalog,
		SourceApplied: lineage.marker.sourceApplied,
		TargetDigest:  lineage.activation.targetDigest,
	}, replicatedSchemaCatalogCASDigest)
}

// ObserveReclaimedReplicatedSchemaCapture reports completion only after both
// capture rows and the completed build journal are absent. Drained relation
// files alone do not prove that a partially reclaimed capture is finished.
func (a *ReplicatedApply) ObserveReclaimedReplicatedSchemaCapture(ctx context.Context, command []byte) (bool, error) {
	return schemaddl.ObserveReclaimedSchemaCapture(a.schemaDDLHost(), ctx, command)
}

// ReclaimReplicatedSchemaCapture reclaims at most maxEntries retired capture
// rows, then removes the exact completed shadow journal. It requires selected,
// drained schema lineage, not just a prepared/activated target. Call repeatedly
// outside the cutover fence; each call releases the serving lock after one
// bounded durability batch. Interrupted cleanup resumes using the same lineage.
func (a *ReplicatedApply) ReclaimReplicatedSchemaCapture(ctx context.Context, command []byte, maxEntries int) (bool, error) {
	return schemaddl.ReclaimSchemaCapture(a.schemaDDLHost(), ctx, command, maxEntries)
}
