package main

import (
	"context"
	"crypto/sha256"
	"errors"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/schemainstall"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

func (a *rf3SchemaActivator) BuildSchema(ctx context.Context, request schemainstall.BuildRequest, sql string) (sqldriver.ReplicatedSchemaDDLTarget, error) {
	var target sqldriver.ReplicatedSchemaDDLTarget
	_, err := schemainstall.BuildRequestDigest(request)
	if err != nil || uint64(len(sql)) != request.SQLBytes || sha256.Sum256([]byte(sql)) != request.SQLDigest {
		return target, errors.Join(err, schemainstall.ErrInvalid)
	}
	state, err := a.generation(schemainstall.Request{Group: request.Group})
	if err != nil {
		return target, err
	}
	state.mu.Lock()
	defer state.mu.Unlock()
	if state.quiesced || state.apply == nil {
		return target, schemainstall.ErrConflict
	}
	manifest, err := state.apply.RangeSplitRelationManifestDigest()
	if err != nil || state.base.Binding.AllocationGeneration != uint64(request.AllocationGeneration) ||
		state.base.Binding.Authority.SchemaGeneration != request.FromSchemaGeneration || manifest != request.FromRelationManifestDigest {
		return target, errors.Join(err, schemainstall.ErrConflict)
	}
	if online, observeErr := state.apply.ObserveReplicatedSchemaDDLShadow(request.Operation); observeErr != nil {
		return target, observeErr
	} else if online {
		// The current shadow is attached to the live source generation.
		// Finalize it before predecessor cleanup: cleanup inspects the same
		// one-slot journal and must not treat this successor as a retired
		// predecessor capture.
		return state.apply.FinalizeReplicatedSchemaDDLShadow(ctx, request.Operation, request.SourceApplied)
	}
	if err := settlePriorRF3SchemaGeneration(ctx, state); err != nil {
		return target, err
	}
	// The coordinator operation is the durable schema lineage. Captures stay
	// attached to the one rollout identity that later authorizes prepare,
	// activation, recovery, and reclamation.
	return state.apply.BuildJournaledReplicatedSchemaDDLTarget(ctx, request.Operation, request.SourceApplied, sql)
}

const (
	rf3SchemaCaptureMaxRecords = 1 << 16
	rf3SchemaCaptureMaxBytes   = 256 << 20
)

func (a *rf3SchemaActivator) DiscardSchemaShadow(ctx context.Context, r schemainstall.BuildRequest) error {
	if _, err := schemainstall.BuildRequestDigest(r); err != nil || !r.Discard {
		return schemainstall.ErrInvalid
	}
	state, err := a.generation(schemainstall.Request{Group: r.Group})
	if err != nil {
		return err
	}
	state.mu.Lock()
	defer state.mu.Unlock()
	if state.quiesced || state.apply == nil || state.base.Binding.AllocationGeneration != uint64(r.AllocationGeneration) || state.base.Binding.Authority.SchemaGeneration != r.FromSchemaGeneration {
		return schemainstall.ErrConflict
	}
	digest, err := state.apply.RangeSplitRelationManifestDigest()
	if err != nil || digest != r.FromRelationManifestDigest {
		return errors.Join(err, schemainstall.ErrConflict)
	}
	return state.apply.DiscardReplicatedSchemaDDLShadow(ctx, r.Operation)
}

func (a *rf3SchemaActivator) BuildSchemaShadow(ctx context.Context, request schemainstall.BuildRequest, sql string) (bool, error) {
	_, err := schemainstall.BuildRequestDigest(request)
	if err != nil || !request.Shadow || uint64(len(sql)) != request.SQLBytes || sha256.Sum256([]byte(sql)) != request.SQLDigest {
		return false, errors.Join(err, schemainstall.ErrInvalid)
	}
	state, err := a.generation(schemainstall.Request{Group: request.Group})
	if err != nil {
		return false, err
	}
	state.mu.Lock()
	defer state.mu.Unlock()
	if state.quiesced || state.apply == nil {
		return false, schemainstall.ErrConflict
	}
	retained, observeErr := state.apply.ObserveReplicatedSchemaDDLShadow(request.Operation)
	if observeErr != nil && !errors.Is(observeErr, sqldriver.ErrReplicatedSchemaDDLConflict) {
		return false, observeErr
	}
	if !retained {
		// A copy interrupted before it reserved its journal leaves only this
		// operation's capture installed. A capture is begun only after the
		// predecessor's was reclaimed, so there is nothing to settle; the
		// rebuild resumes on that capture at a fresh cut.
		if _, captureErr := state.apply.ReplicatedSchemaCaptureDescriptor(request.Operation); captureErr == nil {
			retained = true
		}
	}
	if !retained {
		// A coordinator may have committed the predecessor catalog and died
		// during authenticated drain. No old-generation pin can be admitted
		// after that catalog/gate transition, so finish its bounded retained
		// cleanup before reserving the one shadow slot for a successor. A
		// foreign non-retired shadow fails lineage validation and is preserved.
		if err := settlePriorRF3SchemaGeneration(ctx, state); err != nil {
			return false, err
		}
	}
	manifest, err := state.apply.RangeSplitRelationManifestDigest()
	if err != nil || state.base.Binding.AllocationGeneration != uint64(request.AllocationGeneration) ||
		state.base.Binding.Authority.SchemaGeneration != request.FromSchemaGeneration ||
		manifest != request.FromRelationManifestDigest {
		return false, errors.Join(err, schemainstall.ErrConflict)
	}
	shadow, err := state.apply.BuildReplicatedSchemaDDLShadow(ctx, request.Operation, sql,
		rf3SchemaCaptureMaxRecords, rf3SchemaCaptureMaxBytes)
	return shadow.NoOp, err
}

func (a *rf3SchemaActivator) ResumeSchemaBuild(ctx context.Context, operation [32]byte,
	group raftmember.GroupKey,
) (schemainstall.BuildRequest, string, sqldriver.ReplicatedSchemaDDLTarget, bool, error) {
	var request schemainstall.BuildRequest
	var target sqldriver.ReplicatedSchemaDDLTarget
	if ctx == nil || operation == ([32]byte{}) {
		return request, "", target, false, schemainstall.ErrInvalid
	}
	state, err := a.generation(schemainstall.Request{Group: group})
	if err != nil {
		return request, "", target, false, err
	}
	state.mu.Lock()
	defer state.mu.Unlock()
	if state.quiesced {
		return resumeStoppedRF3SchemaBuild(state, operation, group)
	}
	if state.apply == nil {
		return request, "", target, false, schemainstall.ErrConflict
	}
	record, found, err := state.apply.ObserveJournaledReplicatedSchemaDDLBuild(operation)
	if err != nil {
		// A ready target may legitimately outlive the predecessor catalog image
		// after an earlier schema generation is reclaimed. Bind the detached
		// journal receipt to this live group's monotonic schema generation and
		// current manifest instead of turning read-only recovery into cleanup.
		detached, retained, detachedErr := state.apply.ObserveRetainedReplicatedSchemaDDLBuild(operation)
		manifest, manifestErr := state.apply.RangeSplitRelationManifestDigest()
		if detachedErr == nil && manifestErr == nil && retained &&
			(detached.SourceSchemaGeneration == state.base.Binding.Authority.SchemaGeneration ||
				detached.SourceSchemaGeneration+1 == state.base.Binding.Authority.SchemaGeneration) {
			if detached.SourceSchemaGeneration == state.base.Binding.Authority.SchemaGeneration {
				detached.SourceRelationManifestDigest = manifest
			}
			record, found, err = detached, true, nil
		} else {
			err = errors.Join(err, detachedErr, manifestErr)
		}
	}
	if err != nil || !found {
		return request, "", target, false, errors.Join(err, schemainstall.ErrMissing)
	}
	publishedTransition, published, err := sqldriver.ObservePublishedReplicatedSchemaTransition(state.path)
	if err != nil {
		return request, "", target, false, err
	}
	completed := published && publishedTransition.RequestDigest == operation &&
		publishedTransition.ToSchemaGeneration == state.base.Binding.Authority.SchemaGeneration
	// Publication precedes the in-memory generation swap. During that narrow
	// cut the current operation is not a predecessor to reclaim: doing so asks
	// the deliberately fenced source machine for ordinary capture work and
	// yields ErrSchemaTransitionPending forever. Leave it intact so the
	// coordinator can replay the exact authorized activation.
	currentPublished := published && publishedTransition.RequestDigest == operation &&
		publishedTransition.ToSchemaGeneration == state.base.Binding.Authority.SchemaGeneration+1
	if record.SourceRelationManifestDigest == ([32]byte{}) {
		if !completed {
			return request, "", target, false, schemainstall.ErrConflict
		}
		record.SourceRelationManifestDigest = publishedTransition.FromManifest
	}
	if completed {
		if record.Target.Proof.Catalog.SchemaGeneration != publishedTransition.ToSchemaGeneration ||
			record.Target.Proof.Catalog.RelationManifestDigest != publishedTransition.ToManifest ||
			record.Target.Proof.ApplyContract != publishedTransition.ToApplyContract {
			return request, "", target, false, schemainstall.ErrConflict
		}
	} else {
		current := state.apply.ContentApplied()
		_, staged, stageErr := sqldriver.ObservePreparedReplicatedSchemaTarget(
			state.path, record.Target.Catalog, operation,
		)
		if stageErr != nil {
			return request, "", target, false, stageErr
		}
		if current > record.SourceApplied && !staged {
			if !currentPublished {
				if err := settlePriorRF3SchemaGeneration(ctx, state); err != nil {
					return request, "", target, false, err
				}
			}
			rebased, rebaseErr := state.apply.BuildJournaledReplicatedSchemaDDLTarget(
				ctx, operation, current, record.SQL,
			)
			if rebaseErr != nil {
				return request, "", target, false, rebaseErr
			}
			record.SourceApplied, record.Target = current, rebased
		}
	}
	request, err = rf3ResumedSchemaBuildRequest(state, group, record)
	if err != nil {
		return schemainstall.BuildRequest{}, "", target, false, err
	}
	return request, record.SQL, record.Target, completed, nil
}

func rf3ResumedSchemaBuildRequest(state *rf3SchemaGeneration, group raftmember.GroupKey,
	record sqldriver.ReplicatedSchemaDDLBuildRecord,
) (schemainstall.BuildRequest, error) {
	request := schemainstall.BuildRequest{
		Operation: record.Operation, Group: group,
		AllocationGeneration:       distribution.ShardAllocationGeneration(state.base.Binding.AllocationGeneration),
		FromSchemaGeneration:       record.SourceSchemaGeneration,
		FromRelationManifestDigest: record.SourceRelationManifestDigest,
		SourceApplied:              record.SourceApplied,
		SQLBytes:                   uint64(len(record.SQL)),
		SQLDigest:                  sha256.Sum256([]byte(record.SQL)),
	}
	_, err := schemainstall.BuildRequestDigest(request)
	return request, err
}

// resumeStoppedRF3SchemaBuild answers for a member that stopped its source
// generation for operation's committed successor but has not installed that
// yet. The receipt lets a new coordinator repeat the activation.
func resumeStoppedRF3SchemaBuild(state *rf3SchemaGeneration, operation [32]byte, group raftmember.GroupKey,
) (schemainstall.BuildRequest, string, sqldriver.ReplicatedSchemaDDLTarget, bool, error) {
	fail := func(err error) (schemainstall.BuildRequest, string, sqldriver.ReplicatedSchemaDDLTarget, bool, error) {
		return schemainstall.BuildRequest{}, "", sqldriver.ReplicatedSchemaDDLTarget{}, false,
			errors.Join(err, schemainstall.ErrConflict)
	}
	source := state.base.Binding.Authority.SchemaGeneration
	transition, published, err := sqldriver.ObservePublishedReplicatedSchemaTransition(state.path)
	if err != nil || !published || transition.RequestDigest != operation || transition.ToSchemaGeneration != source+1 {
		return fail(err)
	}
	record, found, err := sqldriver.ObserveStoppedReplicatedSchemaDDLBuild(state.path, operation)
	if err != nil || !found || record.SourceSchemaGeneration != source ||
		record.Target.Proof.Catalog.SchemaGeneration != transition.ToSchemaGeneration ||
		record.Target.Proof.Catalog.RelationManifestDigest != transition.ToManifest {
		return fail(err)
	}
	record.SourceRelationManifestDigest = transition.FromManifest
	request, err := rf3ResumedSchemaBuildRequest(state, group, record)
	if err != nil {
		return fail(err)
	}
	return request, record.SQL, record.Target, false, nil
}
