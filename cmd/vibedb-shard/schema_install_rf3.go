package main

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"os"
	"sync"
	"time"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/multiraft"
	"github.com/thesyncim/vibedb/internal/nodecontrol"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/schemainstall"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

type rf3SchemaOwner interface {
	Probe(context.Context, raftmember.GroupKey) (raftservice.ServingState, error)
	ProposeSchemaTransition(context.Context, raftservice.ServingFence, []byte) error
	ObserveSchemaTransition(context.Context, raftmember.GroupKey, []byte) (bool, error)
	QuiesceSchemaGeneration(context.Context, raftservice.ServingFence, []byte) error
	QuiesceCommittedSchemaGeneration(context.Context, raftmember.GroupKey, []byte) error
	FenceCommittedSchemaGeneration(context.Context, raftmember.GroupKey, []byte) error
	InstallSchemaGeneration(context.Context, raftmember.GroupKey, *sqldriver.Database,
		*sqldriver.ReplicatedApply, sqldriver.ReplicatedShardStoreIdentity,
		sqldriver.ReplicatedApplyIdentity) error
}

type rf3SchemaArtifactSource interface {
	OpenArtifact(schemainstall.Request) (*os.File, error)
}

type rf3SchemaGeneration struct {
	manifest rf3Manifest
	mu       sync.Mutex
	identity raftmember.RuntimeIdentity
	path     string
	wal      rf3RecoveryLog
	base     sqldriver.ReplicatedShardStoreIdentity
	applyID  sqldriver.ReplicatedApplyIdentity
	apply    *sqldriver.ReplicatedApply
	// An adopted learner retains the certified portable preparation input.
	// Cold donor preparation reads this alongside the live schema generation.
	preparation *nodecontrol.PreparationSpec
	// Closed after staging: retains only the opaque image audit/target proof,
	// never open files. Process recovery may reconstruct it by auditing again.
	verified *sqldriver.VerifiedReplicatedSchemaTarget
	quiesced bool
}

type rf3SchemaActivator struct {
	owners rf3SchemaOwner
	mu     sync.RWMutex
	files  rf3SchemaArtifactSource
	groups map[raftmember.GroupKey]*rf3SchemaGeneration
}

var rf3SchemaCoordinationTargetDomain = []byte("vibedb/rf3/schema-coordination-target/1\x00")

func rf3SchemaTransitionAuthority(request schemainstall.Request,
	authorization schemainstall.Authorization, authorizationDigest, catalogCAS [32]byte,
) sqldriver.ReplicatedSchemaTransitionAuthority {
	h := sha256.New()
	_, _ = h.Write(rf3SchemaCoordinationTargetDomain)
	_, _ = h.Write(authorization.PreparedGroupRoot[:])
	_, _ = h.Write(request.Group.ClusterID[:])
	_, _ = h.Write(request.Group.ClusterIncarnation[:])
	_, _ = h.Write(request.Group.ShardIncarnation[:])
	_, _ = h.Write(request.Group.GroupID[:])
	var target [32]byte
	h.Sum(target[:0])
	return sqldriver.ReplicatedSchemaTransitionAuthority{
		RequestDigest: request.Operation, AuthorizationDigest: authorizationDigest,
		CatalogCASDigest: catalogCAS, CoordinationSequence: authorization.TargetCatalogGeneration,
		CoordinationSource: authorization.PreparedGroupRoot, CoordinationTarget: target,
	}
}

func newRF3SchemaActivator(
	owners rf3SchemaOwner, groups []preparedRF3Group, identities []raftmember.RuntimeIdentity,
) (*rf3SchemaActivator, error) {
	if owners == nil || len(groups) != len(identities) {
		return nil, errRF3Serving
	}
	result := &rf3SchemaActivator{owners: owners,
		groups: make(map[raftmember.GroupKey]*rf3SchemaGeneration, len(groups))}
	for i := range groups {
		item := &groups[i]
		state, err := newRF3HostedGroupGeneration(item.manifest, identities[i], item.recoveryLog(), item.base, item.applyIdentity, item.apply)
		if err != nil {
			return nil, err
		}
		if _, exists := result.groups[state.identity.Group]; exists {
			return nil, errRF3Serving
		}
		result.groups[state.identity.Group] = state
	}
	return result, nil
}

// newRF3HostedGroupGeneration is the live schema state of a group hosted from
// its own durable provenance: a startup group or an adopted split child,
// whether recovered at restart or adopted at runtime. It carries no
// preparation; only a certified learner retains one.
func newRF3HostedGroupGeneration(manifest rf3Manifest, identity raftmember.RuntimeIdentity, log rf3RecoveryLog,
	base sqldriver.ReplicatedShardStoreIdentity, applyID sqldriver.ReplicatedApplyIdentity, apply *sqldriver.ReplicatedApply,
) (*rf3SchemaGeneration, error) {
	group := groupFromBinding(base.Binding)
	if group == (raftmember.GroupKey{}) || identity.Group != group || validateRF3RecoveryLog(log) != nil || apply == nil ||
		manifest.SQL.Path == "" {
		return nil, errRF3Serving
	}
	return &rf3SchemaGeneration{manifest: manifest, identity: identity, path: manifest.SQL.Path,
		wal: log, base: base.Clone(), applyID: applyID, apply: apply}, nil
}

// publishHosted adds a hosted generation for a group that has none. It never
// replaces or reuses an existing generation, so a caller rolling back a failed
// registration withdraws only the exact state it published.
func (a *rf3SchemaActivator) publishHosted(state *rf3SchemaGeneration) error {
	if a == nil || state == nil || state.preparation != nil || state.apply == nil {
		return schemainstall.ErrInvalid
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.groups[state.identity.Group] != nil {
		return schemainstall.ErrConflict
	}
	if len(a.groups) >= maxRF3ManifestGroups {
		return schemainstall.ErrBound
	}
	a.groups[state.identity.Group] = state
	return nil
}

// withdrawHosted removes exactly the generation publishHosted added. A group
// whose directory entry has since been replaced or removed is a conflict.
func (a *rf3SchemaActivator) withdrawHosted(state *rf3SchemaGeneration) error {
	if a == nil || state == nil {
		return schemainstall.ErrInvalid
	}
	// Same order as removeGeneration: generation lock before the directory.
	state.mu.Lock()
	defer state.mu.Unlock()
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.groups[state.identity.Group] != state {
		return schemainstall.ErrConflict
	}
	delete(a.groups, state.identity.Group)
	return nil
}

func (a *rf3SchemaActivator) bindArtifacts(source rf3SchemaArtifactSource) error {
	if a == nil || source == nil {
		return errRF3Serving
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.files != nil && a.files != source {
		return errRF3Serving
	}
	a.files = source
	return nil
}

func (a *rf3SchemaActivator) generation(
	request schemainstall.Request,
) (*rf3SchemaGeneration, error) {
	if a == nil {
		return nil, schemainstall.ErrInvalid
	}
	a.mu.RLock()
	state := a.groups[request.Group]
	a.mu.RUnlock()
	if state == nil {
		return nil, schemainstall.ErrInvalid
	}
	return state, nil
}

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

// settlePriorRF3SchemaGeneration reclaims the source of the already selected
// catalog before another target is staged. Callers hold the schema-generation
// mutex and the coordinator's exclusive route gate, so no old-generation
// execution pin can be admitted while the exact published transition is
// drained and its capture is reclaimed.
func settlePriorRF3SchemaGeneration(ctx context.Context, state *rf3SchemaGeneration) error {
	transition, found, err := sqldriver.ObservePublishedReplicatedSchemaTransition(state.path)
	if err != nil {
		return fmt.Errorf("observe prior published transition: %w", err)
	}
	if !found {
		return nil
	}
	drained, err := sqldriver.ObserveDrainedReplicatedSchemaSource(state.path, transition.Bytes())
	if err != nil {
		return fmt.Errorf("observe prior drained source: %w", err)
	}
	if !drained {
		if _, err = sqldriver.DrainPublishedReplicatedSchemaSource(state.path, transition.Bytes()); err != nil {
			return fmt.Errorf("drain prior published source: %w", err)
		}
	}
	for {
		done, reclaimErr := state.apply.ReclaimReplicatedSchemaCapture(ctx, transition.Bytes(), 1024)
		if reclaimErr != nil {
			return fmt.Errorf("reclaim prior schema capture: %w", reclaimErr)
		}
		if done {
			return nil
		}
	}
}

func (a *rf3SchemaActivator) artifact(
	request schemainstall.Request, digest [sha256.Size]byte,
) ([]byte, error) {
	a.mu.RLock()
	files := a.files
	a.mu.RUnlock()
	if files == nil || digest != request.BundleDigest || request.BundleBytes == 0 ||
		request.BundleBytes > schemainstall.AbsoluteMaxBundleBytes {
		return nil, schemainstall.ErrInvalid
	}
	file, err := files.OpenArtifact(request)
	if err != nil {
		return nil, err
	}
	raw, readErr := io.ReadAll(io.LimitReader(file, int64(request.BundleBytes)+1))
	err = errors.Join(readErr, file.Close())
	if err != nil || uint64(len(raw)) != request.BundleBytes || sha256.Sum256(raw) != digest {
		clear(raw)
		return nil, errors.Join(err, schemainstall.ErrConflict)
	}
	return raw[:len(raw):len(raw)], nil
}

func validateRF3SchemaTarget(
	request schemainstall.Request, image sqldriver.ReplicatedSchemaCatalogImage,
	contract [sha256.Size]byte,
) error {
	if !image.MatchesRolloutTarget(request.BundleBytes, request.BundleDigest,
		request.ToSchemaGeneration, request.ToRelationManifestDigest) ||
		request.ToSchemaGeneration != request.FromSchemaGeneration+1 ||
		contract != request.ApplyContractDigest {
		return schemainstall.ErrConflict
	}
	return nil
}

func (a *rf3SchemaActivator) ObserveStaged(
	ctx context.Context, request schemainstall.Request, digest [32]byte, _ string,
) ([32]byte, bool, error) {
	state, err := a.generation(request)
	if err != nil {
		return [32]byte{}, false, err
	}
	raw, err := a.artifact(request, digest)
	if err != nil {
		return [32]byte{}, false, err
	}
	defer clear(raw)
	if cause := context.Cause(ctx); cause != nil {
		return [32]byte{}, false, cause
	}
	image, err := sqldriver.ValidateReplicatedSchemaCatalogImage(raw)
	if err != nil || validateRF3SchemaTarget(request, image, request.ApplyContractDigest) != nil {
		return [32]byte{}, false, errors.Join(err, schemainstall.ErrConflict)
	}
	witness, found, err := sqldriver.ObservePreparedReplicatedSchemaTarget(
		state.path, raw, request.Operation,
	)
	return witness, found, err
}

func (a *rf3SchemaActivator) Stage(
	ctx context.Context, request schemainstall.Request, digest [32]byte, _ string,
) ([32]byte, error) {
	state, err := a.generation(request)
	if err != nil {
		return [32]byte{}, err
	}
	raw, err := a.artifact(request, digest)
	if err != nil {
		return [32]byte{}, err
	}
	defer clear(raw)
	state.mu.Lock()
	defer state.mu.Unlock()
	manifest, err := state.apply.RangeSplitRelationManifestDigest()
	if err != nil || state.base.Binding.AllocationGeneration != uint64(request.AllocationGeneration) ||
		state.base.Binding.Authority.SchemaGeneration != request.FromSchemaGeneration ||
		manifest != request.FromRelationManifestDigest {
		return [32]byte{}, errors.Join(err, schemainstall.ErrConflict)
	}
	applied, built, err := state.apply.ReplicatedSchemaDDLSourceApplied(raw)
	if err != nil {
		return [32]byte{}, err
	}
	if !built {
		applied = state.apply.ContentApplied()
	}
	verified, err := state.apply.PreflightReplicatedSchemaTarget(ctx, raw, applied)
	if err != nil {
		return [32]byte{}, errors.Join(err, schemainstall.ErrConflict)
	}
	proof, prepareErr := verified.Prepare(ctx, request.Operation)
	err = errors.Join(prepareErr, verified.Close())
	if err != nil || validateRF3SchemaTarget(request, proof.Catalog, proof.ApplyContract) != nil {
		return [32]byte{}, errors.Join(err, schemainstall.ErrConflict)
	}
	state.verified = verified
	return proof.Witness, nil
}

func (a *rf3SchemaActivator) exactInstallation(
	ctx context.Context, request schemainstall.Request, authorization schemainstall.Authorization,
	installation [32]byte,
) (*rf3SchemaGeneration, []byte, error) {
	state, err := a.generation(request)
	if err != nil {
		return nil, nil, fmt.Errorf("schema activation generation: %w", err)
	}
	raw, err := a.artifact(request, request.BundleDigest)
	if err != nil {
		return nil, nil, fmt.Errorf("schema activation artifact: %w", err)
	}
	witness, found, err := sqldriver.ObservePreparedReplicatedSchemaTarget(
		state.path, raw, request.Operation,
	)
	wantInstallation := schemainstall.InstallationDigest(request,
		schemainstall.MaterializedArtifactDigest(request.BundleDigest, witness))
	if err != nil || !found || wantInstallation != installation {
		clear(raw)
		return nil, nil, fmt.Errorf("schema activation prepared target found=%t installation-match=%t: %w",
			found, wantInstallation == installation, errors.Join(err, schemainstall.ErrConflict))
	}
	if cause := context.Cause(ctx); cause != nil {
		clear(raw)
		return nil, nil, cause
	}
	return state, raw, nil
}

func (a *rf3SchemaActivator) ObserveActive(
	ctx context.Context, request schemainstall.Request, authorization schemainstall.Authorization,
	installation [32]byte, _ string,
) (bool, error) {
	state, raw, err := a.exactInstallation(ctx, request, authorization, installation)
	if err != nil {
		return false, err
	}
	defer clear(raw)
	transition, found, err := sqldriver.ObservePublishedReplicatedSchemaTransition(state.path)
	if err != nil || !found {
		return false, err
	}
	if rf3SchemaTransitionIsPredecessor(request, transition) {
		return false, nil
	}
	if err := validateRF3SchemaTransition(request, authorization, transition); err != nil {
		return false, err
	}
	state.mu.Lock()
	live := state.base.Binding.Authority.SchemaGeneration == request.ToSchemaGeneration &&
		state.base.Binding.AllocationGeneration == uint64(request.AllocationGeneration) && state.apply != nil &&
		!state.quiesced
	if live {
		contract, contractErr := state.apply.SchemaApplyContractDigest()
		live, err = contractErr == nil && contract == request.ApplyContractDigest, contractErr
	}
	state.mu.Unlock()
	if err != nil || !live {
		return false, err
	}
	serving, err := a.owners.Probe(ctx, request.Group)
	if err != nil {
		return false, err
	}
	return serving.Command.SchemaGeneration == request.ToSchemaGeneration &&
		serving.Command.RelationManifestDigest == request.ToRelationManifestDigest, nil
}

const (
	schemaReproposeFirst = 250 * time.Millisecond
	schemaReproposeMax   = 8 * time.Second
)

// waitRF3SchemaCommit waits until the group commits this change. A copy that
// entered the log queue can still be lost: by a leader change, a leadership
// transfer or a full queue, and every other member may have been refused as a
// follower. So the leader proposes the change again, at once in a term it has
// not proposed in and then ever more slowly, until one copy commits. Further
// copies change nothing: the new schema refuses them. first is the status
// under which the caller already proposed.
func waitRF3SchemaCommit(
	ctx context.Context, owners rf3SchemaOwner, group raftmember.GroupKey, command []byte,
	alias func() (bool, error), first raftmember.RuntimeStatus,
) error {
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()
	term, pause := uint64(0), schemaReproposeFirst
	if first.LeaderID == first.MemberID {
		term = first.Term
	}
	next := time.Now().Add(pause)
	for {
		committed, err := owners.ObserveSchemaTransition(ctx, group, command)
		if err == nil && committed {
			return nil
		}
		if err == nil && alias != nil {
			committed, err = alias()
			if err == nil && committed {
				return nil
			}
		}
		if err != nil && !errors.Is(err, raftservice.ErrServingFence) {
			return err
		}
		// Errors here are left to the next observation: a change that committed
		// since the last one fences the group.
		serving, err := owners.Probe(ctx, group)
		if status := serving.Status; err == nil && status.LeaderID != 0 && status.LeaderID == status.MemberID {
			if status.Term != term {
				term, pause, next = status.Term, schemaReproposeFirst, time.Time{}
			}
			if now := time.Now(); !now.Before(next) {
				_ = owners.ProposeSchemaTransition(ctx, serving.Fence(), command)
				next, pause = now.Add(pause), min(2*pause, schemaReproposeMax)
			}
		}
		select {
		case <-ctx.Done():
			return context.Cause(ctx)
		case <-ticker.C:
		}
	}
}

func (a *rf3SchemaActivator) Commit(
	ctx context.Context, request schemainstall.Request, authorization schemainstall.Authorization,
	installation [32]byte, _ string,
) error {
	if err := a.activate(ctx, request, authorization, installation, false); err != nil {
		return err
	}
	state, err := a.generation(request)
	if err != nil {
		return err
	}
	transition, found, err := sqldriver.ObservePublishedReplicatedSchemaTransition(state.path)
	if err != nil || !found {
		return fmt.Errorf("schema activation observe published transition: %w",
			errors.Join(err, schemainstall.ErrOutcomeUnknown))
	}
	err = a.owners.FenceCommittedSchemaGeneration(ctx, request.Group, transition.Bytes())
	return err
}

func (a *rf3SchemaActivator) Activate(
	ctx context.Context, request schemainstall.Request, authorization schemainstall.Authorization,
	installation [32]byte, _ string,
) error {
	return a.activate(ctx, request, authorization, installation, true)
}

func (a *rf3SchemaActivator) activate(
	ctx context.Context, request schemainstall.Request, authorization schemainstall.Authorization,
	installation [32]byte, install bool,
) error {
	state, raw, err := a.exactInstallation(ctx, request, authorization, installation)
	if err != nil {
		return err
	}
	defer clear(raw)
	state.mu.Lock()
	defer state.mu.Unlock()
	// After a checkpoint the log starts at a certified base, and the apply layer
	// opens with the static bootstrap inside it. That never changes, so read it
	// while a failure still leaves the source generation serving.
	bootstrap, err := state.wal.Snapshot()
	if err == nil {
		bootstrap, err = replicatedstate.StaticBootstrapForSnapshot(bootstrap)
	}
	if err != nil {
		return fmt.Errorf("schema activation read target bootstrap: %w", err)
	}
	authorizationDigest := schemainstall.AuthorizationDigest(authorization)
	transition, published, err := sqldriver.ObservePublishedReplicatedSchemaTransition(state.path)
	var command []byte
	if err != nil {
		return fmt.Errorf("schema activation observe published transition: %w", err)
	}
	predecessor := published && rf3SchemaTransitionIsPredecessor(request, transition)
	if predecessor {
		published = false
	}
	if published {
		command, err = rf3SchemaActivationCommand(request, authorization, transition, true, nil)
		if err != nil {
			return err
		}
	} else {
		var persisted replicatedstate.SchemaTransitionView
		var found bool
		if !predecessor {
			var readErr error
			persisted, found, readErr = sqldriver.ObservePersistedReplicatedSchemaTransition(state.path)
			if readErr != nil {
				return readErr
			}
		}
		for attempt := 0; attempt < 2; attempt++ {
			var adopted []byte
			var adoptedIndex, applied uint64
			if !found {
				cut, built, sourceErr := state.apply.ReplicatedSchemaDDLSourceApplied(raw)
				if sourceErr != nil || !built {
					return errors.Join(sourceErr, schemainstall.ErrConflict)
				}
				applied = state.apply.Applied()
				// Every member proposes its own transition, but Raft may apply a
				// peer's before this member persists one. That committed
				// transition is what this member's machine executed, so adopt it
				// at its own index.
				index, committed, hasCommitted, scanErr := rf3SchemaCommittedTransition(
					state.wal, cut, applied, request, authorization)
				if scanErr != nil {
					return scanErr
				}
				if hasCommitted {
					adopted, adoptedIndex = committed, index
				}
			}
			command, err = rf3SchemaActivationCommand(request, authorization, persisted, found, func() ([]byte, error) {
				if adopted != nil {
					proof, recoverErr := state.apply.RecoverCommittedReplicatedSchemaTarget(
						raw, request.Operation,
					)
					if recoverErr != nil || validateRF3SchemaTarget(request, proof.Catalog, proof.ApplyContract) != nil {
						return nil, errors.Join(recoverErr, schemainstall.ErrConflict)
					}
					authority := rf3SchemaTransitionAuthority(
						request, authorization, authorizationDigest, [32]byte{},
					)
					return state.apply.AppendReplicatedSchemaTransitionAlias(
						nil, proof, authority, adopted, adoptedIndex,
					)
				}
				var proof sqldriver.ReplicatedSchemaTargetProof
				var recoverErr error
				if state.verified != nil {
					proof, recoverErr = state.verified.ResumePrepared(ctx, state.apply, raw, request.Operation)
				} else {
					proof, recoverErr = state.apply.RecoverPreparedReplicatedSchemaTarget(raw, request.Operation)
				}
				if recoverErr != nil || validateRF3SchemaTarget(request, proof.Catalog, proof.ApplyContract) != nil {
					return nil, errors.Join(recoverErr, schemainstall.ErrConflict)
				}
				cas, casErr := state.apply.ReplicatedSchemaCatalogCASDigest(proof, request.Operation, authorizationDigest)
				if casErr != nil {
					return nil, casErr
				}
				authority := rf3SchemaTransitionAuthority(request, authorization, authorizationDigest, cas)
				return state.apply.AppendReplicatedSchemaTransition(nil, proof, authority)
			})
			if err != nil {
				// A peer's proposal of this change can apply after the scan above
				// and leave nothing to propose. Scan once more to adopt it.
				if attempt == 0 && !found && adopted == nil && state.apply.Applied() > applied {
					continue
				}
				return fmt.Errorf("schema activation recover command: %w", err)
			}
			if !found {
				err = state.apply.PersistReplicatedSchemaTransition(command)
				if err != nil {
					if attempt == 0 && adopted == nil && state.apply.Applied() > applied {
						continue
					}
					return fmt.Errorf("schema activation persist command: %w", err)
				}
			}
			break
		}
		if err = settleRF3SchemaCommitWithAlias(ctx, a.owners, request.Group, command, func() (bool, error) {
			applied := state.apply.Applied()
			committed, aliasErr := rf3SchemaLiveTransitionAlias(state.wal, applied)
			if aliasErr != nil {
				return false, aliasErr
			}
			if !replicatedstate.IsSchemaTransition(committed) {
				return false, nil
			}
			_, observed, aliasErr := state.apply.ObserveReplicatedSchemaTransitionAlias(command, committed)
			return observed, aliasErr
		}); err != nil {
			return fmt.Errorf("schema activation commit command: %w", err)
		}
		if _, err = state.apply.PublishReplicatedSchemaCatalog(); err != nil {
			return fmt.Errorf("schema activation publish catalog: %w", err)
		}
	}
	if !install {
		return nil
	}
	if !state.quiesced {
		if err = waitRF3SchemaGenerationQuiesced(ctx, a.owners, request.Group, command); err != nil {
			return fmt.Errorf("schema activation quiesce committed source: %w", err)
		}
		state.quiesced = true
	}
	targetBase, targetApply, found, err := sqldriver.PublishedReplicatedSchemaActivationIdentity(state.path)
	if err != nil || !found {
		return errors.Join(err, schemainstall.ErrOutcomeUnknown)
	}
	opening, err := rf3SchemaTargetRecoveryOpening(state.path, state.wal, nil)
	if err != nil {
		return fmt.Errorf("schema activation bind committed transition: %w", err)
	}
	database, err := sqldriver.OpenReplicatedShardStoreWithApply(
		state.path, targetBase, targetApply, opening...,
	)
	if err != nil {
		return fmt.Errorf("schema activation open target database: %w", err)
	}
	var apply *sqldriver.ReplicatedApply
	var got sqldriver.ReplicatedApplyIdentity
	if state.verified != nil {
		apply, got, err = state.verified.OpenActivatedApply(database, targetBase, bootstrap, replicatedApplyOptions(targetApply))
	} else {
		// A replacement process has no retained audit. Its existing cold
		// recovery path must validate the full target, never manufacture proof.
		apply, got, err = database.OpenReplicatedApply(targetBase, bootstrap, replicatedApplyOptions(targetApply))
	}
	if err != nil || !got.Equal(targetApply) {
		_ = database.Close()
		return fmt.Errorf("schema activation open target apply identity-match=%t: %w",
			got.Equal(targetApply), errors.Join(err, schemainstall.ErrOutcomeUnknown))
	}
	if err = a.owners.InstallSchemaGeneration(
		ctx, request.Group, database, apply, targetBase, targetApply,
	); err != nil {
		_ = apply.Close()
		_ = database.Close()
		return fmt.Errorf("schema activation install target generation: %w", err)
	}
	state.base, state.applyID, state.apply = targetBase, targetApply, apply
	state.identity.RelationManifestDigest = request.ToRelationManifestDigest
	state.verified = nil
	state.quiesced = false
	return nil
}

// The schema command can become visible one scheduling turn before its
// applied-batch result settlement releases the multiraft group. Quiescing at
// that instant is a retryable local scheduling race, not an unknown schema
// outcome. Retry the same authenticated fence while refreshing leadership;
// no command is reproposed and the serving hot path remains allocation-free.
func waitRF3SchemaGenerationQuiesced(ctx context.Context, owners rf3SchemaOwner,
	group raftmember.GroupKey, command []byte,
) error {
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()
	for {
		err := owners.QuiesceCommittedSchemaGeneration(ctx, group, command)
		if err == nil {
			return nil
		}
		if !errors.Is(err, raftservice.ErrServingFence) && !errors.Is(err, multiraft.ErrGroupBusy) {
			return err
		}
		select {
		case <-ctx.Done():
			return errors.Join(err, context.Cause(ctx))
		case <-ticker.C:
		}
	}
}

func (a *rf3SchemaActivator) ObserveDrained(
	ctx context.Context, request schemainstall.Request, authorization schemainstall.Authorization,
	proof schemainstall.DrainProof, installation [32]byte,
) (bool, error) {
	state, err := a.generation(request)
	if err != nil {
		return false, err
	}
	state.mu.Lock()
	defer state.mu.Unlock()
	_, raw, err := a.exactInstallation(ctx, request, authorization, installation)
	clear(raw)
	if err != nil || proof.ActivationAuthorizationDigest != schemainstall.AuthorizationDigest(authorization) {
		return false, errors.Join(err, schemainstall.ErrConflict)
	}
	transition, found, err := sqldriver.ObservePublishedReplicatedSchemaTransition(state.path)
	if err != nil || !found {
		return false, err
	}
	if err := validateRF3SchemaTransition(request, authorization, transition); err != nil {
		return false, err
	}
	drained, err := sqldriver.ObserveDrainedReplicatedSchemaSource(state.path, transition.Bytes())
	if err != nil || !drained {
		return false, err
	}
	return state.apply.ObserveReclaimedReplicatedSchemaCapture(ctx, transition.Bytes())
}

func (a *rf3SchemaActivator) DrainOld(
	ctx context.Context, request schemainstall.Request, authorization schemainstall.Authorization,
	proof schemainstall.DrainProof, installation [32]byte,
) error {
	state, err := a.generation(request)
	if err != nil {
		return err
	}
	state.mu.Lock()
	defer state.mu.Unlock()
	_, raw, err := a.exactInstallation(ctx, request, authorization, installation)
	clear(raw)
	if err != nil || proof.ActivationAuthorizationDigest != schemainstall.AuthorizationDigest(authorization) {
		return errors.Join(err, schemainstall.ErrConflict)
	}
	transition, found, err := sqldriver.ObservePublishedReplicatedSchemaTransition(state.path)
	if err != nil || !found {
		return errors.Join(err, schemainstall.ErrConflict)
	}
	if err := validateRF3SchemaTransition(request, authorization, transition); err != nil {
		return err
	}
	if _, err = sqldriver.DrainPublishedReplicatedSchemaSource(state.path, transition.Bytes()); err != nil {
		return err
	}
	for {
		done, err := state.apply.ReclaimReplicatedSchemaCapture(ctx, transition.Bytes(), 1024)
		if err != nil || done {
			return err
		}
	}
}

var _ schemainstall.Activator = (*rf3SchemaActivator)(nil)
