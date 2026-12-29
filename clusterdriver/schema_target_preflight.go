package clusterdriver

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"sync"

	"github.com/thesyncim/vibedb/internal/repldriver/schemaddl"
	driver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibedb/store/durable"
	pb "go.etcd.io/raft/v3/raftpb"
)

// VerifiedReplicatedSchemaTarget owns opened, audited target files at exact
// durable generations. Construct it before taking the final write fence; its
// Prepare method performs no row scan or target open. Call Close on every
// outcome. It holds only shard-local DDL ownership, never a source write lock.
// The zero value cannot authorize preparation, and the handle is not durable
// across process replacement: restart must re-audit outside the write fence.
type VerifiedReplicatedSchemaTarget struct {
	mu              sync.Mutex
	owner           *ReplicatedApply
	raw             []byte
	expectedApplied uint64
	sourceDigest    [32]byte
	shadow          *schemaDDLShadowRecord
	staged          *database
	target          ReplicatedShardStoreIdentity
	proof           ReplicatedSchemaTargetProof
	opened          []*table
	images          []durable.ImageIdentity
	audit           *schemaddl.SchemaImageAudit
	unlock          func()
	closed          bool
}

// PreflightReplicatedSchemaTarget opens and audits the complete target before
// a write fence is acquired. expectedApplied is the cut that produced the
// target, never a current-index substitute. Mutable shadow targets are accepted
// only under their exact ready journal/capture cursor and remain exclusively
// owned until this handle closes. Source writes may continue during the audit;
// Prepare refuses the stale handle if any publication overtakes its cut.
func (a *ReplicatedApply) PreflightReplicatedSchemaTarget(ctx context.Context, raw []byte, expectedApplied uint64) (result *VerifiedReplicatedSchemaTarget, resultErr error) {
	return a.preflightReplicatedSchemaTarget(ctx, raw, expectedApplied, true)
}

func (a *ReplicatedApply) preflightReplicatedSchemaTarget(ctx context.Context, raw []byte, expectedApplied uint64, requireUnchanged bool) (result *VerifiedReplicatedSchemaTarget, resultErr error) {
	if expectedApplied == 0 {
		return nil, ErrReplicatedSchemaCatalogImage
	}
	root, unlock, err := a.lockSchemaDDLShadow(ctx)
	if err != nil {
		return nil, err
	}
	verified := &VerifiedReplicatedSchemaTarget{owner: a, raw: bytes.Clone(raw), expectedApplied: expectedApplied, unlock: unlock}
	defer func() {
		if resultErr != nil {
			resultErr = errors.Join(resultErr, verified.Close())
		}
	}()
	sourceDigest, matchedShadow, err := schemaddl.ValidatePreflightInput(a.schemaDDLHost(), root, raw, expectedApplied, requireUnchanged)
	if err != nil {
		return nil, err
	}
	verified.sourceDigest = sourceDigest
	verified.shadow = matchedShadow
	if _, err := a.certifyReplicatedSchemaTargetWithHandoff(verified.raw, nil, verified); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return verified, nil
}

// Prepare rechecks source/capture and every opaque durable target identity
// before publishing checkpoint membership. Its work is bounded by catalog and
// relation count, not row count. The caller must acquire its distributed write
// fence after Preflight and hold it through the schema transition. This method
// does not itself provide that cross-replica fence or activate serving handles.
func (v *VerifiedReplicatedSchemaTarget) Prepare(ctx context.Context, authorization [32]byte) (ReplicatedSchemaTargetProof, error) {
	if v == nil || ctx == nil || authorization == [32]byte{} {
		return ReplicatedSchemaTargetProof{}, ErrReplicatedSchemaCatalogImage
	}
	if err := ctx.Err(); err != nil {
		return ReplicatedSchemaTargetProof{}, err
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.closed || v.owner == nil || v.staged == nil || len(v.opened) == 0 || len(v.opened) != len(v.images) {
		return ReplicatedSchemaTargetProof{}, ErrReplicatedSchemaCatalogImage
	}
	if err := schemaddl.CheckPrepareGuards(v.owner.schemaDDLHost(), ctx, v.shadow, authorization, v.sourceDigest); err != nil {
		return ReplicatedSchemaTargetProof{}, err
	}
	for i, candidate := range v.opened {
		if !driver.AsTableHost(candidate).Durable().MatchesDurableImage(v.images[i]) {
			return ReplicatedSchemaTargetProof{}, fmt.Errorf("schema target relation %d changed after preflight: %w",
				i, driver.ErrTransactionConflict)
		}
	}
	proof := v.proof
	if err := v.owner.prepareVerifiedSchemaMembership(v.raw, v.expectedApplied, authorization, v.staged, v.target, &proof); err != nil {
		return ReplicatedSchemaTargetProof{}, err
	}
	v.proof = proof
	return proof, nil
}

// DetachedTarget returns the audited, unpublished build receipt before
// membership preparation. It grants no serving authority and remains valid
// only for the exact source cut captured by this handle. The caller retains
// the external write fence until it durably journals the receipt.
func (v *VerifiedReplicatedSchemaTarget) DetachedTarget() (ReplicatedSchemaDDLTarget, error) {
	if v == nil {
		return ReplicatedSchemaDDLTarget{}, ErrReplicatedSchemaCatalogImage
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.closed || v.owner == nil || v.staged == nil || len(v.raw) == 0 ||
		v.proof.Membership != (durable.CheckpointMembershipWitness{}) {
		return ReplicatedSchemaDDLTarget{}, ErrReplicatedSchemaCatalogImage
	}
	target := ReplicatedSchemaDDLTarget{Catalog: bytes.Clone(v.raw), Proof: v.proof}
	if err := ValidateReplicatedSchemaDDLTarget(target, v.expectedApplied,
		target.Proof.Catalog.SchemaGeneration-1); err != nil {
		return ReplicatedSchemaDDLTarget{}, err
	}
	return target, nil
}

func (v *VerifiedReplicatedSchemaTarget) Close() error {
	if v == nil {
		return nil
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.closed {
		return nil
	}
	v.closed = true
	var result error
	for i := len(v.opened) - 1; i >= 0; i-- {
		th := driver.AsTableHost(v.opened[i])
		result = errors.Join(result, th.Durable().Close(), th.File().Close())
	}
	clear(v.opened)
	v.opened, v.images, v.staged = nil, nil, nil
	v.owner, v.shadow, v.raw = nil, nil, nil
	if v.unlock != nil {
		v.unlock()
		v.unlock = nil
	}
	return result
}

// ResumePrepared reuses the audit of a closed, successfully prepared target
// for command construction. The durable stage marker prevents shadow replay;
// the exact source catalog, its unchanged rows and the preparation witness are
// rechecked.
// This does not acquire the distributed write fence or publish a transition.
func (v *VerifiedReplicatedSchemaTarget) ResumePrepared(ctx context.Context, a *ReplicatedApply, raw []byte, request [32]byte) (ReplicatedSchemaTargetProof, error) {
	if v == nil || ctx == nil || a == nil || a.database == nil || request == ([32]byte{}) {
		return ReplicatedSchemaTargetProof{}, ErrReplicatedSchemaCatalogImage
	}
	if err := ctx.Err(); err != nil {
		return ReplicatedSchemaTargetProof{}, err
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	if !v.closed || v.audit == nil || v.proof.Membership.Sequence == 0 ||
		v.proof.Relations != v.audit.Certificate() || v.proof.Catalog.Digest != sha256.Sum256(raw) {
		return ReplicatedSchemaTargetProof{}, ErrReplicatedSchemaCatalogImage
	}
	if err := schemaddl.CheckResumeSource(a.schemaDDLHost(), v.expectedApplied, v.sourceDigest); err != nil {
		return ReplicatedSchemaTargetProof{}, err
	}
	proof, err := a.recoverPreparedSchemaTargetProof(raw, request, v.proof)
	if err != nil || proof != v.proof {
		return ReplicatedSchemaTargetProof{}, errors.Join(err, ErrReplicatedSchemaCatalogImage)
	}
	return proof, nil
}

// OpenActivatedApply reuses this target's row audit after its files have been
// closed and the exact committed schema has been published and selected. It
// does not publish, select or quiesce a generation. The ordinary open path still
// validates checkpoint membership, committed transition and all session state.
// A different image fails rather than rescanning under the caller's fence.
func (v *VerifiedReplicatedSchemaTarget) OpenActivatedApply(d *Database, expected ReplicatedShardStoreIdentity,
	bootstrap *pb.Snapshot, options ReplicatedApplyOptions,
) (*ReplicatedApply, ReplicatedApplyIdentity, error) {
	if v == nil {
		return nil, ReplicatedApplyIdentity{}, ErrReplicatedSchemaCatalogImage
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	if !v.closed || v.audit == nil || v.proof.Membership.Sequence == 0 || !v.target.Equal(expected) {
		return nil, ReplicatedApplyIdentity{}, ErrReplicatedSchemaCatalogImage
	}
	return d.openReplicatedApplyWithSchemaAudit(expected, bootstrap, options, nil, v.audit, 0)
}
