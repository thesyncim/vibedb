package schemacat

import (
	"bytes"
	"crypto/sha256"
	"errors"

	"github.com/thesyncim/vibedb/internal/replicatedstate"
)

// MatchesStageMarkerBase checks that marker agrees with proof and requestDigest.
func MatchesStageMarkerBase(
	marker StageMarker,
	proof TargetProof,
	requestDigest [sha256.Size]byte,
) bool {
	return marker.SchemaGeneration == proof.Catalog.SchemaGeneration &&
		marker.SourceApplied == proof.SourceApplied &&
		marker.Membership == proof.Membership &&
		marker.CatalogDigest == proof.Catalog.Digest &&
		marker.RelationWitness == proof.Relations.Witness &&
		marker.PlacementDigest == proof.Relations.PlacementDigest &&
		marker.ApplyContract == proof.ApplyContract &&
		marker.Authorization == requestDigest
}

// ResolveTransitionMembership chooses coordination membership if provided,
// otherwise falling back to proof.Membership.
func ResolveTransitionMembership(
	proof TargetProof,
	authority TransitionAuthority,
	catalogImageErr error,
) (uint64, [sha256.Size]byte, [sha256.Size]byte, error) {
	if authority.CoordinationSequence != 0 || authority.CoordinationSource != ([sha256.Size]byte{}) ||
		authority.CoordinationTarget != ([sha256.Size]byte{}) {
		if authority.CoordinationSequence == 0 || authority.CoordinationSource == ([sha256.Size]byte{}) ||
			authority.CoordinationTarget == ([sha256.Size]byte{}) || authority.CoordinationSource == authority.CoordinationTarget {
			return 0, [sha256.Size]byte{}, [sha256.Size]byte{}, catalogImageErr
		}
		return authority.CoordinationSequence, authority.CoordinationSource, authority.CoordinationTarget, nil
	}
	return proof.Membership.Sequence, proof.Membership.Source, proof.Membership.Target, nil
}

// TransitionSourceState captures the locked source identity snapshot needed to
// build a canonical Raft schema transition or local alias envelope.
type TransitionSourceState struct {
	DataDir             string
	Path                string
	SchemaGeneration    uint64
	Applied             uint64
	ContentUnchanged    bool
	ReplicaSetVersion   uint64
	From                replicatedstate.Binding
	FromManifest        [sha256.Size]byte
	FromApplyContract   [sha256.Size]byte
	FromPlacementDigest [sha256.Size]byte
	SourceCanonical     []byte
}

// TransitionHost exposes the narrow live-machine operations needed by
// AppendTransition and AppendTransitionAlias.
type TransitionHost interface {
	Valid() bool
	DataDir() string
	RLock()
	RUnlock()
	CheckLocked() error
	ReadTransitionSourceLocked(sourceApplied uint64) (TransitionSourceState, error)
	VerifySourceCatalogMatchesLocked(sourceRaw []byte, expectedFrom replicatedstate.Binding, expectedManifest [sha256.Size]byte) error
	ObserveSchemaTransitionAlias(local, committed []byte) (uint64, bool, error)
}

// AppendTransition appends the canonical Raft command for one durably prepared
// target without proposing or publishing anything.
func AppendTransition(
	dst []byte,
	proof TargetProof,
	authority TransitionAuthority,
	host TransitionHost,
	deps ActivationDeps,
) ([]byte, error) {
	catalogImageErr := deps.Errors.CatalogImage
	if !host.Valid() || proof.SourceApplied == 0 ||
		proof.Catalog.SchemaGeneration == 0 || proof.Catalog.RelationManifestDigest == ([32]byte{}) ||
		proof.ApplyContract == ([32]byte{}) || proof.Membership.Sequence == 0 ||
		!proof.Relations.Valid() ||
		authority.RequestDigest == ([32]byte{}) ||
		authority.AuthorizationDigest == ([32]byte{}) ||
		authority.CatalogCASDigest == ([32]byte{}) {
		return dst, catalogImageErr
	}
	marker, found, err := ReadStageMarker(host.DataDir(), deps.SyncDir, catalogImageErr)
	if err != nil || !found || !MatchesStageMarkerBase(marker, proof, authority.RequestDigest) {
		return dst, errors.Join(err, catalogImageErr)
	}
	host.RLock()
	defer host.RUnlock()
	if err := host.CheckLocked(); err != nil {
		return dst, errors.Join(err, catalogImageErr)
	}
	src, err := host.ReadTransitionSourceLocked(proof.SourceApplied)
	if err != nil || !src.ContentUnchanged ||
		proof.Catalog.SchemaGeneration != src.SchemaGeneration+1 ||
		src.ReplicaSetVersion == 0 {
		return dst, errors.Join(err, catalogImageErr)
	}
	membershipSequence, membershipSource, membershipTarget, err := ResolveTransitionMembership(proof, authority, catalogImageErr)
	if err != nil {
		return dst, err
	}
	return replicatedstate.AppendSchemaTransition(dst, replicatedstate.SchemaTransition{
		From:                      src.From,
		ToSchemaGeneration:        proof.Catalog.SchemaGeneration,
		SourceApplied:             proof.SourceApplied,
		ExpectedReplicaSetVersion: src.ReplicaSetVersion,
		MembershipSequence:        membershipSequence,
		MembershipSource:          membershipSource,
		MembershipTarget:          membershipTarget,
		FromManifest:              src.FromManifest,
		FromApplyContract:         src.FromApplyContract,
		ToManifest:                proof.Catalog.RelationManifestDigest,
		ToApplyContract:           proof.ApplyContract,
		FromPlacementDigest:       src.FromPlacementDigest,
		ToPlacementDigest:         proof.Relations.PlacementDigest,
		RequestDigest:             authority.RequestDigest,
		AuthorizationDigest:       authority.AuthorizationDigest,
		CatalogCASDigest:          authority.CatalogCASDigest,
	})
}

// AppendTransitionAlias builds this replica's canonical activation envelope for
// an already-applied RF3 transition and proves it against the live machine.
func AppendTransitionAlias(
	dst []byte,
	proof TargetProof,
	authority TransitionAuthority,
	committed []byte,
	expectedApplied uint64,
	host TransitionHost,
	deps ActivationDeps,
	verifySource func(sourceRaw []byte, expectedFrom replicatedstate.Binding, expectedManifest [sha256.Size]byte) error,
) ([]byte, error) {
	catalogImageErr := deps.Errors.CatalogImage
	if !host.Valid() || expectedApplied == 0 ||
		proof.SourceApplied == 0 || expectedApplied <= proof.SourceApplied ||
		proof.Catalog.Digest == ([sha256.Size]byte{}) ||
		proof.Catalog.SchemaGeneration == 0 ||
		proof.Catalog.RelationManifestDigest == ([sha256.Size]byte{}) ||
		proof.ApplyContract == ([sha256.Size]byte{}) ||
		proof.Membership.Sequence == 0 || !proof.Relations.Valid() ||
		proof.Witness == ([sha256.Size]byte{}) ||
		authority.RequestDigest == ([sha256.Size]byte{}) ||
		authority.AuthorizationDigest == ([sha256.Size]byte{}) {
		return dst, catalogImageErr
	}
	marker, found, err := ReadStageMarker(host.DataDir(), deps.SyncDir, catalogImageErr)
	if err != nil || !found || !MatchesStageMarkerBase(marker, proof, authority.RequestDigest) ||
		marker.TargetWitness != proof.Witness || proof.Witness != TargetProofDigest(proof) {
		return dst, errors.Join(err, catalogImageErr)
	}
	committedView, err := replicatedstate.OpenSchemaTransition(committed)
	if err != nil {
		return dst, errors.Join(err, catalogImageErr)
	}
	transition := committedView.SchemaTransition
	if transition.RequestDigest != authority.RequestDigest ||
		transition.AuthorizationDigest != authority.AuthorizationDigest ||
		transition.SourceApplied != proof.SourceApplied ||
		transition.ToSchemaGeneration != proof.Catalog.SchemaGeneration ||
		transition.ToManifest != proof.Catalog.RelationManifestDigest ||
		transition.ToApplyContract != proof.ApplyContract ||
		transition.ToPlacementDigest != proof.Relations.PlacementDigest {
		return dst, catalogImageErr
	}
	membershipSequence, membershipSource, membershipTarget, err := ResolveTransitionMembership(proof, authority, catalogImageErr)
	if err != nil {
		return dst, err
	}
	if transition.MembershipSequence != membershipSequence ||
		transition.MembershipSource != membershipSource || transition.MembershipTarget != membershipTarget {
		return dst, catalogImageErr
	}

	host.RLock()
	err = host.CheckLocked()
	var src TransitionSourceState
	if err == nil {
		src, err = host.ReadTransitionSourceLocked(proof.SourceApplied)
	}
	host.RUnlock()
	if err != nil || src.Applied != expectedApplied {
		return dst, errors.Join(err, catalogImageErr)
	}

	sourceRaw, sourceFound, err := deps.ReadCatalogFile(src.Path)
	if err != nil || !sourceFound || !bytes.Equal(sourceRaw, src.SourceCanonical) {
		return dst, errors.Join(err, catalogImageErr)
	}
	if err := verifySource(sourceRaw, transition.From, transition.FromManifest); err != nil {
		return dst, errors.Join(err, catalogImageErr)
	}
	targetRaw, err := ReadTargetCatalog(src.DataDir, proof.Catalog, deps.MaxCatalogBytes, deps.ValidateImage, catalogImageErr)
	if err != nil {
		return dst, err
	}
	targetImage, err := deps.ValidateImage(targetRaw)
	if err != nil || targetImage != proof.Catalog {
		return dst, errors.Join(err, catalogImageErr)
	}
	sourceDigest := sha256.Sum256(src.SourceCanonical)
	localCAS := CatalogCASDigest(
		sourceDigest, targetImage.Digest, authority.RequestDigest, authority.AuthorizationDigest,
	)
	if localCAS == ([sha256.Size]byte{}) {
		return dst, catalogImageErr
	}
	transition.CatalogCASDigest = localCAS
	start := len(dst)
	local, err := replicatedstate.AppendSchemaTransition(dst, transition)
	if err != nil {
		return dst, err
	}
	command := local[start:]
	applied, observed, err := host.ObserveSchemaTransitionAlias(command, committed)
	if err != nil || !observed || applied != expectedApplied {
		return dst, errors.Join(err, catalogImageErr)
	}
	return local, nil
}
