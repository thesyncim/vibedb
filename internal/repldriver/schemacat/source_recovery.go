package schemacat

import (
	"bytes"
	"errors"

	"github.com/thesyncim/vibedb/internal/replicatedstate"
)

// PrepareSourceRecoveryProof validates an authenticated prepared source cut
// and returns the permanently fenced recovery proof for opening the source
// membership.
func PrepareSourceRecoveryProof(
	absolute string,
	command []byte,
	committedCommand string,
	verifyIdentity func(raw []byte) error,
	deps ActivationDeps,
) (*replicatedstate.SchemaSourceRecoveryProof, error) {
	catalogImageErr := deps.Errors.CatalogImage
	transition, found, err := ObservePersistedTransition(absolute, deps)
	if err != nil || !found || !bytes.Equal(command, transition.Bytes()) {
		return nil, errors.Join(err, catalogImageErr)
	}
	raw, image, err := ReadValidatedCatalogImage(absolute, deps)
	if err != nil || image.SchemaGeneration != transition.From.SchemaGeneration ||
		image.RelationManifestDigest != transition.FromManifest {
		return nil, errors.Join(err, catalogImageErr)
	}
	if err := verifyIdentity(raw); err != nil {
		return nil, err
	}
	marker, found, err := ReadStageMarker(absolute+".tables", deps.SyncDir, catalogImageErr)
	if err != nil || !found || marker.SourceApplied == ^uint64(0) ||
		CatalogCASDigest(image.Digest, marker.CatalogDigest,
			transition.RequestDigest, transition.AuthorizationDigest) != transition.CatalogCASDigest {
		return nil, errors.Join(err, catalogImageErr)
	}
	record, found, err := ReadActivation(absolute+".tables", catalogImageErr)
	if err != nil || !found || !bytes.Equal(record.Command, command) {
		return nil, errors.Join(err, catalogImageErr)
	}
	return &replicatedstate.SchemaSourceRecoveryProof{
		Command:             bytes.Clone(command),
		Membership:          marker.Membership,
		AuthorizationDigest: transition.AuthorizationDigest,
		CatalogCASDigest:    transition.CatalogCASDigest,
		SourceApplied:       marker.SourceApplied,
		CommittedCommand:    []byte(committedCommand),
	}, nil
}
