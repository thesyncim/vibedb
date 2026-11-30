package splitcontroller

import (
	"crypto/sha256"
	"errors"

	"github.com/thesyncim/vibedb/internal/rangesplit"
	"github.com/thesyncim/vibedb/internal/replication"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

// RecipeRelationCount reports how many dense relations the plan's split recipe
// routes through capture, artifacts, tail translation, and retained pruning.
func (p *Plan) RecipeRelationCount() int {
	if p == nil {
		return 0
	}
	return p.partitioner.RelationCount()
}

// RecipeDigest is the exact split-recipe digest every source and child
// replica binds; a plan reopened from its intent must reproduce it.
func (p *Plan) RecipeDigest() [sha256.Size]byte {
	if p == nil {
		return [sha256.Size]byte{}
	}
	return p.partitioner.Digest()
}

// IndexRelations returns the dense global-index relation IDs (2, 3, ...) the
// plan moves with its base relation, in relation order. Retained pruning and
// its native session must cover exactly these relations. A base-only plan
// returns nil.
func (p *Plan) IndexRelations() []replication.RelationID {
	if p == nil || len(p.indexRelations) == 0 {
		return nil
	}
	result := make([]replication.RelationID, len(p.indexRelations))
	for index := range p.indexRelations {
		result[index] = replication.RelationID(p.indexRelations[index].Relation)
	}
	return result
}

// bindRelationBundle makes the split recipe cover every relation the source
// shard store owns. With an authenticated source schema the bundle profile is
// a pure function of persisted plan fields, so every replica that reopens the
// plan intent rebuilds the identical recipe digest. A plan whose relation
// manifest carries global indexes but whose recipe would route only the base
// relation is refused before admission: source capture, child artifacts, tail
// translation, and retained pruning would otherwise omit every index row.
func (p *Plan) bindRelationBundle(
	template []sqldriver.ReplicatedShardRelationIdentity,
) error {
	if p == nil || p.partitioner == nil {
		return ErrInvalidPlan
	}
	authority := p.sourceAuthority
	if authority != nil {
		source := authority.Schema.SQL
		want := int(source.RelationCount)
		if len(source.Relations) != want ||
			(len(template) != 0 || want != 1) && !sameSplitRelationPlacement(source.Relations, template) {
			return ErrInvalidPlan
		}
	}
	if len(p.indexRelations) == 0 {
		if p.partitioner.RelationCount() != 1 {
			return ErrInvalidPlan
		}
		return nil
	}
	if authority != nil {
		relations, err := sqldriver.ReplicatedSplitRelationProfiles(authority.Schema.SQL)
		if err != nil {
			return errors.Join(ErrInvalidPlan, err)
		}
		children := make([][sha256.Size]byte, p.childCount)
		for child := range children {
			if child == int(p.retained) {
				children[child] = p.relationDigest
			} else {
				children[child] = p.targets[child].RelationManifestDigest
			}
		}
		bound, err := p.partitioner.BindRelations(rangesplit.BundleProfile{
			SchemaGeneration: authority.Command.SchemaGeneration,
			SourceManifest:   p.relationDigest,
			ChildManifests:   children,
			Relations:        relations,
		})
		if err != nil {
			return errors.Join(ErrInvalidPlan, err)
		}
		p.partitioner = bound
	}
	if p.partitioner.RelationCount() != 1+len(p.indexRelations) {
		return ErrInvalidPlan
	}
	return nil
}
