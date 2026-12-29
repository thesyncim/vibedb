package splitcontroller

import (
	"crypto/sha256"
	"errors"

	"github.com/thesyncim/vibedb/clusterdriver"
	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/rangesplit"
	"github.com/thesyncim/vibedb/internal/replication"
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

func sameSplitRelationPlacement(
	left, right []clusterdriver.ReplicatedShardRelationIdentity,
) bool {
	if len(left) != len(right) {
		return false
	}
	for index := range left {
		a, b := left[index], right[index]
		if a.Relation != b.Relation || a.Kind != b.Kind || a.Table != b.Table ||
			a.IndexID != b.IndexID || a.Incarnation != b.Incarnation ||
			a.LocatorCount != b.LocatorCount || a.Unique != b.Unique ||
			a.KeyEncoding != b.KeyEncoding || a.KeyArity != b.KeyArity ||
			a.TupleVersion != b.TupleVersion || a.MapperVersion != b.MapperVersion ||
			a.BucketBits != b.BucketBits {
			return false
		}
	}
	return true
}

// bindIndexRelations validates the dense base-plus-index layout. The
// template belongs to an immutable child target, so the plan can retain its
// index suffix without cloning the table and storage identities again.
func (p *Plan) bindIndexRelations(template []clusterdriver.ReplicatedShardRelationIdentity) error {
	hasIndex := false
	for i := range template {
		if template[i].Kind == clusterdriver.ReplicatedShardRelationGlobalIndex {
			hasIndex = true
			break
		}
	}
	if !hasIndex {
		return nil
	}
	for child := range p.childCount {
		if child == p.retained {
			continue
		}
		target := &p.targets[child]
		if !sameSplitRelationPlacement(template, target.SQL.Relations) ||
			target.SQL.RelationManifestDigest == ([sha256.Size]byte{}) {
			return ErrInvalidPlan
		}
	}
	for index, relation := range template {
		if !p.validRelationTable(index, relation) {
			return ErrInvalidPlan
		}
		if index == 0 {
			continue
		}
		if relation.IndexID == 0 || relation.Incarnation == 0 ||
			relation.LocatorCount == 0 || relation.LocatorCount > 8 ||
			relation.KeyEncoding != clusterdriver.ReplicatedRelationKeyCanonicalTuple ||
			relation.KeyArity == 0 || relation.KeyArity > distribution.KeyspaceWidth ||
			relation.TupleVersion != distribution.CurrentTupleVersion ||
			relation.MapperVersion != distribution.NativeMapperVersion ||
			relation.BucketBits != p.source.BucketBits ||
			!distribution.ValidVirtualBucketBits(relation.BucketBits) {
			return ErrInvalidPlan
		}
	}
	p.indexRelations = template[1:len(template):len(template)]
	return nil
}

// bindRelationBundle makes the split recipe cover every relation the source
// shard store owns. With an authenticated source schema the bundle profile is
// a pure function of persisted plan fields, so every replica that reopens the
// plan intent rebuilds the identical recipe digest. A plan whose relation
// manifest carries global indexes but whose recipe would route only the base
// relation is refused before admission: source capture, child artifacts, tail
// translation, and retained pruning would otherwise omit every index row.
func (p *Plan) bindRelationBundle(
	template []clusterdriver.ReplicatedShardRelationIdentity,
) error {
	if p == nil || p.partitioner == nil {
		return ErrInvalidPlan
	}
	if err := p.bindIndexRelations(template); err != nil {
		return err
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
		relations, err := clusterdriver.ReplicatedSplitRelationProfiles(authority.Schema.SQL)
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
