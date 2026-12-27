package clusterbackup

import (
	"crypto/sha256"
	"fmt"

	"github.com/thesyncim/vibedb/internal/raftmember"
)

// parentContext caches immutable parent metadata for an incremental backup run.
type parentContext struct {
	hasParent  bool
	parentCert Certificate
	baseID     [sha256.Size]byte
	chainDepth uint32
	isChunked  bool
	byGroup    map[raftmember.GroupKey]parentGroupRef
}

type parentGroupRef struct {
	groupIndex int
	cut        GroupCut
	hasRecipe  bool
	recipe     ChunkRecipe
}

func (r *BackupRepository) resolveParentLocked(parentID [sha256.Size]byte) (parentContext, error) {
	if parentID == ([sha256.Size]byte{}) {
		return parentContext{}, nil
	}
	parentRec, ok := r.records[parentID]
	if !ok {
		return parentContext{}, fmt.Errorf("%w: parent backup %x not found", ErrInvalidChain, parentID[:8])
	}
	// Walk the parent chain to verify full closure back to the root base backup.
	visited := make(map[[sha256.Size]byte]struct{}, parentRec.certificate.ChainDepth+1)
	cur := parentRec.certificate
	for {
		if _, cycle := visited[cur.Digest]; cycle {
			return parentContext{}, fmt.Errorf("%w: cycle in parent chain at %x", ErrInvalidChain, cur.Digest[:8])
		}
		visited[cur.Digest] = struct{}{}
		if cur.ChainDepth == 0 {
			break
		}
		nextRec, exists := r.records[cur.ParentBackupID]
		if !exists {
			return parentContext{}, fmt.Errorf("%w: missing ancestor %x in parent chain", ErrInvalidChain, cur.ParentBackupID[:8])
		}
		if cur.ChainDepth != nextRec.certificate.ChainDepth+1 {
			return parentContext{}, fmt.Errorf("%w: chain depth discontinuity at %x", ErrInvalidChain, cur.Digest[:8])
		}
		cur = nextRec.certificate
	}
	rootBaseID := cur.Digest
	nextDepth := parentRec.certificate.ChainDepth + 1
	if nextDepth > AbsoluteMaxChainDepth {
		return parentContext{}, fmt.Errorf("%w: chain depth %d exceeds limit %d", ErrInvalidChain, nextDepth, AbsoluteMaxChainDepth)
	}
	if parentRec.certificate.ChainDepth > 0 && parentRec.certificate.BaseBackupID != rootBaseID {
		return parentContext{}, fmt.Errorf("%w: base backup mismatch", ErrInvalidChain)
	}
	byGroup := make(map[raftmember.GroupKey]parentGroupRef, len(parentRec.certificate.Groups))
	for i, cut := range parentRec.certificate.Groups {
		ref := parentGroupRef{groupIndex: i, cut: cut}
		if recipe, ok := parentRec.recipes[i]; ok {
			ref.hasRecipe = true
			ref.recipe = recipe
		}
		byGroup[cut.Group] = ref
	}
	return parentContext{
		hasParent:  true,
		parentCert: parentRec.certificate,
		baseID:     rootBaseID,
		chainDepth: nextDepth,
		isChunked:  parentRec.isChunked,
		byGroup:    byGroup,
	}, nil
}

func (r *BackupRepository) tryReuseParentGroupLocked(parent parentContext, cut GroupCut) (groupChunkResult, bool) {
	if !parent.hasParent {
		return groupChunkResult{}, false
	}
	ref, ok := parent.byGroup[cut.Group]
	if !ok {
		return groupChunkResult{}, false
	}
	if ref.cut.ArtifactBytes != cut.ArtifactBytes || ref.cut.ArtifactHash != cut.ArtifactHash {
		return groupChunkResult{}, false
	}
	if ref.hasRecipe {
		if ref.recipe.HasParentRef {
			return groupChunkResult{
				cut:          cut,
				recipe:       ref.recipe,
				reusedChunks: 1,
				savedBytes:   cut.ArtifactBytes,
			}, true
		}
		staged := make([][sha256.Size]byte, 0, len(ref.recipe.Chunks))
		for _, entry := range ref.recipe.Chunks {
			r.stagingChunks[entry.ChunkHash]++
			staged = append(staged, entry.ChunkHash)
		}
		return groupChunkResult{
			cut:          cut,
			recipe:       ref.recipe,
			reusedChunks: uint64(len(ref.recipe.Chunks)),
			savedBytes:   cut.ArtifactBytes,
			stagedHashes: staged,
		}, true
	}
	// Parent group was stored as a flat artifact (`a-*`): reuse it by parent ref.
	return groupChunkResult{
		cut: cut,
		recipe: ChunkRecipe{
			ArtifactBytes:       cut.ArtifactBytes,
			ArtifactHash:        cut.ArtifactHash,
			HasParentRef:        true,
			ParentRefDigest:     parent.parentCert.Digest,
			ParentRefGroupIndex: uint32(ref.groupIndex),
		},
		reusedChunks: 1,
		savedBytes:   cut.ArtifactBytes,
	}, true
}
