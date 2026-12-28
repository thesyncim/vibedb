package clusterbackup

import (
	"crypto/sha256"
	"fmt"
	"slices"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/raftmember"
)

// parentContext caches immutable parent metadata for an incremental backup run.
// parentRec.certificate.Groups is sorted by compareGroup, so group lookup uses
// binary search without allocating a map.
type parentContext struct {
	hasParent  bool
	parentCert Certificate
	recipes    []ChunkRecipe
	baseID     [sha256.Size]byte
	chainDepth uint32
	isChunked  bool
}

func (r *BackupRepository) resolveParentLocked(parentID [sha256.Size]byte) (parentContext, error) {
	if parentID == ([sha256.Size]byte{}) {
		return parentContext{}, nil
	}
	parentRec, ok := r.recordGetLocked(parentID)
	if !ok {
		return parentContext{}, fmt.Errorf("%w: parent backup %x not found", ErrInvalidChain, parentID[:8])
	}
	// Walk the parent chain to verify full closure back to the root base backup.
	var visitedStack [16][sha256.Size]byte
	visitedN := 0
	var visitedSet bytemap.Set
	defer visitedSet.Close()
	useSet := false
	cur := parentRec.certificate
	for {
		if useSet {
			if !visitedSet.Add(cur.Digest[:]) {
				return parentContext{}, fmt.Errorf("%w: cycle in parent chain at %x", ErrInvalidChain, cur.Digest[:8])
			}
		} else {
			for i := range visitedN {
				if visitedStack[i] == cur.Digest {
					return parentContext{}, fmt.Errorf("%w: cycle in parent chain at %x", ErrInvalidChain, cur.Digest[:8])
				}
			}
			if visitedN < len(visitedStack) {
				visitedStack[visitedN] = cur.Digest
				visitedN++
			} else {
				useSet = true
				visitedSet.Reserve(int(parentRec.certificate.ChainDepth) + 1)
				for i := range visitedN {
					visitedSet.Add(visitedStack[i][:])
				}
				visitedSet.Add(cur.Digest[:])
			}
		}
		if cur.ChainDepth == 0 {
			break
		}
		nextRec, exists := r.recordGetLocked(cur.ParentBackupID)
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
	return parentContext{
		hasParent:  true,
		parentCert: parentRec.certificate,
		recipes:    parentRec.recipes,
		baseID:     rootBaseID,
		chainDepth: nextDepth,
		isChunked:  parentRec.isChunked,
	}, nil
}

func (r *BackupRepository) tryReuseParentGroupLocked(parent parentContext, cut GroupCut) (groupChunkResult, bool) {
	if !parent.hasParent {
		return groupChunkResult{}, false
	}
	idx, ok := slices.BinarySearchFunc(parent.parentCert.Groups, cut.Group, func(g GroupCut, key raftmember.GroupKey) int {
		return compareGroup(g.Group, key)
	})
	if !ok {
		return groupChunkResult{}, false
	}
	parentCut := parent.parentCert.Groups[idx]
	if parentCut.ArtifactBytes != cut.ArtifactBytes || parentCut.ArtifactHash != cut.ArtifactHash {
		return groupChunkResult{}, false
	}
	if idx < len(parent.recipes) && parent.recipes[idx].ArtifactBytes != 0 {
		recipe := parent.recipes[idx]
		if recipe.HasParentRef {
			return groupChunkResult{
				cut:          cut,
				recipe:       recipe,
				reusedChunks: 1,
				savedBytes:   cut.ArtifactBytes,
			}, true
		}
		staged := make([][sha256.Size]byte, 0, len(recipe.Chunks))
		for _, entry := range recipe.Chunks {
			incChunkPin(&r.stagingChunks, entry.ChunkHash)
			staged = append(staged, entry.ChunkHash)
		}
		return groupChunkResult{
			cut:          cut,
			recipe:       recipe,
			reusedChunks: uint64(len(recipe.Chunks)),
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
			ParentRefGroupIndex: uint32(idx),
		},
		reusedChunks: 1,
		savedBytes:   cut.ArtifactBytes,
	}, true
}
