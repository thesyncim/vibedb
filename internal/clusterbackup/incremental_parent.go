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

type cycleDetector struct {
	stack [16][sha256.Size]byte
	n     int
	set   bytemap.Set
	use   bool
}

func (c *cycleDetector) add(d [sha256.Size]byte, reserve int) bool {
	if c.use {
		return c.set.Add(d[:])
	}
	for i := range c.n {
		if c.stack[i] == d {
			return false
		}
	}
	if c.n < len(c.stack) {
		c.stack[c.n] = d
		c.n++
		return true
	}
	c.use = true
	c.set.Reserve(reserve)
	for i := range c.n {
		c.set.Add(c.stack[i][:])
	}
	return c.set.Add(d[:])
}

func (c *cycleDetector) close() { c.set.Close() }

func (r *BackupRepository) resolveParentLocked(parentID [sha256.Size]byte) (parentContext, error) {
	if parentID == ([sha256.Size]byte{}) {
		return parentContext{}, nil
	}
	parentRec, ok := r.recordGetLocked(parentID)
	if !ok {
		return parentContext{}, fmt.Errorf("%w: parent backup %x not found", ErrInvalidChain, parentID[:8])
	}
	// Walk the parent chain to verify full closure back to the root base backup.
	var visited cycleDetector
	defer visited.close()
	cur := parentRec.certificate
	for {
		if !visited.add(cur.Digest, int(parentRec.certificate.ChainDepth)+1) {
			return parentContext{}, fmt.Errorf("%w: cycle in parent chain at %x", ErrInvalidChain, cur.Digest[:8])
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
