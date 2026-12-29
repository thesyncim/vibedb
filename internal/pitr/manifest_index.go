package pitr

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"

	"github.com/thesyncim/vibedb/internal/bytemap"
)

func manifestsLogicallyEqual(a, b *BaseBackupManifest) bool {
	if a == nil || b == nil {
		return false
	}
	if a.Version != b.Version || a.BackupID != b.BackupID || a.BaseLSN != b.BaseLSN ||
		a.TimestampUnixNano != b.TimestampUnixNano || a.BaseBackupID != b.BaseBackupID ||
		a.ParentBackupID != b.ParentBackupID || a.ChainDepth != b.ChainDepth ||
		len(a.Artifacts) != len(b.Artifacts) {
		return false
	}
	for i := range a.Artifacts {
		if a.Artifacts[i] != b.Artifacts[i] {
			return false
		}
	}
	return true
}

type manifestIndex struct {
	byID      bytemap.Table[uint32]
	manifests []loadedManifest
}

func buildManifestIndex(manifests []loadedManifest) manifestIndex {
	return buildManifestIndexWithDup(manifests, nil)
}

func buildManifestIndexWithDup(manifests []loadedManifest, onDup func(backupID string)) manifestIndex {
	idx := manifestIndex{manifests: manifests}
	if len(manifests) > 0 {
		idx.byID.Reserve(len(manifests))
		for i, m := range manifests {
			if onDup != nil && idx.byID.HasString(m.manifest.BackupID) {
				onDup(m.manifest.BackupID)
				continue
			}
			idx.byID.PutString(m.manifest.BackupID, uint32(i))
		}
	}
	return idx
}

func (idx *manifestIndex) get(backupID string) (*BaseBackupManifest, bool) {
	pos, ok := idx.byID.GetString(backupID)
	if !ok {
		return nil, false
	}
	return idx.manifests[pos].manifest, true
}

func (idx *manifestIndex) getPos(backupID string) (int, bool) {
	pos, ok := idx.byID.GetString(backupID)
	if !ok {
		return 0, false
	}
	return int(pos), true
}

func resolveManifestChainRoot(m *BaseBackupManifest, idx *manifestIndex) (*BaseBackupManifest, error) {
	var visited bytemap.Set
	root, _, err := walkManifestChain(m, idx, &visited)
	return root, err
}

func walkManifestChain(m *BaseBackupManifest, idx *manifestIndex, visited *bytemap.Set) (*BaseBackupManifest, ScrubFinding, error) {
	fail := func(kind, id string, lsn uint64, format string, args ...any) (*BaseBackupManifest, ScrubFinding, error) {
		err := fmt.Errorf("%w: "+format, append([]any{ErrInvalidChain}, args...)...)
		return nil, ScrubFinding{Kind: kind, BackupID: id, LSN: lsn, Detail: err.Error()}, err
	}
	visited.Reset()
	cur := m
	for {
		if !visited.AddString(cur.BackupID) {
			return fail("chain_cycle", m.BackupID, 0, "cycle in incremental backup chain at %q", cur.BackupID)
		}
		if cur.ChainDepth == 0 {
			if m.ChainDepth > 0 && cur.BackupID != m.BaseBackupID {
				return fail("broken_chain", m.BackupID, 0, "backup %q base_backup_id=%q does not match root %q", m.BackupID, m.BaseBackupID, cur.BackupID)
			}
			return cur, ScrubFinding{}, nil
		}
		parent, ok := idx.get(cur.ParentBackupID)
		if !ok {
			return fail("missing_parent", cur.BackupID, 0, "backup %q references missing parent %q", cur.BackupID, cur.ParentBackupID)
		}
		if cur.ChainDepth != parent.ChainDepth+1 {
			return fail("broken_chain", cur.BackupID, 0, "backup %q chain depth %d != parent %q depth+1 (%d)", cur.BackupID, cur.ChainDepth, parent.BackupID, parent.ChainDepth+1)
		}
		if cur.BaseLSN < parent.BaseLSN {
			return fail("broken_chain", cur.BackupID, cur.BaseLSN, "backup %q base LSN %d precedes parent %q base LSN %d", cur.BackupID, cur.BaseLSN, parent.BackupID, parent.BaseLSN)
		}
		wantBase := parent.BaseBackupID
		if parent.ChainDepth == 0 {
			wantBase = parent.BackupID
		}
		if cur.BaseBackupID != wantBase {
			return fail("broken_chain", cur.BackupID, 0, "backup %q base_backup_id %q != expected %q", cur.BackupID, cur.BaseBackupID, wantBase)
		}
		cur = parent
	}
}

type blobVerifyCache struct {
	idx   bytemap.Table[uint32]
	sizes []int64
}

func verifyArtifactBlob(ctx context.Context, store ObjectStore, art BackupArtifact) ([]byte, error) {
	bKey := blobObjectKey(art.SHA256)
	data, err := store.Get(ctx, bKey)
	if err != nil {
		if errors.Is(err, ErrNotFound) {
			return nil, fmt.Errorf("%w: missing backup artifact blob %q for %q", ErrCorrupted, art.SHA256, art.Path)
		}
		return nil, fmt.Errorf("pitr: read backup artifact blob %q: %w", bKey, err)
	}
	if int64(len(data)) != art.SizeBytes {
		return nil, fmt.Errorf("%w: artifact %q size mismatch: manifest=%d actual=%d",
			ErrCorrupted, art.Path, art.SizeBytes, len(data))
	}
	if actualSHA := sha256Hex(data); actualSHA != art.SHA256 {
		return nil, fmt.Errorf("%w: artifact %q sha256 mismatch: manifest=%s actual=%s",
			ErrCorrupted, art.Path, art.SHA256, actualSHA)
	}
	return data, nil
}

func verifyBaseArtifacts(
	ctx context.Context,
	store ObjectStore,
	artifacts []BackupArtifact,
	cache *blobVerifyCache,
	handler BaseArtifactHandler,
) (backupBytes, uniqueNewBytes int64, err error) {
	for _, art := range artifacts {
		if err := ctx.Err(); err != nil {
			return 0, 0, err
		}
		if cache != nil {
			if pos, ok := cache.idx.GetString(art.SHA256); ok {
				if cachedSize := cache.sizes[pos]; cachedSize != art.SizeBytes {
					return 0, 0, fmt.Errorf("%w: artifact %q size mismatch: manifest=%d actual=%d",
						ErrCorrupted, art.Path, art.SizeBytes, cachedSize)
				}
				backupBytes += art.SizeBytes
				continue
			}
		}
		data, err := verifyArtifactBlob(ctx, store, art)
		if err != nil {
			return 0, 0, err
		}
		if cache != nil {
			cache.idx.PutString(art.SHA256, uint32(len(cache.sizes)))
			cache.sizes = append(cache.sizes, int64(len(data)))
			uniqueNewBytes += int64(len(data))
		}
		backupBytes += art.SizeBytes
		if handler != nil {
			if err := handler(art, data); err != nil {
				return 0, 0, err
			}
		}
	}
	return backupBytes, uniqueNewBytes, nil
}

type loadedManifest struct {
	key      string
	manifest *BaseBackupManifest
}

func sortManifests(manifests []loadedManifest) {
	slices.SortFunc(manifests, func(a, b loadedManifest) int {
		if a.manifest.BaseLSN != b.manifest.BaseLSN {
			return cmp.Compare(a.manifest.BaseLSN, b.manifest.BaseLSN)
		}
		if a.manifest.TimestampUnixNano != b.manifest.TimestampUnixNano {
			return cmp.Compare(a.manifest.TimestampUnixNano, b.manifest.TimestampUnixNano)
		}
		return cmp.Compare(a.manifest.BackupID, b.manifest.BackupID)
	})
}

func loadAllManifests(ctx context.Context, store ObjectStore) ([]loadedManifest, error) {
	objs, err := store.List(ctx, prefixBackups)
	if err != nil {
		return nil, fmt.Errorf("pitr: list base backup manifests: %w", err)
	}
	manifests := make([]loadedManifest, 0, len(objs))
	for _, obj := range objs {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		raw, err := store.Get(ctx, obj.Key)
		if err != nil {
			return nil, fmt.Errorf("pitr: read base backup manifest %q: %w", obj.Key, err)
		}
		m, err := UnmarshalBaseBackupManifest(raw)
		if err != nil {
			return nil, fmt.Errorf("pitr: decode base backup manifest %q: %w", obj.Key, err)
		}
		manifests = append(manifests, loadedManifest{key: obj.Key, manifest: m})
	}
	sortManifests(manifests)
	return manifests, nil
}

func selectBaseBackup(manifests []loadedManifest, target RecoveryTarget) *loadedManifest {
	var best *loadedManifest
	for i := range manifests {
		m := &manifests[i]
		switch target.Kind {
		case TargetKindLatest:
			best = m
		case TargetKindLSN:
			if m.manifest.BaseLSN <= target.LSN {
				best = m
			}
		case TargetKindTime:
			if m.manifest.TimestampUnixNano <= target.TimestampUnixNano {
				best = m
			}
		}
	}
	return best
}
