package pitr

import (
	"cmp"
	"context"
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
	idx := manifestIndex{manifests: manifests}
	if len(manifests) > 0 {
		idx.byID.Reserve(len(manifests))
		for i, m := range manifests {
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
	cur := m
	for {
		if !visited.AddString(cur.BackupID) {
			return nil, fmt.Errorf("%w: cycle in incremental backup chain at %q", ErrInvalidChain, cur.BackupID)
		}
		if cur.ChainDepth == 0 {
			return cur, nil
		}
		parent, ok := idx.get(cur.ParentBackupID)
		if !ok {
			return nil, fmt.Errorf("%w: backup %q references missing parent %q", ErrInvalidChain, cur.BackupID, cur.ParentBackupID)
		}
		if cur.ChainDepth != parent.ChainDepth+1 {
			return nil, fmt.Errorf("%w: backup %q chain depth %d != parent %q depth+1 (%d)",
				ErrInvalidChain, cur.BackupID, cur.ChainDepth, parent.BackupID, parent.ChainDepth+1)
		}
		if cur.BaseLSN < parent.BaseLSN {
			return nil, fmt.Errorf("%w: backup %q base LSN %d precedes parent %q base LSN %d",
				ErrInvalidChain, cur.BackupID, cur.BaseLSN, parent.BackupID, parent.BaseLSN)
		}
		if parent.ChainDepth > 0 && cur.BaseBackupID != parent.BaseBackupID {
			return nil, fmt.Errorf("%w: backup %q base_backup_id %q != parent %q base_backup_id %q",
				ErrInvalidChain, cur.BackupID, cur.BaseBackupID, parent.BackupID, parent.BaseBackupID)
		}
		if parent.ChainDepth == 0 && cur.BaseBackupID != parent.BackupID {
			return nil, fmt.Errorf("%w: backup %q base_backup_id %q != root %q",
				ErrInvalidChain, cur.BackupID, cur.BaseBackupID, parent.BackupID)
		}
		cur = parent
	}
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
