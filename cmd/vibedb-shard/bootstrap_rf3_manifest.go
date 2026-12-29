package main

import (
	"bytes"
	"encoding/hex"
	"errors"

	"github.com/thesyncim/vibedb/internal/raftstore"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibejson"
)

var errInvalidBootstrapRF3Manifest = errors.New("vibedb-shard: invalid RF3 bootstrap manifest")

const maxBootstrapRF3ManifestGroups = maxRF3ManifestGroups

type bootstrapRF3Manifest struct {
	MemberManifest        string
	ControlListener       string
	SourceNode            rafttransport.NodeID
	SourceSnapshotAddress string
	RepositoryPath        string
	CursorPath            string
	JournalPath           string
	StaticBootstrapPath   string
	WALWrappedKey         []byte
	MaxArtifactBytes      uint64
	Groups                []bootstrapRF3ManifestGroup
}

type bootstrapRF3ManifestGroup struct {
	MemberManifest        string
	SourceNode            rafttransport.NodeID
	SourceSnapshotAddress string
	RepositoryPath        string
	CursorPath            string
	JournalPath           string
	StaticBootstrapPath   string
	WALWrappedKey         []byte
	MaxArtifactBytes      uint64
}

func (manifest bootstrapRF3Manifest) groupBundles() []bootstrapRF3ManifestGroup {
	if len(manifest.Groups) != 0 {
		return manifest.Groups
	}
	return []bootstrapRF3ManifestGroup{{
		MemberManifest: manifest.MemberManifest, SourceNode: manifest.SourceNode,
		SourceSnapshotAddress: manifest.SourceSnapshotAddress,
		RepositoryPath:        manifest.RepositoryPath, CursorPath: manifest.CursorPath,
		JournalPath: manifest.JournalPath, StaticBootstrapPath: manifest.StaticBootstrapPath,
		MaxArtifactBytes: manifest.MaxArtifactBytes, WALWrappedKey: manifest.WALWrappedKey,
	}}
}

func (manifest bootstrapRF3Manifest) withGroup(group bootstrapRF3ManifestGroup) bootstrapRF3Manifest {
	return bootstrapRF3Manifest{
		MemberManifest: group.MemberManifest, ControlListener: manifest.ControlListener,
		SourceNode: group.SourceNode, SourceSnapshotAddress: group.SourceSnapshotAddress,
		RepositoryPath: group.RepositoryPath, CursorPath: group.CursorPath,
		JournalPath: group.JournalPath, StaticBootstrapPath: group.StaticBootstrapPath,
		MaxArtifactBytes: group.MaxArtifactBytes, WALWrappedKey: group.WALWrappedKey,
	}
}

func loadBootstrapRF3Manifest(path string) (bootstrapRF3Manifest, error) {
	raw, err := readRF3ManifestFile(path)
	if err != nil {
		return bootstrapRF3Manifest{}, errors.Join(errInvalidBootstrapRF3Manifest, err)
	}
	return parseBootstrapRF3Manifest(raw)
}

func parseBootstrapRF3Manifest(raw []byte) (bootstrapRF3Manifest, error) {
	if len(raw) == 0 || len(raw) > maxRF3ManifestBytes {
		return bootstrapRF3Manifest{}, errInvalidBootstrapRF3Manifest
	}
	document, err := vibejson.ParseOptions(raw, vibejson.Options{ZeroCopy: true, MaxDepth: 3})
	if err != nil {
		return bootstrapRF3Manifest{}, errors.Join(errInvalidBootstrapRF3Manifest, err)
	}
	fields, ok := document.Node().ObjectIter()
	if !ok {
		return bootstrapRF3Manifest{}, errInvalidBootstrapRF3Manifest
	}
	key, node, present := fields.Next()
	if !present {
		return bootstrapRF3Manifest{}, errInvalidBootstrapRF3Manifest
	}
	var manifest bootstrapRF3Manifest
	if bytes.Equal(key.Raw().Bytes(), []byte(`"control_listener"`)) {
		if manifest.ControlListener, err = rf3ManifestString(node, maxRF3ManifestStringBytes); err != nil {
			return bootstrapRF3Manifest{}, errors.Join(errInvalidBootstrapRF3Manifest, err)
		}
		key, node, present = fields.Next()
		if !present || !bytes.Equal(key.Raw().Bytes(), []byte(`"groups"`)) {
			return bootstrapRF3Manifest{}, errInvalidBootstrapRF3Manifest
		}
		if manifest.Groups, err = parseBootstrapRF3ManifestGroups(node); err != nil {
			return bootstrapRF3Manifest{}, errors.Join(errInvalidBootstrapRF3Manifest, err)
		}
	} else {
		if !bytes.Equal(key.Raw().Bytes(), []byte(`"member_manifest"`)) {
			return bootstrapRF3Manifest{}, errInvalidBootstrapRF3Manifest
		}
		var group bootstrapRF3ManifestGroup
		if group.MemberManifest, err = rf3ManifestString(node, maxRF3ManifestStringBytes); err != nil {
			return bootstrapRF3Manifest{}, errors.Join(errInvalidBootstrapRF3Manifest, err)
		}
		key, node, present = fields.Next()
		if !present || !bytes.Equal(key.Raw().Bytes(), []byte(`"control_listener"`)) {
			return bootstrapRF3Manifest{}, errInvalidBootstrapRF3Manifest
		}
		if manifest.ControlListener, err = rf3ManifestString(node, maxRF3ManifestStringBytes); err != nil {
			return bootstrapRF3Manifest{}, errors.Join(errInvalidBootstrapRF3Manifest, err)
		}
		if group, err = parseBootstrapRF3ManifestGroupFields(&fields, group); err != nil {
			return bootstrapRF3Manifest{}, errors.Join(errInvalidBootstrapRF3Manifest, err)
		}
		manifest = manifest.withGroup(group)
	}
	if _, _, extra := fields.Next(); extra {
		return bootstrapRF3Manifest{}, errInvalidBootstrapRF3Manifest
	}
	return manifest, nil
}

func parseBootstrapRF3ManifestGroups(node vibejson.Node) ([]bootstrapRF3ManifestGroup, error) {
	count, ok := node.ArrayLen()
	if !ok || count < 1 || count > maxBootstrapRF3ManifestGroups {
		return nil, errInvalidBootstrapRF3Manifest
	}
	groups := make([]bootstrapRF3ManifestGroup, 0, count)
	values, _ := node.ArrayIter()
	for index := 0; index < count; index++ {
		node, present := values.Next()
		if !present {
			return nil, errInvalidBootstrapRF3Manifest
		}
		fields, ok := node.ObjectIter()
		if !ok {
			return nil, errInvalidBootstrapRF3Manifest
		}
		key, value, present := fields.Next()
		if !present || !bytes.Equal(key.Raw().Bytes(), []byte(`"member_manifest"`)) {
			return nil, errInvalidBootstrapRF3Manifest
		}
		memberManifest, err := rf3ManifestString(value, maxRF3ManifestStringBytes)
		if err != nil {
			return nil, err
		}
		group, err := parseBootstrapRF3ManifestGroupFields(&fields, bootstrapRF3ManifestGroup{
			MemberManifest: memberManifest,
		})
		if err != nil {
			return nil, err
		}
		groups = append(groups, group)
	}
	if _, extra := values.Next(); extra {
		return nil, errInvalidBootstrapRF3Manifest
	}
	return groups, nil
}

func parseBootstrapRF3ManifestGroupFields(fields *vibejson.ObjectIter, group bootstrapRF3ManifestGroup) (bootstrapRF3ManifestGroup, error) {
	o := newRF3Obj(fields)
	group.SourceNode = o.nodeID(`"source_node"`)
	group.SourceSnapshotAddress = o.str(`"source_snapshot_address"`, maxRF3ManifestStringBytes)
	group.RepositoryPath = o.str(`"repository_path"`, maxRF3ManifestStringBytes)
	group.CursorPath = o.str(`"cursor_path"`, maxRF3ManifestStringBytes)
	group.JournalPath = o.str(`"journal_path"`, maxRF3ManifestStringBytes)
	group.StaticBootstrapPath = o.str(`"static_bootstrap_path"`, maxRF3ManifestStringBytes)
	wrapped := o.str(`"wal_wrapped_key"`, 2*raftstore.MaxWrappedKeyBytes)
	group.MaxArtifactBytes = o.posU64(`"max_artifact_bytes"`)
	if err := o.end(); err != nil {
		return bootstrapRF3ManifestGroup{}, err
	}
	decoded, err := hex.DecodeString(wrapped)
	if err != nil || len(decoded) == 0 || hex.EncodeToString(decoded) != wrapped {
		return bootstrapRF3ManifestGroup{}, errInvalidBootstrapRF3Manifest
	}
	group.WALWrappedKey = decoded
	return group, nil
}
