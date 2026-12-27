package replicatedstate

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"io"
	"math"
	"unicode/utf8"

	"github.com/thesyncim/vibedb/internal/replication"
)

func validSnapshotRelation(relation *SnapshotArtifactRelation, ordinal int) bool {
	return relation.Relation == replication.RelationID(ordinal+1) &&
		(relation.Kind == RelationJSON || relation.Kind == RelationGlobalIndex) &&
		len(relation.Table) != 0 && len(relation.Table) <= replication.MaxIdentityBytes &&
		utf8.Valid(relation.Table) && bytes.IndexByte(relation.Table, 0) < 0
}

func duplicateSnapshotTable(previous []SnapshotArtifactRelation, name []byte) bool {
	for i := range previous {
		if bytes.Equal(previous[i].Table, name) {
			return true
		}
	}
	return false
}

func readSnapshotArtifactHeader(
	r io.Reader,
	hashScratch *snapshotSHA256Scratch,
) (SnapshotArtifactManifest, []byte, uint64, uint32, error) {
	if hashScratch == nil {
		hashScratch = snapshotSHA256Pool.Get().(*snapshotSHA256Scratch)
		defer snapshotSHA256Pool.Put(hashScratch)
	}
	fixed := hashScratch.headerBuf[:snapshotArtifactHeaderFixedBytes]
	if err := readSnapshotArtifactBytes(r, fixed, "header"); err != nil {
		return SnapshotArtifactManifest{}, nil, 0, 0, err
	}
	if !bytes.Equal(fixed[0:8], snapshotArtifactHeaderMagic[:]) ||
		binary.LittleEndian.Uint16(fixed[8:10]) != snapshotArtifactFormat ||
		binary.LittleEndian.Uint16(fixed[10:12]) != snapshotArtifactHeaderFixedBytes {
		return SnapshotArtifactManifest{}, nil, 0, 0, fmt.Errorf("%w: header", ErrSnapshotArtifact)
	}
	flags := binary.LittleEndian.Uint16(fixed[22:24])
	bundle := flags == 1
	relationCount := uint64(binary.LittleEndian.Uint16(fixed[32:34]))
	descriptorBytes := uint64(binary.LittleEndian.Uint32(fixed[36:40]))
	if flags > 1 || !allZero(fixed[34:36]) || !allZero(fixed[40:64]) ||
		bundle != (relationCount != 0) || !bundle && descriptorBytes != 0 ||
		bundle && (relationCount < 2 || relationCount > replication.MaxRelationsPerBundle ||
			descriptorBytes < sha256.Size+relationCount*(snapshotArtifactRelationFixedBytes+1) ||
			descriptorBytes > sha256.Size+relationCount*(snapshotArtifactRelationFixedBytes+replication.MaxIdentityBytes)) {
		return SnapshotArtifactManifest{}, nil, 0, 0, fmt.Errorf("%w: relation header", ErrSnapshotArtifact)
	}
	total := uint64(binary.LittleEndian.Uint32(fixed[12:16]))
	stateBytes := uint64(binary.LittleEndian.Uint32(fixed[16:20]))
	nameBytes := uint64(binary.LittleEndian.Uint16(fixed[20:22]))
	target := uint64(binary.LittleEndian.Uint32(fixed[24:28]))
	chunkLimit := binary.LittleEndian.Uint32(fixed[28:32])
	if total != snapshotArtifactHeaderFixedBytes+stateBytes+nameBytes+descriptorBytes+sha256.Size ||
		total > maxSnapshotArtifactHeaderBytes || stateBytes == 0 ||
		stateBytes > MaxStateEnvelopeBytes || nameBytes == 0 ||
		nameBytes > replication.MaxTableBytes ||
		target < MinSnapshotArtifactChunkBytes || target > uint64(chunkLimit) ||
		!validSnapshotArtifactChunkLimit(chunkLimit) {
		return SnapshotArtifactManifest{}, nil, 0, 0, fmt.Errorf("%w: header bounds", ErrSnapshotArtifactBound)
	}
	header := hashScratch.headerBuf[:]
	pooledHeader := total <= uint64(len(header))
	if pooledHeader {
		header = header[:int(total)]
	} else {
		header = make([]byte, int(total))
		copy(header, fixed)
	}
	if err := readSnapshotArtifactBytes(r, header[len(fixed):], "header body"); err != nil {
		return SnapshotArtifactManifest{}, nil, 0, 0, err
	}
	wantDigest := hashScratch.digest(snapshotArtifactHeaderDomain, header[:len(header)-sha256.Size])
	var storedDigest [sha256.Size]byte
	copy(storedDigest[:], header[len(header)-sha256.Size:])
	if storedDigest != wantDigest {
		return SnapshotArtifactManifest{}, nil, 0, 0, fmt.Errorf("%w: header digest", ErrSnapshotArtifact)
	}
	stateEnd := snapshotArtifactHeaderFixedBytes + int(stateBytes)
	stateEnvelope := header[snapshotArtifactHeaderFixedBytes:stateEnd]
	if pooledHeader {
		stateEnvelope = bytes.Clone(stateEnvelope)
	}
	state, err := OpenState(stateEnvelope)
	if err != nil {
		return SnapshotArtifactManifest{}, nil, 0, 0, fmt.Errorf("%w: header state: %v", ErrSnapshotArtifact, err)
	}
	name := bytes.Clone(header[stateEnd : stateEnd+int(nameBytes)])
	if !utf8.Valid(name) || bytes.IndexByte(name, 0) >= 0 ||
		bytes.Equal(name, []byte(systemTableName)) {
		return SnapshotArtifactManifest{}, nil, 0, 0, fmt.Errorf("%w: user collection", ErrSnapshotArtifact)
	}
	manifest := SnapshotArtifactManifest{
		State: state, UserTable: name, TargetChunkBytes: uint32(target),
		HeaderDigest: storedDigest, LastChunkDigest: storedDigest,
		Bundle: bundle,
	}
	if bundle {
		cursor := stateEnd + int(nameBytes)
		descriptorEnd := cursor + int(descriptorBytes)
		copy(manifest.RelationManifestDigest[:], header[cursor:cursor+sha256.Size])
		cursor += sha256.Size
		if manifest.RelationManifestDigest == ([sha256.Size]byte{}) {
			return SnapshotArtifactManifest{}, nil, 0, 0, fmt.Errorf("%w: relation manifest", ErrSnapshotArtifact)
		}
		manifest.Relations = make([]SnapshotArtifactRelation, int(relationCount))
		for i := range manifest.Relations {
			if cursor > descriptorEnd-snapshotArtifactRelationFixedBytes {
				return SnapshotArtifactManifest{}, nil, 0, 0, fmt.Errorf("%w: relation descriptor", ErrSnapshotArtifact)
			}
			fixedRelation := header[cursor : cursor+snapshotArtifactRelationFixedBytes]
			nameBytes := int(binary.LittleEndian.Uint16(fixedRelation[4:6]))
			if fixedRelation[3] != 0 || binary.LittleEndian.Uint16(fixedRelation[6:8]) != 0 ||
				nameBytes == 0 || nameBytes > replication.MaxIdentityBytes ||
				cursor+snapshotArtifactRelationFixedBytes > descriptorEnd-nameBytes {
				return SnapshotArtifactManifest{}, nil, 0, 0, fmt.Errorf("%w: relation descriptor bounds", ErrSnapshotArtifact)
			}
			relation := &manifest.Relations[i]
			relation.Relation = replication.RelationID(binary.LittleEndian.Uint16(fixedRelation[0:2]))
			relation.Kind = RelationKind(fixedRelation[2])
			cursor += snapshotArtifactRelationFixedBytes
			relation.Table = bytes.Clone(header[cursor : cursor+nameBytes])
			cursor += nameBytes
			if !validSnapshotRelation(relation, i) ||
				bytes.Equal(relation.Table, []byte(systemTableName)) {
				return SnapshotArtifactManifest{}, nil, 0, 0, fmt.Errorf("%w: relation identity", ErrSnapshotArtifact)
			}
			if duplicateSnapshotTable(manifest.Relations[:i], relation.Table) {
				return SnapshotArtifactManifest{}, nil, 0, 0, fmt.Errorf("%w: duplicate relation", ErrSnapshotArtifact)
			}
		}
		if cursor != descriptorEnd || !bytes.Equal(name, manifest.Relations[0].Table) {
			return SnapshotArtifactManifest{}, nil, 0, 0, fmt.Errorf("%w: relation geometry", ErrSnapshotArtifact)
		}
	}
	return manifest, stateEnvelope, total, chunkLimit, nil
}

func appendSnapshotArtifactHeaderWithLimit(
	dst []byte,
	stateEnvelope []byte, userName string, target int, manifestDigest [sha256.Size]byte,
	relations []SnapshotArtifactRelation, bundle bool, chunkLimit uint32,
	hashScratch *snapshotSHA256Scratch,
) ([]byte, [sha256.Size]byte, error) {
	if !validSnapshotArtifactChunkLimit(chunkLimit) || target < MinSnapshotArtifactChunkBytes || uint64(target) > uint64(chunkLimit) {
		return nil, [sha256.Size]byte{}, fmt.Errorf("%w: header chunk limit", ErrSnapshotArtifactBound)
	}
	if len(stateEnvelope) == 0 || len(stateEnvelope) > MaxStateEnvelopeBytes ||
		len(userName) == 0 || len(userName) > replication.MaxTableBytes {
		return nil, [sha256.Size]byte{}, fmt.Errorf("%w: header fields", ErrSnapshotArtifactBound)
	}
	descriptorBytes := 0
	if bundle {
		if len(relations) < 2 || len(relations) > replication.MaxRelationsPerBundle ||
			manifestDigest == ([sha256.Size]byte{}) {
			return nil, [sha256.Size]byte{}, fmt.Errorf("%w: relation header", ErrSnapshotArtifactBound)
		}
		descriptorBytes = sha256.Size
		for i := range relations {
			relation := &relations[i]
			if !validSnapshotRelation(relation, i) ||
				bytes.Equal(relation.Table, []byte(systemTableName)) ||
				relation.Rows != 0 || relation.ImageDigest != ([sha256.Size]byte{}) {
				return nil, [sha256.Size]byte{}, fmt.Errorf("%w: relation header %d", ErrSnapshotArtifact, i+1)
			}
			if duplicateSnapshotTable(relations[:i], relation.Table) {
				return nil, [sha256.Size]byte{}, fmt.Errorf("%w: duplicate relation header", ErrSnapshotArtifact)
			}
			descriptorBytes += snapshotArtifactRelationFixedBytes + len(relation.Table)
		}
		if !bytes.Equal(relations[0].Table, []byte(userName)) {
			return nil, [sha256.Size]byte{}, fmt.Errorf("%w: primary relation", ErrSnapshotArtifact)
		}
	} else if len(relations) != 0 || manifestDigest != ([sha256.Size]byte{}) {
		return nil, [sha256.Size]byte{}, fmt.Errorf("%w: singleton relation header", ErrSnapshotArtifact)
	}
	total := snapshotArtifactHeaderFixedBytes + len(stateEnvelope) + len(userName) +
		descriptorBytes + snapshotArtifactChecksumBytes
	if total > maxSnapshotArtifactHeaderBytes || uint64(total) > math.MaxUint32 {
		return nil, [sha256.Size]byte{}, fmt.Errorf("%w: header bytes", ErrSnapshotArtifactBound)
	}
	if cap(dst) < total {
		dst = make([]byte, total)
	} else {
		dst = dst[:total]
		clear(dst[:snapshotArtifactHeaderFixedBytes])
	}
	header := dst
	copy(header[0:8], snapshotArtifactHeaderMagic[:])
	binary.LittleEndian.PutUint16(header[8:10], snapshotArtifactFormat)
	binary.LittleEndian.PutUint16(header[10:12], snapshotArtifactHeaderFixedBytes)
	binary.LittleEndian.PutUint32(header[12:16], uint32(total))
	binary.LittleEndian.PutUint32(header[16:20], uint32(len(stateEnvelope)))
	binary.LittleEndian.PutUint16(header[20:22], uint16(len(userName)))
	if bundle {
		binary.LittleEndian.PutUint16(header[22:24], 1)
		binary.LittleEndian.PutUint16(header[32:34], uint16(len(relations)))
		binary.LittleEndian.PutUint32(header[36:40], uint32(descriptorBytes))
	}
	binary.LittleEndian.PutUint32(header[24:28], uint32(target))
	binary.LittleEndian.PutUint32(header[28:32], chunkLimit)
	cursor := snapshotArtifactHeaderFixedBytes
	cursor += copy(header[cursor:], stateEnvelope)
	cursor += copy(header[cursor:], userName)
	if bundle {
		cursor += copy(header[cursor:], manifestDigest[:])
		for i := range relations {
			relation := &relations[i]
			clear(header[cursor : cursor+snapshotArtifactRelationFixedBytes])
			binary.LittleEndian.PutUint16(header[cursor:cursor+2], uint16(relation.Relation))
			header[cursor+2] = byte(relation.Kind)
			binary.LittleEndian.PutUint16(header[cursor+4:cursor+6], uint16(len(relation.Table)))
			cursor += snapshotArtifactRelationFixedBytes
			cursor += copy(header[cursor:], relation.Table)
		}
	}
	if cursor != len(header)-sha256.Size {
		return nil, [sha256.Size]byte{}, fmt.Errorf("%w: header geometry", ErrSnapshotArtifact)
	}
	digest := hashScratch.digest(snapshotArtifactHeaderDomain, header[:len(header)-sha256.Size])
	copy(header[len(header)-sha256.Size:], digest[:])
	return header, digest, nil
}

// The header authenticates the chunk ceiling and the static relation
// descriptors. Row counts and image digests arrive in later certificates.
func matchSnapshotArtifactHeader(
	stateEnvelope []byte, manifest *SnapshotArtifactManifest, scratch *snapshotSHA256Scratch,
) (limit uint32, size uint64, ok bool) {
	var local [4]SnapshotArtifactRelation
	var identities []SnapshotArtifactRelation
	if n := len(manifest.Relations); n <= len(local) {
		identities = local[:n]
	} else {
		identities = make([]SnapshotArtifactRelation, n)
	}
	for i, relation := range manifest.Relations {
		identities[i] = SnapshotArtifactRelation{Relation: relation.Relation, Kind: relation.Kind, Table: relation.Table}
	}
	buf := scratch.headerBuf[:0]
	for _, ceiling := range [2]uint32{legacySnapshotArtifactChunkBytes, MaxSnapshotArtifactChunkBytes} {
		header, digest, err := appendSnapshotArtifactHeaderWithLimit(
			buf, stateEnvelope, string(manifest.UserTable), int(manifest.TargetChunkBytes),
			manifest.RelationManifestDigest, identities, manifest.Bundle, ceiling, scratch,
		)
		if err == nil {
			if digest == manifest.HeaderDigest {
				return ceiling, uint64(len(header)), true
			}
			buf = header[:0]
		}
	}
	return 0, 0, false
}

// A streamed base and an installation candidate must agree on every byte
// counted by the header, relation certificates and footer.
func validSnapshotArtifactStream(stateEnvelope []byte, m *SnapshotArtifactManifest) bool {
	scratch := snapshotSHA256Pool.Get().(*snapshotSHA256Scratch)
	defer snapshotSHA256Pool.Put(scratch)
	_, headerBytes, ok := matchSnapshotArtifactHeader(stateEnvelope, m, scratch)
	if !ok {
		return false
	}
	total, ok := snapshotArtifactEncodedBytes(headerBytes, m.Chunks, m.PayloadBytes, uint64(len(m.Relations)), true)
	if !ok || total != m.EncodedBytes {
		return false
	}
	_, digest := makeSnapshotArtifactFooter(m, scratch)
	return digest == m.Digest
}
