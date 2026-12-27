package rangesplit

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"hash"
	"io"
	"math"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/replication"
)

// ChildArtifactCheckpoint identifies one fully verified chunk. A durable
// receiver should commit the rows and this checkpoint atomically in Rows.
type ChildArtifactCheckpoint struct {
	Child        uint8
	Relation     replication.RelationID
	Sequence     uint64
	Rows         uint64
	PayloadBytes uint64
	EndOffset    uint64
	Digest       [sha256.Size]byte
}

// ChildArtifactRows is one completely checksum-, framing-, ordering-, and
// placement-verified chunk. Its payload is borrowed only for the callback.
type ChildArtifactRows struct {
	payload []byte
	rows    uint64
}

// Len returns the exact row count.
func (r ChildArtifactRows) Len() uint64 { return r.rows }

// Iterator returns a zero-allocation iterator over the already verified rows.
func (r ChildArtifactRows) Iterator() ChildArtifactRowIterator {
	return ChildArtifactRowIterator{payload: r.payload, remaining: r.rows}
}

// ChildArtifactRowIterator walks borrowed key/value frames.
type ChildArtifactRowIterator struct {
	payload   []byte
	cursor    int
	remaining uint64
}

// Next returns one borrowed row, or ok=false after the declared count.
func (i *ChildArtifactRowIterator) Next() (key, value []byte, ok bool) {
	if i == nil || i.remaining == 0 {
		return nil, nil, false
	}
	keyBytes := int(binary.LittleEndian.Uint32(i.payload[i.cursor : i.cursor+4]))
	valueBytes := int(binary.LittleEndian.Uint32(i.payload[i.cursor+4 : i.cursor+8]))
	i.cursor += childArtifactRowHeaderBytes
	keyEnd := i.cursor + keyBytes
	valueEnd := keyEnd + valueBytes
	key, value = i.payload[i.cursor:keyEnd], i.payload[keyEnd:valueEnd]
	i.cursor = valueEnd
	i.remaining--
	return key, value, true
}

// ChildArtifactCallbacks receives only complete semantic chunks. Rows must
// return after row effects and checkpoint are durably ordered together.
type ChildArtifactCallbacks struct {
	Rows func(ChildArtifactCheckpoint, ChildArtifactRows) error
}

// ChildArtifactVerifyWorkspace retains bounded transfer and vibejson parsing
// storage across artifacts. Buffers are caller-visible only to allow explicit
// capacity provisioning; their contents are overwritten.
type ChildArtifactVerifyWorkspace struct {
	HeaderBuffer   []byte
	PayloadBuffer  []byte
	document       distribution.DocumentPointWorkspace
	previousKey    [replication.MaxMutationKeyBytes]byte
	headerFixed    [childArtifactHeaderFixedBytes]byte
	recordMagic    [8]byte
	chunkHeader    [childArtifactChunkHeaderBytes]byte
	storedDigest   [sha256.Size]byte
	computedDigest [sha256.Size]byte
	footer         [childArtifactFooterBytes]byte
	trailing       [1]byte
	hasher         hash.Hash
}

// VerifyChildArtifact authenticates one complete artifact, proves strict key
// order, and recomputes every row's vibejson placement before exposing any
// chunk to the durable receiver. It never publishes topology.
func (p *Partitioner) VerifyChildArtifact(
	r io.Reader,
	child uint8,
	callbacks ChildArtifactCallbacks,
	workspace *ChildArtifactVerifyWorkspace,
) (ChildArtifactManifest, error) {
	if p == nil || p.RelationCount() == 0 || r == nil || int(child) >= int(p.childCount) || child == p.retained {
		return ChildArtifactManifest{}, ErrInvalidPartition
	}
	if workspace == nil {
		workspace = &ChildArtifactVerifyWorkspace{}
	}
	if workspace.hasher == nil {
		workspace.hasher = sha256.New()
	}
	cut, target, headerDigest, headerBytes, err := p.readChildArtifactHeader(r, child, workspace)
	if err != nil {
		return ChildArtifactManifest{}, err
	}
	manifest := ChildArtifactManifest{
		Present: true, Child: child, PlanDigest: p.digest,
		PlacementDigest: p.program.Digest(), Source: cut,
		TargetRoutingVersion: p.target, Descriptor: p.artifactDescriptor(child),
		TargetChunkBytes: uint32(target), EncodedBytes: uint64(headerBytes),
		HeaderDigest: headerDigest, LastChunkDigest: headerDigest,
	}
	workspace.previousKey = [replication.MaxMutationKeyBytes]byte{}
	previousKeyBytes := 0
	var previousRelation replication.RelationID
	for {
		magic := workspace.recordMagic[:]
		if err := readChildArtifactBytes(r, magic, "record magic"); err != nil {
			return ChildArtifactManifest{}, err
		}
		switch {
		case bytes.Equal(magic, childArtifactChunkMagic[:]):
			header := workspace.chunkHeader[:]
			copy(header[:8], magic)
			if err := readChildArtifactBytes(r, header[8:], "chunk header"); err != nil {
				return ChildArtifactManifest{}, err
			}
			chunkRelation, rows, payloadBytes, err := p.validateChildArtifactChunkHeader(
				header, child, previousRelation, manifest.Chunks, manifest.LastChunkDigest,
			)
			if err != nil {
				return ChildArtifactManifest{}, err
			}
			if cap(workspace.PayloadBuffer) < payloadBytes {
				workspace.PayloadBuffer = make([]byte, payloadBytes)
			} else {
				workspace.PayloadBuffer = workspace.PayloadBuffer[:payloadBytes]
			}
			payload := workspace.PayloadBuffer
			if err := readChildArtifactBytes(r, payload, "chunk payload"); err != nil {
				return ChildArtifactManifest{}, err
			}
			if err := readChildArtifactBytes(r, workspace.storedDigest[:], "chunk digest"); err != nil {
				return ChildArtifactManifest{}, err
			}
			storedDigest := workspace.storedDigest
			childArtifactDigestPartsInto(
				workspace.hasher, &workspace.computedDigest,
				childArtifactChunkDomain, header, payload,
			)
			if storedDigest != workspace.computedDigest {
				return ChildArtifactManifest{}, fmt.Errorf("%w: chunk digest", ErrChildArtifact)
			}
			candidateKey := workspace.previousKey
			candidateKeyBytes := previousKeyBytes
			if chunkRelation != previousRelation {
				candidateKeyBytes = 0
			}
			rowBytes, err := p.validateChildArtifactRows(
				child, chunkRelation, rows, payload, candidateKey[:], &candidateKeyBytes, &workspace.document,
			)
			if err != nil {
				return ChildArtifactManifest{}, err
			}
			chunkBytes := uint64(childArtifactChunkHeaderBytes + payloadBytes + sha256.Size)
			if manifest.EncodedBytes > math.MaxUint64-chunkBytes ||
				manifest.PayloadBytes > math.MaxUint64-uint64(payloadBytes) ||
				manifest.RowBytes > math.MaxUint64-rowBytes ||
				manifest.Rows > math.MaxUint64-rows {
				return ChildArtifactManifest{}, fmt.Errorf("%w: counters", ErrChildArtifactBound)
			}
			checkpoint := ChildArtifactCheckpoint{
				Child: child, Relation: chunkRelation, Sequence: manifest.Chunks, Rows: rows,
				PayloadBytes: uint64(payloadBytes),
				EndOffset:    manifest.EncodedBytes + chunkBytes, Digest: storedDigest,
			}
			if callbacks.Rows != nil {
				if err := callbacks.Rows(checkpoint, ChildArtifactRows{payload: payload, rows: rows}); err != nil {
					return ChildArtifactManifest{}, err
				}
			}
			workspace.previousKey = candidateKey
			previousKeyBytes = candidateKeyBytes
			previousRelation = chunkRelation
			manifest.Chunks++
			manifest.Rows += rows
			manifest.RowBytes += rowBytes
			manifest.PayloadBytes += uint64(payloadBytes)
			manifest.EncodedBytes = checkpoint.EndOffset
			manifest.LastChunkDigest = storedDigest
		case bytes.Equal(magic, childArtifactFooterMagic[:]):
			footer := workspace.footer[:]
			copy(footer[:8], magic)
			if err := readChildArtifactBytes(r, footer[8:], "footer"); err != nil {
				return ChildArtifactManifest{}, err
			}
			digest, err := validateChildArtifactFooter(
				footer, manifest, workspace.hasher, &workspace.computedDigest,
			)
			if err != nil {
				return ChildArtifactManifest{}, err
			}
			manifest.EncodedBytes += childArtifactFooterBytes
			manifest.Digest = digest
			n, readErr := io.ReadFull(r, workspace.trailing[:])
			if n != 0 || readErr == nil {
				return ChildArtifactManifest{}, fmt.Errorf("%w: trailing bytes", ErrChildArtifact)
			}
			if readErr != io.EOF {
				return ChildArtifactManifest{}, readErr
			}
			return manifest, nil
		default:
			return ChildArtifactManifest{}, fmt.Errorf("%w: record magic", ErrChildArtifact)
		}
	}
}

func (p *Partitioner) readChildArtifactHeader(
	r io.Reader,
	child uint8,
	workspace *ChildArtifactVerifyWorkspace,
) (ChildArtifactSourceCut, int, [sha256.Size]byte, int, error) {
	fixed := workspace.headerFixed[:]
	if err := readChildArtifactBytes(r, fixed, "header"); err != nil {
		return ChildArtifactSourceCut{}, 0, [sha256.Size]byte{}, 0, err
	}
	total := int(binary.LittleEndian.Uint32(fixed[12:16]))
	if total < childArtifactHeaderFixedBytes+sha256.Size || total > MaxChildArtifactHeaderBytes {
		return ChildArtifactSourceCut{}, 0, [sha256.Size]byte{}, 0,
			fmt.Errorf("%w: header bytes", ErrChildArtifactBound)
	}
	if cap(workspace.HeaderBuffer) < total {
		workspace.HeaderBuffer = make([]byte, total)
	} else {
		workspace.HeaderBuffer = workspace.HeaderBuffer[:total]
	}
	header := workspace.HeaderBuffer
	copy(header, fixed)
	if err := readChildArtifactBytes(r, header[len(fixed):], "header body"); err != nil {
		return ChildArtifactSourceCut{}, 0, [sha256.Size]byte{}, 0, err
	}
	if !bytes.Equal(header[0:8], childArtifactHeaderMagic[:]) ||
		binary.LittleEndian.Uint16(header[8:10]) != childArtifactFormat ||
		binary.LittleEndian.Uint16(header[10:12]) != childArtifactHeaderFixedBytes ||
		header[24] != child || header[25] != p.childCount ||
		header[26] != p.source.BucketBits || header[27] != 0 ||
		binary.LittleEndian.Uint16(header[34:36]) != 0 || !allChildArtifactZero(header[36:40]) ||
		!allChildArtifactZero(header[105:112]) {
		return ChildArtifactSourceCut{}, 0, [sha256.Size]byte{}, 0,
			fmt.Errorf("%w: header", ErrChildArtifact)
	}
	target, err := normalizeChildArtifactTarget(int(binary.LittleEndian.Uint32(header[16:20])))
	if err != nil || binary.LittleEndian.Uint32(header[20:24]) != MaxChildArtifactChunkBytes {
		return ChildArtifactSourceCut{}, 0, [sha256.Size]byte{}, 0,
			fmt.Errorf("%w: header chunk bounds", ErrChildArtifactBound)
	}
	var storedDigest [sha256.Size]byte
	copy(storedDigest[:], header[total-sha256.Size:])
	childArtifactDigestPartsInto(
		workspace.hasher, &workspace.computedDigest,
		childArtifactHeaderDomain, header[:total-sha256.Size], nil,
	)
	if storedDigest != workspace.computedDigest {
		return ChildArtifactSourceCut{}, 0, [sha256.Size]byte{}, 0,
			fmt.Errorf("%w: header digest", ErrChildArtifact)
	}
	descriptor := p.children[child]
	var start, end distribution.KeyspacePoint
	copy(start[:], header[88:96])
	copy(end[:], header[96:104])
	endMax := header[104]
	var planDigest, placementDigest [sha256.Size]byte
	copy(planDigest[:], header[112:144])
	copy(placementDigest[:], header[144:176])
	if binary.LittleEndian.Uint64(header[64:72]) != uint64(descriptor.AllocationGeneration) ||
		binary.LittleEndian.Uint64(header[72:80]) != uint64(descriptor.OwnershipEpoch) ||
		binary.LittleEndian.Uint64(header[80:88]) != uint64(p.target) ||
		start != descriptor.Range.Start || end != descriptor.Range.End.Point ||
		endMax > 1 || (endMax == 1) != descriptor.Range.End.Max ||
		planDigest != p.digest || placementDigest != p.program.Digest() {
		return ChildArtifactSourceCut{}, 0, [sha256.Size]byte{}, 0,
			fmt.Errorf("%w: child identity", ErrChildArtifact)
	}
	shardBytes := int(binary.LittleEndian.Uint16(header[28:30]))
	collectionBytes := int(binary.LittleEndian.Uint16(header[30:32]))
	leaders := int(binary.LittleEndian.Uint16(header[32:34]))
	cursor := childArtifactHeaderFixedBytes
	if shardBytes != len(descriptor.Shard) || collectionBytes != len(p.collection) ||
		leaders != len(descriptor.Leaders) || cursor+shardBytes+collectionBytes > total-sha256.Size ||
		!bytes.Equal(header[cursor:cursor+shardBytes], []byte(descriptor.Shard)) {
		return ChildArtifactSourceCut{}, 0, [sha256.Size]byte{}, 0,
			fmt.Errorf("%w: descriptor identity", ErrChildArtifact)
	}
	cursor += shardBytes
	if !bytes.Equal(header[cursor:cursor+collectionBytes], []byte(p.collection)) {
		return ChildArtifactSourceCut{}, 0, [sha256.Size]byte{}, 0,
			fmt.Errorf("%w: collection identity", ErrChildArtifact)
	}
	cursor += collectionBytes
	for _, endpoint := range descriptor.Leaders {
		if cursor > total-sha256.Size-2 {
			return ChildArtifactSourceCut{}, 0, [sha256.Size]byte{}, 0, ErrChildArtifact
		}
		endpointBytes := int(binary.LittleEndian.Uint16(header[cursor : cursor+2]))
		cursor += 2
		if endpointBytes != len(endpoint) || cursor+endpointBytes > total-sha256.Size ||
			!bytes.Equal(header[cursor:cursor+endpointBytes], []byte(endpoint)) {
			return ChildArtifactSourceCut{}, 0, [sha256.Size]byte{}, 0,
				fmt.Errorf("%w: endpoint identity", ErrChildArtifact)
		}
		cursor += endpointBytes
	}
	if cursor != total-sha256.Size {
		return ChildArtifactSourceCut{}, 0, [sha256.Size]byte{}, 0,
			fmt.Errorf("%w: trailing header identity", ErrChildArtifact)
	}
	cut := ChildArtifactSourceCut{
		Applied:         binary.LittleEndian.Uint64(header[40:48]),
		Term:            binary.LittleEndian.Uint64(header[48:56]),
		RouteGeneration: binary.LittleEndian.Uint64(header[56:64]),
	}
	copy(cut.DataChainDigest[:], header[176:208])
	copy(cut.BaseDigest[:], header[208:240])
	copy(cut.EntryDigest[:], header[240:272])
	if cut.Applied == 0 || cut.Term == 0 || cut.RouteGeneration == 0 ||
		cut.DataChainDigest == ([sha256.Size]byte{}) || cut.BaseDigest == ([sha256.Size]byte{}) ||
		cut.EntryDigest == ([sha256.Size]byte{}) {
		return ChildArtifactSourceCut{}, 0, [sha256.Size]byte{}, 0,
			fmt.Errorf("%w: source cut", ErrChildArtifact)
	}
	return cut, target, storedDigest, total, nil
}

func (p *Partitioner) validateChildArtifactChunkHeader(
	header []byte,
	child uint8,
	previousRelation replication.RelationID,
	expectedSequence uint64,
	previousDigest [sha256.Size]byte,
) (replication.RelationID, uint64, int, error) {
	if len(header) != childArtifactChunkHeaderBytes ||
		!bytes.Equal(header[0:8], childArtifactChunkMagic[:]) ||
		binary.LittleEndian.Uint16(header[8:10]) != childArtifactFormat ||
		binary.LittleEndian.Uint16(header[10:12]) != childArtifactChunkHeaderBytes ||
		header[24] != child || header[25] != 0 ||
		!allChildArtifactZero(header[36:48]) || !allChildArtifactZero(header[80:96]) {
		return 0, 0, 0, fmt.Errorf("%w: chunk header", ErrChildArtifact)
	}
	rawRelation := replication.RelationID(binary.LittleEndian.Uint16(header[26:28]))
	var chunkRelation replication.RelationID
	if p.RelationCount() > 1 {
		if rawRelation == 0 || int(rawRelation) > p.RelationCount() || rawRelation < previousRelation {
			return 0, 0, 0, fmt.Errorf("%w: chunk relation", ErrChildArtifact)
		}
		chunkRelation = rawRelation
	} else {
		if rawRelation != 0 {
			return 0, 0, 0, fmt.Errorf("%w: chunk header", ErrChildArtifact)
		}
		chunkRelation = 1
	}
	sequence := binary.LittleEndian.Uint64(header[16:24])
	rows := uint64(binary.LittleEndian.Uint32(header[28:32]))
	payloadBytes := uint64(binary.LittleEndian.Uint32(header[32:36]))
	total := uint64(binary.LittleEndian.Uint32(header[12:16]))
	var storedPrevious [sha256.Size]byte
	copy(storedPrevious[:], header[48:80])
	if sequence != expectedSequence || rows == 0 || payloadBytes == 0 ||
		payloadBytes > MaxChildArtifactChunkBytes ||
		total != childArtifactChunkHeaderBytes+payloadBytes+sha256.Size ||
		storedPrevious != previousDigest {
		return 0, 0, 0, fmt.Errorf("%w: chunk sequence or bounds", ErrChildArtifact)
	}
	return chunkRelation, rows, int(payloadBytes), nil
}

func (p *Partitioner) validateChildArtifactRows(
	child uint8,
	relation replication.RelationID,
	rows uint64,
	payload []byte,
	previousKey []byte,
	previousKeyBytes *int,
	document *distribution.DocumentPointWorkspace,
) (uint64, error) {
	cursor := 0
	rowBytes := uint64(0)
	for row := uint64(0); row < rows; row++ {
		if cursor > len(payload)-childArtifactRowHeaderBytes {
			return 0, fmt.Errorf("%w: truncated row header", ErrChildArtifact)
		}
		keyBytes := uint64(binary.LittleEndian.Uint32(payload[cursor : cursor+4]))
		valueBytes := uint64(binary.LittleEndian.Uint32(payload[cursor+4 : cursor+8]))
		cursor += childArtifactRowHeaderBytes
		if keyBytes == 0 || keyBytes > replication.MaxMutationKeyBytes ||
			valueBytes == 0 || valueBytes > replication.MaxMutationValueBytes ||
			keyBytes+valueBytes > uint64(len(payload)-cursor) {
			return 0, fmt.Errorf("%w: row bounds", ErrChildArtifactBound)
		}
		keyEnd := cursor + int(keyBytes)
		valueEnd := keyEnd + int(valueBytes)
		key, value := payload[cursor:keyEnd], payload[keyEnd:valueEnd]
		cursor = valueEnd
		if *previousKeyBytes != 0 && bytes.Compare(previousKey[:*previousKeyBytes], key) >= 0 {
			return 0, fmt.Errorf("%w: rows not strictly ordered", ErrChildArtifact)
		}
		point, err := p.RelationPoint(relation, key, value, document)
		if err != nil || p.childFor(point) != int(child) {
			return 0, fmt.Errorf("%w: row placement", ErrChildArtifact)
		}
		copy(previousKey, key)
		*previousKeyBytes = len(key)
		rawBytes := keyBytes + valueBytes
		if rowBytes > math.MaxUint64-rawBytes {
			return 0, fmt.Errorf("%w: row bytes", ErrChildArtifactBound)
		}
		rowBytes += rawBytes
	}
	if cursor != len(payload) {
		return 0, fmt.Errorf("%w: trailing chunk payload", ErrChildArtifact)
	}
	return rowBytes, nil
}

func validateChildArtifactFooter(
	footer []byte,
	manifest ChildArtifactManifest,
	hasher hash.Hash,
	computed *[sha256.Size]byte,
) ([sha256.Size]byte, error) {
	if len(footer) != childArtifactFooterBytes ||
		!bytes.Equal(footer[0:8], childArtifactFooterMagic[:]) ||
		binary.LittleEndian.Uint16(footer[8:10]) != childArtifactFormat ||
		binary.LittleEndian.Uint16(footer[10:12]) != childArtifactFooterBytes ||
		binary.LittleEndian.Uint32(footer[12:16]) != childArtifactFooterBytes ||
		manifest.EncodedBytes > math.MaxUint64-childArtifactFooterBytes {
		return [sha256.Size]byte{}, fmt.Errorf("%w: footer header", ErrChildArtifact)
	}
	var storedPrevious, storedHeader, storedDigest [sha256.Size]byte
	copy(storedPrevious[:], footer[64:96])
	copy(storedHeader[:], footer[96:128])
	copy(storedDigest[:], footer[128:160])
	childArtifactDigestPartsInto(
		hasher, computed, childArtifactFooterDomain, footer[:128], nil,
	)
	wantDigest := *computed
	if storedDigest != wantDigest ||
		binary.LittleEndian.Uint64(footer[16:24]) != manifest.Chunks ||
		binary.LittleEndian.Uint64(footer[24:32]) != manifest.Rows ||
		binary.LittleEndian.Uint64(footer[32:40]) != manifest.RowBytes ||
		binary.LittleEndian.Uint64(footer[40:48]) != manifest.PayloadBytes ||
		binary.LittleEndian.Uint64(footer[48:56]) != manifest.EncodedBytes+childArtifactFooterBytes ||
		binary.LittleEndian.Uint64(footer[56:64]) != uint64(manifest.Child) ||
		storedPrevious != manifest.LastChunkDigest || storedHeader != manifest.HeaderDigest {
		return [sha256.Size]byte{}, fmt.Errorf("%w: footer totals or digest", ErrChildArtifact)
	}
	return storedDigest, nil
}

func readChildArtifactBytes(r io.Reader, dst []byte, field string) error {
	if _, err := io.ReadFull(r, dst); err != nil {
		return fmt.Errorf("%w: truncated %s: %w", ErrChildArtifact, field, err)
	}
	return nil
}

func allChildArtifactZero(src []byte) bool {
	for _, value := range src {
		if value != 0 {
			return false
		}
	}
	return true
}
