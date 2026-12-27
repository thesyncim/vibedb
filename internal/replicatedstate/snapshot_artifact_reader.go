package replicatedstate

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"io"
	"math"

	"github.com/pierrec/lz4/v4"
	"github.com/thesyncim/vibedb/internal/replication"
)

// VerifySnapshotArtifact streams and verifies one complete artifact. It
// authenticates transfer integrity, canonical framing, row ordering, and the
// exact hidden state row. It does not establish topology authority or validate
// user rows against an application validator; an installer must do both before
// publication.
func VerifySnapshotArtifact(
	r io.Reader,
	callbacks SnapshotArtifactCallbacks,
) (SnapshotArtifactManifest, error) {
	manifest, _, err := ContinueSnapshotArtifact(r, nil, callbacks)
	return manifest, err
}

// ContinueSnapshotArtifact verifies an artifact from its header when cursor is
// nil, or from cursor.Offset when cursor is non-nil. On failure after at least
// one complete chunk, next is the last prefix whose Chunk callback returned
// successfully. The caller may persist it and request the source range at its
// exact offset. A resumed reader must begin with the next chunk magic, not the
// artifact header.
func ContinueSnapshotArtifact(
	r io.Reader,
	cursor *SnapshotArtifactCursor,
	callbacks SnapshotArtifactCallbacks,
) (manifest SnapshotArtifactManifest, next *SnapshotArtifactCursor, resultErr error) {
	if r == nil {
		return SnapshotArtifactManifest{}, cursor, fmt.Errorf("%w: nil reader", ErrSnapshotArtifact)
	}
	if callbacks.Row != nil && callbacks.Rows != nil {
		return SnapshotArtifactManifest{}, cursor,
			fmt.Errorf("%w: row callbacks are mutually exclusive", ErrSnapshotArtifact)
	}
	hashScratch := snapshotSHA256Pool.Get().(*snapshotSHA256Scratch)
	defer snapshotSHA256Pool.Put(hashScratch)
	var current SnapshotArtifactCursor
	var chunkLimit uint32
	if cursor == nil {
		headerManifest, expectedStateDocument, encodedBytes, limit, err := readSnapshotArtifactHeader(r, hashScratch)
		if err != nil {
			return SnapshotArtifactManifest{}, nil, err
		}
		current = SnapshotArtifactCursor{
			manifest: headerManifest, expectedStateDocument: expectedStateDocument,
			encodedBytes: encodedBytes, previousDigest: headerManifest.HeaderDigest,
			currentTable:       SnapshotArtifactSystem,
			captureImageDigest: snapshotArtifactEmptyCaptureImageDigest(),
		}
		if headerManifest.Bundle {
			current.nextRelation = 1
		}
		chunkLimit = limit
	} else {
		var err error
		chunkLimit, err = validateSnapshotArtifactCursor(cursor, hashScratch)
		if err != nil {
			return SnapshotArtifactManifest{}, cursor, err
		}
		current = *cursor
		// A persisted cursor is an immutable verified-prefix capability. Detach
		// its small bounded relation table once per resumed range so speculative
		// chunk accounting cannot mutate the caller's prior cursor.
		current.manifest.Relations = append(
			[]SnapshotArtifactRelation(nil), cursor.manifest.Relations...,
		)
	}
	payload := callbacks.PayloadBuffer[:0]
	if payload == nil {
		payload = make([]byte, 0, min(int(current.manifest.TargetChunkBytes), 64<<10))
	}
	var decoder snapshotChunkDecoder
	defer decoder.release()
	var transactionScratch transactionManifestScratch
	// The cursor owns its state and table names. The header workspace can
	// now hold fixed-size records and the digest following each payload.
	record := hashScratch.headerBuf[:]
	for {
		if err := readSnapshotArtifactBytes(r, record[:8], "record magic"); err != nil {
			return SnapshotArtifactManifest{}, &current, err
		}
		switch [8]byte(record[:8]) {
		case snapshotArtifactChunkMagic:
			header := record[:snapshotArtifactChunkHeaderBytes]
			if err := readSnapshotArtifactBytes(r, header[8:], "chunk header"); err != nil {
				return SnapshotArtifactManifest{}, &current, err
			}
			chunk, payloadBytes, err := validateSnapshotArtifactChunkHeader(
				header, current.nextSequence, current.previousDigest,
				current.currentTable, current.manifest.Bundle,
				current.nextRelation, len(current.manifest.Relations),
			)
			if err != nil {
				return SnapshotArtifactManifest{}, &current, err
			}
			if uint64(payloadBytes) > uint64(chunkLimit) ||
				chunk.Compressed && chunk.UncompressedBytes > uint64(chunkLimit) {
				return SnapshotArtifactManifest{}, &current, fmt.Errorf("%w: declared chunk limit", ErrSnapshotArtifactBound)
			}
			if chunk.Table != SnapshotArtifactSystem && !current.stateRowSeen {
				return SnapshotArtifactManifest{}, &current,
					fmt.Errorf("%w: user rows precede hidden state", ErrSnapshotArtifact)
			}
			payload = resizeSnapshotBuffer(payload, payloadBytes)
			if err := readSnapshotArtifactBytes(r, payload, "chunk payload"); err != nil {
				return SnapshotArtifactManifest{}, &current, err
			}
			digestBytes := record[len(header) : len(header)+sha256.Size]
			if err := readSnapshotArtifactBytes(r, digestBytes, "chunk digest"); err != nil {
				return SnapshotArtifactManifest{}, &current, err
			}
			storedDigest := [sha256.Size]byte(digestBytes)
			wantDigest := hashScratch.digestParts(snapshotArtifactChunkDomain, header, payload)
			if storedDigest != wantDigest {
				return SnapshotArtifactManifest{}, &current,
					fmt.Errorf("%w: chunk digest", ErrSnapshotArtifact)
			}
			rowPayload := payload
			if chunk.Compressed {
				rowPayload, err = decoder.decode(chunk, payload)
				if err != nil {
					return SnapshotArtifactManifest{}, &current, err
				}
			}
			if err := current.acceptChunk(chunk, payloadBytes, storedDigest, rowPayload,
				callbacks, &transactionScratch, hashScratch); err != nil {
				return SnapshotArtifactManifest{}, &current, err
			}

		case snapshotArtifactRelationMagic:
			certificate := record[:snapshotArtifactRelationBytes]
			if err := readSnapshotArtifactBytes(r, certificate[8:], "relation certificate"); err != nil {
				return SnapshotArtifactManifest{}, &current, err
			}
			if !current.stateRowSeen || current.currentTable > SnapshotArtifactUser {
				return SnapshotArtifactManifest{}, &current,
					fmt.Errorf("%w: relation certificate order", ErrSnapshotArtifact)
			}
			relation, digest, err := validateSnapshotArtifactRelation(
				certificate, current.manifest, current.nextRelation, current.previousDigest, hashScratch,
			)
			if err != nil {
				return SnapshotArtifactManifest{}, &current, err
			}
			if current.encodedBytes > math.MaxUint64-snapshotArtifactRelationBytes {
				return SnapshotArtifactManifest{}, &current,
					fmt.Errorf("%w: relation certificate bytes", ErrSnapshotArtifactBound)
			}
			current.manifest.Relations[int(relation.Relation)-1].ImageDigest = relation.ImageDigest
			current.encodedBytes += snapshotArtifactRelationBytes
			current.previousDigest = digest
			current.manifest.LastChunkDigest = digest
			current.currentTable = SnapshotArtifactUser
			current.previousKeyBytes = 0
			current.nextRelation++

		case snapshotArtifactFooterMagic:
			footer := record[:snapshotArtifactFooterBytes]
			if err := readSnapshotArtifactBytes(r, footer[8:], "footer"); err != nil {
				return SnapshotArtifactManifest{}, &current, err
			}
			if err := validateSnapshotArtifactFooter(
				footer, current.manifest, current.previousDigest,
				current.encodedBytes, current.stateRowSeen, current.uncountedSystemRows, hashScratch,
			); err != nil {
				return SnapshotArtifactManifest{}, &current, err
			}
			var certified [sha256.Size]byte
			copy(certified[:], footer[168:200])
			if current.captureImageDigest != certified {
				return SnapshotArtifactManifest{}, &current,
					fmt.Errorf("%w: capture image digest", ErrSnapshotArtifact)
			}
			var image [sha256.Size]byte
			copy(image[:], footer[136:168])
			if current.manifest.Bundle &&
				(current.nextRelation != replication.RelationID(len(current.manifest.Relations)+1) ||
					canonicalBundleImageDigest(current.manifest.Relations) != image) {
				return SnapshotArtifactManifest{}, &current,
					fmt.Errorf("%w: relation image", ErrSnapshotArtifact)
			}
			manifest = cloneSnapshotArtifactManifest(current.manifest)
			manifest.EncodedBytes = current.encodedBytes + snapshotArtifactFooterBytes
			copy(manifest.ImageDigest[:], footer[136:168])
			copy(manifest.CaptureImageDigest[:], footer[168:200])
			copy(manifest.Digest[:], footer[208:240])
			n, readErr := io.ReadFull(r, record[:1])
			if n != 0 || readErr == nil {
				return SnapshotArtifactManifest{}, &current,
					fmt.Errorf("%w: trailing bytes", ErrSnapshotArtifact)
			}
			if readErr != io.EOF {
				return SnapshotArtifactManifest{}, &current, readErr
			}
			return manifest, &current, nil
		default:
			return SnapshotArtifactManifest{}, &current,
				fmt.Errorf("%w: record magic", ErrSnapshotArtifact)
		}
	}
}

// acceptChunk publishes a candidate only after all requested callbacks
// succeed. An error leaves current at the previous verified boundary.
func (current *SnapshotArtifactCursor) acceptChunk(
	chunk snapshotArtifactChunk, payloadBytes int, storedDigest [sha256.Size]byte, rowPayload []byte,
	callbacks SnapshotArtifactCallbacks, transactionScratch *transactionManifestScratch, hashScratch *snapshotSHA256Scratch,
) error {
	chunkBytes := uint64(snapshotArtifactChunkHeaderBytes + payloadBytes + sha256.Size)
	if current.manifest.Chunks == math.MaxUint64 ||
		current.nextSequence == math.MaxUint64 ||
		current.encodedBytes > math.MaxUint64-chunkBytes ||
		current.manifest.PayloadBytes > math.MaxUint64-uint64(payloadBytes) {
		return fmt.Errorf("%w: artifact counters", ErrSnapshotArtifactBound)
	}
	if chunk.Table == SnapshotArtifactSystem {
		if current.manifest.SystemRows > math.MaxUint64-chunk.Rows {
			return fmt.Errorf("%w: system rows", ErrSnapshotArtifactBound)
		}
	} else if chunk.Table == SnapshotArtifactUser {
		if current.manifest.UserRows > math.MaxUint64-chunk.Rows {
			return fmt.Errorf("%w: user rows", ErrSnapshotArtifactBound)
		}
	} else if current.manifest.CaptureRows > math.MaxUint64-chunk.Rows {
		return fmt.Errorf("%w: capture rows", ErrSnapshotArtifactBound)
	}
	checkpoint := SnapshotArtifactCheckpoint{
		Sequence: chunk.Sequence, Table: chunk.Table, Relation: chunk.Relation,
		Rows: chunk.Rows, PayloadBytes: uint64(payloadBytes),
		EndOffset: current.encodedBytes + chunkBytes, Digest: storedDigest,
	}
	if callbacks.BeginChunk != nil {
		if err := callbacks.BeginChunk(checkpoint); err != nil {
			return err
		}
	}
	candidate := *current
	if chunk.Table != candidate.currentTable {
		candidate.currentTable = chunk.Table
		candidate.previousKeyBytes = 0
	}
	if err := candidate.consumeRows(chunk, rowPayload, callbacks.Row, transactionScratch, hashScratch); err != nil {
		return err
	}
	candidate.encodedBytes = checkpoint.EndOffset
	candidate.manifest.PayloadBytes += uint64(payloadBytes)
	var relationRows *uint64
	var priorRelationRows uint64
	if chunk.Table == SnapshotArtifactSystem {
		candidate.manifest.SystemRows += chunk.Rows
		if !snapshotSystemRowsWithinState(candidate.manifest.State,
			candidate.manifest.SystemRows, candidate.uncountedSystemRows) {
			return fmt.Errorf("%w: uncounted system row accounting", ErrSnapshotArtifact)
		}
	} else if chunk.Table == SnapshotArtifactUser {
		candidate.manifest.UserRows += chunk.Rows
		if candidate.manifest.Bundle {
			relation := &candidate.manifest.Relations[int(chunk.Relation)-1]
			if relation.Rows > math.MaxUint64-chunk.Rows {
				return fmt.Errorf("%w: relation rows", ErrSnapshotArtifactBound)
			}
			relationRows = &relation.Rows
			priorRelationRows = relation.Rows
			relation.Rows += chunk.Rows
		}
	} else {
		candidate.manifest.CaptureRows += chunk.Rows
	}
	candidate.manifest.Chunks++
	candidate.manifest.LastChunkDigest = storedDigest
	candidate.previousDigest = storedDigest
	candidate.nextSequence++

	// Only the relation counts are shared with the last committed cursor.
	// Roll back the one speculative count on either callback failure.
	var err error
	if callbacks.Rows != nil {
		err = callbacks.Rows(checkpoint, SnapshotArtifactRows{
			collection: chunk.Table, relation: chunk.Relation,
			payload: rowPayload, rows: chunk.Rows,
		})
	}
	if err == nil && callbacks.Chunk != nil {
		// The callback may retain its cursor. Keep this copy off the path
		// that verifies a stream without persisting checkpoints.
		next := candidate
		err = callbacks.Chunk(checkpoint, &next)
	}
	if err != nil {
		if relationRows != nil {
			*relationRows = priorRelationRows
		}
		return err
	}
	*current = candidate
	return nil
}

type snapshotChunkDecoder struct {
	output *snapshotBufScratch
	uct1   *SnapshotUCT1Scratch
}

func (d *snapshotChunkDecoder) release() {
	if d.uct1 != nil && cap(d.uct1.encoded) <= snapshotMaxPooledDecompressBytes {
		snapshotUCT1Pool.Put(d.uct1)
	}
	if d.output != nil && cap(d.output.buf) <= snapshotMaxPooledDecompressBytes {
		snapshotDecompressPool.Put(d.output)
	}
}

func (d *snapshotChunkDecoder) decode(chunk snapshotArtifactChunk, payload []byte) ([]byte, error) {
	if d.output == nil {
		d.output = snapshotDecompressPool.Get().(*snapshotBufScratch)
	}
	size := int(chunk.UncompressedBytes)
	if chunk.UCT1 {
		if d.uct1 == nil {
			d.uct1 = snapshotUCT1Pool.Get().(*SnapshotUCT1Scratch)
		}
		decoded, err := DecodeSnapshotChunkUCT1Into(d.output.buf[:0], payload, chunk.Rows, size, d.uct1)
		if err != nil {
			return nil, err
		}
		d.output.buf = decoded
	} else {
		d.output.buf = resizeSnapshotBuffer(d.output.buf, size)
		if n, err := lz4.UncompressBlock(payload, d.output.buf); err != nil || n != size {
			return nil, fmt.Errorf("%w: chunk lz4 payload", ErrSnapshotArtifact)
		}
	}
	return d.output.buf, nil
}

func resizeSnapshotBuffer(buf []byte, n int) []byte {
	if cap(buf) < n {
		return make([]byte, n)
	}
	return buf[:n]
}

type snapshotArtifactChunk struct {
	Sequence          uint64
	Table             SnapshotArtifactTable
	Relation          replication.RelationID
	Rows              uint64
	Compressed        bool
	UCT1              bool
	UncompressedBytes uint64
}

func validateSnapshotArtifactChunkHeader(
	header []byte,
	expectedSequence uint64,
	previousDigest [sha256.Size]byte,
	currentTable SnapshotArtifactTable,
	bundle bool,
	nextRelation replication.RelationID,
	relationCount int,
) (snapshotArtifactChunk, int, error) {
	if len(header) != snapshotArtifactChunkHeaderBytes ||
		!bytes.Equal(header[0:8], snapshotArtifactChunkMagic[:]) ||
		binary.LittleEndian.Uint16(header[8:10]) != snapshotArtifactFormat ||
		binary.LittleEndian.Uint16(header[10:12]) != snapshotArtifactChunkHeaderBytes ||
		(header[25] != 0 && header[25] != snapshotArtifactChunkFlagLZ4 && header[25] != snapshotArtifactChunkFlagUCT1) ||
		!allZero(header[40:48]) || !allZero(header[80:96]) {
		return snapshotArtifactChunk{}, 0, fmt.Errorf("%w: chunk header", ErrSnapshotArtifact)
	}
	flags := header[25]
	isUCT1 := flags == snapshotArtifactChunkFlagUCT1
	compressed := flags == snapshotArtifactChunkFlagLZ4 || isUCT1
	uncompressedBytes := uint64(binary.LittleEndian.Uint32(header[36:40]))
	if !compressed && uncompressedBytes != 0 {
		return snapshotArtifactChunk{}, 0, fmt.Errorf("%w: chunk header", ErrSnapshotArtifact)
	}
	sequence := binary.LittleEndian.Uint64(header[16:24])
	collection := SnapshotArtifactTable(header[24])
	relation := replication.RelationID(binary.LittleEndian.Uint16(header[26:28]))
	rows := uint64(binary.LittleEndian.Uint32(header[28:32]))
	payloadBytes := uint64(binary.LittleEndian.Uint32(header[32:36]))
	total := uint64(binary.LittleEndian.Uint32(header[12:16]))
	var storedPrevious [sha256.Size]byte
	copy(storedPrevious[:], header[48:80])
	if sequence != expectedSequence || rows == 0 || payloadBytes == 0 ||
		payloadBytes > MaxSnapshotArtifactChunkBytes ||
		total != snapshotArtifactChunkHeaderBytes+payloadBytes+sha256.Size ||
		storedPrevious != previousDigest {
		return snapshotArtifactChunk{}, 0, fmt.Errorf("%w: chunk sequence or bounds", ErrSnapshotArtifact)
	}
	if compressed && (uncompressedBytes == 0 ||
		uncompressedBytes > MaxSnapshotArtifactChunkBytes ||
		payloadBytes >= uncompressedBytes) {
		return snapshotArtifactChunk{}, 0, fmt.Errorf("%w: chunk compression bounds", ErrSnapshotArtifact)
	}
	if collection != SnapshotArtifactSystem && collection != SnapshotArtifactUser &&
		collection != SnapshotArtifactCapture ||
		collection < currentTable {
		return snapshotArtifactChunk{}, 0, fmt.Errorf("%w: chunk collection order", ErrSnapshotArtifact)
	}
	if !bundle {
		if relation != 0 {
			return snapshotArtifactChunk{}, 0, fmt.Errorf("%w: singleton relation", ErrSnapshotArtifact)
		}
	} else if collection == SnapshotArtifactUser {
		if relation == 0 || relation != nextRelation || int(relation) > relationCount {
			return snapshotArtifactChunk{}, 0, fmt.Errorf("%w: chunk relation order", ErrSnapshotArtifact)
		}
	} else if relation != 0 || collection == SnapshotArtifactCapture &&
		nextRelation != replication.RelationID(relationCount+1) {
		return snapshotArtifactChunk{}, 0, fmt.Errorf("%w: chunk relation boundary", ErrSnapshotArtifact)
	}
	return snapshotArtifactChunk{
		Sequence: sequence, Table: collection, Relation: relation, Rows: rows,
		Compressed: compressed, UCT1: isUCT1, UncompressedBytes: uncompressedBytes,
	}, int(payloadBytes), nil
}

func validateSnapshotArtifactRelation(
	record []byte,
	manifest SnapshotArtifactManifest,
	next replication.RelationID,
	previous [sha256.Size]byte,
	hashScratch *snapshotSHA256Scratch,
) (SnapshotArtifactRelation, [sha256.Size]byte, error) {
	if len(record) != snapshotArtifactRelationBytes || !manifest.Bundle ||
		!bytes.Equal(record[0:8], snapshotArtifactRelationMagic[:]) ||
		binary.LittleEndian.Uint16(record[8:10]) != snapshotArtifactFormat ||
		binary.LittleEndian.Uint16(record[10:12]) != snapshotArtifactRelationBytes ||
		binary.LittleEndian.Uint32(record[12:16]) != snapshotArtifactRelationBytes ||
		!allZero(record[19:24]) {
		return SnapshotArtifactRelation{}, [sha256.Size]byte{},
			fmt.Errorf("%w: relation certificate", ErrSnapshotArtifact)
	}
	id := replication.RelationID(binary.LittleEndian.Uint16(record[16:18]))
	kind := RelationKind(record[18])
	if id == 0 || id != next || int(id) > len(manifest.Relations) {
		return SnapshotArtifactRelation{}, [sha256.Size]byte{},
			fmt.Errorf("%w: relation certificate order", ErrSnapshotArtifact)
	}
	want := manifest.Relations[int(id)-1]
	rows := binary.LittleEndian.Uint64(record[24:32])
	var image, storedPrevious, digest [sha256.Size]byte
	copy(image[:], record[32:64])
	copy(storedPrevious[:], record[64:96])
	copy(digest[:], record[96:128])
	if kind != want.Kind || rows != want.Rows || image == ([sha256.Size]byte{}) ||
		want.ImageDigest != ([sha256.Size]byte{}) || storedPrevious != previous ||
		digest != hashScratch.digest(snapshotArtifactRelationDomain, record[:96]) {
		return SnapshotArtifactRelation{}, [sha256.Size]byte{},
			fmt.Errorf("%w: relation certificate identity", ErrSnapshotArtifact)
	}
	want.ImageDigest = image
	return want, digest, nil
}

func validateSnapshotArtifactFooter(
	footer []byte,
	manifest SnapshotArtifactManifest,
	previousDigest [sha256.Size]byte,
	encodedBeforeFooter uint64,
	stateRowSeen bool,
	uncountedSystemRows uint64,
	hashScratch *snapshotSHA256Scratch,
) error {
	if len(footer) != snapshotArtifactFooterBytes ||
		!bytes.Equal(footer[0:8], snapshotArtifactFooterMagic[:]) ||
		binary.LittleEndian.Uint16(footer[8:10]) != snapshotArtifactFormat ||
		binary.LittleEndian.Uint16(footer[10:12]) != snapshotArtifactFooterBytes ||
		binary.LittleEndian.Uint32(footer[12:16]) != snapshotArtifactFooterBytes {
		return fmt.Errorf("%w: footer header", ErrSnapshotArtifact)
	}
	if encodedBeforeFooter > math.MaxUint64-snapshotArtifactFooterBytes {
		return fmt.Errorf("%w: footer bytes", ErrSnapshotArtifactBound)
	}
	var storedPrevious, storedHeader, storedImage, storedCaptureImage [sha256.Size]byte
	copy(storedPrevious[:], footer[72:104])
	copy(storedHeader[:], footer[104:136])
	copy(storedImage[:], footer[136:168])
	copy(storedCaptureImage[:], footer[168:200])
	if !allZero(footer[200:208]) {
		return fmt.Errorf("%w: footer reserved", ErrSnapshotArtifact)
	}
	wantDigest := hashScratch.digest(snapshotArtifactFooterDomain, footer[:208])
	var storedDigest [sha256.Size]byte
	copy(storedDigest[:], footer[208:240])
	if storedDigest != wantDigest ||
		storedImage == ([sha256.Size]byte{}) || storedCaptureImage == ([sha256.Size]byte{}) ||
		binary.LittleEndian.Uint64(footer[16:24]) != manifest.Chunks ||
		binary.LittleEndian.Uint64(footer[24:32]) != manifest.Chunks ||
		binary.LittleEndian.Uint64(footer[32:40]) != manifest.SystemRows ||
		binary.LittleEndian.Uint64(footer[40:48]) != manifest.UserRows ||
		binary.LittleEndian.Uint64(footer[48:56]) != manifest.CaptureRows ||
		binary.LittleEndian.Uint64(footer[56:64]) != manifest.PayloadBytes ||
		binary.LittleEndian.Uint64(footer[64:72]) != encodedBeforeFooter+snapshotArtifactFooterBytes ||
		storedPrevious != previousDigest || storedHeader != manifest.HeaderDigest {
		return fmt.Errorf("%w: footer totals or digest", ErrSnapshotArtifact)
	}
	wantSystemRows, systemRowsOK := stateSystemRowCount(manifest.State)
	if wantSystemRows > math.MaxUint64-uncountedSystemRows {
		systemRowsOK = false
	} else {
		wantSystemRows += uncountedSystemRows
	}
	if !stateRowSeen || !systemRowsOK || manifest.SystemRows != wantSystemRows {
		return fmt.Errorf("%w: hidden state image", ErrSnapshotArtifact)
	}
	return nil
}
