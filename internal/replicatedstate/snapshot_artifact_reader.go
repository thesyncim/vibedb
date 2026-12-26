package replicatedstate

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"github.com/pierrec/lz4/v4"
	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/executionpin"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/requestledger"
	"github.com/thesyncim/vibedb/internal/routegate"
	"io"
	"math"
	"unicode/utf8"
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
		headerManifest, expectedStateDocument, encodedBytes, limit, err := readSnapshotArtifactHeaderWithLimitScratch(r, hashScratch)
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
		chunkLimit, err = validateSnapshotArtifactCursorWithLimit(cursor, hashScratch)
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
	var decompScratch *snapshotBufScratch
	defer func() {
		if decompScratch != nil && cap(decompScratch.buf) <= snapshotMaxPooledDecompressBytes {
			snapshotDecompressPool.Put(decompScratch)
		}
	}()
	var uct1Scratch *SnapshotUCT1Scratch
	defer func() {
		if uct1Scratch != nil && cap(uct1Scratch.encoded) <= snapshotMaxPooledDecompressBytes {
			snapshotUCT1Pool.Put(uct1Scratch)
		}
	}()
	var decompressed []byte
	var transactionScratch snapshotArtifactTransactionScratch
	for {
		var magic [8]byte
		if err := readSnapshotArtifactBytes(r, magic[:], "record magic"); err != nil {
			return SnapshotArtifactManifest{}, &current, err
		}
		switch magic {
		case snapshotArtifactChunkMagic:
			var header [snapshotArtifactChunkHeaderBytes]byte
			copy(header[:8], magic[:])
			if err := readSnapshotArtifactBytes(r, header[8:], "chunk header"); err != nil {
				return SnapshotArtifactManifest{}, &current, err
			}
			chunk, payloadBytes, err := validateSnapshotArtifactChunkHeader(
				header[:], current.nextSequence, current.previousDigest,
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
			if cap(payload) < payloadBytes {
				payload = make([]byte, payloadBytes)
			} else {
				payload = payload[:payloadBytes]
			}
			if err := readSnapshotArtifactBytes(r, payload, "chunk payload"); err != nil {
				return SnapshotArtifactManifest{}, &current, err
			}
			var storedDigest [sha256.Size]byte
			if err := readSnapshotArtifactBytes(r, storedDigest[:], "chunk digest"); err != nil {
				return SnapshotArtifactManifest{}, &current, err
			}
			wantDigest := hashScratch.digestParts(snapshotArtifactChunkDomain, header[:], payload)
			if storedDigest != wantDigest {
				return SnapshotArtifactManifest{}, &current,
					fmt.Errorf("%w: chunk digest", ErrSnapshotArtifact)
			}
			rowPayload := payload
			if chunk.Compressed {
				uncompressed := int(chunk.UncompressedBytes)
				if decompScratch == nil {
					decompScratch = snapshotDecompressPool.Get().(*snapshotBufScratch)
					decompressed = decompScratch.buf
				}
				if chunk.UCT1 {
					if uct1Scratch == nil {
						uct1Scratch = snapshotUCT1Pool.Get().(*SnapshotUCT1Scratch)
					}
					var decompErr error
					decompressed, decompErr = DecodeSnapshotChunkUCT1Into(
						decompressed[:0], payload, chunk.Rows, uncompressed, uct1Scratch,
					)
					if decompErr != nil {
						return SnapshotArtifactManifest{}, &current, decompErr
					}
					decompScratch.buf = decompressed
					rowPayload = decompressed
				} else {
					if cap(decompressed) < uncompressed {
						decompressed = make([]byte, uncompressed)
					} else {
						decompressed = decompressed[:uncompressed]
					}
					decompScratch.buf = decompressed
					n, decompErr := lz4.UncompressBlock(payload, decompressed)
					if decompErr != nil || n != uncompressed {
						return SnapshotArtifactManifest{}, &current,
							fmt.Errorf("%w: chunk lz4 payload", ErrSnapshotArtifact)
					}
					rowPayload = decompressed
				}
			}
			chunkBytes := uint64(snapshotArtifactChunkHeaderBytes + payloadBytes + sha256.Size)
			if current.manifest.Chunks == math.MaxUint64 ||
				current.nextSequence == math.MaxUint64 ||
				current.encodedBytes > math.MaxUint64-chunkBytes ||
				current.manifest.PayloadBytes > math.MaxUint64-uint64(payloadBytes) {
				return SnapshotArtifactManifest{}, &current,
					fmt.Errorf("%w: artifact counters", ErrSnapshotArtifactBound)
			}
			if chunk.Table == SnapshotArtifactSystem {
				if current.manifest.SystemRows > math.MaxUint64-chunk.Rows {
					return SnapshotArtifactManifest{}, &current,
						fmt.Errorf("%w: system rows", ErrSnapshotArtifactBound)
				}
			} else if chunk.Table == SnapshotArtifactUser {
				if current.manifest.UserRows > math.MaxUint64-chunk.Rows {
					return SnapshotArtifactManifest{}, &current,
						fmt.Errorf("%w: user rows", ErrSnapshotArtifactBound)
				}
			} else if current.manifest.CaptureRows > math.MaxUint64-chunk.Rows {
				return SnapshotArtifactManifest{}, &current,
					fmt.Errorf("%w: capture rows", ErrSnapshotArtifactBound)
			}
			checkpoint := SnapshotArtifactCheckpoint{
				Sequence: chunk.Sequence, Table: chunk.Table, Relation: chunk.Relation,
				Rows: chunk.Rows, PayloadBytes: uint64(payloadBytes),
				EndOffset: current.encodedBytes + chunkBytes, Digest: storedDigest,
			}
			if callbacks.BeginChunk != nil {
				if err := callbacks.BeginChunk(checkpoint); err != nil {
					return SnapshotArtifactManifest{}, &current, err
				}
			}
			candidate := current
			if chunk.Table != candidate.currentTable {
				candidate.currentTable = chunk.Table
				candidate.previousKeyBytes = 0
			}
			previousKeyBytes := int(candidate.previousKeyBytes)
			var captureDigest *[sha256.Size]byte
			if chunk.Table == SnapshotArtifactCapture {
				captureDigest = &candidate.captureImageDigest
			}
			seenState, err := consumeSnapshotArtifactRowsWithCapture(
				chunk, rowPayload, callbacks.Row, candidate.previousKey[:], &previousKeyBytes,
				candidate.expectedStateDocument, candidate.stateRowSeen,
				&candidate.uncountedSystemRows, &transactionScratch, captureDigest, hashScratch,
			)
			if err != nil {
				return SnapshotArtifactManifest{}, &current, err
			}
			candidate.previousKeyBytes = uint16(previousKeyBytes)
			candidate.stateRowSeen = candidate.stateRowSeen || seenState
			candidate.encodedBytes = checkpoint.EndOffset
			candidate.manifest.PayloadBytes += uint64(payloadBytes)
			var relationRows *uint64
			var priorRelationRows uint64
			if chunk.Table == SnapshotArtifactSystem {
				candidate.manifest.SystemRows += chunk.Rows
				if !snapshotSystemRowsWithinState(candidate.manifest.State,
					candidate.manifest.SystemRows, candidate.uncountedSystemRows) {
					return SnapshotArtifactManifest{}, &current,
						fmt.Errorf("%w: uncounted system row accounting", ErrSnapshotArtifact)
				}
			} else if chunk.Table == SnapshotArtifactUser {
				candidate.manifest.UserRows += chunk.Rows
				if candidate.manifest.Bundle {
					relation := &candidate.manifest.Relations[int(chunk.Relation)-1]
					if relation.Rows > math.MaxUint64-chunk.Rows {
						return SnapshotArtifactManifest{}, &current,
							fmt.Errorf("%w: relation rows", ErrSnapshotArtifactBound)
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
			if callbacks.Rows != nil {
				if err := callbacks.Rows(checkpoint, SnapshotArtifactRows{
					collection: chunk.Table, relation: chunk.Relation,
					payload: rowPayload, rows: chunk.Rows,
				}); err != nil {
					if relationRows != nil {
						*relationRows = priorRelationRows
					}
					return SnapshotArtifactManifest{}, &current, err
				}
			}
			if callbacks.Chunk != nil {
				if err := callbacks.Chunk(checkpoint, &candidate); err != nil {
					if relationRows != nil {
						*relationRows = priorRelationRows
					}
					return SnapshotArtifactManifest{}, &current, err
				}
			}
			current = candidate
		case snapshotArtifactRelationMagic:
			var record [snapshotArtifactRelationBytes]byte
			copy(record[:8], magic[:])
			if err := readSnapshotArtifactBytes(r, record[8:], "relation certificate"); err != nil {
				return SnapshotArtifactManifest{}, &current, err
			}
			if !current.stateRowSeen || current.currentTable > SnapshotArtifactUser {
				return SnapshotArtifactManifest{}, &current,
					fmt.Errorf("%w: relation certificate order", ErrSnapshotArtifact)
			}
			relation, digest, err := validateSnapshotArtifactRelation(
				record[:], current.manifest, current.nextRelation, current.previousDigest,
			)
			if err != nil {
				return SnapshotArtifactManifest{}, &current, err
			}
			if current.encodedBytes > math.MaxUint64-snapshotArtifactRelationBytes {
				return SnapshotArtifactManifest{}, &current,
					fmt.Errorf("%w: relation certificate bytes", ErrSnapshotArtifactBound)
			}
			candidate := current
			candidate.manifest.Relations[int(relation.Relation)-1].ImageDigest = relation.ImageDigest
			candidate.encodedBytes += snapshotArtifactRelationBytes
			candidate.previousDigest = digest
			candidate.manifest.LastChunkDigest = digest
			candidate.currentTable = SnapshotArtifactUser
			candidate.previousKeyBytes = 0
			candidate.nextRelation++
			current = candidate
		case snapshotArtifactFooterMagic:
			var footer [snapshotArtifactFooterBytes]byte
			copy(footer[:8], magic[:])
			if err := readSnapshotArtifactBytes(r, footer[8:], "footer"); err != nil {
				return SnapshotArtifactManifest{}, &current, err
			}
			if err := validateSnapshotArtifactFooterScratch(
				footer[:], current.manifest, current.previousDigest,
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
			var trailing [1]byte
			n, readErr := io.ReadFull(r, trailing[:])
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

// Recover the exact authenticated ceiling after cursor decode without changing
// the persisted cursor layout. HeaderDigest already distinguishes the profiles.
func snapshotArtifactCursorChunkLimit(cursor *SnapshotArtifactCursor) (uint32, error) {
	var relBuf [4]SnapshotArtifactRelation
	var relations []SnapshotArtifactRelation
	if len(cursor.manifest.Relations) <= len(relBuf) {
		relations = relBuf[:len(cursor.manifest.Relations)]
	} else {
		relations = make([]SnapshotArtifactRelation, len(cursor.manifest.Relations))
	}
	for i, relation := range cursor.manifest.Relations {
		relations[i] = SnapshotArtifactRelation{Relation: relation.Relation, Kind: relation.Kind, Table: relation.Table}
	}
	limit, _, _, err := matchSnapshotArtifactHeaderMeta(cursor.expectedStateDocument,
		string(cursor.manifest.UserTable), int(cursor.manifest.TargetChunkBytes),
		cursor.manifest.RelationManifestDigest, relations, cursor.manifest.Bundle, cursor.manifest.HeaderDigest)
	if err != nil {
		return 0, err
	}
	return limit, nil
}

func validateSnapshotArtifactCursor(cursor *SnapshotArtifactCursor) error {
	_, err := validateSnapshotArtifactCursorWithLimit(cursor, nil)
	return err
}

func validateSnapshotArtifactCursorWithLimit(cursor *SnapshotArtifactCursor, hashScratch *snapshotSHA256Scratch) (uint32, error) {
	if cursor == nil || cursor.encodedBytes == 0 ||
		cursor.nextSequence != cursor.manifest.Chunks ||
		cursor.previousDigest != cursor.manifest.LastChunkDigest ||
		cursor.manifest.ImageDigest != ([sha256.Size]byte{}) ||
		cursor.manifest.CaptureImageDigest != ([sha256.Size]byte{}) ||
		cursor.manifest.Digest != ([sha256.Size]byte{}) || cursor.manifest.EncodedBytes != 0 ||
		cursor.manifest.HeaderDigest == ([sha256.Size]byte{}) ||
		cursor.captureImageDigest == ([sha256.Size]byte{}) ||
		cursor.manifest.TargetChunkBytes < MinSnapshotArtifactChunkBytes ||
		cursor.manifest.TargetChunkBytes > MaxSnapshotArtifactChunkBytes ||
		(cursor.currentTable != SnapshotArtifactSystem &&
			cursor.currentTable != SnapshotArtifactUser &&
			cursor.currentTable != SnapshotArtifactCapture) ||
		cursor.previousKeyBytes > replication.MaxMutationKeyBytes ||
		len(cursor.expectedStateDocument) == 0 {
		return 0, fmt.Errorf("%w: resume cursor", ErrSnapshotArtifact)
	}
	completedRelations := 0
	var headerRelBuf [4]SnapshotArtifactRelation
	var headerRelations []SnapshotArtifactRelation
	headerManifestDigest := [sha256.Size]byte{}
	if cursor.manifest.Bundle {
		if len(cursor.manifest.Relations) < 2 ||
			len(cursor.manifest.Relations) > replication.MaxRelationsPerBundle ||
			cursor.manifest.RelationManifestDigest == ([sha256.Size]byte{}) {
			return 0, fmt.Errorf("%w: resume relations", ErrSnapshotArtifact)
		}
		if len(cursor.manifest.Relations) <= len(headerRelBuf) {
			headerRelations = headerRelBuf[:len(cursor.manifest.Relations)]
		} else {
			headerRelations = make([]SnapshotArtifactRelation, len(cursor.manifest.Relations))
		}
		var relationRows uint64
		for i := range cursor.manifest.Relations {
			relation := cursor.manifest.Relations[i]
			if relation.Relation != replication.RelationID(i+1) ||
				(relation.Kind != RelationJSON && relation.Kind != RelationGlobalIndex) ||
				len(relation.Table) == 0 || len(relation.Table) > replication.MaxIdentityBytes ||
				!utf8.Valid(relation.Table) || bytes.IndexByte(relation.Table, 0) >= 0 ||
				relationRows > math.MaxUint64-relation.Rows {
				return 0, fmt.Errorf("%w: resume relation identity", ErrSnapshotArtifact)
			}
			for prior := 0; prior < i; prior++ {
				if bytes.Equal(relation.Table, cursor.manifest.Relations[prior].Table) {
					return 0, fmt.Errorf("%w: duplicate resume relation", ErrSnapshotArtifact)
				}
			}
			if relation.ImageDigest != ([sha256.Size]byte{}) {
				if completedRelations != i {
					return 0, fmt.Errorf("%w: resume relation prefix", ErrSnapshotArtifact)
				}
				completedRelations++
			} else if i < completedRelations || i > completedRelations && relation.Rows != 0 {
				return 0, fmt.Errorf("%w: resume relation rows", ErrSnapshotArtifact)
			}
			relationRows += relation.Rows
			headerRelations[i] = SnapshotArtifactRelation{
				Relation: relation.Relation, Kind: relation.Kind,
				Table: relation.Table,
			}
		}
		if relationRows != cursor.manifest.UserRows ||
			cursor.nextRelation != replication.RelationID(completedRelations+1) ||
			!bytes.Equal(cursor.manifest.UserTable, cursor.manifest.Relations[0].Table) {
			return 0, fmt.Errorf("%w: resume relation counters", ErrSnapshotArtifact)
		}
		headerManifestDigest = cursor.manifest.RelationManifestDigest
	} else if len(cursor.manifest.Relations) != 0 ||
		cursor.manifest.RelationManifestDigest != ([sha256.Size]byte{}) || cursor.nextRelation != 0 {
		return 0, fmt.Errorf("%w: resume singleton relation", ErrSnapshotArtifact)
	}
	var stateDst []byte
	if hashScratch != nil {
		stateDst = hashScratch.stateBuf[:0]
	}
	stateEnvelope, err := AppendState(stateDst, cursor.manifest.State)
	if err != nil || !bytes.Equal(stateEnvelope, cursor.expectedStateDocument) {
		return 0, fmt.Errorf("%w: resume state", ErrSnapshotArtifact)
	}
	if len(cursor.manifest.UserTable) == 0 ||
		len(cursor.manifest.UserTable) > replication.MaxTableBytes ||
		!utf8.Valid(cursor.manifest.UserTable) ||
		bytes.IndexByte(cursor.manifest.UserTable, 0) >= 0 {
		return 0, fmt.Errorf("%w: resume collection", ErrSnapshotArtifact)
	}
	chunkLimit, headerLen, headerDigest, err := matchSnapshotArtifactHeaderMeta(
		stateEnvelope, string(cursor.manifest.UserTable),
		int(cursor.manifest.TargetChunkBytes), headerManifestDigest,
		headerRelations, cursor.manifest.Bundle, cursor.manifest.HeaderDigest,
	)
	wantEncodedBytes, encodedBytesOK := snapshotArtifactEncodedBytesWithRelations(
		headerLen, cursor.manifest.Chunks, cursor.manifest.PayloadBytes,
		uint64(completedRelations), false,
	)
	if err != nil || headerDigest != cursor.manifest.HeaderDigest ||
		!encodedBytesOK || cursor.encodedBytes != wantEncodedBytes ||
		!snapshotSystemRowsWithinState(cursor.manifest.State, cursor.manifest.SystemRows, cursor.uncountedSystemRows) {
		return 0, fmt.Errorf("%w: resume header identity", ErrSnapshotArtifact)
	}
	if cursor.manifest.Chunks == 0 && completedRelations == 0 {
		if cursor.encodedBytes != headerLen || cursor.nextSequence != 0 ||
			cursor.manifest.SystemRows != 0 || cursor.manifest.UserRows != 0 ||
			cursor.manifest.CaptureRows != 0 ||
			cursor.manifest.PayloadBytes != 0 || cursor.previousKeyBytes != 0 ||
			cursor.currentTable != SnapshotArtifactSystem || cursor.stateRowSeen ||
			cursor.uncountedSystemRows != 0 ||
			cursor.previousDigest != cursor.manifest.HeaderDigest ||
			cursor.captureImageDigest != snapshotArtifactEmptyCaptureImageDigest() {
			return 0, fmt.Errorf("%w: empty resume prefix", ErrSnapshotArtifact)
		}
		return chunkLimit, nil
	}
	// Past the system table every system row is behind the cursor: the
	// rows are exactly the state's counted total plus the uncounted tally.
	wantSystemRows, systemRowsOK := stateSystemRowCount(cursor.manifest.State)
	if !systemRowsOK || wantSystemRows > math.MaxUint64-cursor.uncountedSystemRows {
		return 0, fmt.Errorf("%w: resume system rows", ErrSnapshotArtifact)
	}
	wantSystemRows += cursor.uncountedSystemRows
	if cursor.encodedBytes <= headerLen || cursor.previousKeyBytes == 0 ||
		!cursor.stateRowSeen || cursor.manifest.SystemRows == 0 ||
		cursor.currentTable == SnapshotArtifactSystem &&
			(cursor.manifest.UserRows != 0 || cursor.manifest.CaptureRows != 0) ||
		cursor.currentTable == SnapshotArtifactUser &&
			(cursor.manifest.SystemRows != wantSystemRows ||
				cursor.manifest.CaptureRows != 0) ||
		cursor.currentTable == SnapshotArtifactCapture &&
			(cursor.manifest.SystemRows != wantSystemRows) ||
		(cursor.manifest.CaptureRows == 0) !=
			(cursor.captureImageDigest == snapshotArtifactEmptyCaptureImageDigest()) {
		// A relation certificate is a safe zero-row boundary and intentionally
		// clears the previous key before the next dense relation.
		if !cursor.manifest.Bundle || cursor.currentTable != SnapshotArtifactUser ||
			cursor.previousKeyBytes != 0 || completedRelations == 0 ||
			cursor.manifest.CaptureRows != 0 || !cursor.stateRowSeen ||
			cursor.captureImageDigest != snapshotArtifactEmptyCaptureImageDigest() ||
			cursor.manifest.SystemRows != wantSystemRows ||
			completedRelations < len(cursor.manifest.Relations) &&
				cursor.manifest.Relations[completedRelations].Rows != 0 {
			return 0, fmt.Errorf("%w: resume prefix state", ErrSnapshotArtifact)
		}
	}
	return chunkLimit, nil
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

func readSnapshotArtifactHeader(
	r io.Reader,
) (SnapshotArtifactManifest, []byte, uint64, error) {
	manifest, stateEnvelope, total, _, err := readSnapshotArtifactHeaderWithLimit(r)
	return manifest, stateEnvelope, total, err
}

func readSnapshotArtifactHeaderWithLimit(
	r io.Reader,
) (SnapshotArtifactManifest, []byte, uint64, uint32, error) {
	return readSnapshotArtifactHeaderWithLimitScratch(r, nil)
}

func readSnapshotArtifactHeaderWithLimitScratch(
	r io.Reader,
	hashScratch *snapshotSHA256Scratch,
) (SnapshotArtifactManifest, []byte, uint64, uint32, error) {
	var fixed [snapshotArtifactHeaderFixedBytes]byte
	if err := readSnapshotArtifactBytes(r, fixed[:], "header"); err != nil {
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
	var header []byte
	pooledHeader := false
	if hashScratch != nil && total <= uint64(len(hashScratch.headerBuf)) {
		header = hashScratch.headerBuf[:int(total)]
		pooledHeader = true
	} else {
		header = make([]byte, int(total))
	}
	copy(header, fixed[:])
	if err := readSnapshotArtifactBytes(r, header[len(fixed):], "header body"); err != nil {
		return SnapshotArtifactManifest{}, nil, 0, 0, err
	}
	var wantDigest [sha256.Size]byte
	if hashScratch != nil {
		wantDigest = hashScratch.digest(snapshotArtifactHeaderDomain, header[:len(header)-sha256.Size])
	} else {
		wantDigest = snapshotArtifactDigest(snapshotArtifactHeaderDomain, header[:len(header)-sha256.Size])
	}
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
			if relation.Relation != replication.RelationID(i+1) ||
				(relation.Kind != RelationJSON && relation.Kind != RelationGlobalIndex) ||
				!utf8.Valid(relation.Table) || bytes.IndexByte(relation.Table, 0) >= 0 ||
				bytes.Equal(relation.Table, []byte(systemTableName)) {
				return SnapshotArtifactManifest{}, nil, 0, 0, fmt.Errorf("%w: relation identity", ErrSnapshotArtifact)
			}
			for prior := 0; prior < i; prior++ {
				if bytes.Equal(relation.Table, manifest.Relations[prior].Table) {
					return SnapshotArtifactManifest{}, nil, 0, 0, fmt.Errorf("%w: duplicate relation", ErrSnapshotArtifact)
				}
			}
		}
		if cursor != descriptorEnd || !bytes.Equal(name, manifest.Relations[0].Table) {
			return SnapshotArtifactManifest{}, nil, 0, 0, fmt.Errorf("%w: relation geometry", ErrSnapshotArtifact)
		}
	}
	return manifest, stateEnvelope, total, chunkLimit, nil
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
		digest != snapshotArtifactDigest(snapshotArtifactRelationDomain, record[:96]) {
		return SnapshotArtifactRelation{}, [sha256.Size]byte{},
			fmt.Errorf("%w: relation certificate identity", ErrSnapshotArtifact)
	}
	want.ImageDigest = image
	return want, digest, nil
}

func consumeSnapshotArtifactRows(
	chunk snapshotArtifactChunk,
	payload []byte,
	visit func(collection SnapshotArtifactTable, key, value []byte) error,
	previousKey []byte,
	previousKeyBytes *int,
	expectedStateDocument []byte,
	stateRowAlreadySeen bool,
	uncountedSystemRows *uint64,
	transactionScratch *snapshotArtifactTransactionScratch,
) (bool, error) {
	return consumeSnapshotArtifactRowsWithCapture(
		chunk, payload, visit, previousKey, previousKeyBytes,
		expectedStateDocument, stateRowAlreadySeen, uncountedSystemRows,
		transactionScratch, nil, nil,
	)
}

func consumeSnapshotArtifactRowsWithCapture(
	chunk snapshotArtifactChunk,
	payload []byte,
	visit func(collection SnapshotArtifactTable, key, value []byte) error,
	previousKey []byte,
	previousKeyBytes *int,
	expectedStateDocument []byte,
	stateRowAlreadySeen bool,
	uncountedSystemRows *uint64,
	transactionScratch *snapshotArtifactTransactionScratch,
	captureImage *[sha256.Size]byte,
	hashScratch *snapshotSHA256Scratch,
) (bool, error) {
	cursor := 0
	stateRowSeen := false
	for row := uint64(0); row < chunk.Rows; row++ {
		if cursor > len(payload)-snapshotArtifactRowHeaderBytes {
			return false, fmt.Errorf("%w: truncated row header", ErrSnapshotArtifact)
		}
		keyBytes := uint64(binary.LittleEndian.Uint32(payload[cursor : cursor+4]))
		valueBytes := uint64(binary.LittleEndian.Uint32(payload[cursor+4 : cursor+8]))
		cursor += snapshotArtifactRowHeaderBytes
		if keyBytes == 0 || keyBytes > replication.MaxMutationKeyBytes ||
			valueBytes == 0 || valueBytes > snapshotArtifactMaxValueBytes(chunk.Table) ||
			keyBytes+valueBytes > uint64(len(payload)-cursor) {
			return false, fmt.Errorf("%w: row bounds", ErrSnapshotArtifactBound)
		}
		keyEnd := cursor + int(keyBytes)
		valueEnd := keyEnd + int(valueBytes)
		key, value := payload[cursor:keyEnd], payload[keyEnd:valueEnd]
		cursor = valueEnd
		if *previousKeyBytes != 0 && bytes.Compare(previousKey[:*previousKeyBytes], key) >= 0 {
			return false, fmt.Errorf("%w: rows not strictly ordered", ErrSnapshotArtifact)
		}
		copy(previousKey, key)
		*previousKeyBytes = len(key)
		if chunk.Table == SnapshotArtifactSystem {
			switch {
			case bytes.Equal(key, stateKey):
				if stateRowAlreadySeen || stateRowSeen || !bytes.Equal(value, expectedStateDocument) {
					return false, fmt.Errorf("%w: hidden state row", ErrSnapshotArtifact)
				}
				stateRowSeen = true
			case len(key) == 18 && bytes.Equal(key[:2], sessionFencePrefix[:]):
				fence, err := openSessionFence(value)
				want := sessionFenceKey(fence.routing, fence.generation)
				if err != nil || !bytes.Equal(key, want[:]) {
					return false, errors.Join(err,
						fmt.Errorf("%w: historical session fence", ErrSnapshotArtifact))
				}
			case isExecutionSessionLapseKey(key):
				// The state counts lapse rows; the opened candidate matches
				// each to its session header.
				if _, _, _, err := openExecutionSessionLapseRow(key, value); err != nil {
					return false, errors.Join(err,
						fmt.Errorf("%w: execution-session lapse row", ErrSnapshotArtifact))
				}
			case len(key) == sha256.Size+1 && key[0] == 1:
			case len(key) == sha256.Size+3 && key[0] == 2:
			case len(key) == sha256.Size+1 && key[0] == 3:
				view, err := OpenAuthorityBinding(value)
				want := AuthorityBindingStorageKey(view.Digest)
				if err != nil || !bytes.Equal(key, want[:]) {
					return false, fmt.Errorf("%w: hidden authority binding: %v",
						ErrSnapshotArtifact, err)
				}
			case bytes.Equal(key, routeGateHeadKey):
				if _, err := routegate.OpenHead(value); err != nil {
					return false, errors.Join(err,
						fmt.Errorf("%w: route-gate head", ErrSnapshotArtifact))
				}
				if uncountedSystemRows == nil || *uncountedSystemRows == math.MaxUint64 {
					return false, fmt.Errorf("%w: uncounted system row count", ErrSnapshotArtifactBound)
				}
				*uncountedSystemRows++
			case len(key) == routeGatePinKeyBytes && key[0] == routeGatePinPrefix:
				var identity routegate.Identity
				copy(identity[:], key[1:])
				_, err := routegate.OpenStoredPin(identity, value)
				want, keyErr := routeGatePinStorageKey(identity)
				if err != nil || keyErr != nil || !bytes.Equal(key, want[:]) {
					return false, errors.Join(err, keyErr,
						fmt.Errorf("%w: route-gate pin", ErrSnapshotArtifact))
				}
				if uncountedSystemRows == nil || *uncountedSystemRows == math.MaxUint64 {
					return false, fmt.Errorf("%w: uncounted system row count", ErrSnapshotArtifactBound)
				}
				*uncountedSystemRows++
			case len(key) == routeGateResultKeyBytes && key[0] == routeGateResultPrefix:
				view, err := openRouteGateResult(value)
				want, keyErr := routeGateResultStorageKey(view.SessionDigest, view.Slot)
				if err != nil || keyErr != nil || !bytes.Equal(key, want[:]) {
					return false, errors.Join(err, keyErr,
						fmt.Errorf("%w: route-gate result", ErrSnapshotArtifact))
				}
				if uncountedSystemRows == nil || *uncountedSystemRows == math.MaxUint64 {
					return false, fmt.Errorf("%w: uncounted system row count", ErrSnapshotArtifactBound)
				}
				*uncountedSystemRows++
			case len(key) == transactionControlStorageKeyBytes && key[0] == transactionControlPrefix:
				view, err := OpenTransactionControl(value)
				want, keyErr := view.StorageKey()
				if err != nil || keyErr != nil || !bytes.Equal(key, want[:]) {
					return false, errors.Join(err, keyErr,
						fmt.Errorf("%w: transaction control", ErrSnapshotArtifact))
				}
			case len(key) == transactionPayloadStorageKeyBytes && key[0] == transactionPayloadPrefix:
				view, err := OpenTransactionCoordinatorPayload(value)
				want, keyErr := view.StorageKey()
				if err != nil || keyErr != nil || !bytes.Equal(key, want[:]) {
					return false, errors.Join(err, keyErr,
						fmt.Errorf("%w: transaction payload", ErrSnapshotArtifact))
				}
			case len(key) == transactionManifestKeyBytes && key[0] == transactionManifestPrefix:
				if len(value) < transactionManifestHeaderBytes+recordChecksumLen {
					return false, fmt.Errorf("%w: transaction manifest", ErrSnapshotArtifact)
				}
				count := int(binary.LittleEndian.Uint32(value[32:36]))
				if count <= 0 || count > distributedtxn.MaxManifestPageTargets {
					return false, fmt.Errorf("%w: transaction manifest count", ErrSnapshotArtifact)
				}
				if transactionScratch == nil {
					return false, fmt.Errorf("%w: missing transaction scratch", ErrSnapshotArtifact)
				}
				if transactionScratch.targets == nil {
					transactionScratch.targets = make([]distributedtxn.TransactionTargetRef,
						distributedtxn.MaxManifestPageTargets)
					transactionScratch.identities = make([]byte,
						distributedtxn.MaxManifestPageTargets*distributedtxn.MaxShardIdentityBytes*2)
				}
				view, err := OpenTransactionManifestPageInto(
					value, transactionScratch.targets, transactionScratch.identities,
				)
				want, keyErr := view.StorageKey()
				if err != nil || keyErr != nil || !bytes.Equal(key, want[:]) {
					return false, errors.Join(err, keyErr,
						fmt.Errorf("%w: transaction manifest", ErrSnapshotArtifact))
				}
			case (len(key) == transactionRelationPayloadKeyBytes ||
				len(key) == transactionPagedRelationPayloadKeyBytes) && key[0] == transactionMutationPrefix:
				view, err := OpenTransactionRelationPayload(value)
				want, n, keyErr := view.RowKey()
				if err != nil || keyErr != nil || !bytes.Equal(key, want[:n]) {
					return false, errors.Join(err, keyErr,
						fmt.Errorf("%w: transaction mutation", ErrSnapshotArtifact))
				}
			case isTransactionIntentStorageKey(key):
				view, err := OpenTransactionIntent(value)
				want, keyErr := view.StorageKey()
				if err != nil || keyErr != nil || !bytes.Equal(key, want[:]) {
					return false, errors.Join(err, keyErr,
						fmt.Errorf("%w: transaction intent", ErrSnapshotArtifact))
				}
			case len(key) >= requestledger.FixedStorageKeyBytes && key[0] == requestledger.StoragePrefix:
				if err := validateSnapshotRequestLedgerRow(key, value); err != nil {
					return false, fmt.Errorf("%w: request ledger row: %v", ErrSnapshotArtifact, err)
				}
			case len(key) == requestledger.PlanningExpiryKeyBytes && key[0] == requestledger.PlanningExpiryStoragePrefix:
				index, home, digest, keyErr := requestledger.OpenPlanningExpiryKey(key)
				record, recordErr := requestledger.OpenPlanningExpiryIndex(value)
				if keyErr != nil || recordErr != nil || record.ExpiryAppliedIndex != index ||
					record.Home != home || record.KeyDigest != digest {
					return false, errors.Join(keyErr, recordErr,
						fmt.Errorf("%w: request ledger planning expiry", ErrSnapshotArtifact))
				}
			case len(key) == requestledger.IssuerHighwaterKeyBytes && key[0] == requestledger.IssuerHighwaterStoragePrefix:
				home, issuer, keyErr := requestledger.OpenIssuerHighwaterKey(key)
				record, recordErr := requestledger.OpenIssuerHighwater(value)
				if keyErr != nil || recordErr != nil || record.Home != home || record.IssuerDigest != issuer {
					return false, errors.Join(keyErr, recordErr,
						fmt.Errorf("%w: request ledger issuer high-water", ErrSnapshotArtifact))
				}
			case len(key) == requestledger.IssuerSequenceKeyBytes && key[0] == requestledger.IssuerSequenceStoragePrefix:
				home, issuer, ordinal, keyErr := requestledger.OpenIssuerSequenceKey(key)
				record, recordErr := requestledger.OpenIssuerSequence(value)
				if keyErr != nil || recordErr != nil || record.Home != home ||
					record.IssuerDigest != issuer || record.Sequence != ordinal {
					return false, errors.Join(keyErr, recordErr,
						fmt.Errorf("%w: request ledger issuer sequence", ErrSnapshotArtifact))
				}
			case len(key) == requestledger.OpenRequestKeyBytes && key[0] == requestledger.OpenRequestStoragePrefix:
				if _, _, keyErr := requestledger.OpenOpenRequestKey(key); keyErr != nil ||
					!requestledger.ValidOpenRequestValue(value) {
					return false, errors.Join(keyErr,
						fmt.Errorf("%w: request ledger open-request index", ErrSnapshotArtifact))
				}
			case len(key) == executionPinRecordStorageKeyBytes && key[0] == executionPinRecordPrefix:
				record, err := executionpin.OpenRecord(value)
				want := executionPinRecordStorageKey(record.PinID)
				if err != nil || !bytes.Equal(key, want[:]) || record.Status != executionpin.StatusActive {
					return false, errors.Join(err,
						fmt.Errorf("%w: execution-pin record", ErrSnapshotArtifact))
				}
			case len(key) == executionPinActiveStorageKeyBytes && key[0] == executionPinActivePrefix:
				if len(value) != executionPinActiveValueBytes {
					return false, fmt.Errorf("%w: execution-pin active index", ErrSnapshotArtifact)
				}
			case bytes.Equal(key, manifestOverlayKey[:]):
				// The opened candidate authenticates the overlay against its
				// state and derives the published manifest from it.
				if _, err := openManifestOverlay(value); err != nil {
					return false, errors.Join(err,
						fmt.Errorf("%w: manifest overlay", ErrSnapshotArtifact))
				}
				if uncountedSystemRows == nil || *uncountedSystemRows == math.MaxUint64 {
					return false, fmt.Errorf("%w: uncounted system row count", ErrSnapshotArtifactBound)
				}
				*uncountedSystemRows++
			case bytes.Equal(key, splitCaptureActivationKey[:]):
				// The opened candidate re-validates the row against its state
				// and reattaches the capture through TransitionCaptureFactory.
				// Like route-gate rows, the state document does not count it;
				// it is tallied as uncounted, wherever it sorts.
				if _, err := openSplitCaptureActivation(value); err != nil {
					return false, errors.Join(err,
						fmt.Errorf("%w: split capture activation", ErrSnapshotArtifact))
				}
				if uncountedSystemRows == nil || *uncountedSystemRows == math.MaxUint64 {
					return false, fmt.Errorf("%w: uncounted system row count", ErrSnapshotArtifactBound)
				}
				*uncountedSystemRows++
			default:
				return false, fmt.Errorf("%w: hidden system key", ErrSnapshotArtifact)
			}
		}
		if captureImage != nil {
			*captureImage = hashScratch.captureNext(*captureImage, key, value)
		}
		if visit != nil {
			if err := visit(chunk.Table, key, value); err != nil {
				return false, err
			}
		}
	}
	if cursor != len(payload) {
		return false, fmt.Errorf("%w: trailing chunk payload", ErrSnapshotArtifact)
	}
	if chunk.Table == SnapshotArtifactSystem && !stateRowAlreadySeen && !stateRowSeen {
		return false, fmt.Errorf("%w: first system chunk omits hidden state", ErrSnapshotArtifact)
	}
	return stateRowSeen, nil
}

func validateSnapshotRequestLedgerRow(key, value []byte) error {
	view, err := requestledger.OpenStorageKey(key)
	if err != nil {
		return err
	}
	switch view.Kind {
	case requestledger.StorageHead:
		record, openErr := requestledger.OpenHead(value)
		if openErr != nil || record.KeyDigest != view.Key {
			return errors.Join(openErr, ErrStateCorrupt)
		}
		home, homeErr := requestledger.Home(record.Key)
		if homeErr != nil || home != view.Home {
			return errors.Join(homeErr, ErrStateCorrupt)
		}
	case requestledger.StoragePlanPage:
		record, openErr := requestledger.OpenPlanPage(value)
		if openErr != nil || record.KeyDigest != view.Key || record.Ordinal != view.Ordinal {
			return errors.Join(openErr, ErrStateCorrupt)
		}
	case requestledger.StoragePending:
		var scratch [requestledger.MaxPendingWaveSteps]requestledger.StepRef
		record, openErr := requestledger.OpenPendingWaveInto(value, scratch[:])
		if openErr != nil || record.Key() != view.Key {
			return errors.Join(openErr, ErrStateCorrupt)
		}
	case requestledger.StorageContinuation:
		record, openErr := requestledger.OpenContinuation(value)
		if openErr != nil || record.KeyDigest != view.Key {
			return errors.Join(openErr, ErrStateCorrupt)
		}
	case requestledger.StorageTerminal:
		record, openErr := requestledger.OpenTerminal(value)
		if openErr != nil || record.KeyDigest != view.Key {
			return errors.Join(openErr, ErrStateCorrupt)
		}
	case requestledger.StorageAck:
		record, openErr := requestledger.OpenAck(value)
		if openErr != nil || record.KeyDigest != view.Key {
			return errors.Join(openErr, ErrStateCorrupt)
		}
		home, homeErr := requestledger.Home(record.Key)
		if homeErr != nil || home != view.Home {
			return errors.Join(homeErr, ErrStateCorrupt)
		}
	case requestledger.StoragePayloadChunk:
		record, openErr := requestledger.OpenPayloadChunk(value)
		if openErr != nil || record.KeyDigest != view.Key || record.ContentRoot != view.Content ||
			record.Ordinal != view.Ordinal {
			return errors.Join(openErr, ErrStateCorrupt)
		}
	case requestledger.StoragePayloadBuild:
		record, openErr := requestledger.OpenPayloadBuild(value)
		if openErr != nil || record.KeyDigest != view.Key {
			return errors.Join(openErr, ErrStateCorrupt)
		}
	case requestledger.StoragePrepared:
		record, openErr := requestledger.OpenPreparedTerminal(value)
		if openErr != nil || record.KeyDigest != view.Key {
			return errors.Join(openErr, ErrStateCorrupt)
		}
	case requestledger.StorageSchemaPin:
		record, openErr := requestledger.OpenSchemaPinRelease(value)
		if openErr != nil || record.KeyDigest != view.Key {
			return errors.Join(openErr, ErrStateCorrupt)
		}
	default:
		return ErrStateCorrupt
	}
	return nil
}

func validateSnapshotArtifactFooter(
	footer []byte,
	manifest SnapshotArtifactManifest,
	previousDigest [sha256.Size]byte,
	encodedBeforeFooter uint64,
	stateRowSeen bool,
	uncountedSystemRows uint64,
) error {
	return validateSnapshotArtifactFooterScratch(
		footer, manifest, previousDigest, encodedBeforeFooter, stateRowSeen, uncountedSystemRows, nil,
	)
}

func validateSnapshotArtifactFooterScratch(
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
	var wantDigest [sha256.Size]byte
	if hashScratch != nil {
		wantDigest = hashScratch.digest(snapshotArtifactFooterDomain, footer[:208])
	} else {
		wantDigest = snapshotArtifactDigest(snapshotArtifactFooterDomain, footer[:208])
	}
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
