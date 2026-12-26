package replicatedstate

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"github.com/pierrec/lz4/v4"
	"github.com/thesyncim/vibedb/internal/replication"
	"io"
	"math"
	"unicode/utf8"
)

// WriteSnapshotArtifact writes a deterministic, bounded-memory artifact for
// snapshot. It does not close snapshot or w. Once w reports an error, the
// caller must discard or truncate the partial artifact.
func WriteSnapshotArtifact(
	w io.Writer,
	snapshot *ReadSnapshot,
	options SnapshotArtifactOptions,
) (SnapshotArtifactManifest, error) {
	if w == nil || snapshot == nil {
		return SnapshotArtifactManifest{}, fmt.Errorf("%w: nil writer or snapshot", ErrSnapshotArtifact)
	}
	target, err := normalizeSnapshotArtifactOptions(options)
	if err != nil {
		return SnapshotArtifactManifest{}, err
	}
	if options.AsOf != nil {
		if err := options.AsOf.checkArtifactSnapshot(snapshot); err != nil {
			return SnapshotArtifactManifest{}, err
		}
	}
	payload := options.PayloadBuffer
	if payload == nil {
		payload = make([]byte, 0, target)
	} else {
		if cap(payload) < target {
			return SnapshotArtifactManifest{}, fmt.Errorf(
				"%w: payload-buffer capacity %d below target %d",
				ErrSnapshotArtifactBound, cap(payload), target,
			)
		}
		payload = payload[:0]
	}
	hashScratch := snapshotSHA256Pool.Get().(*snapshotSHA256Scratch)
	defer snapshotSHA256Pool.Put(hashScratch)
	stateEnvelope, err := AppendState(hashScratch.stateBuf[:0], snapshot.state)
	if err != nil {
		return SnapshotArtifactManifest{}, fmt.Errorf("%w: state envelope: %v", ErrSnapshotArtifact, err)
	}
	if len(snapshot.relations) == 0 {
		return SnapshotArtifactManifest{}, ErrInconsistentSnapshot
	}
	bundle := len(snapshot.relations) > 1
	var relBuf [1]SnapshotArtifactRelation
	var relations []SnapshotArtifactRelation
	if !bundle && len(snapshot.relations) == 1 {
		relations = relBuf[:1]
	} else {
		relations = make([]SnapshotArtifactRelation, len(snapshot.relations))
	}
	for i := range snapshot.relations {
		relation := &snapshot.relations[i]
		relations[i] = SnapshotArtifactRelation{
			Relation: relation.id, Kind: relation.kind, Table: []byte(relation.name),
		}
	}
	headerRelations := relations
	headerManifestDigest := snapshot.manifestDigest
	if !bundle {
		headerRelations = nil
		headerManifestDigest = [sha256.Size]byte{}
	}
	chunkLimit := uint32(legacySnapshotArtifactChunkBytes)
	if snapshot.captureName != "" || target > legacySnapshotArtifactChunkBytes {
		chunkLimit = MaxSnapshotArtifactChunkBytes
	}
	header, headerDigest, err := appendSnapshotArtifactHeaderWithLimit(
		hashScratch.headerBuf[:0], stateEnvelope, snapshot.userName, target, headerManifestDigest, headerRelations, bundle, chunkLimit, hashScratch,
	)
	if err != nil {
		return SnapshotArtifactManifest{}, err
	}
	if err := writeSnapshotArtifactBytes(w, header); err != nil {
		return SnapshotArtifactManifest{}, err
	}
	var lz4Scratch *snapshotLZ4Scratch
	if options.CompressLZ4 {
		lz4Scratch = snapshotLZ4Pool.Get().(*snapshotLZ4Scratch)
		defer snapshotLZ4Pool.Put(lz4Scratch)
	}
	var uct1Scratch *SnapshotUCT1Scratch
	if options.CompressUCT1 {
		uct1Scratch = snapshotUCT1Pool.Get().(*SnapshotUCT1Scratch)
		defer func() {
			if cap(uct1Scratch.encoded) <= snapshotMaxPooledDecompressBytes {
				snapshotUCT1Pool.Put(uct1Scratch)
			}
		}()
	}
	writer := snapshotArtifactWriter{
		w: w, target: target, payload: payload,
		compressLZ4: options.CompressLZ4, compressUCT1: options.CompressUCT1,
		lz4Scratch: lz4Scratch, uct1Scratch: uct1Scratch, hashScratch: hashScratch,
		encodedBytes: uint64(len(header)), headerDigest: headerDigest,
		previousDigest: headerDigest, bundle: bundle,
	}
	writer.captureImage = snapshotArtifactEmptyCaptureImageDigest()
	if err := writer.writeTable(SnapshotArtifactSystem, snapshot.RangeSystem); err != nil {
		return SnapshotArtifactManifest{}, err
	}
	for i := range snapshot.relations {
		relation := &snapshot.relations[i]
		user, ok := snapshot.Relation(relation.id)
		if !ok || user == nil {
			return SnapshotArtifactManifest{}, ErrInconsistentSnapshot
		}
		writer.relation = 0
		if bundle {
			writer.relation = relation.id
		}
		writer.relationKind = relation.kind
		writer.locatorCount = relation.globalIndex.LocatorCount
		writer.image, err = newCanonicalImageHasher(
			relation.name, relation.target.Validation,
			relation.target.ValidationDigest, relation.target.Validator,
		)
		if err != nil {
			return SnapshotArtifactManifest{}, err
		}
		before := writer.userRows
		rows := user.RangeDocuments
		if options.AsOf != nil {
			if undo := options.AsOf.artifactUndo(relation.id); len(undo) != 0 {
				rows = options.AsOf.relationRows(user.RangeDocuments, undo)
			}
		}
		if err := writer.writeTable(SnapshotArtifactUser, rows); err != nil {
			return SnapshotArtifactManifest{}, err
		}
		relations[i].Rows = writer.userRows - before
		relations[i].ImageDigest = writer.image.sum()
		if bundle {
			if err := writer.writeRelationCertificate(relations[i]); err != nil {
				return SnapshotArtifactManifest{}, err
			}
		}
	}
	writer.relation = 0
	writer.relationKind = 0
	writer.locatorCount = 0
	if err := writer.writeTable(SnapshotArtifactCapture, snapshot.RangeCapture); err != nil {
		return SnapshotArtifactManifest{}, err
	}
	imageDigest := canonicalBundleImageDigest(relations)
	captureImageDigest := writer.captureImage
	digest, err := writer.writeFooter(imageDigest, captureImageDigest)
	if err != nil {
		return SnapshotArtifactManifest{}, err
	}
	return SnapshotArtifactManifest{
		State: cloneState(snapshot.state), UserTable: []byte(snapshot.userName),
		Bundle: bundle, Relations: func() []SnapshotArtifactRelation {
			if !bundle {
				return nil
			}
			return relations
		}(),
		RelationManifestDigest: func() [sha256.Size]byte {
			if bundle {
				return snapshot.manifestDigest
			}
			return [sha256.Size]byte{}
		}(),
		TargetChunkBytes: uint32(target), Chunks: writer.chunks,
		SystemRows: writer.systemRows, UserRows: writer.userRows, CaptureRows: writer.captureRows,
		PayloadBytes: writer.payloadBytes, EncodedBytes: writer.encodedBytes,
		HeaderDigest: headerDigest, LastChunkDigest: writer.previousDigest,
		ImageDigest: imageDigest, CaptureImageDigest: captureImageDigest, Digest: digest,
	}, nil
}

func normalizeSnapshotArtifactOptions(options SnapshotArtifactOptions) (int, error) {
	target := options.TargetChunkBytes
	if target == 0 {
		target = DefaultSnapshotArtifactChunkBytes
	}
	if target < MinSnapshotArtifactChunkBytes || target > MaxSnapshotArtifactChunkBytes {
		return 0, fmt.Errorf("%w: target chunk bytes %d", ErrSnapshotArtifactBound, target)
	}
	return target, nil
}

func makeSnapshotArtifactHeader(
	stateEnvelope []byte,
	userName string,
	target int,
) ([]byte, [sha256.Size]byte, error) {
	return makeSnapshotArtifactHeaderForRelations(
		stateEnvelope, userName, target, [sha256.Size]byte{}, nil, false,
	)
}

func makeSnapshotArtifactHeaderForRelations(
	stateEnvelope []byte,
	userName string,
	target int,
	manifestDigest [sha256.Size]byte,
	relations []SnapshotArtifactRelation,
	bundle bool,
) ([]byte, [sha256.Size]byte, error) {
	return makeSnapshotArtifactHeaderWithLimit(stateEnvelope, userName, target, manifestDigest, relations, bundle, legacySnapshotArtifactChunkBytes)
}

// The declared ceiling is already authenticated by the header digest. Accept
// exactly the two supported profiles, retaining old artifacts and cursors byte
// for byte rather than changing a global constant in their identity grammar.
func matchSnapshotArtifactHeaderForRelations(
	stateEnvelope []byte, userName string, target int, manifestDigest [sha256.Size]byte,
	relations []SnapshotArtifactRelation, bundle bool, expected [sha256.Size]byte,
) ([]byte, [sha256.Size]byte, error) {
	hashScratch := snapshotSHA256Pool.Get().(*snapshotSHA256Scratch)
	defer snapshotSHA256Pool.Put(hashScratch)
	for _, limit := range [2]uint32{legacySnapshotArtifactChunkBytes, MaxSnapshotArtifactChunkBytes} {
		header, digest, err := appendSnapshotArtifactHeaderWithLimit(
			nil, stateEnvelope, userName, target, manifestDigest, relations, bundle, limit, hashScratch,
		)
		if err == nil && digest == expected {
			return header, digest, nil
		}
	}
	return nil, [sha256.Size]byte{}, fmt.Errorf("%w: header identity", ErrSnapshotArtifact)
}

func matchSnapshotArtifactHeaderMeta(
	stateEnvelope []byte, userName string, target int, manifestDigest [sha256.Size]byte,
	relations []SnapshotArtifactRelation, bundle bool, expected [sha256.Size]byte,
) (uint32, uint64, [sha256.Size]byte, error) {
	hashScratch := snapshotSHA256Pool.Get().(*snapshotSHA256Scratch)
	defer snapshotSHA256Pool.Put(hashScratch)
	for _, limit := range [2]uint32{legacySnapshotArtifactChunkBytes, MaxSnapshotArtifactChunkBytes} {
		header, digest, err := appendSnapshotArtifactHeaderWithLimit(
			hashScratch.headerBuf[:0], stateEnvelope, userName, target, manifestDigest, relations, bundle, limit, hashScratch,
		)
		if err == nil && digest == expected {
			return limit, uint64(len(header)), digest, nil
		}
	}
	return 0, 0, [sha256.Size]byte{}, fmt.Errorf("%w: header identity", ErrSnapshotArtifact)
}

func makeSnapshotArtifactHeaderWithLimit(
	stateEnvelope []byte, userName string, target int, manifestDigest [sha256.Size]byte,
	relations []SnapshotArtifactRelation, bundle bool, chunkLimit uint32,
) ([]byte, [sha256.Size]byte, error) {
	hashScratch := snapshotSHA256Pool.Get().(*snapshotSHA256Scratch)
	defer snapshotSHA256Pool.Put(hashScratch)
	return appendSnapshotArtifactHeaderWithLimit(
		nil, stateEnvelope, userName, target, manifestDigest, relations, bundle, chunkLimit, hashScratch,
	)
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
			if relation.Relation != replication.RelationID(i+1) ||
				(relation.Kind != RelationJSON && relation.Kind != RelationGlobalIndex) ||
				len(relation.Table) == 0 || len(relation.Table) > replication.MaxIdentityBytes ||
				!utf8.Valid(relation.Table) || bytes.IndexByte(relation.Table, 0) >= 0 ||
				bytes.Equal(relation.Table, []byte(systemTableName)) ||
				relation.Rows != 0 || relation.ImageDigest != ([sha256.Size]byte{}) {
				return nil, [sha256.Size]byte{}, fmt.Errorf("%w: relation header %d", ErrSnapshotArtifact, i+1)
			}
			for prior := 0; prior < i; prior++ {
				if bytes.Equal(relation.Table, relations[prior].Table) {
					return nil, [sha256.Size]byte{}, fmt.Errorf("%w: duplicate relation header", ErrSnapshotArtifact)
				}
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

func (w *snapshotArtifactWriter) writeTable(
	collection SnapshotArtifactTable,
	rangeRows func(func(key, value []byte) error) error,
) error {
	if err := w.flush(); err != nil {
		return err
	}
	w.collection = collection
	err := rangeRows(func(key, value []byte) error {
		if collection == SnapshotArtifactUser {
			if w.relationKind == RelationGlobalIndex &&
				!validGlobalIndexLocator(value, w.locatorCount) {
				return ErrSchemaProfile
			}
			if err := w.image.add(key, value); err != nil {
				return err
			}
		}
		if collection == SnapshotArtifactCapture {
			w.captureImage = snapshotArtifactCaptureImageNext(w.captureImage, key, value)
		}
		rowBytes, ok := snapshotArtifactRowBytes(collection, key, value)
		if !ok {
			return fmt.Errorf("%w: row", ErrSnapshotArtifactBound)
		}
		if len(w.payload) != 0 && rowBytes > w.target-len(w.payload) {
			if err := w.flush(); err != nil {
				return err
			}
		}
		if rowBytes > w.target {
			return w.writeExceptionalRow(key, value, rowBytes)
		}
		w.payload = binary.LittleEndian.AppendUint32(w.payload, uint32(len(key)))
		w.payload = binary.LittleEndian.AppendUint32(w.payload, uint32(len(value)))
		w.payload = append(w.payload, key...)
		w.payload = append(w.payload, value...)
		if w.chunkRows == math.MaxUint32 {
			return fmt.Errorf("%w: rows per chunk", ErrSnapshotArtifactBound)
		}
		w.chunkRows++
		return nil
	})
	if err != nil {
		return err
	}
	return w.flush()
}

func snapshotArtifactRowBytes(collection SnapshotArtifactTable, key, value []byte) (int, bool) {
	maxValueBytes := snapshotArtifactMaxValueBytes(collection)
	if len(key) == 0 || len(key) > replication.MaxMutationKeyBytes ||
		len(value) == 0 || uint64(len(value)) > maxValueBytes {
		return 0, false
	}
	rowBytes := snapshotArtifactRowHeaderBytes + len(key) + len(value)
	return rowBytes, rowBytes <= MaxSnapshotArtifactChunkBytes
}

func (w *snapshotArtifactWriter) flush() error {
	if len(w.payload) == 0 {
		if w.chunkRows != 0 {
			return fmt.Errorf("%w: empty buffered chunk", ErrSnapshotArtifact)
		}
		return nil
	}
	rawLen := len(w.payload)
	wirePayload := w.payload
	flags := uint8(0)
	uncompressedLen := uint32(0)
	if w.compressLZ4 && rawLen > 64 {
		ls := w.lz4Scratch
		if ls == nil {
			ls = snapshotLZ4Pool.Get().(*snapshotLZ4Scratch)
			w.lz4Scratch = ls
		}
		bound := lz4.CompressBlockBound(rawLen)
		if cap(ls.compressed) < bound {
			ls.compressed = make([]byte, bound)
		} else {
			ls.compressed = ls.compressed[:bound]
		}
		n, compErr := ls.compressor.CompressBlock(w.payload, ls.compressed)
		if compErr == nil && n > 0 && n < rawLen {
			wirePayload = ls.compressed[:n]
			flags = snapshotArtifactChunkFlagLZ4
			uncompressedLen = uint32(rawLen)
		}
	}
	if w.compressUCT1 && rawLen > 64 {
		us := w.uct1Scratch
		if us == nil {
			us = snapshotUCT1Pool.Get().(*SnapshotUCT1Scratch)
			w.uct1Scratch = us
		}
		enc, uErr := EncodeSnapshotChunkUCT1(us.encoded[:0], w.payload, w.chunkRows, us)
		if uErr == nil {
			us.encoded = enc
			if len(enc) > 0 && len(enc) < len(wirePayload) {
				wirePayload = enc
				flags = snapshotArtifactChunkFlagUCT1
				uncompressedLen = uint32(rawLen)
			}
		}
	}
	total, err := w.prepareChunkWithFlags(len(wirePayload), w.chunkRows, flags, uncompressedLen)
	if err != nil {
		return err
	}
	if w.hashScratch != nil {
		w.chunkDigest = w.hashScratch.digestParts(
			snapshotArtifactChunkDomain,
			w.chunkHeader[:],
			wirePayload,
		)
	} else {
		w.chunkDigest = snapshotArtifactDigestParts(
			snapshotArtifactChunkDomain,
			w.chunkHeader[:],
			wirePayload,
		)
	}
	if err := writeSnapshotArtifactBytes(w.w, w.chunkHeader[:]); err != nil {
		return err
	}
	if err := writeSnapshotArtifactBytes(w.w, wirePayload); err != nil {
		return err
	}
	if err := writeSnapshotArtifactBytes(w.w, w.chunkDigest[:]); err != nil {
		return err
	}
	w.commitChunk(len(wirePayload), w.chunkRows, total, w.chunkDigest)
	w.payload = w.payload[:0]
	w.chunkRows = 0
	return nil
}

func (w *snapshotArtifactWriter) writeExceptionalRow(
	key []byte,
	value []byte,
	rowBytes int,
) error {
	actualRowBytes, validRow := snapshotArtifactRowBytes(w.collection, key, value)
	if len(w.payload) != 0 || w.chunkRows != 0 || rowBytes <= w.target ||
		!validRow || actualRowBytes != rowBytes {
		return fmt.Errorf("%w: exceptional row state", ErrSnapshotArtifact)
	}
	total, err := w.prepareChunk(rowBytes, 1)
	if err != nil {
		return err
	}
	binary.LittleEndian.PutUint32(w.rowHeader[0:4], uint32(len(key)))
	binary.LittleEndian.PutUint32(w.rowHeader[4:8], uint32(len(value)))
	hs := w.hashScratch
	if hs == nil {
		hs = snapshotSHA256Pool.Get().(*snapshotSHA256Scratch)
		defer snapshotSHA256Pool.Put(hs)
	}
	hs.h.Reset()
	_, _ = hs.h.Write(snapshotArtifactChunkDomain)
	_, _ = hs.h.Write(w.chunkHeader[:])
	_, _ = hs.h.Write(w.rowHeader[:])
	_, _ = hs.h.Write(key)
	_, _ = hs.h.Write(value)
	hs.h.Sum(hs.sum[:0])
	w.chunkDigest = hs.sum
	if err := writeSnapshotArtifactBytes(w.w, w.chunkHeader[:]); err != nil {
		return err
	}
	if err := writeSnapshotArtifactBytes(w.w, w.rowHeader[:]); err != nil {
		return err
	}
	if err := writeSnapshotArtifactBytes(w.w, key); err != nil {
		return err
	}
	if err := writeSnapshotArtifactBytes(w.w, value); err != nil {
		return err
	}
	if err := writeSnapshotArtifactBytes(w.w, w.chunkDigest[:]); err != nil {
		return err
	}
	w.commitChunk(rowBytes, 1, total, w.chunkDigest)
	return nil
}

func (w *snapshotArtifactWriter) writeRelationCertificate(
	relation SnapshotArtifactRelation,
) error {
	if !w.bundle || relation.Relation == 0 || relation.Relation != w.relation ||
		relation.Kind != w.relationKind || relation.ImageDigest == ([sha256.Size]byte{}) ||
		len(w.payload) != 0 || w.chunkRows != 0 ||
		w.encodedBytes > math.MaxUint64-snapshotArtifactRelationBytes {
		return fmt.Errorf("%w: relation certificate state", ErrSnapshotArtifact)
	}
	clear(w.relationRecord[:])
	copy(w.relationRecord[0:8], snapshotArtifactRelationMagic[:])
	binary.LittleEndian.PutUint16(w.relationRecord[8:10], snapshotArtifactFormat)
	binary.LittleEndian.PutUint16(w.relationRecord[10:12], snapshotArtifactRelationBytes)
	binary.LittleEndian.PutUint32(w.relationRecord[12:16], snapshotArtifactRelationBytes)
	binary.LittleEndian.PutUint16(w.relationRecord[16:18], uint16(relation.Relation))
	w.relationRecord[18] = byte(relation.Kind)
	binary.LittleEndian.PutUint64(w.relationRecord[24:32], relation.Rows)
	copy(w.relationRecord[32:64], relation.ImageDigest[:])
	copy(w.relationRecord[64:96], w.previousDigest[:])
	var digest [sha256.Size]byte
	if w.hashScratch != nil {
		digest = w.hashScratch.digest(snapshotArtifactRelationDomain, w.relationRecord[:96])
	} else {
		digest = snapshotArtifactDigest(snapshotArtifactRelationDomain, w.relationRecord[:96])
	}
	copy(w.relationRecord[96:128], digest[:])
	if err := writeSnapshotArtifactBytes(w.w, w.relationRecord[:]); err != nil {
		return err
	}
	w.encodedBytes += snapshotArtifactRelationBytes
	w.previousDigest = digest
	return nil
}

func (w *snapshotArtifactWriter) prepareChunk(
	payloadBytes int,
	rows uint32,
) (int, error) {
	return w.prepareChunkWithFlags(payloadBytes, rows, 0, 0)
}

func (w *snapshotArtifactWriter) prepareChunkWithFlags(
	payloadBytes int,
	rows uint32,
	flags uint8,
	uncompressedBytes uint32,
) (int, error) {
	clear(w.chunkHeader[:])
	if rows == 0 || payloadBytes <= 0 ||
		payloadBytes > MaxSnapshotArtifactChunkBytes || w.chunks == math.MaxUint64 {
		return 0, fmt.Errorf("%w: chunk counters", ErrSnapshotArtifactBound)
	}
	rowCount := uint64(rows)
	switch w.collection {
	case SnapshotArtifactSystem:
		if w.systemRows > math.MaxUint64-rowCount {
			return 0, fmt.Errorf("%w: system rows", ErrSnapshotArtifactBound)
		}
	case SnapshotArtifactUser:
		if w.userRows > math.MaxUint64-rowCount {
			return 0, fmt.Errorf("%w: user rows", ErrSnapshotArtifactBound)
		}
	case SnapshotArtifactCapture:
		if w.captureRows > math.MaxUint64-rowCount {
			return 0, fmt.Errorf("%w: capture rows", ErrSnapshotArtifactBound)
		}
	default:
		return 0, fmt.Errorf("%w: chunk collection", ErrSnapshotArtifactBound)
	}
	total := snapshotArtifactChunkHeaderBytes + payloadBytes + sha256.Size
	if uint64(total) > math.MaxUint32 ||
		w.payloadBytes > math.MaxUint64-uint64(payloadBytes) ||
		w.encodedBytes > math.MaxUint64-uint64(total) {
		return 0, fmt.Errorf("%w: artifact counters", ErrSnapshotArtifactBound)
	}
	copy(w.chunkHeader[0:8], snapshotArtifactChunkMagic[:])
	binary.LittleEndian.PutUint16(w.chunkHeader[8:10], snapshotArtifactFormat)
	binary.LittleEndian.PutUint16(w.chunkHeader[10:12], snapshotArtifactChunkHeaderBytes)
	binary.LittleEndian.PutUint32(w.chunkHeader[12:16], uint32(total))
	binary.LittleEndian.PutUint64(w.chunkHeader[16:24], w.chunks)
	w.chunkHeader[24] = byte(w.collection)
	w.chunkHeader[25] = flags
	if w.collection == SnapshotArtifactUser {
		binary.LittleEndian.PutUint16(w.chunkHeader[26:28], uint16(w.relation))
	}
	binary.LittleEndian.PutUint32(w.chunkHeader[28:32], rows)
	binary.LittleEndian.PutUint32(w.chunkHeader[32:36], uint32(payloadBytes))
	if flags == snapshotArtifactChunkFlagLZ4 || flags == snapshotArtifactChunkFlagUCT1 {
		binary.LittleEndian.PutUint32(w.chunkHeader[36:40], uncompressedBytes)
	}
	copy(w.chunkHeader[48:80], w.previousDigest[:])
	return total, nil
}

func (w *snapshotArtifactWriter) commitChunk(
	payloadBytes int,
	rows uint32,
	total int,
	digest [sha256.Size]byte,
) {
	if w.collection == SnapshotArtifactSystem {
		w.systemRows += uint64(rows)
	} else if w.collection == SnapshotArtifactUser {
		w.userRows += uint64(rows)
	} else {
		w.captureRows += uint64(rows)
	}
	w.payloadBytes += uint64(payloadBytes)
	w.encodedBytes += uint64(total)
	w.chunks++
	w.previousDigest = digest
}

func (w *snapshotArtifactWriter) writeFooter(
	imageDigest [sha256.Size]byte,
	captureImageDigest [sha256.Size]byte,
) ([sha256.Size]byte, error) {
	if w.encodedBytes > math.MaxUint64-snapshotArtifactFooterBytes {
		return [sha256.Size]byte{}, fmt.Errorf("%w: artifact bytes", ErrSnapshotArtifactBound)
	}
	totalBytes := w.encodedBytes + snapshotArtifactFooterBytes
	footer, digest := makeSnapshotArtifactFooterWithScratch(
		w.chunks, w.systemRows, w.userRows, w.captureRows, w.payloadBytes, totalBytes,
		w.previousDigest, w.headerDigest, imageDigest, captureImageDigest, w.hashScratch,
	)
	if err := writeSnapshotArtifactBytes(w.w, footer[:]); err != nil {
		return [sha256.Size]byte{}, err
	}
	w.encodedBytes = totalBytes
	return digest, nil
}

func makeSnapshotArtifactFooter(
	chunks uint64,
	systemRows uint64,
	userRows uint64,
	captureRows uint64,
	payloadBytes uint64,
	totalBytes uint64,
	lastChunkDigest [sha256.Size]byte,
	headerDigest [sha256.Size]byte,
	imageDigest [sha256.Size]byte,
	captureImageDigest [sha256.Size]byte,
) ([snapshotArtifactFooterBytes]byte, [sha256.Size]byte) {
	return makeSnapshotArtifactFooterWithScratch(
		chunks, systemRows, userRows, captureRows, payloadBytes, totalBytes,
		lastChunkDigest, headerDigest, imageDigest, captureImageDigest, nil,
	)
}

func makeSnapshotArtifactFooterWithScratch(
	chunks uint64,
	systemRows uint64,
	userRows uint64,
	captureRows uint64,
	payloadBytes uint64,
	totalBytes uint64,
	lastChunkDigest [sha256.Size]byte,
	headerDigest [sha256.Size]byte,
	imageDigest [sha256.Size]byte,
	captureImageDigest [sha256.Size]byte,
	hashScratch *snapshotSHA256Scratch,
) ([snapshotArtifactFooterBytes]byte, [sha256.Size]byte) {
	var footer [snapshotArtifactFooterBytes]byte
	copy(footer[0:8], snapshotArtifactFooterMagic[:])
	binary.LittleEndian.PutUint16(footer[8:10], snapshotArtifactFormat)
	binary.LittleEndian.PutUint16(footer[10:12], snapshotArtifactFooterBytes)
	binary.LittleEndian.PutUint32(footer[12:16], snapshotArtifactFooterBytes)
	binary.LittleEndian.PutUint64(footer[16:24], chunks)
	binary.LittleEndian.PutUint64(footer[24:32], chunks)
	binary.LittleEndian.PutUint64(footer[32:40], systemRows)
	binary.LittleEndian.PutUint64(footer[40:48], userRows)
	binary.LittleEndian.PutUint64(footer[48:56], captureRows)
	binary.LittleEndian.PutUint64(footer[56:64], payloadBytes)
	binary.LittleEndian.PutUint64(footer[64:72], totalBytes)
	copy(footer[72:104], lastChunkDigest[:])
	copy(footer[104:136], headerDigest[:])
	copy(footer[136:168], imageDigest[:])
	copy(footer[168:200], captureImageDigest[:])
	var digest [sha256.Size]byte
	if hashScratch != nil {
		digest = hashScratch.digest(snapshotArtifactFooterDomain, footer[:208])
	} else {
		digest = snapshotArtifactDigest(snapshotArtifactFooterDomain, footer[:208])
	}
	copy(footer[208:240], digest[:])
	return footer, digest
}

func snapshotArtifactEncodedBytes(
	headerBytes uint64,
	chunks uint64,
	payloadBytes uint64,
	withFooter bool,
) (uint64, bool) {
	return snapshotArtifactEncodedBytesWithRelations(
		headerBytes, chunks, payloadBytes, 0, withFooter,
	)
}

func snapshotArtifactEncodedBytesWithRelations(
	headerBytes uint64,
	chunks uint64,
	payloadBytes uint64,
	relationCertificates uint64,
	withFooter bool,
) (uint64, bool) {
	const chunkOverhead = uint64(snapshotArtifactChunkHeaderBytes + sha256.Size)
	if headerBytes == 0 || chunks > math.MaxUint64/chunkOverhead ||
		relationCertificates > math.MaxUint64/snapshotArtifactRelationBytes {
		return 0, false
	}
	total := chunks*chunkOverhead + relationCertificates*snapshotArtifactRelationBytes
	if total < chunks*chunkOverhead {
		return 0, false
	}
	if headerBytes > math.MaxUint64-total {
		return 0, false
	}
	total += headerBytes
	if payloadBytes > math.MaxUint64-total {
		return 0, false
	}
	total += payloadBytes
	if withFooter {
		if total > math.MaxUint64-snapshotArtifactFooterBytes {
			return 0, false
		}
		total += snapshotArtifactFooterBytes
	}
	return total, true
}
