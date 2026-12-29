package schemaddl

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"os"

	"github.com/thesyncim/vibedb/internal/schemachange"
	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/query"
)

// BuildSchemaDDLShadow copies an immutable snapshot outside serving locks while
// capture retains intervening writes. It reserves private image identities
// durably before creating any files. An interrupted copy restarts at a fresh
// captured cut using only its own unprepared target names. A ready copy is
// reused across process replacement, not rescanned or recopied.
//
// CREATE/DROP INDEX copies all source relations. TRUNCATE builds empty images:
// source writes before its eventual cutover belong to the truncated generation
// and must not be resurrected by replay. The caller must still coordinate an
// exact, bounded cutover; this method never acquires a serving route gate.
func BuildSchemaDDLShadow(host ShadowHost, ctx context.Context, operation [32]byte, text string, maxRecords, maxBytes uint64) (Shadow, error) {
	errs := host.Errors()
	if operation == [32]byte{} || len(text) == 0 || len(text) > MaxSQLBytes {
		return Shadow{}, errs.Conflict
	}
	root, unlock, err := LockShadow(host, ctx)
	if err != nil {
		return Shadow{}, err
	}
	defer unlock()
	source, generation, err := host.ShadowSource()
	if err != nil {
		return Shadow{}, err
	}
	sourceDigest := sha256.Sum256(source)
	if _, pending, err := host.ReadDiscard(root); err != nil || pending {
		return Shadow{}, errors.Join(err, errs.Conflict)
	}
	previous, found, err := ReadShadowRecord(host, root)
	if err != nil {
		return Shadow{}, err
	}
	if found && (previous.Shadow.Operation != operation || previous.SQL != text || previous.SourceDigest != sourceDigest || previous.SourceGeneration != generation) {
		return Shadow{}, errs.Conflict
	}
	if old, exists, err := host.ReadBuildRecord(root); err != nil || exists && (!old.Ready || !old.NoOp && old.SchemaGeneration > generation) {
		return Shadow{}, errors.Join(err, errs.Conflict)
	}
	// Reject invalid SQL before installing capture or reserving storage.
	statement, err := query.PrepareDML(text)
	if err != nil {
		return Shadow{}, err
	}
	defer statement.Release()
	truncate, noOp, err := host.LowerShadowDDL(source, statement)
	if err != nil || noOp {
		return Shadow{Operation: operation, NoOp: noOp}, err
	}
	plan := ShadowPlan(text, sourceDigest)
	d, err := BeginSchemaCapture(host, ctx, operation, plan, maxRecords, maxBytes)
	if err != nil || d.Abort != schemachange.NotAborted {
		return Shadow{}, errors.Join(err, errs.Conflict)
	}
	if found && previous.Capture != d.Config {
		return Shadow{}, errs.Conflict
	}
	if found && previous.Ready {
		return previous.Shadow, nil
	}
	host.RLock()
	capture := host.SchemaCapture()
	host.RUnlock()
	record := ShadowRecord{
		Version:          1,
		SQL:              text,
		SourceDigest:     sourceDigest,
		SourceGeneration: generation,
		Capture:          d.Config,
		Truncate:         truncate,
		Shadow:           Shadow{Operation: operation},
	}
	onReserve := func(catalog []byte, cursor schemachange.Cursor) error {
		record.Shadow.Catalog = catalog
		record.Shadow.Snapshot = cursor
		record.Shadow.Cursor = cursor
		if err := WriteShadowRecord(host, root, record); err != nil {
			return err
		}
		return host.ShadowFault("copy-reserved")
	}
	imageCatalog, imageNoOp, err := host.BuildShadowImage(
		ctx,
		d.Base.Publication.Applied,
		text,
		source,
		capture,
		found,
		previous.Shadow.Catalog,
		onReserve,
	)
	if err != nil {
		return Shadow{}, err
	}
	if imageNoOp || !bytes.Equal(imageCatalog, record.Shadow.Catalog) {
		return Shadow{}, errs.Conflict
	}
	record.Ready = true
	if err := host.ShadowFault("copy-ready"); err != nil {
		return Shadow{}, err
	}
	if err := WriteShadowRecord(host, root, record); err != nil {
		// Preserve the reserved files: pending or ready may be the durable
		// winner. Retrying a pending copy never overwrites prepared images.
		return Shadow{}, err
	}
	return record.Shadow, nil
}

// ShadowPlan computes the deterministic plan digest binding SQL text to the
// source catalog digest.
func ShadowPlan(text string, source [32]byte) [32]byte {
	h := sha256.New()
	_, _ = h.Write(ShadowDomain)
	_, _ = h.Write(source[:])
	_, _ = h.Write([]byte(text))
	var digest [32]byte
	_ = h.Sum(digest[:0])
	return digest
}

// LockShadow acquires the nonblocking, shard-local DDL ownership lock without
// taking any serving/write lock.
func LockShadow(host CaptureHost, ctx context.Context) (*os.Root, func(), error) {
	errs := host.Errors()
	if !host.Valid() || ctx == nil {
		return nil, nil, errs.Closed
	}
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	root, err := os.OpenRoot(host.DataDir())
	if err != nil {
		return nil, nil, err
	}
	lock, err := host.OpenRegular(root, JournalName+".lock", os.O_RDWR|os.O_CREATE)
	if err == nil {
		err = storeio.LockWriter(lock)
	}
	if err != nil {
		if lock != nil {
			_ = lock.Close()
		}
		_ = root.Close()
		return nil, nil, err
	}
	// Nonblocking, shard-local DDL ownership; never a serving/write lock.
	return root, func() { storeio.UnlockWriter(lock); _ = lock.Close(); _ = root.Close() }, nil
}
