package schemaddl

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"io"
	"os"

	"github.com/thesyncim/vibedb/internal/schemachange"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson"
)

// ValidateShadowRecord checks canonical invariants of a ShadowRecord using the
// host catalog-image validator and conflict sentinel error.
func ValidateShadowRecord(
	r ShadowRecord,
	validateCatalogImage func([]byte) (uint64, error),
	conflictErr error,
) error {
	c, s := r.Capture, r.Shadow
	if r.Version != 1 || r.SQL == "" || len(r.SQL) > MaxSQLBytes || r.SourceDigest == [32]byte{} ||
		r.SourceGeneration == 0 || r.SourceGeneration == ^uint64(0) || s.Operation == [32]byte{} || s.NoOp ||
		c.Operation != s.Operation || c.PlanDigest != ShadowPlan(r.SQL, r.SourceDigest) ||
		c.Validate() != nil || c.SchemaGeneration != r.SourceGeneration {
		return conflictErr
	}
	statement, err := query.PrepareDML(r.SQL)
	if err != nil {
		return errors.Join(err, conflictErr)
	}
	defer statement.Release()
	kind := statement.Tree().Kind
	if kind != sqlast.KindAlterTable && kind != sqlast.KindCreateIndex && kind != sqlast.KindDropIndex && kind != sqlast.KindTruncate ||
		r.Truncate != (kind == sqlast.KindTruncate) {
		return conflictErr
	}
	for _, cursor := range []schemachange.Cursor{s.Snapshot, s.Cursor} {
		p := cursor.Publication
		if cursor.Digest == [32]byte{} || p.Applied == 0 || p.Applied == ^uint64(0) || p.Term == 0 ||
			p.EntryDigest == [32]byte{} || p.DataDigest == [32]byte{} || p.Ownership == 0 || p.Route == 0 || p.Routing == 0 {
			return conflictErr
		}
	}
	if s.Cursor.Publication.Applied < s.Snapshot.Publication.Applied ||
		s.Cursor.Publication.Applied == s.Snapshot.Publication.Applied && s.Cursor != s.Snapshot ||
		s.Cursor.Publication.Term < s.Snapshot.Publication.Term ||
		s.Cursor.Publication.Ownership != s.Snapshot.Publication.Ownership ||
		s.Cursor.Publication.Route != s.Snapshot.Publication.Route || s.Cursor.Publication.Routing != s.Snapshot.Publication.Routing ||
		!r.Ready && s.Cursor != s.Snapshot {
		return conflictErr
	}
	schemaGen, err := validateCatalogImage(s.Catalog)
	if err != nil || schemaGen != r.SourceGeneration+1 {
		return errors.Join(err, conflictErr)
	}
	return nil
}

// ReadRecord loads and verifies a domain-separated canonical vibejson record.
func ReadRecord[T any](
	root *os.Root,
	name string,
	domain []byte,
	openRegular func(*os.Root, string, int) (*os.File, error),
	syncDir func(*os.Root, string) error,
	validate func(T) error,
	conflictErr error,
) (T, bool, error) {
	var record T
	file, err := openRegular(root, name, os.O_RDONLY)
	if os.IsNotExist(err) {
		return record, false, nil
	}
	if err != nil {
		return record, false, err
	}
	raw, err := io.ReadAll(io.LimitReader(file, JournalMaxBytes+1))
	if err == nil {
		err = file.Sync()
	}
	err = errors.Join(err, file.Close())
	if err != nil {
		return record, false, err
	}
	if len(raw) <= sha256.Size || len(raw) > JournalMaxBytes {
		return record, false, conflictErr
	}
	h := sha256.New()
	_, _ = h.Write(domain)
	_, _ = h.Write(raw[sha256.Size:])
	if !bytes.Equal(raw[:sha256.Size], h.Sum(nil)) {
		return record, false, conflictErr
	}
	if err := vibejson.Unmarshal(raw[sha256.Size:], &record); err != nil {
		return record, false, err
	}
	if err := validate(record); err != nil {
		return record, false, err
	}
	canonical, err := vibejson.Marshal(&record)
	if err != nil || !bytes.Equal(canonical, raw[sha256.Size:]) {
		return record, false, errors.Join(err, conflictErr)
	}
	if err := syncDir(root, "."); err != nil {
		return record, false, err
	}
	return record, true, nil
}

// WriteRecord atomically persists a validated domain-separated canonical
// vibejson record.
func WriteRecord[T any](
	root *os.Root,
	name string,
	domain []byte,
	record T,
	openRegular func(*os.Root, string, int) (*os.File, error),
	syncDir func(*os.Root, string) error,
	validate func(T) error,
	conflictErr error,
) error {
	if err := validate(record); err != nil {
		return err
	}
	body, err := vibejson.Marshal(&record)
	if err != nil {
		return err
	}
	if len(body)+sha256.Size > JournalMaxBytes {
		return conflictErr
	}
	h := sha256.New()
	_, _ = h.Write(domain)
	_, _ = h.Write(body)
	raw := append(h.Sum(nil), body...)
	pending := name + ".tmp"
	if err := root.Remove(pending); err != nil && !os.IsNotExist(err) {
		return err
	}
	file, err := openRegular(root, pending, os.O_WRONLY|os.O_CREATE|os.O_EXCL)
	if err == nil {
		var written int
		written, err = file.Write(raw)
		if err == nil && written != len(raw) {
			err = io.ErrShortWrite
		}
	}
	if err == nil {
		err = file.Sync()
	}
	if file != nil {
		err = errors.Join(err, file.Close())
	}
	if err == nil {
		err = root.Rename(pending, name)
	}
	if err == nil {
		err = syncDir(root, ".")
	}
	if err != nil {
		return errors.Join(durable.ErrCommitOutcomeUnknown, err)
	}
	return nil
}

// ReadShadowRecord loads and validates the shard's shadow build record.
func ReadShadowRecord(host interface {
	OpenRegular(*os.Root, string, int) (*os.File, error)
	SyncDir(*os.Root, string) error
	ValidateCatalogImage([]byte) (uint64, error)
	Errors() Errors
}, root *os.Root) (ShadowRecord, bool, error) {
	conflict := host.Errors().Conflict
	return ReadRecord(root, ShadowFileName, ShadowDomain, host.OpenRegular, host.SyncDir, func(r ShadowRecord) error {
		return ValidateShadowRecord(r, host.ValidateCatalogImage, conflict)
	}, conflict)
}

// WriteShadowRecord validates and atomically writes the shard's shadow build record.
func WriteShadowRecord(host interface {
	OpenRegular(*os.Root, string, int) (*os.File, error)
	SyncDir(*os.Root, string) error
	ValidateCatalogImage([]byte) (uint64, error)
	Errors() Errors
}, root *os.Root, record ShadowRecord) error {
	conflict := host.Errors().Conflict
	return WriteRecord(root, ShadowFileName, ShadowDomain, record, host.OpenRegular, host.SyncDir, func(r ShadowRecord) error {
		return ValidateShadowRecord(r, host.ValidateCatalogImage, conflict)
	}, conflict)
}

// RejectMutableShadow returns a conflict error if a shadow record is present
// (or unreadable) in directory.
func RejectMutableShadow(host interface {
	OpenRegular(*os.Root, string, int) (*os.File, error)
	SyncDir(*os.Root, string) error
	ValidateCatalogImage([]byte) (uint64, error)
	Errors() Errors
}, directory string) error {
	root, err := os.OpenRoot(directory)
	if err != nil {
		return err
	}
	defer root.Close()
	_, found, err := ReadShadowRecord(host, root)
	if err != nil || found {
		return errors.Join(err, host.Errors().Conflict)
	}
	return nil
}

// ObserveSchemaDDLShadow reports whether the one retained online build slot
// belongs to operation. It is a read-only dispatch hint; finalizing still
// reauthenticates the complete shadow record and capture stream.
func ObserveSchemaDDLShadow(host ShadowHost, operation [32]byte) (bool, error) {
	errs := host.Errors()
	if !host.Valid() || operation == ([32]byte{}) {
		return false, errs.Closed
	}
	host.RLock()
	err := host.CheckLocked()
	directory := host.DataDir()
	host.RUnlock()
	if err != nil {
		return false, err
	}
	root, err := os.OpenRoot(directory)
	if err != nil {
		return false, err
	}
	defer root.Close()
	record, found, err := ReadShadowRecord(host, root)
	if err != nil || !found {
		return false, err
	}
	if record.Shadow.Operation != operation {
		return false, errs.Conflict
	}
	return true, nil
}
