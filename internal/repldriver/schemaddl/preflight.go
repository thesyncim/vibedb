package schemaddl

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"os"

	"github.com/thesyncim/vibedb/internal/schemachange"
)

// ValidatePreflightInput checks source catalog, shadow record, build journal,
// capture cursor, and unchanged-source guards before target certification.
// It returns the matched ShadowRecord (if the target is a mutable online shadow)
// and the authenticated source catalog digest.
func ValidatePreflightInput(
	host PreflightHost,
	root *os.Root,
	raw []byte,
	expectedApplied uint64,
	requireUnchanged bool,
) (sourceDigest [32]byte, matchedShadow *ShadowRecord, err error) {
	errs := host.Errors()
	source, generation, err := host.ShadowSource()
	if err != nil {
		return sourceDigest, nil, err
	}
	sourceDigest = sha256.Sum256(source)
	shadow, found, err := ReadShadowRecord(host, root)
	if err != nil {
		return sourceDigest, nil, err
	}
	if found {
		if !shadow.Ready || !bytes.Equal(shadow.Shadow.Catalog, raw) || shadow.SourceGeneration != generation ||
			shadow.SourceDigest != sourceDigest || shadow.Shadow.Cursor.Publication.Applied != expectedApplied {
			return sourceDigest, nil, errs.Conflict
		}
		matchedShadow = &shadow
		if err := CheckShadowCapture(host, matchedShadow); err != nil {
			return sourceDigest, nil, err
		}
	} else if record, found, err := host.ReadBuildRecord(root); err != nil {
		return sourceDigest, nil, err
	} else if found && bytes.Equal(record.Catalog, raw) && (!record.Ready || record.Applied != expectedApplied) {
		return sourceDigest, nil, errs.Conflict
	}
	if requireUnchanged && !host.ContentUnchangedSince(expectedApplied) {
		return sourceDigest, nil, fmt.Errorf("schema target source changed: current=%d target=%d: %w",
			host.Applied(), expectedApplied, errs.TxConflict)
	}
	return sourceDigest, matchedShadow, nil
}

// CheckShadowCapture verifies that the capture stream for shadow has not
// aborted or diverged from shadow's recorded cursor.
func CheckShadowCapture(host CaptureHost, shadow *ShadowRecord) error {
	if shadow == nil {
		return nil
	}
	errs := host.Errors()
	d, err := SchemaCaptureDescriptor(host, shadow.Shadow.Operation)
	if err != nil || d.Config != shadow.Capture || d.Abort != schemachange.NotAborted {
		return errors.Join(err, errs.Conflict)
	}
	cursor := shadow.Shadow.Cursor
	if d.Head.Publication.Applied < cursor.Publication.Applied ||
		d.Head.Publication.Applied == cursor.Publication.Applied && d.Head != cursor {
		return errs.Conflict
	}
	return nil
}

// CheckPrepareGuards verifies context, shadow operation authorization, capture
// continuity, and source catalog digest equality before publishing checkpoint
// membership.
func CheckPrepareGuards(
	host PreflightHost,
	ctx context.Context,
	shadow *ShadowRecord,
	authorization [32]byte,
	sourceDigest [32]byte,
) error {
	errs := host.Errors()
	if ctx == nil || authorization == ([32]byte{}) {
		return errs.CatalogImage
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if shadow != nil && authorization != shadow.Shadow.Operation {
		return errs.Conflict
	}
	if err := CheckShadowCapture(host, shadow); err != nil {
		return err
	}
	source, _, err := host.ShadowSource()
	if err != nil || sha256.Sum256(source) != sourceDigest {
		return fmt.Errorf("schema target source catalog changed after preflight: %w",
			errors.Join(err, errs.TxConflict))
	}
	return nil
}

// CheckResumeSource verifies that the source catalog and applied rows have not
// changed since preflight when resuming a closed, prepared target.
func CheckResumeSource(
	host PreflightHost,
	expectedApplied uint64,
	sourceDigest [32]byte,
) error {
	errs := host.Errors()
	source, _, err := host.ShadowSource()
	if err != nil || sha256.Sum256(source) != sourceDigest || !host.ContentUnchangedSince(expectedApplied) {
		return errors.Join(err, errs.TxConflict)
	}
	return nil
}
