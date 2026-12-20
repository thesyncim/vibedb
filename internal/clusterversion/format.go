package clusterversion

import (
	"errors"
	"fmt"
	"slices"
)

var (
	// ErrFormatTooOld is returned when an on-disk file's format version predates
	// MinReadableFormatVersion and cannot be opened by this binary.
	ErrFormatTooOld = errors.New("clusterversion: on-disk format version is older than minimum supported version")
	// ErrFormatTooNew is returned when an on-disk file's format version is newer
	// than CurrentFormatVersion and must not be opened by an older binary.
	ErrFormatTooNew = errors.New("clusterversion: on-disk format version is newer than this binary supports")
	// ErrFormatMigrationMissing is returned when no monotonic forward-migration
	// path connects a readable prior format version to the target version.
	ErrFormatMigrationMissing = errors.New("clusterversion: missing forward format migration step")
)

var (
	// FormatV1_0 is the initial catalog/storage on-disk format (including
	// legacy files written without an explicit format_version field).
	FormatV1_0 = V1_0
	// FormatV1_1 adds explicit format_version tagging, SQLType wire metadata,
	// distributed constraints/identity/generated metadata, and sidecar tin v1.1.
	FormatV1_1 = V1_1

	// MinReadableFormatVersion is the oldest on-disk format version this binary
	// guarantees it can reopen and forward-migrate cleanly without backup/restore.
	MinReadableFormatVersion = FormatV1_0
	// CurrentFormatVersion is the newest on-disk format version this binary writes.
	CurrentFormatVersion = FormatV1_1
)

// CheckFormatReadable validates that v falls inside [MinReadableFormatVersion,
// CurrentFormatVersion], failing closed with typed errors outside the window.
func CheckFormatReadable(v Version) error {
	if !v.Valid() {
		return ErrInvalidVersion
	}
	if v.Compare(MinReadableFormatVersion) < 0 {
		return fmt.Errorf("%w: %s < min %s", ErrFormatTooOld, v, MinReadableFormatVersion)
	}
	if v.Compare(CurrentFormatVersion) > 0 {
		return fmt.Errorf("%w: %s > current %s", ErrFormatTooNew, v, CurrentFormatVersion)
	}
	return nil
}

// FormatMigrationStep transforms a decoded on-disk structure from one format
// version to its immediate monotonic successor.
type FormatMigrationStep[T any] struct {
	From Version
	To   Version
	Run  func(T) error
}

// FormatMigrationRegistry holds an ordered chain of forward-only on-disk format
// migrations. It refuses downgrades, cycles, or skipped versions.
type FormatMigrationRegistry[T any] struct {
	steps []FormatMigrationStep[T]
}

// Register appends a validated forward migration step from -> to (from < to).
func (r *FormatMigrationRegistry[T]) Register(from, to Version, run func(T) error) error {
	if !from.Valid() || !to.Valid() || from.Compare(to) >= 0 || run == nil {
		return fmt.Errorf("%w: invalid migration step %s -> %s", ErrInvalidVersion, from, to)
	}
	for _, existing := range r.steps {
		if existing.From == from {
			return fmt.Errorf("%w: duplicate migration from %s", ErrInvalidVersion, from)
		}
	}
	r.steps = append(r.steps, FormatMigrationStep[T]{From: from, To: to, Run: run})
	slices.SortFunc(r.steps, func(a, b FormatMigrationStep[T]) int {
		return a.From.Compare(b.From)
	})
	return nil
}

// Migrate advances doc step-by-step from `from` to `target`, returning the
// final version reached and the number of steps applied. If from == target it
// is a zero-step no-op. Downgrades (from > target) fail closed.
func (r *FormatMigrationRegistry[T]) Migrate(doc T, from, target Version) (Version, int, error) {
	if !from.Valid() || !target.Valid() {
		return Version{}, 0, ErrInvalidVersion
	}
	if cmp := from.Compare(target); cmp == 0 {
		return from, 0, nil
	} else if cmp > 0 {
		return Version{}, 0, fmt.Errorf("%w: %s -> %s", ErrVersionDowngrade, from, target)
	}
	// The registry is sorted by From and each successor is strictly
	// greater. Walk it once before mutating the document, then replay
	// that path without allocating a migration plan.
	cur := from
	for _, step := range r.steps {
		if step.From == cur && step.To.Compare(target) <= 0 {
			cur = step.To
			if cur == target {
				break
			}
		}
	}
	if cur != target {
		return from, 0, fmt.Errorf("%w: stuck at %s targeting %s", ErrFormatMigrationMissing, cur, target)
	}
	cur = from
	applied := 0
	for _, step := range r.steps {
		if step.From != cur {
			continue
		}
		if err := step.Run(doc); err != nil {
			return cur, applied, fmt.Errorf("clusterversion: migrate %s -> %s: %w", step.From, step.To, err)
		}
		cur = step.To
		applied++
		if cur == target {
			break
		}
	}
	return cur, applied, nil
}
