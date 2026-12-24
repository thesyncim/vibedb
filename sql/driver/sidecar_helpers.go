package driver

import (
	"os"
	"path/filepath"

	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/x/byteview"
)

var osReadFile = os.ReadFile

// ErrExclusionViolation reports that an INSERT or UPDATE conflicts with an
// existing row under a declared EXCLUDE USING gist constraint (PostgreSQL
// SQLSTATE 23P01: exclusion_violation).
var ErrExclusionViolation = &exclusionViolationSentinel{}

type exclusionViolationSentinel struct{}

func (*exclusionViolationSentinel) Error() string    { return "vibedb: exclusion constraint violated" }
func (*exclusionViolationSentinel) SQLState() string { return "23P01" }

func atomicWriteFile(path string, data []byte, syncDirFn func(string) error) error {
	dir := filepath.Dir(path)
	tmp, err := os.CreateTemp(dir, "."+filepath.Base(path)+".tmp-*")
	if err != nil {
		return err
	}
	tmpPath := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()
	if err := tmp.Chmod(0o600); err != nil {
		_ = tmp.Close()
		return err
	}
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpPath, path); err != nil {
		return err
	}
	cleanup = false
	if syncDirFn != nil {
		if err := syncDirFn(dir); err != nil {
			return err
		}
	}
	return nil
}

func unwrapScalarCast(e *sqlast.ScalarExpr) *sqlast.ScalarExpr {
	for e != nil && e.Kind == sqlast.ScalarCast {
		e = e.Left
	}
	return e
}

func bindStringArg(constText string, ordinal int, args []any) ([]byte, bool) {
	if ordinal < 0 {
		return byteview.Bytes(constText), true
	}
	if ordinal >= len(args) {
		return nil, false
	}
	switch v := args[ordinal].(type) {
	case string:
		return byteview.Bytes(v), true
	case []byte:
		return v, true
	case vibejson.RawValue:
		return v.Bytes(), true
	default:
		return nil, false
	}
}
