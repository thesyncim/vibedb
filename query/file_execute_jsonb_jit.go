package query

import (
	"sync"

	"github.com/thesyncim/vibedb/internal/exprjit"
)

const fileJSONBJITCacheBytes = 2 << 20

var (
	fileJSONBJITCacheOnce sync.Once
	fileJSONBJITCache     *exprjit.CodeCache
)

func getFileJSONBJITCache() *exprjit.CodeCache {
	fileJSONBJITCacheOnce.Do(func() {
		fileJSONBJITCache = exprjit.NewCodeCache(fileJSONBJITCacheBytes)
	})
	return fileJSONBJITCache
}

// CompileIndexedJSONB builds and verifies a multi-bitset JSONB predicate
// program via exprjit.BuildIndexedJSONBProgram and compiles it through the
// shared bounded CodeCache. Returns a pure-Go fallback handle on platforms
// without native JIT support.
func CompileIndexedJSONB(spec exprjit.IndexedJSONBSpec) (*exprjit.CompiledProgram, error) {
	prog, err := exprjit.BuildIndexedJSONBProgram(spec)
	if err != nil {
		return nil, err
	}
	return getFileJSONBJITCache().Compile(prog)
}

// EvalIndexedJSONBInto executes a compiled JSONB predicate program over
// caller-owned columnar buffers and posting bitsets at 0 B/op, 0 allocs/op warm.
// Falls back cleanly to exprjit.EvalInterpreted if native execution reports
// exprjit.ErrUnsupported.
func EvalIndexedJSONBInto(cp *exprjit.CompiledProgram, in *exprjit.EvalInput, res *exprjit.EvalResult) error {
	return cp.Eval(in, res)
}

// EvalIndexedJSONBSpecInto compiles spec via the shared bounded CodeCache and
// evaluates it, falling back to exprjit.EvalInterpreted on ErrUnsupported.
func EvalIndexedJSONBSpecInto(spec exprjit.IndexedJSONBSpec, in *exprjit.EvalInput, res *exprjit.EvalResult) error {
	cp, err := CompileIndexedJSONB(spec)
	if err == nil {
		return cp.Eval(in, res)
	}
	if err != exprjit.ErrUnsupported {
		return err
	}
	prog, bErr := exprjit.BuildIndexedJSONBProgram(spec)
	if bErr != nil {
		return bErr
	}
	return exprjit.EvalInterpreted(prog, in, res)
}

// JSONBJITCacheStats returns the current entry count and executable bytes
// retained by the shared indexed-JSONB exprjit CodeCache.
func JSONBJITCacheStats() (entries, bytes int) {
	c := getFileJSONBJITCache()
	return c.EntryCount(), c.UsedBytes()
}
