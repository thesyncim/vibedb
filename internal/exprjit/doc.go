// Package exprjit compiles verified, pure, branch-bounded SQL expression DAGs
// into native machine code for ARM64, AMD64 (SysV and Windows x64), and RV64IM/D,
// with strict W^X memory protection, static instruction verification, and a
// compile-time differential oracle self-check.
//
// # Core Contracts
//
//   - Declarative metadata: opMeta[opMax] and sinkMeta[sinkMax] in ir.go are the
//     single source of truth for opcode arity, operand/return types, purity,
//     commutativity, 3VL null rules, SIMD eligibility, and FP eligibility.
//     TestAllBackendsCoverAllOpsAndSinks enforces end-to-end backend parity.
//   - Strict DAG IR: programs contain 1..MaxOps (128) pure nodes in topological
//     order (operand index < user index) over 0..MaxCols (8) typed columns.
//   - Exact SQL 3VL: every backend matches EvalInterpreted bit-for-bit on NULLs,
//     three-valued AND/OR, NULLIF, IS DISTINCT FROM, and IEEE-754 edge values
//     (NaN, -0.0, ±Inf, subnormals).
//   - Zero allocations warm: CompiledProgram.Eval executes in MorselRows (16,384)
//     chunks over caller-owned buffers with 0 B/op and 0 allocs/op.
//   - Security & unsafe isolation: unsafe is permitted ONLY in exec_unix.go and
//     exec_windows.go (enforced by TestUnsafeStrictlyIsolated). Every emitted
//     stream passes its architecture verifier before RW->RX transition and is
//     self-checked against the unoptimized interpreter oracle.
//   - Non-JIT targets: ppc64le, s390x, loong64, wasm, 386, arm, and -tags nojit
//     execute evalFallbackFastNoNull (4x-unrolled pure Go) or EvalInterpreted.
//
// See docs/design/exprjit.md for the full ABI offset table, register contracts,
// formal verifier invariants, and maintainer guide for adding new ops or sinks.
package exprjit
