# `internal/exprjit` Architecture & Specification

[Documentation](../README.md) / [Design](README.md) / Expression JIT

`internal/exprjit` is VibeDB's formally verified, W^X, zero-allocation expression
compiler for pure relational predicates, projections, aggregations, hash
grouping, and zero-decompression packed-column scans.

## 1. Execution Targets

| Target | Backend | Vector / FP | Memory Protection |
| --- | --- | --- | --- |
| `darwin/arm64`, `linux/arm64` | `arm64_*.go` | NEON 2×`int64`/2×`float64`, 16×`uint8`/8×`uint16`, `FSQRT`, `FCVTZS` | `mmap(RW)` → verify → `mprotect(RX)` + icache flush |
| `linux/amd64`, `darwin/amd64` | `amd64_*.go` | AVX2 4×`int64`/4×`float64`, 32×`uint8`/16×`uint16` (`VZEROUPPER`), `VSQRTSD`, `VCVTTSD2SI` | `mmap(RW)` → verify → `mprotect(RX)` |
| `linux/riscv64` | `riscv64_*.go` | RV64IM 4×-unrolled NOT-NULL + RV64D scalar (`FSQRT.D`, `FCVT.L.D`) | `mmap(RW)` → verify → `mprotect(RX)` + icache flush |
| `windows/amd64`, `windows/arm64` | `exec_windows.go` | Same emitters as Unix | `VirtualAlloc(RW)` → `RtlMoveMemory` → `VirtualProtect(RX)` → `FlushInstructionCache` |
| `ppc64le`, `s390x`, `loong64`, `wasm`, `386`, `arm`, `-tags nojit` | `exec_fallback.go` + `exec_fallback_fast.go` | 4×-unrolled pure Go NOT-NULL fast path + full 3VL `EvalInterpreted` | No executable memory |

## 2. SSA IR & Declarative Metadata (`opMeta`, `sinkMeta`)

- Programs contain `1..MaxOps` (`128`) nodes in strictly topological order
  (`A, B, C < node index`), referencing `0..MaxCols` (`8`) typed columns.
- `opMeta[opMax]` (`ir.go`) is the **single source of truth** for each opcode's
  `Name`, `Arity`, `ArgTypes`, `RetType`, `Pure`, `Commutative`, `NullRule`,
  `SIMDEligible`, and `FPEligible`.
- `sinkMeta[sinkMax]` (`ir.go`) declares `NeedsValue`, `ValueType`,
  `NeedsGroup`, and `NeedsF64`.
- `VerifyIR` (`verify.go`) and `Optimize` (`opt.go`) read `opMeta` and
  `sinkMeta` directly so adding an opcode or sink cannot silently drift.
- `TestAllBackendsCoverAllOpsAndSinks` fails CI if any `Op` or `SinkKind` lacks
  metadata or fails to compile and match `EvalInterpreted` across ARM64, AMD64,
  RV64IM/D, and fallback.

### Value Types

| Type | Representation |
| --- | --- |
| `TypeInt64` | Two's-complement 64-bit signed integer (`int64`) |
| `TypeBool` | `0` (false) or `1` (true) stored in 64-bit slot |
| `TypeFloat64` | Raw IEEE-754 binary64 bits stored in 64-bit slot |

## 3. SQL 3-Valued NULL Rules

| Rule / Op | Behavior |
| --- | --- |
| `NullStrict` | Output is NULL if any operand is NULL. |
| `NullNever` | Output is never NULL (`ConstI64`, `F64Const`, `IsNull`, `IsNotNull`, `F64IsNull`, `F64IsNotNull`, `IsDistinctFrom`). |
| `AND` | `FALSE` if either operand is non-null `0`; else `NULL` if either is `NULL`; else `A & B`. |
| `OR` | `TRUE` if either operand is non-null `1`; else `NULL` if either is `NULL`; else `0`. |
| `Select` / `F64Select` | If `!null(A) && A != 0` return `(B, null(B))`; else `(C, null(C))`. |
| `Coalesce` / `F64Coalesce` | If `!null(A)` return `(A, false)`; else `(B, null(B))`. |
| `NullIf(A, B)` | If `!null(A) && !null(B) && A == B` return `(0, true)`; else `(A, null(A))`. |
| `IsDistinctFrom(A, B)` | If both NULL → `0`; if exactly one NULL → `1`; else `b2i(A != B)`. Always non-NULL. |
| `F64ToI64Trunc(x)` | `NaN` → `0`, `x >= 2^63` → `MaxInt64`, `x <= -2^63` → `MinInt64`, else truncate toward zero. Matches ARM64 `FCVTZS` and guarded AMD64/RV64D bit-for-bit. |

## 4. `batchArgs` ABI Layout (`batchArgsSize = 408` bytes)

Every field is 8-byte aligned and contains zero Go pointers (`runtime.KeepAlive`
protects caller slices across every native call).

| Offset | Size | Field | Access | Kind |
| ---: | ---: | --- | --- | --- |
| `0` | 8 | `RowCount` | R | Scalar |
| `8` | 8 | `RowBase` | R | Scalar |
| `16` | 64 | `Cols[0..7]` | R | Pointer |
| `80` | 64 | `ColNulls[0..7]` | R | Pointer (0 = no nulls) |
| `144` | 8 | `OutCount` | RW | Scalar |
| `152` | 8 | `OutSum` | RW | Scalar (`float64` bits for FP sinks) |
| `160` | 8 | `OutMin` | RW | Scalar |
| `168` | 8 | `OutMax` | RW | Scalar |
| `176` | 8 | `OutIndices` | R | Pointer (`[]uint32`) |
| `184` | 8 | `GroupSums` | R | Pointer |
| `192` | 8 | `GroupCounts` | R | Pointer |
| `200` | 8 | `MaxGroups` | R | Scalar |
| `208` | 8 | `Spill` | R | Pointer (`[MaxOps]int64`) |
| `216` | 8 | `NullFlagPtr` | R | Reserved |
| `224` | 8 | `ColHasNull` | R | Scalar bitmask |
| `232` | 8 | `HasMin` | RW | Scalar (`0`/`1`) |
| `240` | 8 | `GroupMins` | R | Pointer |
| `248` | 8 | `GroupMaxs` | R | Pointer |
| `256` | 8 | `BitsetPtr` | R | Pointer (`[]uint64`) |
| `264` | 8 | `BitsetBits` | R | Scalar |
| `272` | 64 | `F64Cols[0..7]` | R | Pointer |
| `336` | 8 | `HashKeysPtr` | R | Pointer (`SinkHashGroupSum`) |
| `344` | 8 | `HashSumsPtr` | R | Pointer (`SinkHashGroupSum`) |
| `352` | 8 | `HashCountsPtr` | R | Pointer (`SinkHashGroupSum`, `0` = empty sentinel) |
| `360` | 8 | `HashCap` | R | Scalar (power of 2; **not** in `isArgsPtrOffset`) |
| `368` | 8 | `HashOverflow` | RW | Scalar (`0`/`1`; **not** in `isArgsPtrOffset`) |
| `376` | 8 | `OutI64Ptr` | R | Pointer (`SinkProjectI64`) |
| `384` | 8 | `OutF64Ptr` | R | Pointer (`SinkProjectF64`) |
| `392` | 8 | `OutNullsPtr` | R | Pointer (optional `OutNulls`, `0` if omitted) |
| `400` | 8 | `OutBitmaskPtr` | R | Pointer (`SinkFilterBitmask`) |

## 5. Register Contracts

- **ARM64:** `X0` = immutable `argsPtr`; `X1` = `rowIdx`; `X2` = `rowCount`;
  `X3..X5` = scratch; `X6..X7` = 3VL null bitmasks (nodes 0..127); `X8..X15` =
  caller-saved value/pointer registers; `V0..V7` / `D0..D7` only. Never writes
  `X16..X28`, `X29/FP`, `X30/LR`, `SP`, or `V8..V31`.
- **AMD64 (SysV & Windows x64):** `RDI` = immutable `argsPtr`; `RSI` = `rowIdx`;
  `R8` = `rowCount`; `RAX, RCX, RDX, R9, R10, R11` = caller-saved scratch;
  `XMM0..XMM7` / `YMM0..YMM7` only; mandatory `VZEROUPPER` before final `RET`
  whenever VEX/AVX2 is used. Windows trampoline (`call_amd64_windows.s`) saves
  `RDI`/`RSI` per MS x64 ABI before dispatching.
- **RV64IM/D:** `A0 (X10)` = immutable `argsPtr`; `A1 (X11)` = `rowIdx`;
  `A2 (X12)` = `rowCount`; `A3..A4` = null masks; `A5` = hoisted `Spill`;
  `A6..A7`, `T0..T6` = scratch; `F0..F7` only. Never writes `X2/sp`, `X1/ra`,
  `X8..X9`, `X18..X26`, or `X27` (Go `g` register).

## 6. Formal Verification & Security Pipeline

1. **IR Verification (`VerifyIR`):** DAG order, type soundness, column/group
   bounds, non-zero divisors, metadata lookup.
2. **Optional Optimization (`Optimize`):** 3VL-exact constant folding, strength
   reduction, CSE, DCE (preserving `sinkMeta.NeedsValue` roots), and zone-map
   partial evaluation (`BlockSkip`, `BlockAllMatch`, `BlockPartial`).
3. **Static Machine-Code Verification (`VerifyARM64Code`, `VerifyAMD64Code`,
   `VerifyRISCV64Code`, `Verify*HashCode`, `Verify*PackedCode`):**
   - Exact opcode & register allowlists (no traps, syscalls, indirect calls,
     callee-saved writes, or embedded early `RET`).
   - Instruction-boundary CFG target check for every branch.
   - Strict bounded backward-branch guard (outer row loop + inner `step < hashCap`
     probe loop in `*HashCode`, chunk/tail loops in `*PackedCode`).
   - Forward abstract pointer-provenance taint proof verifying every dereferenced
     base derives solely from an `isArgsPtrOffset` pointer field (`offHashCap`
     and `offHashOverflow` are explicitly excluded).
4. **Strict W^X Mapping:** writable → verify → executable (`PROT_READ|PROT_EXEC`
   / `PAGE_EXECUTE_READ`), never RWX.
5. **Compile-Time Differential Oracle (`selfcheck.go`):** every newly compiled
   native entry is executed on edge cases (`0..65` rows, NULL word boundaries,
   NaN/`-0.0`/`±Inf`/subnormals, `MinInt64`/`MaxInt64`, collisions) against the
   **unoptimized** `EvalInterpreted` oracle. Any mismatch fails closed to the
   pure-Go interpreter.
6. **`unsafe` Isolation:** `TestUnsafeStrictlyIsolated` parses Go ASTs across
   `internal/exprjit` and permits `import "unsafe"` strictly in `exec_unix.go`
   and `exec_windows.go`.

## 7. Maintainer Guide: Adding a New Operator or Sink

1. Add the enum constant in `ir.go` before `opMax` / `sinkMax`.
2. Add its entry to `opMeta` or `sinkMeta` in `ir.go` (and any new `batchArgs`
   fields to `batchArgs`, `off*` constants, `isArgsPtrOffset`, `exec_unix.go`,
   `exec_windows.go`, `CheckBounds`, and `amd64_emu_test.go` `emuMem`).
3. Implement exact semantics in `interp.go` (the differential oracle) and, if
   NOT-NULL fast-path eligible, in `exec_fallback_fast.go`.
4. Add emission to the appropriate backends (`arm64_*.go`, `amd64_*.go`,
   `riscv64_*.go`), updating the static verifiers and emulators for any new
   hardware encoding.
5. Add edge-case verification in `selfcheck.go` (if adding a sink) and
   `ops_projection_test.go`.
6. Run `TestAllBackendsCoverAllOpsAndSinks`, `-race` differential tests,
   `TestUnsafeStrictlyIsolated`, `TestAdversarialMachineCodeAttackMatrix`,
   `gofmt`, and the 12-target cross-arch build/vet matrix.
