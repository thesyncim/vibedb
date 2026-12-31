package proofs

import (
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
)

func requireZ3(t *testing.T) {
	t.Helper()
	if _, err := exec.LookPath("z3"); err != nil {
		if os.Getenv("REQUIRE_Z3") == "1" {
			t.Fatalf("REQUIRE_Z3=1 but z3 not found in PATH: %v", err)
		}
		t.Skipf("z3 not found in PATH; skipping SMT verification")
	}
}

func vibeexprModuleDir(t *testing.T) string {
	t.Helper()
	modCmd := exec.Command("go", "list", "-m", "-f", "{{.Dir}}", "github.com/thesyncim/vibeexpr")
	modOut, err := modCmd.Output()
	if err != nil {
		t.Fatalf("locate vibeexpr module: %v", err)
	}
	return strings.TrimSpace(string(modOut))
}

func TestVibedbSMTProofs(t *testing.T) {
	requireZ3(t)
	cmd := exec.Command("bash", "verify.sh")
	cmd.Dir = "."
	cmd.Env = append(os.Environ(), "Z3_JOBS=2")
	out, err := cmd.CombinedOutput()
	t.Logf("\n%s", string(out))
	if err != nil {
		t.Fatalf("verify.sh failed: %v", err)
	}
	if !strings.Contains(string(out), "TOTAL:") {
		t.Fatalf("expected TOTAL summary in verify.sh output")
	}
}

func TestVibeexprUpstreamSMTProofs(t *testing.T) {
	requireZ3(t)
	modDir := vibeexprModuleDir(t)
	script := filepath.Join(modDir, "proofs", "verify.sh")
	if _, err := os.Stat(script); err != nil {
		t.Fatalf("upstream vibeexpr proofs/verify.sh missing at %s: %v", script, err)
	}
	cmd := exec.Command("bash", script)
	cmd.Env = append(os.Environ(), "Z3_JOBS=2")
	out, err := cmd.CombinedOutput()
	t.Logf("\n%s", string(out))
	if err != nil {
		t.Fatalf("upstream vibeexpr verify.sh failed: %v", err)
	}
	if !strings.Contains(string(out), "TOTAL: 23 files, 386 unsat checks verified") {
		t.Fatalf("unexpected upstream vibeexpr proof summary:\n%s", string(out))
	}
}

func TestVibeexprCrossArchMachineCodeTV(t *testing.T) {
	requireZ3(t)
	modDir := vibeexprModuleDir(t)
	cmd := exec.Command("go", "test", "-vet=off", "-v", "-count=1", "-run",
		"^(TestTranslationValidationARM64|TestTranslationValidationAMD64|TestVerifierConvergenceAndBounds|TestTVSIMDARM64NEON|TestTVSIMDAMD64AVX2|TestTVSIMDInt128|TestTVSIMDStrView16Inline|TestTVWaveCHashMix64AndRadixPartition|TestTVWaveCByteSliceMSB|TestTVWaveCRLEAggOverflow|TestTVSOTA_WireStrView16AndUUID16|TestTVSOTA_WireTextAndTimestamp)$",
		".")
	cmd.Dir = modDir
	cmd.Env = append(os.Environ(), "REQUIRE_Z3=1")
	out, err := cmd.CombinedOutput()
	t.Logf("\n%s", string(out))
	if err != nil {
		t.Fatalf("vibeexpr cross-arch machine-code TV failed: %v", err)
	}
}

// smtCoverageManifest maps EVERY exprjit.Op*, exprjit.Sink*, exprjit.StrOp*,
// exprjit.Agg*, exprjit.WireCol*, exprjit.EvalJSONB*, and dBound* symbol used
// in VibeDB's sql/ and query/ packages to its concrete machine-checked Z3
// SMT-LIB2 proof file (either under proofs/ or upstream vibeexpr/proofs/,
// prefixed with "vibeexpr:").
var smtCoverageManifest = map[string]string{
	// Integer arithmetic, bitwise, shift, unary, minmax, bitset
	"exprjit.OpAdd":        "vibeexpr_bridge/interval_bounds_arith_lia.smt2",
	"exprjit.OpSub":        "vibeexpr_bridge/interval_bounds_arith_lia.smt2",
	"exprjit.OpMul":        "vibeexpr_bridge/interval_bounds_mul.smt2",
	"exprjit.OpDivConst":   "vibeexpr:optimizer/magic_div.smt2",
	"exprjit.OpModConst":   "vibeexpr:optimizer/magic_div.smt2",
	"exprjit.OpNeg":        "vibeexpr_bridge/interval_bounds_i64.smt2",
	"exprjit.OpAbs":        "vibeexpr_bridge/interval_bounds_i64.smt2",
	"exprjit.OpBitAnd":     "vibeexpr_bridge/interval_bounds_i64.smt2",
	"exprjit.OpBitOr":      "vibeexpr_bridge/interval_bounds_i64.smt2",
	"exprjit.OpBitXor":     "vibeexpr_bridge/interval_bounds_i64.smt2",
	"exprjit.OpShl":        "vibeexpr_bridge/interval_bounds_i64.smt2",
	"exprjit.OpShr":        "vibeexpr_bridge/interval_bounds_i64.smt2",
	"exprjit.OpMin2":       "vibeexpr_bridge/interval_bounds_i64.smt2",
	"exprjit.OpMax2":       "vibeexpr_bridge/interval_bounds_i64.smt2",
	"exprjit.OpColRef":     "vibeexpr:semantics/int64.smt2",
	"exprjit.OpConstI64":   "vibeexpr_bridge/interval_bounds_arith_lia.smt2",
	"exprjit.OpParamI64":   "vibeexpr_bridge/interval_bounds_arith_lia.smt2",
	"exprjit.OpInBitset64": "vibeexpr_bridge/interval_bounds_i64.smt2",

	// Float64 arithmetic, unary, minmax, conversion
	"exprjit.OpF64ColRef": "vibeexpr_bridge/interval_bounds_real.smt2",
	"exprjit.OpF64Const":  "vibeexpr_bridge/interval_bounds_real.smt2",
	"exprjit.OpParamF64":  "vibeexpr_bridge/interval_bounds_real.smt2",
	"exprjit.OpF64Add":    "vibeexpr_bridge/interval_bounds_real.smt2",
	"exprjit.OpF64Sub":    "vibeexpr_bridge/interval_bounds_real.smt2",
	"exprjit.OpF64Mul":    "vibeexpr_bridge/interval_bounds_real.smt2",
	"exprjit.OpF64Div":    "vibeexpr_bridge/interval_bounds_real.smt2",
	"exprjit.OpF64Neg":    "vibeexpr_bridge/interval_bounds_real.smt2",
	"exprjit.OpF64Abs":    "vibeexpr_bridge/interval_bounds_real.smt2",
	"exprjit.OpF64Sqrt":   "vibeexpr_bridge/interval_bounds_real.smt2",
	"exprjit.OpF64Min2":   "vibeexpr_bridge/interval_bounds_real.smt2",
	"exprjit.OpF64Max2":   "vibeexpr_bridge/interval_bounds_real.smt2",
	"exprjit.OpI64ToF64":  "vibeexpr_bridge/interval_bounds_real.smt2",

	// Compressed column encodings
	"exprjit.OpColRefBitPacked": "vibeexpr:simd/compressed_decode.smt2",
	"exprjit.OpColRefZigZagW":   "vibeexpr:simd/compressed_decode.smt2",
	"exprjit.OpColRefFOR":       "vibeexpr:simd/compressed_decode.smt2",
	"exprjit.OpColRefALP":       "vibeexpr:simd/alp_decode.smt2",
	"exprjit.OpColRefRLE":       "vibeexpr:optimizer/rle_multiplicity.smt2",
	"exprjit.OpColRefByteSlice": "vibeexpr:simd/byteslice_msb.smt2",

	// SQL 3VL logic, comparisons, NULL handling, conditionals
	"exprjit.OpAnd":            "vibeexpr_bridge/sql_conditionals_3vl.smt2",
	"exprjit.OpOr":             "vibeexpr_bridge/sql_conditionals_3vl.smt2",
	"exprjit.OpNot":            "vibeexpr_bridge/sql_conditionals_3vl.smt2",
	"exprjit.OpEq":             "vibeexpr_bridge/sql_conditionals_3vl.smt2",
	"exprjit.OpNe":             "vibeexpr_bridge/sql_conditionals_3vl.smt2",
	"exprjit.OpLt":             "vibeexpr_bridge/sql_conditionals_3vl.smt2",
	"exprjit.OpLe":             "vibeexpr_bridge/sql_conditionals_3vl.smt2",
	"exprjit.OpGt":             "vibeexpr_bridge/sql_conditionals_3vl.smt2",
	"exprjit.OpGe":             "vibeexpr_bridge/sql_conditionals_3vl.smt2",
	"exprjit.OpBetween":        "vibeexpr_bridge/sql_conditionals_3vl.smt2",
	"exprjit.OpIsNull":         "vibeexpr_bridge/sql_conditionals_3vl.smt2",
	"exprjit.OpIsNotNull":      "vibeexpr_bridge/sql_conditionals_3vl.smt2",
	"exprjit.OpIsDistinctFrom": "vibeexpr_bridge/sql_conditionals_3vl.smt2",
	"exprjit.OpNullIf":         "vibeexpr_bridge/sql_conditionals_3vl.smt2",
	"exprjit.OpCoalesce":       "vibeexpr_bridge/sql_conditionals_3vl.smt2",
	"exprjit.OpSelect":         "vibeexpr_bridge/sql_conditionals_3vl.smt2",
	"exprjit.OpF64Eq":          "vibeexpr_bridge/sql_conditionals_3vl.smt2",
	"exprjit.OpF64Ne":          "vibeexpr_bridge/sql_conditionals_3vl.smt2",
	"exprjit.OpF64Lt":          "vibeexpr_bridge/sql_conditionals_3vl.smt2",
	"exprjit.OpF64Le":          "vibeexpr_bridge/sql_conditionals_3vl.smt2",
	"exprjit.OpF64Gt":          "vibeexpr_bridge/sql_conditionals_3vl.smt2",
	"exprjit.OpF64Ge":          "vibeexpr_bridge/sql_conditionals_3vl.smt2",
	"exprjit.OpF64Between":     "vibeexpr_bridge/sql_conditionals_3vl.smt2",
	"exprjit.OpF64IsNull":      "vibeexpr_bridge/sql_conditionals_3vl.smt2",
	"exprjit.OpF64IsNotNull":   "vibeexpr_bridge/sql_conditionals_3vl.smt2",
	"exprjit.OpF64Coalesce":    "vibeexpr_bridge/sql_conditionals_3vl.smt2",
	"exprjit.OpF64Select":      "vibeexpr_bridge/sql_conditionals_3vl.smt2",

	// Set membership & hash/bitset probes
	"exprjit.OpBitsetSlot":          "vibeexpr_bridge/sql_conditionals_3vl.smt2",
	"exprjit.OpHashProbeSlotExists": "vibeexpr_bridge/agg_sink_group_topk.smt2",
	"exprjit.OpStrViewHashProbe":    "vibeexpr_bridge/string_ops.smt2",

	// German 16-byte string comparison operations (ALL 12)
	"exprjit.StrOpEq":        "vibeexpr_bridge/string_ops.smt2",
	"exprjit.StrOpNe":        "vibeexpr_bridge/string_ops.smt2",
	"exprjit.StrOpLt":        "vibeexpr_bridge/string_ops.smt2",
	"exprjit.StrOpLe":        "vibeexpr_bridge/string_ops.smt2",
	"exprjit.StrOpGt":        "vibeexpr_bridge/string_ops.smt2",
	"exprjit.StrOpGe":        "vibeexpr_bridge/string_ops.smt2",
	"exprjit.StrOpIEq":       "vibeexpr_bridge/string_ops.smt2",
	"exprjit.StrOpPrefix":    "vibeexpr_bridge/string_ops.smt2",
	"exprjit.StrOpIPrefix":   "vibeexpr_bridge/string_ops.smt2",
	"exprjit.StrOpContains":  "vibeexpr_bridge/string_ops.smt2",
	"exprjit.StrOpIContains": "vibeexpr_bridge/string_ops.smt2",
	"exprjit.StrOpIsNull":    "vibeexpr_bridge/string_ops.smt2",
	"exprjit.StrOpIsNotNull": "vibeexpr_bridge/string_ops.smt2",

	// Sinks (ALL 14)
	"exprjit.SinkCount":             "vibeexpr_bridge/agg_sink_group_topk.smt2",
	"exprjit.SinkSumI64":            "vibeexpr_bridge/agg_sink_group_topk.smt2",
	"exprjit.SinkSumF64":            "vibeexpr_bridge/agg_sink_group_topk.smt2",
	"exprjit.SinkMinMaxSumCount":    "vibeexpr_bridge/agg_sink_group_topk.smt2",
	"exprjit.SinkMinMaxSumCountF64": "vibeexpr_bridge/agg_sink_group_topk.smt2",
	"exprjit.SinkMultiAgg":          "vibeexpr_bridge/agg_sink_group_topk.smt2",
	"exprjit.SinkGroupCodeSum":      "vibeexpr_bridge/agg_sink_group_topk.smt2",
	"exprjit.SinkGroupMultiAgg":     "vibeexpr_bridge/agg_sink_group_topk.smt2",
	"exprjit.SinkHashGroupMultiAgg": "vibeexpr_bridge/agg_sink_group_topk.smt2",
	"exprjit.SinkProjectI64":        "vibeexpr_bridge/agg_sink_group_topk.smt2",
	"exprjit.SinkProjectF64":        "vibeexpr_bridge/agg_sink_group_topk.smt2",
	"exprjit.SinkFilterIndices":     "vibeexpr:simd/nullable_masks.smt2",
	"exprjit.SinkTopKI64":           "vibeexpr_bridge/agg_sink_group_topk.smt2",
	"exprjit.SinkTopKF64":           "vibeexpr_bridge/agg_sink_group_topk.smt2",

	// Aggregate operations (ALL 9)
	"exprjit.AggCount":     "vibeexpr_bridge/agg_sink_group_topk.smt2",
	"exprjit.AggSumI64":    "vibeexpr_bridge/agg_sink_group_topk.smt2",
	"exprjit.AggSumF64":    "vibeexpr_bridge/agg_sink_group_topk.smt2",
	"exprjit.AggMinI64":    "vibeexpr_bridge/agg_sink_group_topk.smt2",
	"exprjit.AggMinF64":    "vibeexpr_bridge/agg_sink_group_topk.smt2",
	"exprjit.AggMaxI64":    "vibeexpr_bridge/agg_sink_group_topk.smt2",
	"exprjit.AggMaxF64":    "vibeexpr_bridge/agg_sink_group_topk.smt2",
	"exprjit.AggArgMaxI64": "vibeexpr_bridge/agg_sink_group_topk.smt2",
	"exprjit.AggArgMinI64": "vibeexpr_bridge/agg_sink_group_topk.smt2",

	// PGv3 wire column encodings (ALL 11)
	"exprjit.WireColInt64":        "vibeexpr_bridge/wire_binary_bridge.smt2",
	"exprjit.WireColInt4":         "vibeexpr_bridge/wire_binary_bridge.smt2",
	"exprjit.WireColInt2":         "vibeexpr_bridge/wire_binary_bridge.smt2",
	"exprjit.WireColFloat64":      "vibeexpr_bridge/wire_binary_bridge.smt2",
	"exprjit.WireColBool":         "vibeexpr_bridge/wire_binary_bridge.smt2",
	"exprjit.WireColBoolText":     "vibeexpr_bridge/wire_binary_bridge.smt2",
	"exprjit.WireColInt64Text":    "vibeexpr_bridge/wire_binary_bridge.smt2",
	"exprjit.WireColTimestamp64":  "vibeexpr_bridge/wire_binary_bridge.smt2",
	"exprjit.WireColUUID16":       "vibeexpr_bridge/wire_binary_bridge.smt2",
	"exprjit.WireColUUID16Biased": "vibeexpr_bridge/wire_binary_bridge.smt2",
	"exprjit.WireColStrView16":    "vibeexpr_bridge/wire_binary_bridge.smt2",

	// JSONB batch evaluation kernels (ALL 7)
	"exprjit.EvalJSONBGetBoolBatch":   "vibeexpr_bridge/jsonb_bridge.smt2",
	"exprjit.EvalJSONBGetF64Batch":    "vibeexpr_bridge/jsonb_bridge.smt2",
	"exprjit.EvalJSONBGetI64Batch":    "vibeexpr_bridge/jsonb_bridge.smt2",
	"exprjit.EvalJSONBHasKeyBatch":    "vibeexpr_bridge/jsonb_bridge.smt2",
	"exprjit.EvalJSONBStrEqBatch":     "vibeexpr_bridge/jsonb_bridge.smt2",
	"exprjit.EvalJSONBStrPrefixBatch": "vibeexpr_bridge/jsonb_bridge.smt2",
	"exprjit.EvalJSONBTypeOfBatch":    "vibeexpr_bridge/jsonb_bridge.smt2",

	// Interval bound DAG nodes
	"dBoundAbsI64":      "vibeexpr_bridge/interval_bounds_i64.smt2",
	"dBoundAbsF64":      "vibeexpr_bridge/interval_bounds_real.smt2",
	"dBoundSqrtF64":     "vibeexpr_bridge/interval_bounds_real.smt2",
	"dBoundModI64":      "vibeexpr_bridge/interval_bounds_arith_lia.smt2",
	"dBoundBitwiseI64":  "vibeexpr_bridge/interval_bounds_i64.smt2",
	"dBoundShiftI64":    "vibeexpr_bridge/interval_bounds_i64.smt2",
	"dBoundBinI64":      "vibeexpr_bridge/interval_bounds_arith_lia.smt2",
	"dBoundBinF64":      "vibeexpr_bridge/interval_bounds_real.smt2",
	"dBoundCoalesceI64": "vibeexpr_bridge/interval_bounds_arith_lia.smt2",
	"dBoundCoalesceF64": "vibeexpr_bridge/interval_bounds_real.smt2",
	"dBoundColI64":      "vibeexpr_bridge/interval_bounds_arith_lia.smt2",
	"dBoundColF64":      "vibeexpr_bridge/interval_bounds_real.smt2",
	"dBoundConstI64":    "vibeexpr_bridge/interval_bounds_arith_lia.smt2",
	"dBoundConstF64":    "vibeexpr_bridge/interval_bounds_real.smt2",
	"dBoundI64ToF64":    "vibeexpr_bridge/interval_bounds_real.smt2",
	"dBoundMinMaxI64":   "vibeexpr_bridge/interval_bounds_arith_lia.smt2",
	"dBoundMinMaxF64":   "vibeexpr_bridge/interval_bounds_real.smt2",
	"dBoundNegI64":      "vibeexpr_bridge/interval_bounds_i64.smt2",
	"dBoundNegF64":      "vibeexpr_bridge/interval_bounds_real.smt2",
	"dBoundNullI64":     "vibeexpr_bridge/sql_conditionals_3vl.smt2",
	"dBoundNullF64":     "vibeexpr_bridge/sql_conditionals_3vl.smt2",
	"dBoundNullIfI64":   "vibeexpr_bridge/interval_bounds_arith_lia.smt2",
	"dBoundParamI64":    "vibeexpr_bridge/interval_bounds_arith_lia.smt2",
	"dBoundParamF64":    "vibeexpr_bridge/interval_bounds_real.smt2",
	"dBoundSelectI64":   "vibeexpr_bridge/interval_bounds_arith_lia.smt2",
	"dBoundJSONBMeta":   "vibeexpr_bridge/jsonb_bridge.smt2",
	"dBoundSelectF64":   "vibeexpr_bridge/interval_bounds_real.smt2",
}

func TestVibeexprOperationSMTCoverageMatrix(t *testing.T) {
	re := regexp.MustCompile(`\b(exprjit\.(?:Op|Sink|StrOp|Agg|WireCol|EvalJSONB)[A-Za-z0-9_]+|dBound[A-Za-z0-9_]+)\b`)
	ignore := map[string]bool{
		"exprjit.OpInvalid":   true,
		"exprjit.SinkKind":    true,
		"exprjit.StrOpNone":   true,
		"exprjit.AggNone":     true,
		"exprjit.AggOp":       true,
		"exprjit.AggResult":   true,
		"exprjit.AggSpec":     true,
		"exprjit.WireColSpec": true,
	}
	found := make(map[string]bool)
	for _, root := range []string{"../sql", "../query"} {
		err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if d.IsDir() || !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
				return nil
			}
			data, err := os.ReadFile(path)
			if err != nil {
				return err
			}
			for _, m := range re.FindAllString(string(data), -1) {
				if ignore[m] {
					continue
				}
				found[m] = true
			}
			return nil
		})
		if err != nil {
			t.Fatalf("walk %s: %v", root, err)
		}
	}

	var missing []string
	var ops, sinks, strops, aggs, wires, jsonbs, bounds int
	for sym := range found {
		if _, ok := smtCoverageManifest[sym]; !ok {
			missing = append(missing, sym)
		}
		switch {
		case strings.HasPrefix(sym, "exprjit.Op"):
			ops++
		case strings.HasPrefix(sym, "exprjit.Sink"):
			sinks++
		case strings.HasPrefix(sym, "exprjit.StrOp"):
			strops++
		case strings.HasPrefix(sym, "exprjit.Agg"):
			aggs++
		case strings.HasPrefix(sym, "exprjit.WireCol"):
			wires++
		case strings.HasPrefix(sym, "exprjit.EvalJSONB"):
			jsonbs++
		case strings.HasPrefix(sym, "dBound"):
			bounds++
		}
	}
	if len(missing) > 0 {
		slices.Sort(missing)
		t.Fatalf("operations missing from SMT coverage manifest: %v", missing)
	}

	// Verify every referenced .smt2 proof file exists on disk.
	modDir := ""
	for sym, ref := range smtCoverageManifest {
		var p string
		if strings.HasPrefix(ref, "vibeexpr:") {
			if modDir == "" {
				modDir = vibeexprModuleDir(t)
			}
			p = filepath.Join(modDir, "proofs", strings.TrimPrefix(ref, "vibeexpr:"))
		} else {
			p = ref
		}
		if _, err := os.Stat(p); err != nil {
			t.Fatalf("manifest entry %s references missing SMT file %s: %v", sym, p, err)
		}
	}

	t.Logf("100%% SMT coverage verified: %d exprjit.Op*, %d exprjit.Sink*, %d exprjit.StrOp*, %d exprjit.Agg*, %d exprjit.WireCol*, %d exprjit.EvalJSONB*, %d dBound* (%d total symbols)",
		ops, sinks, strops, aggs, wires, jsonbs, bounds, len(found))
}
