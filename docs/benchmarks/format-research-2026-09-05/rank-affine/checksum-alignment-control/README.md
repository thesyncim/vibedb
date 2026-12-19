# Isolate checksum loop alignment

[Documentation](../../../../README.md) / [Benchmark recipes](../../../README.md)

A small change in an unrelated function can move a hot loop across a
cache-line boundary. Use these frozen inputs to check whether a packed
scan result is sensitive to code placement.

## Read the controls

1. **Check the assembly.** Two `noescape` functions run the same 16-byte
   XOR loop. `PCALIGN $64` and padding place the loops 24 and 56 bytes
   from a 64-byte boundary. The verifier checks the emitted instructions
   and addresses before six alternating pairs.
2. **Check the checksum.** An independent scalar implementation tests
   both functions across slice offsets, lengths and tail boundaries.
   The stabilized helper folds `uint64` chunks via `encoding/binary` and
   must produce the same byte XOR.
3. **Keep the runs separate.** The workflow copies inputs to temporary
   storage. Only two detached worktrees receive the stabilized helper.
   Compare the original and modified logs in their own ABBA blocks.
   Pooling these with the primary comparison would change the workload.

The seven timed cases include a high-cardinality point read and scans
with one and four workers over three partitioned data sets. The
low-cardinality sets hold 100,000 and one million rows. The
high-cardinality set holds 100,000. Replacement and batch-write profiles
run separately after timing.

## Inputs

- [control Go declarations](checksum_alignment_control.go.txt)
- [control oracle and benchmark](checksum_alignment_control_test.go.txt)
- [control amd64 assembly](checksum_alignment_control_amd64.s.txt)
- [stabilized durable helper](stabilized_touch_unified_scan_all_bytes.go.txt)
- [stabilized durable oracle](stabilized_touch_unified_scan_all_bytes_test.go.txt)
- [control runner](run_control_pairs.py.txt)
- [packed ABBA runner](run_packed_abba.py.txt)
- [control verifier](verify_control.py.txt)
