# Isolate checksum loop alignment

[Documentation](../../../../README.md) / [Benchmark recipes](../../../README.md)

Minor edits in unrelated code can shift a hot loop across a cache-line
boundary and alter throughput without changing the algorithm. These frozen
control inputs test whether packed-scan benchmark results are sensitive to
instruction placement.

## Read the controls

1. **Verify assembly alignment.** Two `noescape` functions execute the same
   16-byte XOR loop, using `PCALIGN $64` and explicit padding to place the
   loops 24 and 56 bytes past a 64-byte boundary. The verifier confirms the
   emitted instructions and loop addresses before running six alternating pairs.
2. **Verify checksum equivalence.** An independent scalar oracle checks both
   assembly functions across slice offsets, lengths, and tail boundaries. The
   stabilized helper folds `uint64` chunks via `encoding/binary` and must
   produce the exact same byte XOR.
3. **Keep control runs isolated.** The workflow copies these inputs into
   temporary storage and applies the stabilized helper only inside two
   detached worktrees. Compare the original and modified logs in their own
   ABBA blocks rather than pooling them with the primary comparison, which
   would mix distinct workloads.

The seven timed cases cover a high-cardinality point read alongside scans with
one and four workers over three partitioned datasets: two low-cardinality sets
with 100,000 and one million rows, and one high-cardinality set with 100,000
rows. Replacement and batch-write profiles execute separately after timing
completes.

## Inputs

- [control Go declarations](checksum_alignment_control.go.txt)
- [control oracle and benchmark](checksum_alignment_control_test.go.txt)
- [control amd64 assembly](checksum_alignment_control_amd64.s.txt)
- [stabilized durable helper](stabilized_touch_unified_scan_all_bytes.go.txt)
- [stabilized durable oracle](stabilized_touch_unified_scan_all_bytes_test.go.txt)
- [control runner](run_control_pairs.py.txt)
- [packed ABBA runner](run_packed_abba.py.txt)
- [control verifier](verify_control.py.txt)
