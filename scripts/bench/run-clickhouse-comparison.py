#!/usr/bin/env python3
"""Reproduce a single-node analytical comparison: VibeDB (USING columnar) vs ClickHouse.

Requires Docker, Python 3 and Go 1.27. Creates only uniquely named containers and
volumes; the output directory must be new. Both engines run sequentially in
separate Linux containers with identical --cpus and --memory limits.
"""
import argparse
import hashlib
import json
import math
import os
from pathlib import Path
import subprocess
import time
import uuid

ROOT = Path(__file__).resolve().parents[2]
CLICKHOUSE = "clickhouse/clickhouse-server:24.8-alpine@sha256:b002e56ed5c16e224c312527f6fcba7e77216fec5d7a88a7828f59efc614feb5"
RUNTIME = "golang:1.27-bookworm"


def run(args, *, check=True, **kwargs):
    return subprocess.run([str(x) for x in args], check=check, **kwargs)


def output(args):
    return subprocess.check_output([str(x) for x in args], text=True).strip()


def _try_float(value):
    try:
        num = float(value)
        return num if math.isfinite(num) else None
    except (TypeError, ValueError):
        return None


def cells_equal(a, b, *, rel_tol=1e-5, abs_tol=1e-4):
    if a == b:
        return True
    fa = _try_float(a)
    fb = _try_float(b)
    if fa is not None and fb is not None:
        return math.isclose(fa, fb, rel_tol=rel_tol, abs_tol=abs_tol)
    return False


def verify_query_results(vibe_query, ch_query):
    """Compare canonical result rows from VibeDB and ClickHouse."""
    if vibe_query.get("error") or ch_query.get("error"):
        return False, f"query error (vibedb={vibe_query.get('error')!r}, clickhouse={ch_query.get('error')!r})"
    vr = vibe_query.get("row_count", 0)
    cr = ch_query.get("row_count", 0)
    if vr != cr:
        return False, f"row_count mismatch: vibedb={vr} clickhouse={cr}"
    vrows = vibe_query.get("sample_rows") or []
    crows = ch_query.get("sample_rows") or []
    if len(vrows) != len(crows):
        return False, f"sample_rows length mismatch: vibedb={len(vrows)} clickhouse={len(crows)}"
    for idx, (vrow, crow) in enumerate(zip(vrows, crows)):
        if len(vrow) != len(crow):
            return False, f"row {idx} column count mismatch: vibedb={len(vrow)} clickhouse={len(crow)}"
        for col, (vc, cc) in enumerate(zip(vrow, crow)):
            if not cells_equal(vc, cc):
                return False, f"row {idx} col {col} mismatch: vibedb={vc!r} clickhouse={cc!r}"
    return True, "exact/within-tol"


def build_comparison(vibe_report, ch_report):
    vibe_report = vibe_report or {}
    ch_report = ch_report or {}
    v_queries = {q["name"]: q for q in vibe_report.get("queries", [])}
    c_queries = {q["name"]: q for q in ch_report.get("queries", [])}
    ordered_names = [q["name"] for q in vibe_report.get("queries", [])]
    for q in ch_report.get("queries", []):
        if q["name"] not in v_queries:
            ordered_names.append(q["name"])

    comparisons = []
    all_matched = bool(ordered_names) and vibe_report.get("status") != "failed" and ch_report.get("status") != "failed"
    for name in ordered_names:
        vq = v_queries.get(name)
        cq = c_queries.get(name)
        if vq is None or cq is None:
            matched, note = False, "missing in one engine"
        else:
            matched, note = verify_query_results(vq, cq)
        if not matched:
            all_matched = False
        vp50 = vq["p50_ns"] if vq and not vq.get("error") else None
        cp50 = cq["p50_ns"] if cq and not cq.get("error") else None
        ratio = (vp50 / cp50) if (vp50 is not None and cp50 is not None and cp50 > 0) else None
        comparisons.append({
            "name": name,
            "match": matched,
            "match_note": note,
            "vibedb_cold_ms": (vq["cold_ns"] / 1e6) if vq and not vq.get("error") else None,
            "clickhouse_cold_ms": (cq["cold_ns"] / 1e6) if cq and not cq.get("error") else None,
            "vibedb_p50_ms": (vp50 / 1e6) if vp50 is not None else None,
            "clickhouse_p50_ms": (cp50 / 1e6) if cp50 is not None else None,
            "p50_ratio_vibedb_over_ch": ratio,
            "vibedb_p99_ms": (vq["p99_ns"] / 1e6) if vq and not vq.get("error") else None,
            "clickhouse_p99_ms": (cq["p99_ns"] / 1e6) if cq and not cq.get("error") else None,
            "vibedb_io": vq.get("io") if vq else None,
            "clickhouse_io": cq.get("io") if cq else None,
            "vibedb_error": vq.get("error") if vq else "missing",
            "clickhouse_error": cq.get("error") if cq else "missing",
        })
    return {
        "rows": vibe_report.get("rows") or ch_report.get("rows") or 0,
        "repetitions": vibe_report.get("repetitions") or ch_report.get("repetitions") or 0,
        "all_results_matched": all_matched,
        "engine_status": {
            "vibedb": vibe_report.get("status", "missing"),
            "clickhouse": ch_report.get("status", "missing"),
        },
        "engine_errors": {
            "vibedb": vibe_report.get("error") or ("" if vibe_report else "report missing"),
            "clickhouse": ch_report.get("error") or ("" if ch_report else "report missing"),
        },
        "load": {
            "vibedb": vibe_report.get("load"),
            "clickhouse": ch_report.get("load"),
        },
        "queries": comparisons,
    }


def _fmt_ms(val):
    return f"{val:,.2f}" if val is not None else "ERR"


def _fmt_io_mb(io_obj):
    if not io_obj or not io_obj.get("available"):
        return "N/A"
    d = io_obj.get("delta") or {}
    r_mb = d.get("rbytes", 0) / (1024 * 1024)
    w_mb = d.get("wbytes", 0) / (1024 * 1024)
    return f"{r_mb:.2f}R/{w_mb:.2f}W"


def render_markdown(comparison, manifest=None):
    lines = ["# VibeDB (`USING columnar`) vs ClickHouse Analytical Comparison", ""]
    if manifest:
        lim = manifest.get("limits", {})
        lines.append(
            f"- **Rows:** {comparison['rows']:,} | **Warm repetitions:** {comparison['repetitions']} | "
            f"**Container limits:** {lim.get('cpus', '?')} CPUs, {lim.get('memory', '?')} RAM (equal per container)"
        )
        lines.append(f"- **ClickHouse image:** `{manifest.get('clickhouse_image', CLICKHOUSE)}`")
        lines.append(f"- **VibeDB mode:** single-node embedded `sql/driver` (`CREATE TABLE ... USING columnar` / `VCSB`)")
        lines.append(f"- **Result equality across engines:** {'PASS (all queries match)' if comparison['all_results_matched'] else 'MISMATCH (see table)'}")
        lines.append("")

    lines.extend(["## Bulk Load & Storage Footprint", ""])
    lines.append("| Engine | Load Time (s) | Rows/s | Disk After Load (MiB) | Bytes/Row (Load) | Disk After Settle (MiB) | Bytes/Row (Settled) | Load IO (R/W MB) | Load Write IOPS |")
    lines.append("|---|---:|---:|---:|---:|---:|---:|---:|---:|")
    for label, key in (("VibeDB (`USING columnar`)", "vibedb"), ("ClickHouse (`MergeTree`)", "clickhouse")):
        ld = (comparison.get("load") or {}).get(key) or {}
        status = (comparison.get("engine_status") or {}).get(key, "complete")
        if not ld or status == "failed" or ld.get("elapsed_ns", 0) <= 0:
            cell = "FAILED" if status in ("failed", "missing") else "N/A"
            lines.append(f"| {label} | {cell} | - | - | - | - | - | - | - |")
            continue
        elapsed_s = ld.get("elapsed_ns", 0) / 1e9
        disk_load_mib = ld.get("disk_bytes_after_load", 0) / (1024 * 1024)
        bpr_load = ld.get("bytes_per_row_after_load", 0.0)
        settle_bytes = ld.get("disk_bytes_after_settle")
        settle_mib = f"{settle_bytes / (1024 * 1024):,.2f}" if settle_bytes else "-"
        settle_bpr = f"{ld.get('bytes_per_row_after_settle', 0.0):,.2f}" if settle_bytes else "-"
        io_obj = ld.get("io") or {}
        w_iops = f"{io_obj['write_iops']:,.1f}" if io_obj.get("available") else "N/A"
        lines.append(
            f"| {label} | {elapsed_s:,.2f} | {ld.get('rows_per_sec', 0):,.0f} | "
            f"{disk_load_mib:,.2f} | {bpr_load:,.2f} | {settle_mib} | {settle_bpr} | "
            f"{_fmt_io_mb(io_obj)} | {w_iops} |"
        )

    lines.extend(["", "## Query Latency & I/O Comparison (ms; lower is faster)", ""])
    lines.append("| Query | Cold VibeDB (ms) | Cold CH (ms) | p50 VibeDB (ms) | p50 CH (ms) | VibeDB / CH (p50) | p99 VibeDB (ms) | p99 CH (ms) | Match | VibeDB IO | CH IO |")
    lines.append("|---|---:|---:|---:|---:|---:|---:|---:|---|---|---|")
    for q in comparison.get("queries", []):
        ratio = f"{q['p50_ratio_vibedb_over_ch']:.2f}×" if q.get("p50_ratio_vibedb_over_ch") is not None else "N/A"
        match_cell = "PASS" if q["match"] else f"FAIL ({q['match_note']})"
        lines.append(
            f"| `{q['name']}` | {_fmt_ms(q['vibedb_cold_ms'])} | {_fmt_ms(q['clickhouse_cold_ms'])} | "
            f"{_fmt_ms(q['vibedb_p50_ms'])} | {_fmt_ms(q['clickhouse_p50_ms'])} | {ratio} | "
            f"{_fmt_ms(q['vibedb_p99_ms'])} | {_fmt_ms(q['clickhouse_p99_ms'])} | {match_cell} | "
            f"{_fmt_io_mb(q.get('vibedb_io'))} | {_fmt_io_mb(q.get('clickhouse_io'))} |"
        )
    for engine, err in (comparison.get("engine_errors") or {}).items():
        if err:
            lines.append(f"\n- **{engine} error:** `{err}`")
    lines.append("")
    lines.append(
        "_Notes: ClickHouse `MergeTree` uses OS page-cache buffered inserts by default (no per-insert `fsync`, "
        "so short loads may show `0.00W` in cgroup `io.stat` until dirty writeback), whereas VibeDB fsyncs each "
        "committed batch. VibeDB runs embedded (`sql/driver`) while ClickHouse is queried over loopback HTTP._"
    )
    lines.append("")
    return "\n".join(lines)


def run_engine_container(engine, *, bench_bin, arch, dest, args):
    name = f"vibedb-ch-{engine}-{uuid.uuid4().hex[:10]}"
    volume = f"{name}-data"
    created = False
    io_path = "/sys/fs/cgroup/io.stat" if args.io_stats else "/nonexistent-io-stats-disabled"
    out_json = dest / f"{engine}.json"
    log_path = dest / f"{engine}.log"
    try:
        run(["docker", "volume", "create", volume])
        if engine == "clickhouse":
            run([
                "docker", "run", "-d", "--name", name,
                f"--cpus={args.cpus}", f"--memory={args.memory}",
                "--mount", f"source={volume},target=/var/lib/clickhouse",
                "-e", "CLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT=1",
                CLICKHOUSE,
            ])
            created = True
            run(["docker", "cp", bench_bin, f"{name}:/tmp/vibedb-columnar-bench"])
            # Wait for ClickHouse HTTP ping
            deadline = time.monotonic() + 60
            while True:
                ping = run(["docker", "exec", name, "wget", "-qO-", "http://127.0.0.1:8123/ping"],
                           stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, check=False)
                if ping.returncode == 0:
                    break
                if time.monotonic() > deadline:
                    raise RuntimeError("ClickHouse startup timed out")
                time.sleep(0.5)
            cmd = [
                "docker", "exec", name, "/tmp/vibedb-columnar-bench",
                "-engine", "clickhouse",
                "-rows", str(args.rows),
                "-batch-size", str(args.batch_size),
                "-repetitions", str(args.repetitions),
                "-ch-url", "http://127.0.0.1:8123",
                "-data-dir", "/var/lib/clickhouse",
                "-io-stat-path", io_path,
                "-output", "/tmp/report.json",
            ]
        else:
            run([
                "docker", "run", "-d", "--name", name,
                f"--cpus={args.cpus}", f"--memory={args.memory}",
                "--mount", f"source={volume},target=/data",
                "--entrypoint", "sleep", RUNTIME, "infinity",
            ])
            created = True
            run(["docker", "cp", bench_bin, f"{name}:/tmp/vibedb-columnar-bench"])
            cmd = [
                "docker", "exec", name, "/tmp/vibedb-columnar-bench",
                "-engine", "vibedb",
                "-rows", str(args.rows),
                "-batch-size", str(args.batch_size),
                "-repetitions", str(args.repetitions),
                "-db-path", "/data/vibe/orders.vdb",
                "-data-dir", "/data/vibe",
                "-io-stat-path", io_path,
                "-output", "/tmp/report.json",
            ]
        docker_io_before = None
        if args.io_stats:
            try:
                docker_io_before = output(["docker", "stats", "--no-stream", "--format", "{{.BlockIO}}", name])
            except subprocess.CalledProcessError:
                docker_io_before = None
        with log_path.open("w") as log:
            completed = run(cmd, stdout=log, stderr=subprocess.STDOUT, check=False)
        if args.io_stats:
            try:
                docker_io_after = output(["docker", "stats", "--no-stream", "--format", "{{.BlockIO}}", name])
            except subprocess.CalledProcessError:
                docker_io_after = None
            (dest / f"{engine}-docker-io-fallback.json").write_text(
                json.dumps({"before_block_io": docker_io_before, "after_block_io": docker_io_after}, indent=2) + "\n"
            )
        run(["docker", "cp", f"{name}:/tmp/report.json", out_json], check=False)
        return completed.returncode
    finally:
        if created:
            run(["docker", "rm", "-f", name], check=False, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        run(["docker", "volume", "rm", volume], check=False, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    parser.add_argument("--rows", type=int, default=10_000_000, help="dataset row count (default 10M)")
    parser.add_argument("--quick", action="store_true", help="quick mode: 1M rows and 3 warm repetitions")
    parser.add_argument("--batch-size", type=int, default=64, help="rows per multi-row INSERT batch for VibeDB (max 64 by durable batch limit)")
    parser.add_argument("--repetitions", type=int, default=5, help="warm query repetitions after cold first run")
    parser.add_argument("--cpus", type=int, default=8, help="equal CPU limit per engine container")
    parser.add_argument("--memory", default="8g", help="equal memory limit per engine container")
    parser.add_argument("--order", choices=["clickhouse-first", "vibedb-first"], default="clickhouse-first")
    parser.add_argument("--io-stats", action=argparse.BooleanOptionalAction, default=True)
    args = parser.parse_args()
    if args.quick:
        if args.rows == 10_000_000:
            args.rows = 1_000_000
        if args.repetitions == 5:
            args.repetitions = 3
    if args.rows < 10:
        parser.error("--rows must be >= 10")
    if args.batch_size < 1:
        parser.error("--batch-size must be >= 1")
    if args.repetitions < 1:
        parser.error("--repetitions must be >= 1")
    if args.cpus < 1:
        parser.error("--cpus must be >= 1")

    dest = args.output.resolve()
    dest.mkdir(mode=0o700)  # refuses an existing evidence directory
    bins = dest / "bin"
    bins.mkdir()

    arch = {"arm64": "arm64", "aarch64": "arm64", "x86_64": "amd64", "amd64": "amd64"}[
        output(["docker", "info", "--format", "{{.Architecture}}"])
    ]
    env = dict(os.environ, GOOS="linux", GOARCH=arch, CGO_ENABLED="0", GOEXPERIMENT="simd")
    bench_bin = bins / "vibedb-columnar-bench"
    run(["go", "build", "-o", bench_bin, "./cmd/vibedb-columnar-bench"], cwd=ROOT, env=env)

    if run(["docker", "image", "inspect", CLICKHOUSE], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, check=False).returncode:
        run(["docker", "pull", CLICKHOUSE])
    if run(["docker", "image", "inspect", RUNTIME], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, check=False).returncode:
        run(["docker", "pull", RUNTIME])

    manifest = {
        "source_revision": output(["git", "-C", ROOT, "rev-parse", "HEAD"]),
        "source_status": output(["git", "-C", ROOT, "status", "--porcelain"]),
        "go_version": output(["go", "version"]),
        "architecture": arch,
        "clickhouse_image": CLICKHOUSE,
        "runtime_image": RUNTIME,
        "limits": {"cpus": args.cpus, "memory": args.memory},
        "options": {k: str(v) if isinstance(v, Path) else v for k, v in vars(args).items()},
        "binary_sha256": {bench_bin.name: hashlib.sha256(bench_bin.read_bytes()).hexdigest()},
        "method": (
            "separate Linux containers with equal --cpus and --memory limits; dedicated Docker volumes; "
            "engines run sequentially; identical deterministic SplitMix64 orders dataset; "
            "VibeDB USING columnar currently runs single-node embedded sql/driver; "
            "ClickHouse runs single-node MergeTree ORDER BY id"
        ),
    }
    (dest / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")

    engines = ["clickhouse", "vibedb"] if args.order == "clickhouse-first" else ["vibedb", "clickhouse"]
    exit_codes = {}
    for engine in engines:
        print(f"Running {engine} ({args.rows:,} rows)...", flush=True)
        exit_codes[engine] = run_engine_container(engine, bench_bin=bench_bin, arch=arch, dest=dest, args=args)
        print(f"{engine}: exit={exit_codes[engine]}; log: {dest / (engine + '.log')}", flush=True)

    (dest / "exit-codes.json").write_text(json.dumps(exit_codes, indent=2) + "\n")
    vibe_json = dest / "vibedb.json"
    ch_json = dest / "clickhouse.json"
    if vibe_json.is_file() or ch_json.is_file():
        vibe_report = json.loads(vibe_json.read_text()) if vibe_json.is_file() else None
        ch_report = json.loads(ch_json.read_text()) if ch_json.is_file() else None
        comparison = build_comparison(vibe_report, ch_report)
        (dest / "comparison.json").write_text(json.dumps(comparison, indent=2) + "\n")
        summary_md = render_markdown(comparison, manifest)
        (dest / "summary.md").write_text(summary_md)
        print("\n" + summary_md, flush=True)
        if not comparison["all_results_matched"]:
            return 1
    return 1 if any(exit_codes.values()) else 0


if __name__ == "__main__":
    raise SystemExit(main())
