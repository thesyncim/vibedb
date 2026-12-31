#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

if ! command -v z3 >/dev/null 2>&1; then
  echo "error: z3 not found in PATH" >&2
  exit 1
fi

files=()
while IFS= read -r f; do
  files+=("$f")
done < <(find "$SCRIPT_DIR" -type f -name '*.smt2' | sort)

if [ ${#files[@]} -eq 0 ]; then
  echo "error: no .smt2 files found under $SCRIPT_DIR" >&2
  exit 1
fi

tmp_dir="$(mktemp -d)"
trap 'rm -rf "$tmp_dir"' EXIT

max_jobs="${Z3_JOBS:-4}"
pids=()
idx=0
for f in "${files[@]}"; do
  (
    rel="${f#"$SCRIPT_DIR/"}"
    out_file="$tmp_dir/$idx.out"
    err_file="$tmp_dir/$idx.msg"
    set +e
    z3 -T:60 "$f" >"$out_file" 2>&1
    rc=$?
    set -e

    if [ $rc -ne 0 ]; then
      {
        echo "FAIL $rel (z3 exit $rc)"
        cat "$out_file"
      } >"$err_file"
      exit 1
    fi

    unsat_count=0
    while IFS= read -r line; do
      case "$line" in
        unsat)
          unsat_count=$((unsat_count + 1))
          ;;
        "")
          ;;
        sat|unknown|timeout|*)
          {
            echo "FAIL $rel (unexpected z3 output: $line)"
            cat "$out_file"
          } >"$err_file"
          exit 1
          ;;
      esac
    done <"$out_file"

    if [ "$unsat_count" -eq 0 ]; then
      echo "FAIL $rel (zero unsat checks)" >"$err_file"
      exit 1
    fi

    echo "$unsat_count" >"$tmp_dir/$idx.count"
  ) &
  pids+=("$!")
  idx=$((idx + 1))
  if [ "${#pids[@]}" -ge "$max_jobs" ]; then
    for pid in "${pids[@]}"; do
      wait "$pid" || true
    done
    pids=()
  fi
done
if [ "${#pids[@]}" -gt 0 ]; then
  for pid in "${pids[@]}"; do
    wait "$pid" || true
  done
fi

total_unsat=0
file_count=0
failed=0
i=0
while [ "$i" -lt "${#files[@]}" ]; do
  f="${files[$i]}"
  rel="${f#"$SCRIPT_DIR/"}"
  if [ -f "$tmp_dir/$i.msg" ]; then
    cat "$tmp_dir/$i.msg" >&2
    failed=1
  elif [ -f "$tmp_dir/$i.count" ]; then
    unsat_count="$(cat "$tmp_dir/$i.count")"
    printf "PASS %-44s %3d unsat\n" "$rel" "$unsat_count"
    total_unsat=$((total_unsat + unsat_count))
    file_count=$((file_count + 1))
  else
    echo "FAIL $rel (no solver output)" >&2
    failed=1
  fi
  i=$((i + 1))
done

if [ "$failed" -ne 0 ]; then
  exit 1
fi

printf "TOTAL: %d files, %d unsat checks verified\n" "$file_count" "$total_unsat"
