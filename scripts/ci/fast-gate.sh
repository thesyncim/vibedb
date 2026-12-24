#!/usr/bin/env bash
set -euo pipefail

# Fast pre-merge contract gate.
# Respects GOCACHE and GOEXPERIMENT from the environment without mutating tracked files permanently.

REPO_ROOT="$(git rev-parse --show-toplevel)"
cd "${REPO_ROOT}"

GO_BIN="${GO:-go}"
GOFMT_BIN="${GOFMT:-gofmt}"
export GOEXPERIMENT="${GOEXPERIMENT:-simd}"

started_at="$(date +%s)"
step() {
	echo "==> $1"
}

# 1. gofmt check across changed Go files (or all tracked Go files when --all is passed).
step "gofmt check"
if [[ "${1:-}" == "--all" ]]; then
	unformatted="$("${GOFMT_BIN}" -l .)"
else
	mapfile_list=()
	while IFS= read -r path; do
		[[ -n "${path}" && -f "${path}" ]] && mapfile_list+=("${path}")
	done < <(
		{
			git diff --name-only --diff-filter=ACMR HEAD -- '*.go'
			git ls-files --others --exclude-standard -- '*.go'
		} | sort -u
	)
	if ((${#mapfile_list[@]} > 0)); then
		unformatted="$("${GOFMT_BIN}" -l "${mapfile_list[@]}")"
	else
		unformatted=""
	fi
fi
if [[ -n "${unformatted}" ]]; then
	echo "ERROR: unformatted Go files:" >&2
	echo "${unformatted}" >&2
	exit 1
fi

# 2. Buildgate and feature-state contracts.
step "buildgate & featurestate tests"
"${GO_BIN}" test -count=1 ./internal/buildgate/... ./internal/featurestate/...

# 3. Generated feature-state doc freshness (restore file on exit if it started clean).
step "featurestate doc freshness"
doc_was_clean=0
if git diff --quiet -- docs/distributed-feature-state.md; then
	doc_was_clean=1
fi
restore_doc() {
	if ((doc_was_clean == 1)); then
		git checkout -- docs/distributed-feature-state.md >/dev/null 2>&1 || true
	fi
}
trap restore_doc EXIT
"${GO_BIN}" generate ./internal/featurestate
if ! git diff --exit-code -- docs/distributed-feature-state.md; then
	echo "ERROR: docs/distributed-feature-state.md is out of date; run 'go generate ./internal/featurestate'." >&2
	exit 1
fi

# 4. 4-target cross-compile check (no execution).
step "4-target cross-compile check"
for target in linux/386 windows/386 windows/amd64 windows/arm64; do
	os="${target%/*}"
	arch="${target#*/}"
	echo "    ${os}/${arch}"
	CGO_ENABLED=0 GOOS="${os}" GOARCH="${arch}" "${GO_BIN}" test -run '^$' -exec=true ./...
done

# 5. Struct-density guard.
step "struct-density guard"
"${GO_BIN}" test -count=1 -run '^TestNormalBatchWorkspaceExplicitDensityAndWarmAllocations$' ./internal/replicatedstate

# 6. Zero-alloc hot-path guards.
step "zero-alloc hot-path guards"
"${GO_BIN}" test -count=1 -run '^TestEmbeddedRecompileZeroAlloc$' .
"${GO_BIN}" test -count=1 -run '^(TestLateMatToPGWireZeroAllocs|TestResultWireAllocations|TestVRS1DirectWireZeroAllocsAndStats)$' ./pgwire

elapsed="$(( $(date +%s) - started_at ))"
echo "fast-gate passed in ${elapsed}s"
