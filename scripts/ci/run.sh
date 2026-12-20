#!/usr/bin/env bash
# Run one suite. CI installs the tool versions in tools.lock beforehand.
set -euo pipefail
cd "$(dirname "$0")/../.."
suite=${1:?supply a suite}
tmp=$(mktemp -d)
trap 'rm -rf -- "$tmp"' EXIT
export CI_REPORTS=${CI_REPORTS:-"$tmp/reports"}
mkdir -p "$CI_REPORTS"

tests() {
  local name=$1
  shift
  GOFLAGS=-json "$@" | python3 scripts/ci/results.py "$name"
}

case "$suite" in
  docs)
    git diff --check "$BASE_SHA" HEAD
    git ls-files -z -- '*.md' | xargs -0 -r lychee --offline --include-fragments --no-progress --
    ;;
  quality)
    git ls-files -z -- '*.go' | xargs -0 -r gofmt -l > "$tmp/unformatted"
    if [[ -s "$tmp/unformatted" ]]; then
      echo 'Run gofmt on the following files:'
      cat "$tmp/unformatted"
      exit 1
    fi
    git ls-files -z -- '*.sh' | xargs -0 -r shellcheck -S warning
    actionlint
    go mod tidy -diff
    go mod verify
    make vet
    golangci-lint run --timeout=8m --new-from-rev="$BASE_SHA" --build-tags=load,drill,observe ./...
    ;;
  build)
    make build linux
    ;;
  protocol)
    GOBIN="$tmp" go install google.golang.org/protobuf/cmd/protoc-gen-go@v1.36.11
    GOBIN="$tmp" go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@v1.5.1
    PATH="$tmp:$PATH" make proto-check
    git archive "$BASE_SHA" internal | tar -xC "$tmp"
    buf build "$tmp/internal" -o "$tmp/base.bin"
    buf breaking internal --against "$tmp/base.bin"
    ;;
  race)
    tests race go test -race -count=1 -timeout=12m ./...
    # Check the load generators' own invariants without stressing a service.
    tests generators go test -tags=load -count=1 -run '^TestRate' ./tests
    ;;
  middleware)
    tests redis make test-auth-redis
    tests mysql make test-summary-mysql
    tests kafka make test-write-queue
    tests elasticsearch make test-elasticsearch
    ;;
  deploy)
    make compose-check chart observe-check
    ;;
  coverage)
    git archive "$BASE_SHA" | tar -xC "$tmp"
    make -C "$tmp" coverage
    make coverage
    python3 scripts/ci/coverage_report.py "$BASE_SHA" "$tmp/coverage.out" coverage.out
    cp coverage.out "$CI_REPORTS/"
    ;;
  replication)
    tests replication make test-replication
    ;;
  cluster)
    QS_CLUSTER_MESH=1 tests cluster make test-cluster
    ;;
  sync|replicas|async|drill|async-drill|trace|performance|full-group)
    bash scripts/ci/stack.sh "$suite"
    ;;
  *) echo "Unknown suite: $suite" >&2; exit 2 ;;
esac
