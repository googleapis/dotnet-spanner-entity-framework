#!/bin/bash

set -euo pipefail

SCRIPT_DIRECTORY=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
cd "$SCRIPT_DIRECTORY"

SKIP_CLONE=${1:-false}
TARGET_REF=${2:-}
SPANNER_LIB_REPOSITORY_URL="${SPANNER_LIB_REPOSITORY_URL:-https://github.com/googleapis/go-sql-spanner.git}"

TEMPORARY_DIRECTORY=""
cleanup() {
  if [ -n "$TEMPORARY_DIRECTORY" ]; then
    rm -rf "$TEMPORARY_DIRECTORY"
  fi
}
trap cleanup EXIT

if [ "$SKIP_CLONE" != "true" ]; then
  TARGET_REF=${TARGET_REF:-main}
  TEMPORARY_DIRECTORY=$(mktemp -d)
  REPOSITORY_DIRECTORY="$TEMPORARY_DIRECTORY/go-sql-spanner"
  mkdir -p "$REPOSITORY_DIRECTORY"
  git -C "$REPOSITORY_DIRECTORY" init -q
  git -C "$REPOSITORY_DIRECTORY" remote add origin "$SPANNER_LIB_REPOSITORY_URL"
  git -C "$REPOSITORY_DIRECTORY" fetch --depth 1 origin "$TARGET_REF"
  git -C "$REPOSITORY_DIRECTORY" checkout -q --detach FETCH_HEAD
else
  if [ -n "$TARGET_REF" ]; then
    echo "Error: target ref ('${TARGET_REF}') cannot be specified when SKIP_CLONE=true." >&2
    exit 1
  fi
  REPOSITORY_DIRECTORY="$SCRIPT_DIRECTORY/go-sql-spanner"
  if [ ! -e "$REPOSITORY_DIRECTORY/.git" ]; then
    echo "Error: go-sql-spanner git repository not found at '${REPOSITORY_DIRECTORY}' when SKIP_CLONE=true." >&2
    exit 1
  fi
  if [ -n "$(git -C "$REPOSITORY_DIRECTORY" status --porcelain)" ]; then
    echo "Error: go-sql-spanner repository has uncommitted changes." >&2
    exit 1
  fi
fi

RESOLVED_COMMIT=$(git -C "$REPOSITORY_DIRECTORY" rev-parse HEAD)
if [[ ! "$RESOLVED_COMMIT" =~ ^[0-9a-f]{40}$ ]]; then
  echo "Error: failed to resolve go-sql-spanner commit SHA (got: '${RESOLVED_COMMIT}')." >&2
  exit 1
fi

rm -f SpannerLib/*.cs
rm -f SpannerLibGrpcImpl/*.cs
rm -f SpannerLibGrpcServer/*.cs
rm -f SpannerLibGrpcV1/*.cs
rm -f ../spannerlib-dotnet-mockserver/*.cs
rm -f ../spanner-ado-net-tests/SpannerLibGrpcTests/*.cs

cp "$REPOSITORY_DIRECTORY"/spannerlib/wrappers/spannerlib-dotnet/spannerlib-dotnet/*.cs SpannerLib
cp "$REPOSITORY_DIRECTORY"/spannerlib/wrappers/spannerlib-dotnet/spannerlib-dotnet-grpc-impl/*.cs SpannerLibGrpcImpl
cp "$REPOSITORY_DIRECTORY"/spannerlib/wrappers/spannerlib-dotnet/spannerlib-dotnet-grpc-server/*.cs SpannerLibGrpcServer
cp "$REPOSITORY_DIRECTORY"/spannerlib/wrappers/spannerlib-dotnet/spannerlib-dotnet-grpc-v1/*.cs SpannerLibGrpcV1
cp "$REPOSITORY_DIRECTORY"/spannerlib/wrappers/spannerlib-dotnet/spannerlib-dotnet-mockserver/*.cs ../spannerlib-dotnet-mockserver
cp "$REPOSITORY_DIRECTORY"/spannerlib/wrappers/spannerlib-dotnet/spannerlib-dotnet-grpc-tests/*.cs ../spanner-ado-net-tests/SpannerLibGrpcTests

cat <<EOF > spanner-lib-version.sh
# Pinned googleapis/go-sql-spanner commit SHA matching the synced SpannerLib .NET wrapper sources.
# Updated automatically by copy-spannerlib-source.sh.
SPANNER_LIB_COMMIT=${RESOLVED_COMMIT}
EOF
