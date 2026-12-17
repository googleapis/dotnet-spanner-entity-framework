#!/bin/bash

set -euo pipefail

SCRIPT_DIRECTORY=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
cd "$SCRIPT_DIRECTORY"

SKIP_CLONE=${1:-false}
SPANNER_LIB_REPOSITORY_URL="${SPANNER_LIB_REPOSITORY_URL:-https://github.com/googleapis/go-sql-spanner.git}"

SPANNER_LIB_COMMIT=$(awk -F= '{gsub(/\r/, "")} /^SPANNER_LIB_COMMIT=/{print $2; exit}' spanner-lib-version.sh)
if [[ ! "$SPANNER_LIB_COMMIT" =~ ^[0-9a-f]{40}$ ]]; then
  echo "Error: SPANNER_LIB_COMMIT in spanner-lib-version.sh must be a 40-character commit SHA (got: '${SPANNER_LIB_COMMIT}')." >&2
  exit 1
fi

TEMPORARY_DIRECTORY=""
cleanup() {
  if [ -n "$TEMPORARY_DIRECTORY" ]; then
    rm -rf "$TEMPORARY_DIRECTORY"
  fi
}
trap cleanup EXIT

if [ "$SKIP_CLONE" != "true" ]; then
  TEMPORARY_DIRECTORY=$(mktemp -d)
  REPOSITORY_DIRECTORY="$TEMPORARY_DIRECTORY/go-sql-spanner"
  mkdir -p "$REPOSITORY_DIRECTORY"
  git -C "$REPOSITORY_DIRECTORY" init -q
  git -C "$REPOSITORY_DIRECTORY" remote add origin "$SPANNER_LIB_REPOSITORY_URL"
  git -C "$REPOSITORY_DIRECTORY" fetch --depth 1 origin "$SPANNER_LIB_COMMIT"
  git -C "$REPOSITORY_DIRECTORY" checkout -q --detach FETCH_HEAD
else
  REPOSITORY_DIRECTORY="$SCRIPT_DIRECTORY/go-sql-spanner"
  if [ ! -e "$REPOSITORY_DIRECTORY/.git" ]; then
    echo "Error: go-sql-spanner git repository not found at '${REPOSITORY_DIRECTORY}' when SKIP_CLONE=true." >&2
    exit 1
  fi
  if [ -n "$(git -C "$REPOSITORY_DIRECTORY" status --porcelain)" ]; then
    echo "Error: go-sql-spanner repository has uncommitted changes." >&2
    exit 1
  fi
  CURRENT_COMMIT=$(git -C "$REPOSITORY_DIRECTORY" rev-parse HEAD)
  if [ "$CURRENT_COMMIT" != "$SPANNER_LIB_COMMIT" ]; then
    echo "Error: go-sql-spanner is at '${CURRENT_COMMIT}', expected '${SPANNER_LIB_COMMIT}'." >&2
    exit 1
  fi
fi

# Build the gRPC server binaries.
(
  cd "$REPOSITORY_DIRECTORY/spannerlib/grpc-server"
  ./build-executables.sh
)

# Copy the built binaries into this project.
copy_binary() {
  local platform=$1 # e.g., osx-arm64
  local extension=${2:-}
  local binary_source_directory="${REPOSITORY_DIRECTORY}/spannerlib/grpc-server/binaries/${platform}"
  local destination_directory="runtimes/${platform}/native"
  local filename="spannerlib_grpc_server${extension}"

  mkdir -p "${destination_directory}"
  cp "${binary_source_directory}/${filename}" "${destination_directory}/${filename}"
}

copy_binary "osx-arm64"
copy_binary "linux-x64"
copy_binary "linux-arm64"
copy_binary "win-x64" ".exe"
