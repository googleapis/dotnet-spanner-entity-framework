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

# Copy only regular files from the upstream checkout. A symbolic link in the
# upstream tree (as a .cs file or as any directory component on the source
# path) must never be followed: plain `cp src/*.cs dst` would copy the link
# target's contents -- potentially a file outside the upstream repository,
# e.g. elsewhere on the CI runner -- into this repository, where the sync
# workflow would then propose it in a pull request. Likewise, a symlinked
# destination directory would redirect the `rm`/`cp` below outside the tree.
# Validate every source/destination pair before mutating anything, so a
# rejected sync leaves the working tree untouched.
canonical_dir() {
  (cd -- "$1" && pwd -P)
}

is_within() {
  case "$1/" in
    "$2"/*) return 0 ;;
    *) return 1 ;;
  esac
}

assert_no_symlink_components() {
  local current="$1" relative="$2" part
  local -a parts
  IFS='/' read -r -a parts <<< "$relative"
  for part in "${parts[@]}"; do
    [ -n "$part" ] || continue
    if [ -L "$current/$part" ]; then
      echo "Error: refusing to follow symbolic link: $current/$part" >&2
      exit 1
    fi
    current="$current/$part"
  done
  return 0
}

SOURCE_RELATIVE_DIRECTORIES=(
  "spannerlib/wrappers/spannerlib-dotnet/spannerlib-dotnet"
  "spannerlib/wrappers/spannerlib-dotnet/spannerlib-dotnet-grpc-impl"
  "spannerlib/wrappers/spannerlib-dotnet/spannerlib-dotnet-grpc-server"
  "spannerlib/wrappers/spannerlib-dotnet/spannerlib-dotnet-grpc-v1"
  "spannerlib/wrappers/spannerlib-dotnet/spannerlib-dotnet-mockserver"
  "spannerlib/wrappers/spannerlib-dotnet/spannerlib-dotnet-grpc-tests"
)
# Destination paths relative to the parent of this script's directory
# (spanner-ado-net/), which is the only tree this script may write to.
DESTINATION_RELATIVE_DIRECTORIES=(
  "spanner-ado-net/SpannerLib"
  "spanner-ado-net/SpannerLibGrpcImpl"
  "spanner-ado-net/SpannerLibGrpcServer"
  "spanner-ado-net/SpannerLibGrpcV1"
  "spannerlib-dotnet-mockserver"
  "spanner-ado-net-tests/SpannerLibGrpcTests"
)

if [ -L "$REPOSITORY_DIRECTORY" ] || [ ! -d "$REPOSITORY_DIRECTORY" ]; then
  echo "Error: go-sql-spanner repository is not a real directory: $REPOSITORY_DIRECTORY" >&2
  exit 1
fi
if [ -L spanner-lib-version.sh ]; then
  echo "Error: refusing to write through symbolic link: spanner-lib-version.sh" >&2
  exit 1
fi
REPOSITORY_REAL_DIRECTORY=$(canonical_dir "$REPOSITORY_DIRECTORY")
DESTINATION_ROOT_DIRECTORY=$(canonical_dir "$SCRIPT_DIRECTORY/..")

for index in "${!SOURCE_RELATIVE_DIRECTORIES[@]}"; do
  source_relative="${SOURCE_RELATIVE_DIRECTORIES[$index]}"
  destination_relative="${DESTINATION_RELATIVE_DIRECTORIES[$index]}"
  source_directory="$REPOSITORY_DIRECTORY/$source_relative"
  destination_directory="$DESTINATION_ROOT_DIRECTORY/$destination_relative"

  assert_no_symlink_components "$REPOSITORY_DIRECTORY" "$source_relative"
  assert_no_symlink_components "$DESTINATION_ROOT_DIRECTORY" "$destination_relative"
  if [ ! -d "$source_directory" ]; then
    echo "Error: source directory not found: $source_directory" >&2
    exit 1
  fi
  if [ ! -d "$destination_directory" ]; then
    echo "Error: destination directory not found: $destination_directory" >&2
    exit 1
  fi
  if ! is_within "$(canonical_dir "$source_directory")" "$REPOSITORY_REAL_DIRECTORY"; then
    echo "Error: source directory escapes the go-sql-spanner repository: $source_directory" >&2
    exit 1
  fi
  if ! is_within "$(canonical_dir "$destination_directory")" "$DESTINATION_ROOT_DIRECTORY"; then
    echo "Error: destination directory escapes spanner-ado-net: $destination_directory" >&2
    exit 1
  fi

  shopt -s nullglob
  source_files=("$source_directory"/*.cs)
  shopt -u nullglob
  if [ "${#source_files[@]}" -eq 0 ]; then
    echo "Error: no .cs files found in $source_directory" >&2
    exit 1
  fi
  for source_file in "${source_files[@]}"; do
    if [ -L "$source_file" ] || [ ! -f "$source_file" ]; then
      echo "Error: refusing to copy non-regular or symlinked file: $source_file" >&2
      exit 1
    fi
  done
done

for index in "${!SOURCE_RELATIVE_DIRECTORIES[@]}"; do
  source_directory="$REPOSITORY_DIRECTORY/${SOURCE_RELATIVE_DIRECTORIES[$index]}"
  destination_directory="$DESTINATION_ROOT_DIRECTORY/${DESTINATION_RELATIVE_DIRECTORIES[$index]}"
  shopt -s nullglob
  source_files=("$source_directory"/*.cs)
  shopt -u nullglob
  rm -f "$destination_directory"/*.cs
  for source_file in "${source_files[@]}"; do
    if [ -L "$source_file" ] || [ ! -f "$source_file" ]; then
      echo "Error: refusing to copy non-regular or symlinked file: $source_file" >&2
      exit 1
    fi
    cp -P -- "$source_file" "$destination_directory/"
    if [ -L "$destination_directory/$(basename -- "$source_file")" ]; then
      echo "Error: copied destination is a symbolic link: $source_file" >&2
      exit 1
    fi
  done
done

cat <<EOF > spanner-lib-version.sh
# Pinned googleapis/go-sql-spanner commit SHA matching the synced SpannerLib .NET wrapper sources.
# Updated automatically by copy-spannerlib-source.sh.
SPANNER_LIB_COMMIT=${RESOLVED_COMMIT}
EOF
