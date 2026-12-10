#!/usr/bin/env bash
# Regenerates src/db/spanner/googleapis.binpb, the descriptors the gRPC
# transport (src/db/spanner/grpc.rs) maps JSON through, from googleapis at the
# pinned commit. Needs git and protoc; the build itself needs neither.
# Usage: dev/spanner/descriptors.sh
set -euo pipefail

COMMIT=15deb874ce84e88e8ec61d05faba8807362bd375
ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT

git -C "$work" init -q
git -C "$work" remote add origin https://github.com/googleapis/googleapis.git
git -C "$work" sparse-checkout set google/spanner/v1 google/spanner/admin/database/v1 \
  google/longrunning google/api google/rpc google/iam/v1 google/type
git -C "$work" fetch -q --depth 1 --filter=blob:none origin "$COMMIT"
git -C "$work" checkout -q FETCH_HEAD

# error_details beside the services: an operation's error can carry its
# messages in an `Any`, which reads back as JSON only by a type it knows.
protoc --proto_path="$work" --include_imports \
  --descriptor_set_out="$ROOT/src/db/spanner/googleapis.binpb" \
  google/spanner/v1/spanner.proto \
  google/spanner/admin/database/v1/spanner_database_admin.proto \
  google/longrunning/operations.proto \
  google/rpc/error_details.proto
