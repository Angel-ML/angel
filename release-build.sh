#!/usr/bin/env bash
#
# Release build for Angel.
#
# Always starts from a clean tree: a plain `mvn package` reuses whatever is already in
# `target/classes`, and an IDE can leave *failed* compilation stubs there (they contain the
# marker "Unresolved compilation problems" and extend java.lang.Object instead of their real
# superclass). Such a stub compiles into the release package and only blows up at runtime with
# a `VerifyError` or `NoSuchMethodError`. The script verifies that no stub survived before it
# reports success.
#
# Usage:
#   ./release-build.sh                                  # clean package, tests skipped
#   ./release-build.sh -DprotocCommand=/opt/protoc-2.5.0
#   ./release-build.sh -s /path/to/settings.xml -DprotocCommand=/opt/protoc-2.5.0
#   SKIP_TESTS=false ./release-build.sh                 # also run the unit tests
#
# Everything passed after the script name is forwarded to Maven.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$ROOT"

SKIP_TESTS="${SKIP_TESTS:-true}"
MVN="${MVN:-mvn}"

MAVEN_ARGS=("$@")
if [ "$SKIP_TESTS" = "true" ]; then
  MAVEN_ARGS+=("-Dmaven.test.skip=true")
fi

echo "===== [1/4] clean ====="
# Never rely on an incremental state: stale or IDE-generated classes must not reach the package.
"$MVN" clean "${MAVEN_ARGS[@]}"

echo "===== [2/4] package ====="
"$MVN" package "${MAVEN_ARGS[@]}"

echo "===== [3/4] verify compiled classes ====="
# Detects Eclipse-compiler error stubs, which `javac` would never produce.
STUBS=$(find . -type d -path '*/target/classes' -print0 \
  | xargs -0 grep -rl --include='*.class' -a 'Unresolved compilation problems' 2>/dev/null || true)

if [ -n "$STUBS" ]; then
  echo "ERROR: failed compilation stubs found in target/classes:" >&2
  echo "$STUBS" >&2
  echo "Run 'mvn clean' and rebuild; do not ship this package." >&2
  exit 1
fi
echo "no failed compilation stubs found"

PACKAGE=$(ls -1 dist/target/angel-*-bin.zip 2>/dev/null | head -1 || true)
if [ -z "$PACKAGE" ]; then
  echo "ERROR: dist/target/angel-*-bin.zip was not produced" >&2
  exit 1
fi

echo "===== [4/4] package ====="
echo "package: $PACKAGE"
echo "size   : $(du -h "$PACKAGE" | cut -f1)"
if command -v sha256sum >/dev/null 2>&1; then
  echo "sha256 : $(sha256sum "$PACKAGE" | cut -d' ' -f1)"
fi
