#!/usr/bin/env bash
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$REPO_ROOT"

if [[ -n "${PIG_HOME:-}" ]]; then
  export PATH="$PIG_HOME/bin:$PATH"
fi
if [[ -n "${HADOOP_HOME:-}" ]]; then
  export PATH="$HADOOP_HOME/bin:$HADOOP_HOME/sbin:$PATH"
fi

if ! command -v pig >/dev/null 2>&1; then
  echo "Pig is not on PATH. Export PIG_HOME and add \$PIG_HOME/bin to PATH first." >&2
  exit 1
fi
if ! command -v hdfs >/dev/null 2>&1 || ! command -v yarn >/dev/null 2>&1; then
  echo "Hadoop commands are not on PATH. Export HADOOP_HOME and add its bin and sbin directories to PATH." >&2
  exit 1
fi

echo "Checking YARN NodeManager..."
NODES="$(yarn node -list 2>&1)"
printf '%s\n' "$NODES"
if ! printf '%s\n' "$NODES" | grep -q 'RUNNING'; then
  echo "No RUNNING YARN node found. Start YARN and retry." >&2
  exit 1
fi

echo "Building Pig helper JAR..."
bash pipelines/pig/build.sh

echo "Running and validating the Pig query fixture..."
python -m controller.fixture_runner --pipeline Pig --fixture query
