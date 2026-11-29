#!/usr/bin/env bash
set -euo pipefail

PROJECT_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
PYTHON_BIN="${1:?controller Python interpreter is required}"
shift

# Keep Hive's JDK choice isolated from Pig, MapReduce, and other controller runs.
export JAVA_HOME="${HIVE_JAVA_HOME:-/opt/homebrew/opt/openjdk@11/libexec/openjdk.jdk/Contents/Home}"
export HADOOP_HOME="${HADOOP_HOME:-/Users/shashank/software/hadoop-3.4.3}"
export HIVE_HOME="${HIVE_HOME:-${PROJECT_ROOT}/.runtime/apache-hive-4.0.1-bin}"
export HADOOP_CONF_DIR="${HIVE_HADOOP_CONF_DIR:-${PROJECT_ROOT}/scripts/hive-hadoop-conf}"
export HADOOP_EXECUTION_MODE="${HIVE_EXECUTION_MODE:-${HADOOP_EXECUTION_MODE:-local}}"
export PATH="${JAVA_HOME}/bin:${HADOOP_HOME}/bin:${HIVE_HOME}/bin:${PATH}"

exec "${PYTHON_BIN}" -m pipelines.hive.adapter "$@"
