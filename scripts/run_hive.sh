#!/usr/bin/env bash
# Launch the Hive adapter on any machine. Explicit settings win; otherwise the
# installations are found from the environment, PATH, or the known locations.
set -euo pipefail

PROJECT_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
PYTHON_BIN="${1:?controller Python interpreter is required}"
shift

# The installation directory of a command on PATH, with symbolic links resolved.
home_of() {
  local tool
  tool="$(command -v "$1" 2>/dev/null)" || return 0
  "${PYTHON_BIN}" -c 'import os, sys; print(os.path.dirname(os.path.dirname(os.path.realpath(sys.argv[1]))))' "$tool"
}

# first_with RELATIVE_PATH DIR...: the first directory that contains the executable.
first_with() {
  local relative="$1" dir
  shift
  for dir in "$@"; do
    if [[ -n "$dir" && -x "$dir/$relative" ]]; then
      printf '%s\n' "$dir"
      return 0
    fi
  done
}

# A wrong explicit setting must fail, not silently select another installation.
if [[ -n "${HIVE_JAVA_HOME:-}" && ! -x "${HIVE_JAVA_HOME}/bin/java" ]]; then
  echo "HIVE_JAVA_HOME has no bin/java: ${HIVE_JAVA_HOME}" >&2
  exit 1
fi

# Homebrew's JDK 11 comes before JAVA_HOME so that a Mac whose JAVA_HOME points
# to a newer JDK for other work still runs Hive 4.0 on Java 11.
java_home="$(first_with bin/java "${HIVE_JAVA_HOME:-}" \
  /opt/homebrew/opt/openjdk@11/libexec/openjdk.jdk/Contents/Home \
  "${JAVA_HOME:-}" "$(home_of java)")"
hadoop_home="$(first_with bin/hadoop "${HADOOP_HOME:-}" "$(home_of hadoop)" "${HOME}/software/hadoop-3.4.3")"
hive_home="$(first_with bin/beeline "${HIVE_HOME:-}" "${PROJECT_ROOT}/.runtime/apache-hive-4.0.1-bin" \
  "$(home_of beeline)" /usr/local/hive)"

missing() {
  echo "Hive launcher: $1 was not found. $2" >&2
  exit 1
}
[[ -n "$java_home" ]] || missing "Java" "Set HIVE_JAVA_HOME or JAVA_HOME to a JDK 11 installation."
[[ -n "$hadoop_home" ]] || missing "Hadoop" "Set HADOOP_HOME or put hadoop on PATH."
[[ -n "$hive_home" ]] || missing "Hive" "Set HIVE_HOME or put beeline on PATH."

export JAVA_HOME="$java_home" HADOOP_HOME="$hadoop_home" HIVE_HOME="$hive_home"
export PATH="${JAVA_HOME}/bin:${HADOOP_HOME}/bin:${HIVE_HOME}/bin:${PATH}"

# The mode is the one Pig and MapReduce use (config, .env or environment);
# HIVE_EXECUTION_MODE overrides it. It only selects the Hadoop configuration here.
mode="${HIVE_EXECUTION_MODE:-}"
if [[ -z "$mode" ]]; then
  mode="$(cd "$PROJECT_ROOT" && "${PYTHON_BIN}" -c 'from etl_common.config import hadoop_execution_mode, load_dotenv
load_dotenv()
print(hadoop_execution_mode())')"
fi
if [[ -n "${HIVE_HADOOP_CONF_DIR:-}" ]]; then
  export HADOOP_CONF_DIR="$HIVE_HADOOP_CONF_DIR"
elif [[ "$mode" == "local" ]]; then
  export HADOOP_CONF_DIR="${PROJECT_ROOT}/scripts/hive-hadoop-conf"
else
  export HADOOP_CONF_DIR="${HADOOP_CONF_DIR:-${HADOOP_HOME}/etc/hadoop}"
fi

exec "${PYTHON_BIN}" -m pipelines.hive.adapter "$@"
