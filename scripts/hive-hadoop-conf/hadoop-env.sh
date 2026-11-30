# Used only by scripts/run_hive.sh. Leave the user's Hadoop installation intact.
# run_hive.sh always exports JAVA_HOME.
export JAVA_HOME="${JAVA_HOME:?run Hive through scripts/run_hive.sh}"
