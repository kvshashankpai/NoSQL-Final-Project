# Usage: bash wsl/run.sh <Pig|MapReduce|Hive|MongoDB> [local|yarn] [batch_size]
# One timed run on the full NASA logs through controller/main.py, loaded into PostgreSQL.
source "$(dirname "$0")/env.sh"
[ -n "$1" ] || { echo "usage: bash wsl/run.sh <Pig|MapReduce|Hive|MongoDB> [local|yarn] [batch_size]"; exit 2; }
export HADOOP_EXECUTION_MODE=${2:-local}
cd "$NOSQL_HOME"
python3 controller/main.py --pipeline "$1" --batch-size "${3:-1000000}" $NASA_INPUTS
