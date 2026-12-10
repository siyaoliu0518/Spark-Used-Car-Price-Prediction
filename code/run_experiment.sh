#!/usr/bin/env bash
set -euo pipefail
ROOT="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
SPARK_SUBMIT="${SPARK_SUBMIT:-${SPARK_HOME:+$SPARK_HOME/bin/}spark-submit}"
PYTHON_BIN="${PYTHON_BIN:-python3}"
MASTER="${MASTER:-local[2]}"
DRIVER_MEMORY="${DRIVER_MEMORY:-2g}"
DATA_URI="${DATA_URI:-file://$ROOT/data}"
OUTPUT_DIR="${OUTPUT_DIR:-$ROOT/results/runs/latest}"
export PYSPARK_PYTHON="$PYTHON_BIN" PYSPARK_DRIVER_PYTHON="$PYTHON_BIN"
mkdir -p "$OUTPUT_DIR"
"$SPARK_SUBMIT" --master "$MASTER" --driver-memory "$DRIVER_MEMORY" \
  "$ROOT/code/spark_run.py" --master "$MASTER" --driver-memory "$DRIVER_MEMORY" \
  --models rf gbt --data-uri "$DATA_URI" --output-dir "$OUTPUT_DIR" "$@" \
  2>&1 | tee "$OUTPUT_DIR/run.log"
