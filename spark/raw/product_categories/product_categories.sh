#!/usr/bin/env bash
set -euo pipefail
SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
export TZ=UTC
exec spark-submit \
  --master "${SPARK_MASTER:-spark://spark-master:7077}" \
  --name product_categories \
  --deploy-mode client \
  --conf spark.executor.instances=1 \
  --conf spark.executor.cores=1 \
  --conf spark.executor.memory=1g \
  --conf spark.driver.memory=1g \
  --conf spark.dynamicAllocation.enabled=false \
  --conf 'spark.driver.extraJavaOptions=-Duser.timezone=UTC' \
  --conf 'spark.executor.extraJavaOptions=-Duser.timezone=UTC' \
  "$SCRIPT_DIR/product_categories.py" "$@"
