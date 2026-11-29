#!/usr/bin/env bash
# Внутри ubuntu-vm: все загрузки, затем независимые проверки результатов.
set -euo pipefail
SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
BASE_DIR="$(cd -- "$SCRIPT_DIR/.." && pwd)"
LOAD_DATE=""
LOG_FILE="$SCRIPT_DIR/checks.log"
while [[ $# -gt 0 ]]; do
  case "$1" in
    --load-date|--log-file)
      [[ $# -ge 2 ]] || { echo "Нет значения $1" >&2; exit 2; }
      if [[ "$1" == --load-date ]]; then LOAD_DATE="$2"; else LOG_FILE="$2"; fi
      shift 2 ;;
    *) echo "Неизвестный аргумент: $1" >&2; exit 2 ;;
  esac
done
python3 -c 'import sys; from datetime import date; d=date.fromisoformat(sys.argv[1]); assert d.isoformat()==sys.argv[1]' "$LOAD_DATE"
mkdir -p -- "$(dirname -- "$LOG_FILE")"
RUN_ID="$(date -u +%Y%m%dT%H%M%SZ)-$$"
export TZ=UTC
trap 'echo "FAILED run_id=$RUN_ID load_date=$LOAD_DATE line=$LINENO" >> "$LOG_FILE"' ERR

for TABLE in customers products product_categories order_items; do
  bash "$BASE_DIR/spark/raw/$TABLE/$TABLE.sh"
done
for TABLE in orders payments events; do
  bash "$BASE_DIR/spark/raw/$TABLE/$TABLE.sh" --load-date "$LOAD_DATE"
done
for MODEL in staging/stg_orders staging/stg_payments intermediate/int_orders_with_payments marts/fct_orders; do
  bash "$BASE_DIR/spark/$MODEL/${MODEL##*/}.sh" --load-date "$LOAD_DATE"
done

spark-submit \
  --master "${SPARK_MASTER:-spark://spark-master:7077}" \
  --name homework-checks \
  --deploy-mode client \
  --conf spark.executor.instances=1 \
  --conf spark.executor.cores=1 \
  --conf spark.executor.memory=1g \
  --conf spark.driver.memory=1g \
  --conf spark.dynamicAllocation.enabled=false \
  --conf 'spark.driver.extraJavaOptions=-Duser.timezone=UTC' \
  --conf 'spark.executor.extraJavaOptions=-Duser.timezone=UTC' \
  "$SCRIPT_DIR/check.py" --check all --load-date "$LOAD_DATE" \
  --log-file "$LOG_FILE" --run-id "$RUN_ID"
echo "Все проверки пройдены: run_id=$RUN_ID load_date=$LOAD_DATE"
