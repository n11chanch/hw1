#!/usr/bin/env bash
# Запускается ВНУТРИ ubuntu-vm, как указано в ДЗ2. Вложенный docker exec не нужен.
# Для проверки повторного запуска: bash runner.sh 2026-03-05 2026-03-05 2026-03-06
set -uo pipefail
SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
DATES=("$@")
if [[ ${#DATES[@]} -eq 0 ]]; then DATES=(2026-03-05 2026-03-06); fi
FAILED_DATES=()
for LOAD_DATE in "${DATES[@]}"; do
  echo "Запуск за $LOAD_DATE"
  if ! bash "$SCRIPT_DIR/run_check.sh" --load-date "$LOAD_DATE" --log-file "$SCRIPT_DIR/checks.log"; then
    FAILED_DATES+=("$LOAD_DATE")
  fi
done
if [[ ${#FAILED_DATES[@]} -gt 0 ]]; then
  echo "Ошибки за даты: ${FAILED_DATES[*]}" >&2
  exit 1
fi
echo "Все запуски успешно завершены: ${DATES[*]}"
