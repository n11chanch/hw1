"""ДЗ2: customers."""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from common import (make_spark, load_window, sink_has_data, jdbc_read,
                    read_window, write_window, write_snapshot)
from pyspark.sql import functions as F

# Справочник маленький: читаем все строки и все колонки без WHERE.
# Полный overwrite без partitionBy: ограничение 3 дней здесь не применяется.
# sink_has_data не нужен, поскольку первая и повторная загрузки одинаковы.
QUERY = "SELECT customer_id, registered_at, city, acquisition_channel FROM public.customers"


def run(spark):
    write_snapshot(jdbc_read(spark, QUERY), "raw/customers")


if __name__ == "__main__":
    spark = make_spark("raw-customers")
    try:
        run(spark)
    finally:
        spark.stop()
