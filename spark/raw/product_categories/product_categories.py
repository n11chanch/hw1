"""ДЗ2: product_categories."""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from common import (make_spark, load_window, sink_has_data, jdbc_read,
                    read_window, write_window, write_snapshot)
from pyspark.sql import functions as F

# Справочник маленький: читаем все строки и все колонки без WHERE.
# Полный overwrite без partitionBy: ограничение 3 дней здесь не применяется.
# sink_has_data не нужен, поскольку первая и повторная загрузки одинаковы.
QUERY = "SELECT category_id, parent_category_id, category_name FROM public.product_categories"


def run(spark):
    write_snapshot(jdbc_read(spark, QUERY), "raw/product_categories")


if __name__ == "__main__":
    spark = make_spark("raw-product_categories")
    try:
        run(spark)
    finally:
        spark.stop()
