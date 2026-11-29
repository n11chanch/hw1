"""ДЗ2: order_items."""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from common import (make_spark, load_window, sink_has_data, jdbc_read,
                    read_window, write_window, write_snapshot)
from pyspark.sql import functions as F

# У order_items нет даты создания/изменения: окно инкремента построить нельзя.
# Полный overwrite без partitionBy: ограничение 3 дней здесь не применяется.
# sink_has_data не нужен, поскольку первая и повторная загрузки одинаковы.
QUERY = "SELECT order_id, product_id, quantity, unit_price, discount_amount FROM public.order_items"


def run(spark):
    write_snapshot(jdbc_read(spark, QUERY), "raw/order_items")


if __name__ == "__main__":
    spark = make_spark("raw-order_items")
    try:
        run(spark)
    finally:
        spark.stop()
