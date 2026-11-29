"""ДЗ2: stg_orders."""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from common import (make_spark, load_window, sink_has_data, jdbc_read,
                    read_window, write_window, write_snapshot)
from pyspark.sql import functions as F

def transform(orders):
    return orders.select(
        "order_id", "customer_id",
        F.col("order_created_at").cast("timestamp").alias("ordered_at"),
        F.to_date("order_created_at").alias("order_date"),
        F.col("status").alias("order_status"),
        F.col("total_amount").alias("order_amount"),
        (F.col("status") == "test").alias("is_test_order"),
    )


def run(spark, start, end):
    orders = read_window(spark, "raw/orders", "order_created_dt", start, end)
    write_window(transform(orders), "staging/stg_orders", "order_date", start, end)


if __name__ == "__main__":
    start, end = load_window()
    spark = make_spark("stg_orders")
    try:
        run(spark, start, end)
    finally:
        spark.stop()
