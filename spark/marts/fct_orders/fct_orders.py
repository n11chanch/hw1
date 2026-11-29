"""ДЗ2: fct_orders."""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from common import (make_spark, load_window, sink_has_data, jdbc_read,
                    read_window, write_window, write_snapshot)
from pyspark.sql import functions as F

COLUMNS = [
    "order_id", "customer_id", "order_date", "ordered_at", "order_status",
    "order_amount", "paid_amount", "refunded_amount", "net_paid_amount",
    "successful_payments_count", "first_paid_at", "is_confirmed",
]


def transform(orders):
    return orders.filter(~F.col("is_test_order")).select(*COLUMNS)


def run(spark, start, end):
    orders = read_window(spark, "intermediate/int_orders_with_payments", "order_date", start, end)
    write_window(transform(orders), "marts/fct_orders", "order_date", start, end)


if __name__ == "__main__":
    start, end = load_window()
    spark = make_spark("fct_orders")
    try:
        run(spark, start, end)
    finally:
        spark.stop()
