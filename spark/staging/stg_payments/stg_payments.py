"""ДЗ2: stg_payments."""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from common import (make_spark, load_window, sink_has_data, jdbc_read,
                    read_window, write_window, write_snapshot)
from pyspark.sql import functions as F

def transform(payments):
    return payments.select(
        "payment_id", "order_id", "paid_at", "payment_status", "amount",
        ((F.col("payment_status") == "success") & (F.col("amount") < 0)).alias("is_refund"),
        F.to_date("paid_at").alias("paid_dt"),
    )


def run(spark, start, end):
    payments = read_window(spark, "raw/payments", "paid_dt", start, end, include_null=True)
    write_window(transform(payments), "staging/stg_payments", "paid_dt", start, end, include_null=True)


if __name__ == "__main__":
    start, end = load_window()
    spark = make_spark("stg_payments")
    try:
        run(spark, start, end)
    finally:
        spark.stop()
