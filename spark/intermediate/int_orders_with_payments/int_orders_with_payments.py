"""ДЗ2: int_orders_with_payments."""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from common import (make_spark, load_window, sink_has_data, jdbc_read,
                    read_window, write_window, write_snapshot)
from pyspark.sql import functions as F

def transform(orders, payments):
    success = F.col("payment_status") == "success"
    successful_payment = success & ~F.col("is_refund")
    # SQL FILTER -> условные агрегаты. Возврат не является успешной оплатой,
    # но учитывается в success_operations_count.
    order_payments = payments.groupBy("order_id").agg(
        F.count(F.when(successful_payment, 1)).alias("successful_payments_count"),
        F.coalesce(F.sum(F.when(successful_payment, F.col("amount"))), F.lit(0)).alias("paid_amount"),
        F.coalesce(-F.sum(F.when(F.col("is_refund"), F.col("amount"))), F.lit(0)).alias("refunded_amount"),
        F.min(F.when(successful_payment, F.col("paid_at"))).alias("first_paid_at"),
        F.count(F.when(success, 1)).alias("success_operations_count"),
        F.count(F.when(F.col("payment_status") == "failed", 1)).alias("failed_operations_count"),
        F.count(F.when(F.col("payment_status") == "pending", 1)).alias("pending_operations_count"),
    )
    joined = orders.join(order_payments, on="order_id", how="left")
    # После LEFT JOIN у заказов без платежей появились NULL: заменяем только
    # счётчики и суммы. first_paid_at должен остаться NULL.
    for column in ("successful_payments_count", "paid_amount", "refunded_amount",
                   "success_operations_count", "failed_operations_count", "pending_operations_count"):
        joined = joined.withColumn(column, F.coalesce(F.col(column), F.lit(0)))
    return joined.select(
        "order_id", "customer_id", "ordered_at", "order_date", "order_status",
        "order_amount", "is_test_order", "successful_payments_count", "paid_amount", "refunded_amount",
        (F.col("paid_amount") - F.col("refunded_amount")).alias("net_paid_amount"),
        "first_paid_at",
        ((F.col("order_status") == "paid") & (F.col("successful_payments_count") > 0)).alias("is_confirmed"),
        "success_operations_count", "failed_operations_count", "pending_operations_count",
    )


def run(spark, start, end):
    # Оба источника ограничены окном — именно так требует ДЗ2.
    orders = read_window(spark, "staging/stg_orders", "order_date", start, end)
    payments = read_window(spark, "staging/stg_payments", "paid_dt", start, end, include_null=True)
    write_window(transform(orders, payments), "intermediate/int_orders_with_payments", "order_date", start, end)


if __name__ == "__main__":
    start, end = load_window()
    spark = make_spark("int_orders_with_payments")
    try:
        run(spark, start, end)
    finally:
        spark.stop()
