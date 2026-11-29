"""Проверки ДЗ2: сравнение полных наборов строк с JDBC/независимым SQL.

Не предполагают, что в любой день обязательно есть заказы или pending.
Каждая проверка пишет JSONL со статусом, run_id и load_date.
"""
import argparse
import json
import sys
from datetime import datetime, timedelta
from pathlib import Path
from uuid import uuid4

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "spark"))
from common import make_spark, parse_date, read_table, read_window, jdbc_read
from pyspark.sql import functions as F


RAW = {
    "customers": (None, None, ["customer_id"]),
    "orders": ("order_created_at", "order_created_dt", ["order_id"]),
    "payments": ("paid_at", "paid_dt", ["payment_id"]),
    "events": ("event_time", "event_dt", ["event_id"]),
    "products": (None, None, ["product_id"]),
    "product_categories": (None, None, ["category_id"]),
    "order_items": (None, None, ["order_id", "product_id"]),
}

STG_ORDERS_SQL = """
SELECT order_id, customer_id, CAST(order_created_at AS TIMESTAMP) AS ordered_at,
       CAST(order_created_at AS DATE) AS order_date, status AS order_status,
       total_amount AS order_amount, status = 'test' AS is_test_order
FROM source_orders
"""

STG_PAYMENTS_SQL = """
SELECT payment_id, order_id, paid_at, payment_status, amount,
       payment_status = 'success' AND amount < 0 AS is_refund,
       CAST(paid_at AS DATE) AS paid_dt
FROM source_payments
"""

INT_SQL = """
WITH order_payments AS (
    SELECT order_id,
      count(*) FILTER (WHERE payment_status = 'success' AND NOT is_refund) AS successful_payments_count,
      coalesce(sum(amount) FILTER (WHERE payment_status = 'success' AND NOT is_refund), 0) AS paid_amount,
      coalesce(-sum(amount) FILTER (WHERE is_refund), 0) AS refunded_amount,
      min(paid_at) FILTER (WHERE payment_status = 'success' AND NOT is_refund) AS first_paid_at,
      count(*) FILTER (WHERE payment_status = 'success') AS success_operations_count,
      count(*) FILTER (WHERE payment_status = 'failed') AS failed_operations_count,
      count(*) FILTER (WHERE payment_status = 'pending') AS pending_operations_count
    FROM source_stg_payments GROUP BY order_id
)
SELECT o.order_id, o.customer_id, o.ordered_at, o.order_date, o.order_status,
       o.order_amount, o.is_test_order,
       coalesce(p.successful_payments_count, 0) AS successful_payments_count,
       coalesce(p.paid_amount, 0) AS paid_amount,
       coalesce(p.refunded_amount, 0) AS refunded_amount,
       coalesce(p.paid_amount, 0) - coalesce(p.refunded_amount, 0) AS net_paid_amount,
       p.first_paid_at,
       o.order_status = 'paid' AND coalesce(p.successful_payments_count, 0) > 0 AS is_confirmed,
       coalesce(p.success_operations_count, 0) AS success_operations_count,
       coalesce(p.failed_operations_count, 0) AS failed_operations_count,
       coalesce(p.pending_operations_count, 0) AS pending_operations_count
FROM source_stg_orders o LEFT JOIN order_payments p ON p.order_id = o.order_id
"""

MART_SQL = """
SELECT order_id, customer_id, order_date, ordered_at, order_status, order_amount,
       paid_amount, refunded_amount, net_paid_amount, successful_payments_count,
       first_paid_at, is_confirmed
FROM source_int WHERE NOT is_test_order
"""


def require(condition, message):
    if not condition:
        raise AssertionError(message)


def assert_equal(actual, expected, keys):
    require(set(actual.columns) == set(expected.columns),
            "Неверные колонки: " + str(actual.columns))
    actual = actual.select(*expected.columns)
    require(actual.dtypes == expected.dtypes,
            "Неверные типы: {} != {}".format(actual.dtypes, expected.dtypes))
    require(actual.groupBy(*keys).count().filter(F.col("count") > 1).limit(1).count() == 0,
            "Найдены дубликаты ключа " + str(keys))
    # exceptAll сохраняет кратность и корректно сравнивает NULL.
    require(actual.exceptAll(expected).limit(1).count() == 0, "Лишние или неверные строки")
    require(expected.exceptAll(actual).limit(1).count() == 0, "Отсутствуют ожидаемые строки")
    return "Совпадают все значения и типы, строк: {}".format(actual.count())


def check_raw(spark, table, start, end):
    timestamp, partition, keys = RAW[table]
    rel = "raw/" + table
    where = ""
    if timestamp:
        condition = f"({timestamp} >= TIMESTAMP '{start}' AND {timestamp} < TIMESTAMP '{end}')"
        if table == "payments":
            condition = f"({condition} OR paid_at IS NULL)"
        where = " WHERE " + condition
        actual = read_window(spark, rel, partition, start, end, table == "payments")
    else:
        actual = read_table(spark, rel)
    expected = jdbc_read(spark, f"SELECT * FROM public.{table}{where}")
    if partition:
        expected = expected.withColumn(partition, F.to_date(timestamp))
    if table == "payments":
        # В том числе ловит оставшийся pending-дубликат в другой партиции.
        all_payments = read_table(spark, rel)
        require(all_payments.groupBy("payment_id").count().filter("count > 1").limit(1).count() == 0,
                "Дубликат payment_id между партициями")
    return assert_equal(actual, expected, keys)


def check_model(spark, name, start, end):
    if name == "stg_orders":
        read_window(spark, "raw/orders", "order_created_dt", start, end).createOrReplaceTempView("source_orders")
        rel, partition, query, keys = "staging/stg_orders", "order_date", STG_ORDERS_SQL, ["order_id"]
    elif name == "stg_payments":
        read_window(spark, "raw/payments", "paid_dt", start, end, True).createOrReplaceTempView("source_payments")
        rel, partition, query, keys = "staging/stg_payments", "paid_dt", STG_PAYMENTS_SQL, ["payment_id"]
    elif name == "int_orders_with_payments":
        read_window(spark, "staging/stg_orders", "order_date", start, end).createOrReplaceTempView("source_stg_orders")
        read_window(spark, "staging/stg_payments", "paid_dt", start, end, True).createOrReplaceTempView("source_stg_payments")
        rel, partition, query, keys = "intermediate/" + name, "order_date", INT_SQL, ["order_id"]
    else:
        read_window(spark, "intermediate/int_orders_with_payments", "order_date", start, end).createOrReplaceTempView("source_int")
        rel, partition, query, keys = "marts/fct_orders", "order_date", MART_SQL, ["order_id"]
    actual = read_window(spark, rel, partition, start, end, name == "stg_payments")
    return assert_equal(actual, spark.sql(query), keys)


CHECKS = ["raw_" + name for name in RAW] + [
    "stg_orders", "stg_payments", "int_orders_with_payments", "fct_orders"]


def run_checks(spark, names, end, log_file=None, run_id=None):
    start = end - timedelta(days=3)
    run_id = run_id or str(uuid4())
    records = []
    for name in names:
        record = dict(ts=datetime.now().isoformat(timespec="seconds"), run_id=run_id,
                      load_date=end.isoformat(), check=name)
        try:
            if name.startswith("raw_"):
                message = check_raw(spark, name[4:], start, end)
            else:
                message = check_model(spark, name, start, end)
            record.update(status="PASSED", message=message)
        except Exception as exc:
            record.update(status="FAILED" if isinstance(exc, AssertionError) else "ERROR",
                          message=f"{type(exc).__name__}: {exc}")
        if log_file:
            log = Path(log_file)
            log.parent.mkdir(parents=True, exist_ok=True)
            with log.open("a", encoding="utf-8") as stream:
                stream.write(json.dumps(record, ensure_ascii=False) + "\n")
        print(json.dumps(record, ensure_ascii=False), flush=True)
        records.append(record)
    return records


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--check", default="all", choices=["all"] + CHECKS)
    parser.add_argument("--load-date", required=True, type=parse_date)
    parser.add_argument("--log-file", default="checks.log")
    parser.add_argument("--run-id")
    args = parser.parse_args()
    spark = make_spark("homework-checks")
    try:
        records = run_checks(spark, CHECKS if args.check == "all" else [args.check],
                             args.load_date, args.log_file, args.run_id)
    finally:
        spark.stop()
    sys.exit(0 if all(r["status"] == "PASSED" for r in records) else 1)
