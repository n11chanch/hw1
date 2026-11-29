"""ДЗ2: orders."""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from common import (make_spark, load_window, sink_has_data, jdbc_read,
                    read_window, write_window, write_snapshot)
from pyspark.sql import functions as F

def build_query(start, end, has_data):
    # WHERE выполняется в PostgreSQL, до передачи строк через JDBC.
    # Пустой приёмник: полный bootstrap, включая историю вне текущего окна.
    where = f"WHERE order_created_at >= TIMESTAMP '{start}' AND order_created_at < TIMESTAMP '{end}'" if has_data else ""
    return f"SELECT order_id, customer_id, order_created_at, status, total_amount FROM public.orders {where}"


def run(spark, start, end):
    query = build_query(start, end, sink_has_data(spark, "raw/orders"))
    df = jdbc_read(spark, query).withColumn("order_created_dt", F.to_date("order_created_at"))
    # NULL paid_at -> __HIVE_DEFAULT_PARTITION__; её перечитываем всегда.
    # event_time и order_created_at NOT NULL: у них NULL-партиций нет.
    # Dynamic overwrite сохраняет партиции вне окна.
    write_window(df, "raw/orders", "order_created_dt", start, end, include_null=False)


if __name__ == "__main__":
    start, end = load_window()
    spark = make_spark("raw-orders")
    try:
        run(spark, start, end)
    finally:
        spark.stop()
