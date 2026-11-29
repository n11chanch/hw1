"""Общие настройки и запись Parquet для ДЗ2 (Spark 3.5.5).

Запуски выполняются последовательно. Parquet/S3 не даёт транзакций между
партициями: после сбоя следует повторить ту же дату загрузки.
"""
import argparse
import os
from datetime import datetime, timedelta

from pyspark import StorageLevel
from pyspark.sql import SparkSession, functions as F


SCHEMAS = {
    "raw/customers": "customer_id int, registered_at timestamp, city string, acquisition_channel string",
    "raw/orders": "order_id int, customer_id int, order_created_at timestamp, status string, total_amount decimal(12,2), order_created_dt date",
    "raw/payments": "payment_id int, order_id int, paid_at timestamp, payment_status string, amount decimal(12,2), paid_dt date",
    "raw/events": "event_id int, customer_id int, event_time timestamp, event_type string, product_id int, session_id string, event_dt date",
    "raw/products": "product_id int, category string, brand string, product_name string",
    "raw/product_categories": "category_id int, parent_category_id int, category_name string",
    "raw/order_items": "order_id int, product_id int, quantity int, unit_price decimal(12,2), discount_amount decimal(12,2)",
    "staging/stg_orders": "order_id int, customer_id int, ordered_at timestamp, order_date date, order_status string, order_amount decimal(12,2), is_test_order boolean",
    "staging/stg_payments": "payment_id int, order_id int, paid_at timestamp, payment_status string, amount decimal(12,2), is_refund boolean, paid_dt date",
    "intermediate/int_orders_with_payments": "order_id int, customer_id int, ordered_at timestamp, order_date date, order_status string, order_amount decimal(12,2), is_test_order boolean, successful_payments_count bigint, paid_amount decimal(22,2), refunded_amount decimal(22,2), net_paid_amount decimal(23,2), first_paid_at timestamp, is_confirmed boolean, success_operations_count bigint, failed_operations_count bigint, pending_operations_count bigint",
    "marts/fct_orders": "order_id int, customer_id int, order_date date, ordered_at timestamp, order_status string, order_amount decimal(12,2), paid_amount decimal(22,2), refunded_amount decimal(22,2), net_paid_amount decimal(23,2), successful_payments_count bigint, first_paid_at timestamp, is_confirmed boolean",
}


def parse_date(value):
    try:
        result = datetime.strptime(value, "%Y-%m-%d").date()
        if result.isoformat() != value:
            raise ValueError()
        return result
    except ValueError:
        raise argparse.ArgumentTypeError("Дата должна иметь формат ГГГГ-ММ-ДД")


def load_window(argv=None):
    parser = argparse.ArgumentParser()
    parser.add_argument("--load-date", required=True, type=parse_date)
    end = parser.parse_args(argv).load_date
    return end - timedelta(days=3), end


def path(rel):
    return os.environ.get("DATA_ROOT", "s3a://de-course").rstrip("/") + "/" + rel


def make_spark(name):
    builder = (SparkSession.builder.appName(name)
               .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
               .config("spark.sql.session.timeZone", "UTC"))
    settings = {
        "spark.hadoop.fs.s3a.endpoint": os.environ.get("MINIO_ENDPOINT", "http://minio:9000"),
        "spark.hadoop.fs.s3a.path.style.access": "true",
        "spark.hadoop.fs.s3a.connection.ssl.enabled": "false",
    }
    for env, key in (("MINIO_ROOT_USER", "spark.hadoop.fs.s3a.access.key"),
                     ("MINIO_ROOT_PASSWORD", "spark.hadoop.fs.s3a.secret.key")):
        if os.environ.get(env):
            settings[key] = os.environ[env]
    for key, value in settings.items():
        builder = builder.config(key, value)
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def filesystem(spark, uri):
    p = spark._jvm.org.apache.hadoop.fs.Path(uri)
    return p.getFileSystem(spark._jsc.hadoopConfiguration()), p


def read_table(spark, rel):
    # Явная схема позволяет читать пустую таблицу и all-NULL date-партицию.
    # Отсутствующий путь — ошибка порядка загрузки, а не пустой источник.
    return spark.read.schema(SCHEMAS[rel]).parquet(path(rel))


def sink_has_data(spark, rel):
    fs, p = filesystem(spark, path(rel))
    if not fs.exists(p):
        return False
    # Ошибки доступа/формата не маскируются под первую полную загрузку.
    return read_table(spark, rel).limit(1).count() > 0


def in_window(column, start, end, include_null=False):
    condition = (F.col(column) >= F.lit(start)) & (F.col(column) < F.lit(end))
    return condition | F.col(column).isNull() if include_null else condition


def read_window(spark, rel, column, start, end, include_null=False):
    # Фильтр именно по колонке партиционирования: PartitionFilters в плане.
    return read_table(spark, rel).filter(in_window(column, start, end, include_null))


def jdbc_read(spark, query):
    options = {
        "url": "jdbc:postgresql://{}:{}/{}".format(
            os.environ.get("POSTGRES_HOST", "postgres"),
            os.environ.get("POSTGRES_PORT", "5432"),
            os.environ.get("POSTGRES_DB", "shop")),
        "user": os.environ.get("POSTGRES_USER", "student"),
        "password": os.environ["POSTGRES_PASSWORD"],
        "driver": "org.postgresql.Driver",
        # Один часовой пояс JDBC-драйвера и Spark; в источнике timestamp without time zone.
        "sessionInitStatement": "SET TIME ZONE 'UTC'",
    }
    return spark.read.format("jdbc").options(**options).option("query", query).load()


def write_snapshot(df, rel):
    # Маленький справочник / таблица без даты: один полный непартиционированный снимок.
    # sink_has_data и окно не нужны: каждый запуск заменяет таблицу целиком.
    df.write.mode("overwrite").parquet(path(rel))


def write_window(df, rel, column, start, end, include_null=False):
    """Dynamic overwrite + очистка только опустевших партиций текущего окна.

    Сам dynamic overwrite перезаписывает лишь непустые выходные партиции:
    https://spark.apache.org/docs/3.5.6/configuration.html
    Поэтому после успешной записи удаляем старую партицию, если её больше
    нет в результате. Особенно важно, когда последний pending стал success.
    Данные источника и приёмника должны находиться в разных путях.
    """
    spark = df.sparkSession
    df = df.persist(StorageLevel.MEMORY_AND_DISK)
    try:
        present = {r[column] for r in df.select(column).distinct().collect()}
        (df.write.mode("overwrite").option("partitionOverwriteMode", "dynamic")
         .partitionBy(column).parquet(path(rel)))
        candidates = [start + timedelta(days=i) for i in range((end - start).days)]
        if include_null:
            candidates.append(None)
        for value in candidates:
            if value in present:
                continue
            suffix = "__HIVE_DEFAULT_PARTITION__" if value is None else value.isoformat()
            fs, p = filesystem(spark, path(rel) + "/" + column + "=" + suffix)
            if fs.exists(p) and not fs.delete(p, True):
                raise IOError("Не удалось удалить опустевшую партицию: " + str(p))
    finally:
        df.unpersist()
