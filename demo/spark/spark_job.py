#!/usr/bin/env python3
"""Spark Structured Streaming job for reliable real-time e-commerce analytics.

Implements:
  - Kafka ingestion with schema + business contract validation
  - Watermark (40s) + stateful deduplication on event_id (dropDuplicatesWithinWatermark)
  - 30s tumbling window aggregation by category_code (views, carts, orders, gmv)
  - Durable Checkpoint
  - 4-step idempotent & atomic PostgreSQL Sink inside foreachBatch:
      1. Collect batch outputs (count M)
      2. Check batch_control(G, batch_id): if DONE, log recovery & skip write
      3. Write absolute snapshot rows into stage
      4. Single ACID COMMIT: upsert stage -> result, mark FINAL past watermark, mark DONE
  - Optional crash_after_commit.flag injection right after DB COMMIT (before Spark commit log)
"""

from __future__ import annotations

import json
import os
import sys
import threading
import time
from datetime import datetime, timezone
from pathlib import Path

import psycopg2
from psycopg2.extras import execute_values
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, StringType, StructField, StructType

KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092")
KAFKA_TOPIC = os.environ.get("KAFKA_TOPIC", "ecommerce-events")
PG_HOST = os.environ.get("PG_HOST", "postgres")
PG_PORT = int(os.environ.get("PG_PORT", "5432"))
PG_DB = os.environ.get("PG_DB", "ecom_demo")
PG_USER = os.environ.get("PG_USER", "demo")
PG_PASSWORD = os.environ.get("PG_PASSWORD", "demo_password")
CHECKPOINT_DIR = os.environ.get("CHECKPOINT_DIR", "/checkpoint")
CONTROL_DIR = Path(os.environ.get("CONTROL_DIR", "/shared_control"))
WATERMARK_DELAY = os.environ.get("WATERMARK_DELAY", "25 seconds")
WINDOW_DURATION = os.environ.get("WINDOW_DURATION", "20 seconds")

STATUS_FILE = CONTROL_DIR / "spark_status.txt"
CRASH_FLAG = CONTROL_DIR / "crash_after_commit.flag"
RESET_FLAG = CONTROL_DIR / "reset.flag"
USE_LATEST_FLAG = CONTROL_DIR / "use_latest.flag"

EVENT_SCHEMA = StructType(
    [
        StructField("event_id", StringType(), True),
        StructField("event_time", StringType(), True),
        StructField("event_type", StringType(), True),
        StructField("product_id", StringType(), True),
        StructField("category_id", StringType(), True),
        StructField("category_code", StringType(), True),
        StructField("brand", StringType(), True),
        StructField("price", DoubleType(), True),
        StructField("user_id", StringType(), True),
        StructField("user_session", StringType(), True),
    ]
)


def pg_connect():
    return psycopg2.connect(
        host=PG_HOST,
        port=PG_PORT,
        dbname=PG_DB,
        user=PG_USER,
        password=PG_PASSWORD,
    )


def set_status(status: str) -> None:
    CONTROL_DIR.mkdir(parents=True, exist_ok=True)
    STATUS_FILE.write_text(status, encoding="utf-8")


def write_log(source: str, level: str, message: str) -> None:
    try:
        conn = pg_connect()
        with conn:
            with conn.cursor() as cur:
                cur.execute(
                    "INSERT INTO demo_logs (source, level, message) VALUES (%s, %s, %s);",
                    (source, level, message),
                )
        conn.close()
    except Exception as exc:
        print(f"[spark_job] failed writing demo_log: {exc}", flush=True)


def read_batch_end_offsets(batch_id: int) -> dict[str, int] | None:
    offset_file = Path(CHECKPOINT_DIR) / "offsets" / str(batch_id)
    if not offset_file.exists():
        return None
    try:
        lines = [ln.strip() for ln in offset_file.read_text(encoding="utf-8").splitlines() if ln.strip()]
        if not lines:
            return None
        data = json.loads(lines[-1])
        topic_map = data.get(KAFKA_TOPIC)
        if not isinstance(topic_map, dict):
            return None
        return {str(k): int(v) for k, v in topic_map.items()}
    except Exception as exc:
        print(f"[spark_job] failed reading offsets for batch {batch_id}: {exc}", flush=True)
        return None


def normalized_offsets_json(end_offsets: dict[str, int] | None) -> str | None:
    if end_offsets is None:
        return None
    return json.dumps(
        {
            "0": int(end_offsets.get("0", 0)),
            "1": int(end_offsets.get("1", 0)),
            "2": int(end_offsets.get("2", 0)),
        }
    )


def process_batch(batch_df, batch_id: int) -> None:
    # Step 1: Consume full micro-batch output & get row count M
    rows = batch_df.collect()
    m_rows = len(rows)
    offsets_json = normalized_offsets_json(read_batch_end_offsets(int(batch_id)))

    if m_rows == 0:
        if offsets_json is not None:
            conn = pg_connect()
            try:
                with conn:
                    with conn.cursor() as cur:
                        cur.execute(
                            "UPDATE registry SET committed_offsets = %s::jsonb WHERE id = 1;",
                            (offsets_json,),
                        )
            finally:
                conn.close()
        set_status("RUNNING")
        return

    conn = pg_connect()
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT active_generation FROM registry WHERE id = 1;")
            reg_row = cur.fetchone()
            gen_id = int(reg_row[0]) if reg_row else 1

            # Step 2: Check batch_control ledger for replay after crash
            cur.execute(
                "SELECT status, row_count FROM batch_control WHERE generation_id = %s AND batch_id = %s;",
                (gen_id, int(batch_id)),
            )
            ctrl = cur.fetchone()
            if ctrl and ctrl[0] == "DONE":
                cur.execute(
                    "INSERT INTO demo_logs (source, level, message) VALUES (%s, %s, %s);",
                    (
                        "SPARK",
                        "RECOVERY",
                        f"Phục hồi từ Checkpoint: Batch #{batch_id} ({m_rows} nhóm) đã DONE ở batch_control -> bỏ qua ghi lặp!",
                    ),
                )
                conn.commit()
                set_status("RUNNING")
                return

            # Step 3: Stage absolute snapshot rows (clear any partial staging from earlier failed attempt)
            cur.execute(
                """
                INSERT INTO batch_control (generation_id, batch_id, row_count, status)
                VALUES (%s, %s, %s, 'STAGING')
                ON CONFLICT (generation_id, batch_id)
                DO UPDATE SET row_count = EXCLUDED.row_count, status = 'STAGING', committed_at = NOW();
                """,
                (gen_id, int(batch_id), m_rows),
            )
            cur.execute(
                "DELETE FROM stage WHERE generation_id = %s AND batch_id = %s;",
                (gen_id, int(batch_id)),
            )

            stage_values = []
            max_ev_time: datetime | None = None
            batch_orders = 0
            batch_gmv = 0.0

            for r in rows:
                w = r["window"]
                w_start = w["start"]
                w_end = w["end"]
                if w_start.tzinfo is None:
                    w_start = w_start.replace(tzinfo=timezone.utc)
                if w_end.tzinfo is None:
                    w_end = w_end.replace(tzinfo=timezone.utc)

                r_max = r["max_ev_time"]
                if r_max is not None:
                    if r_max.tzinfo is None:
                        r_max = r_max.replace(tzinfo=timezone.utc)
                    if max_ev_time is None or r_max > max_ev_time:
                        max_ev_time = r_max

                views = int(r["views"] or 0)
                carts = int(r["carts"] or 0)
                orders = int(r["orders"] or 0)
                gmv = float(r["gmv"] or 0.0)
                batch_orders += orders
                batch_gmv += gmv

                stage_values.append(
                    (
                        gen_id,
                        int(batch_id),
                        w_start,
                        w_end,
                        r["category_code"],
                        views,
                        carts,
                        orders,
                        round(gmv, 2),
                    )
                )

            execute_values(
                cur,
                """
                INSERT INTO stage (
                    generation_id, batch_id, window_start, window_end,
                    category_code, views, carts, orders, gmv
                ) VALUES %s
                """,
                stage_values,
            )

            # Step 4: Single ACID transaction publishing stage -> result, advancing watermark, marking DONE
            cur.execute(
                """
                INSERT INTO result (
                    generation_id, window_start, window_end, category_code,
                    views, carts, orders, gmv, status, last_batch_id, updated_at
                )
                SELECT
                    generation_id, window_start, window_end, category_code,
                    views, carts, orders, gmv, 'PROVISIONAL', batch_id, NOW()
                FROM stage
                WHERE generation_id = %s AND batch_id = %s
                ON CONFLICT (generation_id, window_start, category_code)
                DO UPDATE SET
                    views = EXCLUDED.views,
                    carts = EXCLUDED.carts,
                    orders = EXCLUDED.orders,
                    gmv = EXCLUDED.gmv,
                    last_batch_id = EXCLUDED.last_batch_id,
                    updated_at = NOW();
                """,
                (gen_id, int(batch_id)),
            )

            if max_ev_time is not None:
                cur.execute(
                    """
                    UPDATE registry
                    SET watermark_ts = GREATEST(
                        COALESCE(watermark_ts, '-infinity'::timestamptz),
                        %s::timestamptz - INTERVAL %s
                    )
                    WHERE id = 1
                    RETURNING watermark_ts;
                    """,
                    (max_ev_time, WATERMARK_DELAY),
                )
                wm_row = cur.fetchone()
                if wm_row and wm_row[0] is not None:
                    cur.execute(
                        """
                        UPDATE result
                        SET status = 'FINAL', updated_at = NOW()
                        WHERE generation_id = %s
                          AND status = 'PROVISIONAL'
                          AND window_end <= %s;
                        """,
                        (gen_id, wm_row[0]),
                    )

            if offsets_json is not None:
                cur.execute(
                    "UPDATE registry SET committed_offsets = %s::jsonb WHERE id = 1;",
                    (offsets_json,),
                )

            cur.execute(
                """
                UPDATE batch_control
                SET status = 'DONE', committed_at = NOW()
                WHERE generation_id = %s AND batch_id = %s;
                """,
                (gen_id, int(batch_id)),
            )

            cur.execute(
                "INSERT INTO demo_logs (source, level, message) VALUES (%s, %s, %s);",
                (
                    "SPARK",
                    "INFO",
                    f"Batch #{batch_id} COMMIT thành công: {m_rows} nhóm cửa sổ | {batch_orders} đơn cập nhật (${batch_gmv:,.2f}).",
                ),
            )
            conn.commit()
    finally:
        conn.close()

    # Simulated fault: crash AFTER Postgres COMMIT and BEFORE Spark writes commit log
    if CRASH_FLAG.exists():
        try:
            CRASH_FLAG.unlink()
        except OSError:
            pass
        set_status("RECOVERING")
        write_log(
            "FAULT",
            "WARN",
            f"Spark sập đột ngột (exit 137) ngay sau Sink COMMIT Batch #{batch_id}, TRƯỚC khi ghi Spark commit log! Đang tự khôi phục từ Checkpoint...",
        )
        sys.stdout.flush()
        sys.stderr.flush()
        os._exit(137)

    set_status("RUNNING")


def main() -> None:
    CONTROL_DIR.mkdir(parents=True, exist_ok=True)
    Path(CHECKPOINT_DIR).mkdir(parents=True, exist_ok=True)

    starting_offsets = "earliest"
    has_checkpoint_offsets = (Path(CHECKPOINT_DIR) / "offsets").exists()
    use_latest_pending = USE_LATEST_FLAG.exists() and not has_checkpoint_offsets
    if use_latest_pending:
        starting_offsets = "latest"

    spark = (
        SparkSession.builder.appName("Rees46ReliableStreaming")
        .master("local[2]")
        .config("spark.sql.shuffle.partitions", "3")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    raw_stream = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", starting_offsets)
        .option("failOnDataLoss", "false")
        .load()
    )

    parsed = (
        raw_stream.selectExpr("CAST(value AS STRING) AS json_str")
        .select(F.from_json(F.col("json_str"), EVENT_SCHEMA).alias("data"))
        .select("data.*")
        .withColumn("event_time", F.to_timestamp("event_time", "yyyy-MM-dd HH:mm:ss.SSS"))
        .filter(
            F.col("event_id").isNotNull()
            & F.col("event_time").isNotNull()
            & F.col("event_type").isin("view", "cart", "purchase")
            & F.col("category_code").isNotNull()
            & (F.col("price") >= 0.0)
        )
    )

    deduped = (
        parsed.withWatermark("event_time", WATERMARK_DELAY)
        .dropDuplicatesWithinWatermark(["event_id"])
    )

    windowed = (
        deduped.groupBy(F.window("event_time", WINDOW_DURATION), F.col("category_code"))
        .agg(
            F.sum(F.when(F.col("event_type") == "view", 1).otherwise(0)).alias("views"),
            F.sum(F.when(F.col("event_type") == "cart", 1).otherwise(0)).alias("carts"),
            F.sum(F.when(F.col("event_type") == "purchase", 1).otherwise(0)).alias("orders"),
            F.round(
                F.sum(F.when(F.col("event_type") == "purchase", F.col("price")).otherwise(0.0)),
                2,
            ).alias("gmv"),
            F.max("event_time").alias("max_ev_time"),
        )
    )

    query = (
        windowed.writeStream.outputMode("update")
        .option("checkpointLocation", CHECKPOINT_DIR)
        .trigger(processingTime="2 seconds")
        .foreachBatch(process_batch)
        .start()
    )

    # Give Spark ~1.5s to resolve initial Kafka offsets before signaling READY
    time.sleep(1.5)
    if use_latest_pending:
        try:
            USE_LATEST_FLAG.unlink()
        except OSError:
            pass
    set_status("RUNNING")
    write_log(
        "SPARK",
        "INFO",
        f"Spark Structured Streaming sẵn sàng (Watermark {WATERMARK_DELAY}, Window {WINDOW_DURATION}, Micro-batch 2s).",
    )

    def watch_reset() -> None:
        while query.isActive:
            if RESET_FLAG.exists():
                set_status("RECOVERING")
                try:
                    query.stop()
                except Exception:
                    pass
                os._exit(42)
            time.sleep(0.4)

    t = threading.Thread(target=watch_reset, daemon=True)
    t.start()

    query.awaitTermination()


if __name__ == "__main__":
    main()
