#!/usr/bin/env python3
"""Web Controller, Kafka Producer (REES46), Fault Injector & Dashboard API.

Uses Python standard library HTTP server (`ThreadingHTTPServer`) so it runs:
  1. Inside Docker alongside Kafka, Spark & PostgreSQL (`python3 app.py`)
  2. Offline in `--preview` mode with zero external pip dependencies for UI verification
     (`python3 demo/web/app.py --preview --port 8765`)
"""

from __future__ import annotations

import argparse
import csv
import json
import os
import random
import threading
import time
import urllib.parse
from collections import deque
from datetime import datetime, timedelta, timezone
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

try:
    import psycopg2
    import psycopg2.extensions
    from kafka import KafkaAdminClient, KafkaProducer
    from kafka.admin import NewTopic
    from kafka.errors import TopicAlreadyExistsError
except ImportError:
    psycopg2 = None
    KafkaAdminClient = None
    KafkaProducer = None
    NewTopic = None
    TopicAlreadyExistsError = Exception


BASE_DIR = Path(__file__).resolve().parent
STATIC_DIR = BASE_DIR / "static"

KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092")
KAFKA_TOPIC = os.environ.get("KAFKA_TOPIC", "ecommerce-events")
PG_HOST = os.environ.get("PG_HOST", "postgres")
PG_PORT = int(os.environ.get("PG_PORT", "5432"))
PG_DB = os.environ.get("PG_DB", "ecom_demo")
PG_USER = os.environ.get("PG_USER", "demo")
PG_PASSWORD = os.environ.get("PG_PASSWORD", "demo_password")
DATA_PATH = Path(os.environ.get("DATA_PATH", "/data/rees46_sample_with_id.csv"))
CONTROL_DIR = Path(os.environ.get("CONTROL_DIR", "/shared_control"))
DEFAULT_PORT = int(os.environ.get("PORT", "8000"))

WINDOW_SECONDS = 20
WATERMARK_SECONDS = 25


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


def parse_dataset_ts(raw: str) -> datetime:
    s = raw.strip()
    if s.endswith(" UTC"):
        s = s[:-4].strip()
    elif s.endswith("Z"):
        s = s[:-1].strip()
    for fmt in ("%Y-%m-%d %H:%M:%S.%f", "%Y-%m-%d %H:%M:%S", "%Y-%m-%dT%H:%M:%S.%f", "%Y-%m-%dT%H:%M:%S"):
        try:
            return datetime.strptime(s, fmt).replace(tzinfo=timezone.utc)
        except ValueError:
            continue
    dt = datetime.fromisoformat(s)
    return dt.replace(tzinfo=timezone.utc) if dt.tzinfo is None else dt.astimezone(timezone.utc)


def fmt_spark_ts(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]


def floor_window(dt: datetime, window_sec: int = WINDOW_SECONDS) -> tuple[datetime, datetime]:
    epoch = int(dt.timestamp())
    start_epoch = (epoch // window_sec) * window_sec
    w_start = datetime.fromtimestamp(start_epoch, tz=timezone.utc)
    w_end = w_start + timedelta(seconds=window_sec)
    return w_start, w_end


class PreviewBackend:
    """In-memory backend matching live state schema for `--preview` offline verification."""

    def __init__(self, data_path: Path) -> None:
        self.lock = threading.Lock()
        self.running = True
        self.speed_mode = "normal"  # "normal" | "flash"
        self.spark_status = "RUNNING"
        self.events_sent = 1480
        self.dup_injected = 0
        self.late_too_late = 1
        self.rows: list[dict] = []
        self._load_sample_rows(data_path)

        now = datetime(2019, 10, 14, 12, 1, 5, tzinfo=timezone.utc)
        self.current_dataset_ts = now
        w0, w0_end = floor_window(now - timedelta(seconds=40))
        w1, w1_end = floor_window(now - timedelta(seconds=20))
        w2, w2_end = floor_window(now)

        self.windows = [
            {
                "window_start": w2.isoformat(),
                "window_end": w2_end.isoformat(),
                "category_code": "electronics.smartphone",
                "views": 312,
                "carts": 14,
                "orders": 8,
                "gmv": 4890.50,
                "status": "PROVISIONAL",
            },
            {
                "window_start": w2.isoformat(),
                "window_end": w2_end.isoformat(),
                "category_code": "computers.notebook",
                "views": 185,
                "carts": 9,
                "orders": 4,
                "gmv": 3740.00,
                "status": "PROVISIONAL",
            },
            {
                "window_start": w1.isoformat(),
                "window_end": w1_end.isoformat(),
                "category_code": "electronics.smartphone",
                "views": 408,
                "carts": 18,
                "orders": 11,
                "gmv": 6420.25,
                "status": "PROVISIONAL",
            },
            {
                "window_start": w1.isoformat(),
                "window_end": w1_end.isoformat(),
                "category_code": "appliances.kitchen.washer",
                "views": 194,
                "carts": 7,
                "orders": 4,
                "gmv": 2180.00,
                "status": "PROVISIONAL",
            },
            {
                "window_start": w0.isoformat(),
                "window_end": w0_end.isoformat(),
                "category_code": "electronics.smartphone",
                "views": 382,
                "carts": 15,
                "orders": 9,
                "gmv": 5210.80,
                "status": "FINAL",
            },
            {
                "window_start": w0.isoformat(),
                "window_end": w0_end.isoformat(),
                "category_code": "apparel.shoes",
                "views": 260,
                "carts": 11,
                "orders": 6,
                "gmv": 740.40,
                "status": "FINAL",
            },
            {
                "window_start": w0.isoformat(),
                "window_end": w0_end.isoformat(),
                "category_code": "furniture.living_room.sofa",
                "views": 144,
                "carts": 5,
                "orders": 3,
                "gmv": 1620.00,
                "status": "FINAL",
            },
        ]
        self.logs: deque[dict] = deque(
            [
                {
                    "id": 6,
                    "ts": (now - timedelta(seconds=1)).strftime("%H:%M:%S"),
                    "source": "SPARK",
                    "level": "INFO",
                    "message": "Batch #14 COMMIT thành công: 4 nhóm cửa sổ | 6 đơn cập nhật ($3,240.00).",
                },
                {
                    "id": 5,
                    "ts": (now - timedelta(seconds=4)).strftime("%H:%M:%S"),
                    "source": "SPARK",
                    "level": "RECOVERY",
                    "message": "Phục hồi từ Checkpoint: Batch #13 đã DONE ở batch_control -> bỏ qua ghi lặp!",
                },
                {
                    "id": 4,
                    "ts": (now - timedelta(seconds=7)).strftime("%H:%M:%S"),
                    "source": "FAULT",
                    "level": "WARN",
                    "message": "Spark sập đột ngột (exit 137) ngay sau Sink COMMIT Batch #13, TRƯỚC commit log!",
                },
                {
                    "id": 3,
                    "ts": (now - timedelta(seconds=12)).strftime("%H:%M:%S"),
                    "source": "PRODUCER",
                    "level": "WARN",
                    "message": "LATE-DROP: ev_990002_late ($420.00, trễ 120s > Watermark 25s) -> chuyển đối soát.",
                },
                {
                    "id": 2,
                    "ts": (now - timedelta(seconds=12)).strftime("%H:%M:%S"),
                    "source": "PRODUCER",
                    "level": "INFO",
                    "message": "LATE-OK: ev_990001_late ($350.00, trễ 20s < Watermark 25s) -> nhận vào cửa sổ cũ.",
                },
                {
                    "id": 1,
                    "ts": (now - timedelta(seconds=18)).strftime("%H:%M:%S"),
                    "source": "PRODUCER",
                    "level": "WARN",
                    "message": "FAULT-DUP: Bơm lặp 6 đơn purchase (ví dụ ev_000142_8b1c9e) -> Spark chặn đếm đúp.",
                },
            ],
            maxlen=50,
        )
        self._log_seq = 7

    def _load_sample_rows(self, data_path: Path) -> None:
        if data_path.exists():
            with data_path.open("r", encoding="utf-8", newline="") as f:
                reader = csv.DictReader(f)
                for i, r in enumerate(reader):
                    self.rows.append(r)
                    if i >= 2000:
                        break

    def _push_log(self, source: str, level: str, message: str) -> None:
        self.logs.appendleft(
            {
                "id": self._log_seq,
                "ts": utc_now().strftime("%H:%M:%S"),
                "source": source,
                "level": level,
                "message": message,
            }
        )
        self._log_seq += 1

    def get_state(self) -> dict:
        with self.lock:
            views = sum(w["views"] for w in self.windows)
            carts = sum(w["carts"] for w in self.windows)
            orders = sum(w["orders"] for w in self.windows)
            gmv = round(sum(w["gmv"] for w in self.windows), 2)
            conv_rate = round((orders / views * 100.0), 2) if views > 0 else 0.0
            return {
                "preview": True,
                "running": self.running,
                "speed_mode": self.speed_mode,
                "spark_status": self.spark_status,
                "dataset_time": self.current_dataset_ts.strftime("%Y-%m-%d %H:%M:%S UTC"),
                "watermark_time": (self.current_dataset_ts - timedelta(seconds=WATERMARK_SECONDS)).strftime("%H:%M:%S"),
                "events_sent": self.events_sent,
                "dup_injected": self.dup_injected,
                "kpis": {
                    "orders": orders,
                    "gmv": gmv,
                    "views": views,
                    "carts": carts,
                    "conversion_rate": conv_rate,
                },
                "ground_truth": {
                    "orders": orders,
                    "gmv": gmv,
                    "gmv_diff": 0.00,
                    "inflight_gmv": 0.00,
                    "late_reconcile_count": self.late_too_late,
                },
                "windows": self.windows,
                "logs": list(self.logs)[:15],
            }

    def handle_action(self, action: str) -> dict:
        with self.lock:
            if action == "toggle":
                self.running = not self.running
                self._push_log("SYSTEM", "INFO", f"Luồng phát sự kiện: {'ĐANG CHẠY' if self.running else 'TẠM DỪNG'}.")
            elif action == "speed":
                self.speed_mode = "flash" if self.speed_mode == "normal" else "normal"
                self._push_log(
                    "PRODUCER",
                    "INFO",
                    f"Chuyển tốc độ sang {'Flash Sale (10x)' if self.speed_mode == 'flash' else 'Bình thường'}.",
                )
            elif action == "duplicate":
                self.dup_injected += 6
                self._push_log("PRODUCER", "WARN", "FAULT-DUP: Bơm lặp 6 đơn purchase giữ nguyên event_id -> Sai lệch = $0.00.")
            elif action == "late":
                self.windows[2]["orders"] += 1
                self.windows[2]["gmv"] = round(self.windows[2]["gmv"] + 350.0, 2)
                self.late_too_late += 1
                self._push_log("PRODUCER", "INFO", "LATE-OK: Đơn trễ 20s ($350.00) được cộng đúng vào cửa sổ cũ.")
                self._push_log("PRODUCER", "WARN", "LATE-DROP: Đơn trễ 120s ($420.00) vượt Watermark -> chuyển đối soát.")
            elif action == "crash":
                self._push_log("FAULT", "WARN", "Spark sập sau COMMIT Batch -> Replay từ Checkpoint -> Batch DONE -> bỏ ghi lặp!")
            elif action == "reset":
                for w in self.windows:
                    w["views"] = w["carts"] = w["orders"] = 0
                    w["gmv"] = 0.0
                self.late_too_late = 0
                self.dup_injected = 0
                self._push_log("SYSTEM", "INFO", "Đã đặt lại sạch về $0.00.")
            return {"ok": True}


class LiveBackend:
    """Production backend running with real Kafka (KRaft), Spark & PostgreSQL."""

    def __init__(self, data_path: Path) -> None:
        self.lock = threading.Lock()
        self._gt_lock = threading.Lock()
        self.data_path = data_path
        self.dataset: list[dict] = []
        self.cursor_idx = 0
        self.running = False
        self.speed_mode = "normal"  # "normal" (25 ev/s) | "flash" (250 ev/s)
        self.events_sent = 0
        self.dup_injected = 0
        self.recent_purchases: deque[dict] = deque(maxlen=40)
        self._late_seq = 0
        self._round_offset = 0
        self._first_ts = datetime(2019, 10, 14, 12, 0, 0, tzinfo=timezone.utc)
        self._span_seconds = 1
        self.current_dataset_ts = self._first_ts
        self.producer: KafkaProducer | None = None

        CONTROL_DIR.mkdir(parents=True, exist_ok=True)
        self._load_dataset()
        self._ensure_kafka()

        self._thread = threading.Thread(target=self._producer_loop, daemon=True)
        self._thread.start()

    def _load_dataset(self) -> None:
        with self.data_path.open("r", encoding="utf-8", newline="") as f:
            reader = csv.DictReader(f)
            for row in reader:
                row["_parsed_ts"] = parse_dataset_ts(row["event_time"])
                self.dataset.append(row)
        if not self.dataset:
            raise RuntimeError(f"Dataset is empty: {self.data_path}")
        self._first_ts = self.dataset[0]["_parsed_ts"]
        last_ts = self.dataset[-1]["_parsed_ts"]
        self._span_seconds = max(1, int((last_ts - self._first_ts).total_seconds()) + 1)
        self.current_dataset_ts = self._first_ts

    def _ensure_kafka(self) -> None:
        for attempt in range(30):
            try:
                admin = KafkaAdminClient(bootstrap_servers=KAFKA_BOOTSTRAP, client_id="demo-admin")
                try:
                    admin.create_topics(
                        [NewTopic(name=KAFKA_TOPIC, num_partitions=3, replication_factor=1)],
                        validate_only=False,
                    )
                except TopicAlreadyExistsError:
                    pass
                finally:
                    admin.close()

                self.producer = KafkaProducer(
                    bootstrap_servers=KAFKA_BOOTSTRAP,
                    acks="all",
                    retries=5,
                    max_in_flight_requests_per_connection=1,
                    key_serializer=lambda k: k.encode("utf-8"),
                    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                )
                return
            except Exception as exc:
                print(f"[web] Waiting for Kafka ({attempt + 1}/30): {exc}", flush=True)
                time.sleep(2)
        raise RuntimeError("Could not connect to Kafka")

    def _pg_connect(self):
        return psycopg2.connect(
            host=PG_HOST,
            port=PG_PORT,
            dbname=PG_DB,
            user=PG_USER,
            password=PG_PASSWORD,
        )

    def _write_log(self, source: str, level: str, message: str) -> None:
        try:
            conn = self._pg_connect()
            with conn:
                with conn.cursor() as cur:
                    cur.execute(
                        "INSERT INTO demo_logs (source, level, message) VALUES (%s, %s, %s);",
                        (source, level, message),
                    )
            conn.close()
        except Exception as exc:
            print(f"[web] log error: {exc}", flush=True)

    def _build_payload(self, row: dict, ev_ts: datetime, event_id_override: str | None = None) -> dict:
        ev_id = event_id_override or row["event_id"]
        if self._round_offset > 0 and event_id_override is None:
            ev_id = f"{row['event_id']}_r{self._round_offset}"
        return {
            "event_id": ev_id,
            "event_time": fmt_spark_ts(ev_ts),
            "event_type": row["event_type"],
            "product_id": row["product_id"],
            "category_id": row["category_id"],
            "category_code": row["category_code"],
            "brand": row["brand"],
            "price": round(float(row["price"]), 2),
            "user_id": row["user_id"],
            "user_session": row["user_session"],
        }

    def _send_batch_events(self, payloads: list[dict], is_too_late: bool = False) -> None:
        assert self.producer is not None
        with self._gt_lock:
            futures = [self.producer.send(KAFKA_TOPIC, key=p["category_code"], value=p) for p in payloads]
            self.producer.flush()
            metas = [f.get(timeout=10) for f in futures]
            conn = self._pg_connect()
            try:
                with conn:
                    with conn.cursor() as cur:
                        for p, meta in zip(payloads, metas):
                            ev_dt = datetime.strptime(p["event_time"], "%Y-%m-%d %H:%M:%S.%f").replace(tzinfo=timezone.utc)
                            w_start, _ = floor_window(ev_dt)
                            cur.execute(
                                """
                                INSERT INTO ground_truth_events (
                                    event_id, event_time, window_start, category_code,
                                    event_type, price, is_too_late, kafka_partition, kafka_offset
                                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
                                ON CONFLICT (event_id) DO NOTHING;
                                """,
                                (
                                    p["event_id"],
                                    ev_dt,
                                    w_start,
                                    p["category_code"],
                                    p["event_type"],
                                    p["price"],
                                    is_too_late,
                                    int(meta.partition),
                                    int(meta.offset),
                                ),
                            )
            finally:
                conn.close()

    def _producer_loop(self) -> None:
        rng = random.Random(42)
        while True:
            with self.lock:
                is_running = self.running
                mode = self.speed_mode

            if not is_running:
                time.sleep(0.2)
                continue

            batch_size = 5 if mode == "normal" else 25
            sleep_sec = 0.2

            payloads: list[dict] = []
            with self.lock:
                for _ in range(batch_size):
                    row = self.dataset[self.cursor_idx]
                    self.cursor_idx += 1
                    if self.cursor_idx >= len(self.dataset):
                        self.cursor_idx = 0
                        self._round_offset += 1

                    # In Flash Sale mode, boost purchase ratio slightly so live KPI moves clearly
                    if mode == "flash" and row["event_type"] == "view" and rng.random() < 0.06:
                        row = {**row, "event_type": "purchase"}

                    ev_ts = row["_parsed_ts"] + timedelta(seconds=self._round_offset * self._span_seconds)
                    self.current_dataset_ts = ev_ts
                    p = self._build_payload(row, ev_ts)
                    payloads.append(p)
                    if p["event_type"] == "purchase":
                        self.recent_purchases.append(p)

                self.events_sent += len(payloads)

            try:
                self._send_batch_events(payloads, is_too_late=False)
            except Exception as exc:
                print(f"[web] producer send error: {exc}", flush=True)

            time.sleep(sleep_sec)

    def _get_spark_status(self) -> str:
        status_file = CONTROL_DIR / "spark_status.txt"
        if status_file.exists():
            return status_file.read_text(encoding="utf-8").strip() or "RUNNING"
        return "STARTING"

    def get_state(self) -> dict:
        with self.lock:
            running = self.running
            speed_mode = self.speed_mode
            events_sent = self.events_sent
            dup_injected = self.dup_injected
            dataset_ts = self.current_dataset_ts

        spark_status = self._get_spark_status()
        with self._gt_lock:
            conn = self._pg_connect()
            try:
                conn.set_session(
                    isolation_level=psycopg2.extensions.ISOLATION_LEVEL_REPEATABLE_READ,
                    readonly=True,
                )
                with conn.cursor() as cur:
                    cur.execute("SELECT active_generation, watermark_ts, committed_offsets FROM registry WHERE id = 1;")
                    reg = cur.fetchone()
                    gen_id = int(reg[0]) if reg else 1
                    wm_ts = reg[1] if reg and len(reg) > 1 else None
                    offsets = reg[2] if reg and len(reg) > 2 and reg[2] else {}
                    o0 = int(offsets.get("0", 0))
                    o1 = int(offsets.get("1", 0))
                    o2 = int(offsets.get("2", 0))

                    cur.execute(
                        """
                        SELECT
                            COALESCE(SUM(orders), 0),
                            COALESCE(SUM(gmv), 0.00),
                            COALESCE(SUM(views), 0),
                            COALESCE(SUM(carts), 0)
                        FROM result
                        WHERE generation_id = %s;
                        """,
                        (gen_id,),
                    )
                    r_orders, r_gmv, r_views, r_carts = cur.fetchone()
                    r_orders = int(r_orders)
                    r_gmv = round(float(r_gmv), 2)
                    r_views = int(r_views)
                    r_carts = int(r_carts)
                    conv_rate = round((r_orders / r_views * 100.0), 2) if r_views > 0 else 0.0

                    cur.execute(
                        """
                        SELECT
                            COALESCE(COUNT(*) FILTER (
                                WHERE event_type = 'purchase' AND NOT is_too_late
                                  AND ((kafka_partition = 0 AND kafka_offset < %s)
                                    OR (kafka_partition = 1 AND kafka_offset < %s)
                                    OR (kafka_partition = 2 AND kafka_offset < %s))
                            ), 0),
                            COALESCE(SUM(price) FILTER (
                                WHERE event_type = 'purchase' AND NOT is_too_late
                                  AND ((kafka_partition = 0 AND kafka_offset < %s)
                                    OR (kafka_partition = 1 AND kafka_offset < %s)
                                    OR (kafka_partition = 2 AND kafka_offset < %s))
                            ), 0.00),
                            COALESCE(SUM(price) FILTER (
                                WHERE event_type = 'purchase' AND NOT is_too_late
                                  AND ((kafka_partition = 0 AND kafka_offset >= %s)
                                    OR (kafka_partition = 1 AND kafka_offset >= %s)
                                    OR (kafka_partition = 2 AND kafka_offset >= %s))
                            ), 0.00),
                            COALESCE(COUNT(*) FILTER (WHERE is_too_late), 0)
                        FROM ground_truth_events;
                        """,
                        (o0, o1, o2, o0, o1, o2, o0, o1, o2),
                    )
                    gt_orders, gt_gmv, inflight_gmv, late_reconcile = cur.fetchone()
                    gt_orders = int(gt_orders)
                    gt_gmv = round(float(gt_gmv), 2)
                    inflight_gmv = round(float(inflight_gmv), 2)
                    late_reconcile = int(late_reconcile)
                    gmv_diff = round(abs(r_gmv - gt_gmv), 2)

                    cur.execute(
                        """
                        SELECT window_start, window_end, category_code, views, carts, orders, gmv, status
                        FROM result
                        WHERE generation_id = %s
                        ORDER BY window_start DESC, gmv DESC
                        LIMIT 12;
                        """,
                        (gen_id,),
                    )
                    windows = [
                        {
                            "window_start": w_start.astimezone(timezone.utc).isoformat(),
                            "window_end": w_end.astimezone(timezone.utc).isoformat(),
                            "category_code": cat,
                            "views": int(v),
                            "carts": int(c),
                            "orders": int(o),
                            "gmv": round(float(g), 2),
                            "status": st,
                        }
                        for w_start, w_end, cat, v, c, o, g, st in cur.fetchall()
                    ]

                    cur.execute(
                        """
                        SELECT id, ts, source, level, message
                        FROM demo_logs
                        ORDER BY id DESC
                        LIMIT 15;
                        """
                    )
                    logs = [
                        {
                            "id": int(lid),
                            "ts": ts.astimezone(timezone.utc).strftime("%H:%M:%S"),
                            "source": src,
                            "level": lvl,
                            "message": msg,
                        }
                        for lid, ts, src, lvl, msg in cur.fetchall()
                    ]
            finally:
                conn.close()

        return {
            "preview": False,
            "running": running,
            "speed_mode": speed_mode,
            "spark_status": spark_status,
            "dataset_time": dataset_ts.astimezone(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC"),
            "watermark_time": wm_ts.astimezone(timezone.utc).strftime("%H:%M:%S") if wm_ts else "--:--:--",
            "events_sent": events_sent,
            "dup_injected": dup_injected,
            "kpis": {
                "orders": r_orders,
                "gmv": r_gmv,
                "views": r_views,
                "carts": r_carts,
                "conversion_rate": conv_rate,
            },
            "ground_truth": {
                "orders": gt_orders,
                "gmv": gt_gmv,
                "gmv_diff": gmv_diff,
                "inflight_gmv": inflight_gmv,
                "late_reconcile_count": late_reconcile,
            },
            "windows": windows,
            "logs": logs,
        }

    def handle_action(self, action: str) -> dict:
        if action == "toggle":
            with self.lock:
                self.running = not self.running
                cur_state = self.running
            self._write_log(
                "PRODUCER",
                "INFO",
                f"Luồng sự kiện REES46: {'BẮT ĐẦU PHÁT' if cur_state else 'TẠM DỪNG'}.",
            )
            return {"ok": True, "running": cur_state}

        if action == "speed":
            with self.lock:
                self.speed_mode = "flash" if self.speed_mode == "normal" else "normal"
                mode = self.speed_mode
            self._write_log(
                "PRODUCER",
                "INFO",
                f"Chế độ lưu lượng: {'Flash Sale (~5x — 125 ev/s)' if mode == 'flash' else 'Bình thường (~1x — 25 ev/s)'}.",
            )
            return {"ok": True, "speed_mode": mode}

        if action == "duplicate":
            with self.lock:
                samples = list(self.recent_purchases)[-6:]
                base_ts = self.current_dataset_ts
            if not samples:
                # Fallback: synthesize 3 purchases first, then duplicate them immediately
                base_rows = [r for r in self.dataset[:500] if r["event_type"] == "purchase"][:3]
                samples = [
                    self._build_payload(r, base_ts, event_id_override=f"{r['event_id']}_dup_{int(utc_now().timestamp())}")
                    for r in base_rows
                ]
                self._send_batch_events(samples, is_too_late=False)

            assert self.producer is not None
            for p in samples:
                self.producer.send(KAFKA_TOPIC, key=p["category_code"], value=p)
            self.producer.flush()

            dup_total = sum(p["price"] for p in samples)
            with self.lock:
                self.dup_injected += len(samples)

            self._write_log(
                "PRODUCER",
                "WARN",
                f"FAULT-DUP: Đã bơm lặp {len(samples)} đơn purchase (${dup_total:,.2f}, ví dụ {samples[0]['event_id']}) vào Kafka!",
            )
            return {"ok": True, "injected": len(samples)}

        if action == "late":
            with self.lock:
                base_ts = self.current_dataset_ts
                self._late_seq += 1
                seq = self._late_seq

            w_cur_start, _ = floor_window(base_ts)
            # Guaranteed inside previous 20s window AND strictly newer than watermark (base_ts - 25s)
            late_ok_ts = w_cur_start - timedelta(seconds=2)
            # Guaranteed strictly older than watermark (base_ts - 25s)
            late_drop_ts = base_ts - timedelta(seconds=120)

            p_ok = {
                "event_id": f"ev_late_ok_{seq:03d}",
                "event_time": fmt_spark_ts(late_ok_ts),
                "event_type": "purchase",
                "product_id": "1000001",
                "category_id": "2053013555631882655",
                "category_code": "electronics.smartphone",
                "brand": "apple",
                "price": 350.00,
                "user_id": "512099001",
                "user_session": f"late-ok-session-{seq:03d}",
            }
            p_drop = {
                "event_id": f"ev_late_drop_{seq:03d}",
                "event_time": fmt_spark_ts(late_drop_ts),
                "event_type": "purchase",
                "product_id": "1001001",
                "category_id": "2053013558920217191",
                "category_code": "computers.notebook",
                "brand": "lenovo",
                "price": 420.00,
                "user_id": "512099002",
                "user_session": f"late-drop-session-{seq:03d}",
            }

            self._send_batch_events([p_ok], is_too_late=False)
            self._send_batch_events([p_drop], is_too_late=True)
            self._write_log(
                "PRODUCER",
                "INFO",
                f"LATE-OK: Gửi {p_ok['event_id']} ($350.00, {late_ok_ts.strftime('%H:%M:%S')} < mốc trễ 25s) -> Spark cộng đúng vào cửa sổ cũ.",
            )
            self._write_log(
                "PRODUCER",
                "WARN",
                f"LATE-DROP: Gửi {p_drop['event_id']} ($420.00, {late_drop_ts.strftime('%H:%M:%S')} trễ 120s > Watermark 25s) -> bị lọc sang đối soát.",
            )
            return {"ok": True}

        if action == "crash":
            crash_flag = CONTROL_DIR / "crash_after_commit.flag"
            crash_flag.write_text("1", encoding="utf-8")
            with self.lock:
                need_kick = not self.running
                base_ts = self.current_dataset_ts
            if need_kick:
                # Emit one single event so Spark immediately runs a non-empty batch to trigger the fault
                row = next((r for r in self.dataset if r["event_type"] == "purchase"), self.dataset[0])
                p = self._build_payload(row, base_ts, event_id_override=f"ev_fault_probe_{int(utc_now().timestamp())}")
                self._send_batch_events([p], is_too_late=False)
            self._write_log(
                "FAULT",
                "WARN",
                "Đã kích hoạt bẫy sập Spark ngay sau PostgreSQL COMMIT (trước Spark commit log)...",
            )
            return {"ok": True}

        if action == "reset":
            with self.lock:
                self.running = False
                self.cursor_idx = 0
                self._round_offset = 0
                self.current_dataset_ts = self._first_ts
                self.events_sent = 0
                self.dup_injected = 0
                self.recent_purchases.clear()
                self._late_seq = 0

            reset_flag = CONTROL_DIR / "reset.flag"
            reset_flag.write_text("1", encoding="utf-8")
            deadline = time.time() + 12.0
            while reset_flag.exists() and time.time() < deadline:
                time.sleep(0.25)
            return {"ok": True}

        return {"ok": False, "error": f"Unknown action: {action}"}


def make_handler(backend):
    class DemoHandler(BaseHTTPRequestHandler):
        def log_message(self, format: str, *args) -> None:
            return

        def _send_json(self, payload: dict, status: int = 200) -> None:
            raw = json.dumps(payload, ensure_ascii=False).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(raw)))
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(raw)

        def do_GET(self) -> None:
            parsed = urllib.parse.urlparse(self.path)
            if parsed.path == "/api/state":
                try:
                    self._send_json(backend.get_state())
                except Exception as exc:
                    self._send_json({"error": str(exc)}, status=500)
                return

            if parsed.path in ("/", "/index.html"):
                html_path = STATIC_DIR / "index.html"
                raw = html_path.read_bytes()
                self.send_response(HTTPStatus.OK)
                self.send_header("Content-Type", "text/html; charset=utf-8")
                self.send_header("Content-Length", str(len(raw)))
                self.end_headers()
                self.wfile.write(raw)
                return

            self.send_error(HTTPStatus.NOT_FOUND)

        def do_POST(self) -> None:
            parsed = urllib.parse.urlparse(self.path)
            routes = {
                "/api/control/toggle": "toggle",
                "/api/control/speed": "speed",
                "/api/control/reset": "reset",
                "/api/fault/duplicate": "duplicate",
                "/api/fault/late": "late",
                "/api/fault/crash-spark": "crash",
            }
            action = routes.get(parsed.path)
            if not action:
                self._send_json({"error": "Not found"}, status=404)
                return
            try:
                res = backend.handle_action(action)
                self._send_json(res)
            except Exception as exc:
                self._send_json({"error": str(exc)}, status=500)

    return DemoHandler


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="E-Commerce Streaming Demo Web Controller")
    parser.add_argument("--preview", action="store_true", help="Run UI preview offline without Kafka/Postgres")
    parser.add_argument("--port", type=int, default=DEFAULT_PORT, help="HTTP port")
    parser.add_argument("--data", type=Path, default=DATA_PATH, help="Path to REES46 CSV with event_id")
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    if args.preview:
        backend = PreviewBackend(args.data)
        print(f"[web] Running in --preview mode on http://127.0.0.1:{args.port}", flush=True)
    else:
        backend = LiveBackend(args.data)
        print(f"[web] Connected to Kafka & PostgreSQL. Listening on http://0.0.0.0:{args.port}", flush=True)

    server = ThreadingHTTPServer(("0.0.0.0", args.port), make_handler(backend))
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()


if __name__ == "__main__":
    main()
