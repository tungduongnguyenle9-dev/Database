#!/usr/bin/env bash
set -u

export JAVA_HOME="${JAVA_HOME:-$(dirname "$(dirname "$(readlink -f "$(command -v java)")")")}"

CHECKPOINT_DIR="${CHECKPOINT_DIR:-/checkpoint}"
CONTROL_DIR="${CONTROL_DIR:-/shared_control}"
STATUS_FILE="${CONTROL_DIR}/spark_status.txt"
RESET_FLAG="${CONTROL_DIR}/reset.flag"
USE_LATEST_FLAG="${CONTROL_DIR}/use_latest.flag"

mkdir -p "${CHECKPOINT_DIR}" "${CONTROL_DIR}"

reset_db_tables() {
  python3 - <<'PY'
import os
import psycopg2

conn = psycopg2.connect(
    host=os.environ.get("PG_HOST", "postgres"),
    port=int(os.environ.get("PG_PORT", "5432")),
    dbname=os.environ.get("PG_DB", "ecom_demo"),
    user=os.environ.get("PG_USER", "demo"),
    password=os.environ.get("PG_PASSWORD", "demo_password"),
)
with conn:
    with conn.cursor() as cur:
        cur.execute("TRUNCATE TABLE stage, batch_control, result, ground_truth_events, demo_logs RESTART IDENTITY;")
        cur.execute(
            "UPDATE registry SET active_generation = active_generation + 1, watermark_ts = NULL, "
            "committed_offsets = '{\"0\": 0, \"1\": 0, \"2\": 0}'::jsonb WHERE id = 1;"
        )
        cur.execute(
            "INSERT INTO demo_logs (source, level, message) VALUES (%s, %s, %s);",
            ("SYSTEM", "INFO", "Đã đặt lại Checkpoint, Sink PostgreSQL và Ground Truth về $0.00."),
        )
conn.close()
PY
}

while true; do
  if [ -f "${RESET_FLAG}" ]; then
    echo "RECOVERING" > "${STATUS_FILE}"
    echo "[entrypoint] Processing reset request..."
    find "${CHECKPOINT_DIR}" -mindepth 1 -delete
    rm -f "${CONTROL_DIR}/crash_after_commit.flag"
    touch "${USE_LATEST_FLAG}"
    reset_db_tables || true
    rm -f "${RESET_FLAG}"
  fi

  echo "STARTING" > "${STATUS_FILE}"
  python3 /app/spark_job.py
  EXIT_CODE=$?
  echo "[entrypoint] spark_job.py exited with code ${EXIT_CODE}"

  if [ "${EXIT_CODE}" -eq 42 ] || [ -f "${RESET_FLAG}" ]; then
    echo "RECOVERING" > "${STATUS_FILE}"
    find "${CHECKPOINT_DIR}" -mindepth 1 -delete
    rm -f "${CONTROL_DIR}/crash_after_commit.flag"
    touch "${USE_LATEST_FLAG}"
    reset_db_tables || true
    rm -f "${RESET_FLAG}"
    sleep 0.5
    continue
  fi

  if [ "${EXIT_CODE}" -ne 0 ]; then
    echo "RECOVERING" > "${STATUS_FILE}"
    echo "[entrypoint] Spark crashed (exit ${EXIT_CODE}), recovering from checkpoint in 1s..."
    sleep 1
    continue
  fi

  echo "PAUSED" > "${STATUS_FILE}"
  sleep 1
done
