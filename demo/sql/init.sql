-- Schema cho giải pháp Sink PostgreSQL chống ghi lặp (Slides 18-19)
-- + bảng đối chiếu Ground Truth & Demo Logs cho Live Demo REES46

CREATE TABLE IF NOT EXISTS registry (
    id INT PRIMARY KEY DEFAULT 1,
    active_generation INT NOT NULL DEFAULT 1,
    watermark_ts TIMESTAMPTZ NULL,
    committed_offsets JSONB NOT NULL DEFAULT '{"0": 0, "1": 0, "2": 0}'::jsonb
);

INSERT INTO registry (id, active_generation, watermark_ts, committed_offsets)
VALUES (1, 1, NULL, '{"0": 0, "1": 0, "2": 0}'::jsonb)
ON CONFLICT (id) DO NOTHING;

CREATE TABLE IF NOT EXISTS batch_control (
    generation_id INT NOT NULL,
    batch_id BIGINT NOT NULL,
    row_count INT NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('STAGING', 'DONE')),
    committed_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (generation_id, batch_id)
);

CREATE TABLE IF NOT EXISTS stage (
    generation_id INT NOT NULL,
    batch_id BIGINT NOT NULL,
    window_start TIMESTAMPTZ NOT NULL,
    window_end TIMESTAMPTZ NOT NULL,
    category_code TEXT NOT NULL,
    views BIGINT NOT NULL DEFAULT 0,
    carts BIGINT NOT NULL DEFAULT 0,
    orders BIGINT NOT NULL DEFAULT 0,
    gmv NUMERIC(14, 2) NOT NULL DEFAULT 0.00,
    PRIMARY KEY (generation_id, batch_id, window_start, category_code)
);

CREATE TABLE IF NOT EXISTS result (
    generation_id INT NOT NULL,
    window_start TIMESTAMPTZ NOT NULL,
    window_end TIMESTAMPTZ NOT NULL,
    category_code TEXT NOT NULL,
    views BIGINT NOT NULL DEFAULT 0,
    carts BIGINT NOT NULL DEFAULT 0,
    orders BIGINT NOT NULL DEFAULT 0,
    gmv NUMERIC(14, 2) NOT NULL DEFAULT 0.00,
    status TEXT NOT NULL DEFAULT 'PROVISIONAL' CHECK (status IN ('PROVISIONAL', 'FINAL')),
    last_batch_id BIGINT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (generation_id, window_start, category_code)
);

CREATE INDEX IF NOT EXISTS idx_result_gen_window
    ON result (generation_id, window_start DESC, gmv DESC);

-- Ground Truth ghi nhận mỗi event_id hợp lệ đúng 1 lần để đối chiếu trực tiếp với Spark result
CREATE TABLE IF NOT EXISTS ground_truth_events (
    event_id TEXT PRIMARY KEY,
    event_time TIMESTAMPTZ NOT NULL,
    window_start TIMESTAMPTZ NOT NULL,
    category_code TEXT NOT NULL,
    event_type TEXT NOT NULL,
    price NUMERIC(14, 2) NOT NULL DEFAULT 0.00,
    is_too_late BOOLEAN NOT NULL DEFAULT FALSE,
    kafka_partition INT NOT NULL DEFAULT 0,
    kafka_offset BIGINT NOT NULL DEFAULT 0,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_gt_late_type
    ON ground_truth_events (is_too_late, event_type);

CREATE INDEX IF NOT EXISTS idx_gt_part_offset
    ON ground_truth_events (kafka_partition, kafka_offset);

CREATE TABLE IF NOT EXISTS demo_logs (
    id BIGSERIAL PRIMARY KEY,
    ts TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    source TEXT NOT NULL,
    level TEXT NOT NULL,
    message TEXT NOT NULL
);
