# Live Demo: Xử lý Luồng Sự kiện TMĐT Tin cậy (Kafka · Spark · PostgreSQL)

Hệ thống chạy thật toàn bộ 4 thành phần bằng **Docker Compose**:
1. **Apache Kafka 3.8 (KRaft)** — Topic `ecommerce-events` gồm 3 partition, producer cấu hình `acks='all'`, `retries=5`, `max_in_flight_requests_per_connection=1`.
2. **Apache Spark 3.5.3 (Structured Streaming)** — Micro-batch 2s, cửa sổ `20s`, Watermark `25s`, khử trùng theo `event_id` (`dropDuplicatesWithinWatermark`), lưu Checkpoint bền.
3. **PostgreSQL 16 (ACID Sink)** — Cài đủ 4 bảng thiết kế (`registry`, `batch_control`, `stage`, `result`) cùng bảng `ground_truth_events` để đối chiếu sai lệch `$0.00` trực tiếp.
4. **Web Dashboard & Stream Controller (`http://localhost:8000`)** — Điều khiển luồng dữ liệu REES46, bật Flash Sale 10x và tiêm 3 kịch bản lỗi trực tiếp.

---

## 1. Chuẩn bị môi trường (chỉ làm 1 lần)

Máy cần có **Docker Desktop** hoặc **OrbStack** (nhẹ và khởi động nhanh hơn trên macOS):
- Cài OrbStack (khuyên dùng trên Mac): tải tại https://orbstack.dev hoặc cài Docker Desktop tại https://www.docker.com/products/docker-desktop/
- Kiểm tra Docker đã chạy:
  ```bash
  docker --version && docker compose version
  ```

---

## 2. Dữ liệu REES46 đã gán `event_id`

- Mặc định thư mục `demo/data/rees46_sample_with_id.csv` đã có sẵn **60.000 sự kiện** đúng schema, thương hiệu, khung giá và tỷ lệ thực tế của REES46 (`~95% view`, `~3% cart`, `~2% purchase`), kèm cột đầu tiên `event_id` dạng tất định (`ev_000001_a4b3ea`).
- Nếu bạn đã tải file CSV gốc từ Kaggle (ví dụ `2019-Oct.csv`), chạy lệnh sau để trích và gán `event_id`:
  ```bash
  python3 demo/scripts/prepare_data.py \
    --input /duong/dan/toi/2019-Oct.csv \
    --output demo/data/rees46_sample_with_id.csv \
    --limit 60000
  ```

---

## 3. Khởi chạy toàn bộ cụm Demo

Mở terminal tại thư mục `demo/` và chạy:

```bash
cd demo
docker compose up --build -d
```

- Lần đầu build sẽ tải sẵn toàn bộ thư viện & 5 file JAR Kafka/PostgreSQL vào image Spark (~3–5 phút tùy mạng). **Từ lần sau chạy lại chỉ mất ~20 giây và không cần Internet** (chạy tốt ở chế độ offline trên giảng đường).
- Đợi ~20 giây cho Spark khởi động xong, mở trình duyệt vào:
  **http://localhost:8000**

Kiểm tra nhanh trạng thái các container:
```bash
docker compose ps
docker compose logs -f spark
```

---

## 4. Dọn dẹp sau khi trình bày

```bash
cd demo
docker compose down -v
```

---

## 5. Xem nhanh giao diện (không cần Docker)

Nếu chỉ muốn xem thử bố cục Dashboard trên máy chưa cài Docker:
```bash
python3 demo/web/app.py --preview --port 8765
```
Sau đó mở `http://127.0.0.1:8765` trên trình duyệt.
