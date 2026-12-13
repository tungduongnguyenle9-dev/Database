# Ứng dụng Apache Kafka và Spark trong xử lý luồng sự kiện và đảm bảo độ tin cậy dữ liệu thương mại điện tử theo thời gian thực

> **Báo cáo Giữa kỳ — Nhóm 19** · Trường Đại học Khoa học Tự nhiên — ĐHQGHN (VNU-HUS)  
> **Giảng viên hướng dẫn:** Nguyễn Thị Bích Thuỷ

---

## 1. Thành viên & Phân công

| Thành viên | MSSV | Nhánh GitHub | Phần phụ trách |
| :--- | :---: | :--- | :--- |
| **Trần Thị Quỳnh Trang** | `23000163` | `qtrang-s1-5` | Slide 1–5: Đặt vấn đề (NIST, 4 khó khăn phân tán, bài toán TMĐT & Câu hỏi nghiên cứu) |
| **Nguyễn Lê Tùng Dương** | `23001512` | `tduong-s6-12` | Slide 6–12: Kiến trúc tổng quan, 5 tiêu chí độ tin cậy, lý do chọn Kafka–Spark–Postgres & tầng Kafka |
| **Chử Văn Hiệp** | `22001576` | `hiep-s13-17` | Slide 13–17: Tầng Spark Structured Streaming (Micro-batch, khử trùng, Watermark, Checkpoint) & ghép toàn tuyến |
| **Phan Đình Thái Bảo** | `22001547` | `bao-s18-22` | Slide 18–22 + **Live Demo**: Tầng Sink PostgreSQL 4 bảng, Atomic Commit, Live Demo REES46 & Đánh đổi thiết kế |

---

## 2. Tổng quan & Câu hỏi nghiên cứu

### Bối cảnh & Bài toán
Trong các đợt cao điểm như Flash Sale trên sàn thương mại điện tử (TMĐT), lưu lượng sự kiện `view`, `cart`, `purchase` tăng vọt theo thời gian thực. Các lỗi phổ biến của hệ phân tán (**mất gói tin**, **gửi lặp do retry**, **đến muộn / đảo thứ tự**, **sập tiến trình giữa chừng**) dễ làm sai lệch trực tiếp số đơn hàng, **GMV** (*Gross Merchandise Value*) và **tỷ lệ chuyển đổi (Funnel)**.

**Câu hỏi nghiên cứu trung tâm:**
> *"Làm thế nào để nền tảng thương mại điện tử xử lý hàng chục triệu sự kiện liên tục theo thời gian thực mà không làm sai lệch số liệu doanh thu khi xảy ra lỗi mạng, gửi lại hoặc sập hệ thống?"*

### 5 Tiêu chí độ tin cậy hướng tới **End-to-End Exactly-Once**
1. **Đầy đủ:** Không làm mất sự kiện hợp lệ; còn log bền vững để gửi hoặc đọc lại.
2. **Chống trùng:** Truyền lại hoặc chạy lại micro-batch không làm cộng đúp đơn hàng và GMV.
3. **Phục hồi:** Tự đồng bộ lại tiến độ offset, state và sink sau khi sập giữa chừng.
4. **Chịu trễ:** Xử lý theo `event_time`, nhận đơn trễ trong ngưỡng Watermark và tách phần quá hạn sang đối soát.
5. **Kịp thời:** Cập nhật dashboard gần thời gian thực, tách bạch trạng thái tạm thời (`PROVISIONAL`) và đã chốt (`FINAL`).

---

## 3. Kiến trúc hệ thống (End-to-End Pipeline)

```mermaid
flowchart LR
    P["REES46 Producer<br/>(Python + event_id)"] -->|"acks=all, retries=5<br/>3 partitions"| K["Apache Kafka 3.8<br/>(Topic: ecommerce-events)"]
    K -->|"Micro-batch 2s<br/>Window 20s / WM 25s"| S["Apache Spark 3.5.3<br/>Structured Streaming"]
    S -->|"Idempotent 4-step<br/>ACID Transaction"| PG["PostgreSQL 16 Sink<br/>(registry, batch_control,<br/>stage, result)"]
    PG -->|"Poll 1s +<br/>Sai lệch GMV = $0.00"| UI["Web Dashboard<br/>(http://localhost:8000)"]
```

### Vai trò từng tầng & Cấu hình thực tế trong Demo
- **Kafka (`apache/kafka:3.8.1`, KRaft mode):** Topic `ecommerce-events` gồm `3` partition (phân vùng theo `category_code`). Producer cấu hình `acks="all"`, `retries=5`, `max_in_flight_requests_per_connection=1`.
- **Spark Structured Streaming (`3.5.3`):**
  - Chu kỳ **Micro-batch `2s`**, cửa sổ **Tumbling Window `20s`**, ngưỡng **Watermark `25s`** theo `event_time`.
  - Khử trùng nghiệp vụ theo `event_id` bằng toán tử có trạng thái **`dropDuplicatesWithinWatermark(["event_id"])`**.
  - Lưu **Checkpoint** (offset log + state + commit log) để replay đúng dải offset khi phục hồi sau lỗi.
- **PostgreSQL 16 ACID Sink (`postgres:16-alpine`):**
  - Sử dụng 4 bảng thiết kế chuyên biệt: `registry` (generation, `watermark_ts`, `committed_offsets`), `batch_control` (`STAGING` / `DONE`), `stage` (bản ghi tạm theo batch), `result` (bảng hiển thị với trạng thái `PROVISIONAL` → `FINAL`).
  - Ghi giá trị **tuyệt đối** (absolute snapshot) và chốt trong 1 transaction: kiểm tra `batch_control` → nếu đã `DONE` thì bỏ qua ghi lặp; ngược lại `upsert stage → result`, cập nhật các cửa sổ qua Watermark thành `FINAL`, rồi đánh dấu `DONE`.
- **Đối chiếu độc lập (`ground_truth_events`):** Lưu nguyên bản từng sự kiện `event_id` duy nhất kèm `(kafka_partition, kafka_offset)` để đối chiếu trực tiếp dưới transaction `REPEATABLE READ`. Khi hệ thống hoạt động chuẩn, ô **Sai lệch doanh thu (GMV)** trên Dashboard giữ nguyên **`$0.00`**.

---

## 4. Tập dữ liệu REES46 & Tiền xử lý

- **Nguồn dữ liệu gốc:** *REES46 eCommerce Behavior Data from Multi Category Store* trên Kaggle (tháng 10/2019, ~42,4 triệu sự kiện).
- **Lát cắt dùng cho Live Demo:** [demo/data/rees46_sample_with_id.csv](demo/data/rees46_sample_with_id.csv) gồm **60.000 sự kiện** qua `5` danh mục, giữ nguyên phân bố hành vi thực tế:
  - `view`: `56.929` sự kiện (`94.9%`)
  - `cart`: `1.867` sự kiện (`3.1%`)
  - `purchase`: `1.204` sự kiện (`2.0%`)
- **Schema (`9` trường gốc + `event_id`):**
  `event_id`, `event_time`, `event_type`, `product_id`, `category_id`, `category_code`, `brand`, `price`, `user_id`, `user_session`.
- Nếu cần trích lại từ file CSV gốc của Kaggle (`2019-Oct.csv`), chạy:
  ```bash
  python3 demo/scripts/prepare_data.py \
    --input /duong/dan/toi/2019-Oct.csv \
    --output demo/data/rees46_sample_with_id.csv \
    --limit 60000
  ```

---

## 5. Cấu trúc dự án

```text
.
├── README.md                        # Tài liệu tổng quan toàn dự án (file này)
├── slides.md                        # Dàn ý chi tiết 22 slide thuyết trình (SCQA + Demo)
├── rules.md                         # Quy chuẩn thiết kế slide HTML/PDF & nhật ký kinh nghiệm
├── slides/
│   └── index.html                   # Bộ 22 slide trình chiếu HTML độc lập (16:9, hỗ trợ in PDF)
├── Gki/                             # Thư mục chia nhánh làm việc nhóm trên GitHub
│   ├── parts/                       # 4 file slide tách riêng theo từng thành viên
│   │   ├── 01_qtrang.html           # Slide 1–5
│   │   ├── 02_tduong.html           # Slide 6–12
│   │   ├── 03_hiep.html             # Slide 13–17
│   │   └── 04_bao.html              # Slide 18–22
│   ├── template.html                # Khung HTML + CSS + JS dùng chung
│   ├── build.py                     # Script ghép Gki/parts/* + template.html -> Gki/index.html
│   ├── index.html                   # File slide hoàn chỉnh sau khi build
│   ├── slide_nhom19_kafka_spark.pdf # Bản xuất PDF 22 trang (1280x720)
│   ├── rules.md                     # Bản sao quy chuẩn thiết kế
│   └── README.md                    # Hướng dẫn workflow Git nhánh cho thành viên
└── demo/                            # Hệ thống Live Demo chạy thật bằng Docker Compose
    ├── docker-compose.yml           # Cụm 4 container: postgres, kafka, spark, web
    ├── DEMO_SCRIPT.md               # Kịch bản thao tác & lời thoại thuyết trình (~6 phút)
    ├── README.md                    # Hướng dẫn chạy nhanh riêng cho cụm demo
    ├── data/
    │   └── rees46_sample_with_id.csv
    ├── scripts/
    │   └── prepare_data.py          # Script gán event_id tất định (ev_000001_xxxxxx)
    ├── sql/
    │   └── init.sql                 # Khởi tạo 4 bảng Sink + ground_truth_events + demo_logs
    ├── spark/
    │   ├── Dockerfile               # Image Spark 3.5.3 + thư viện Kafka/PostgreSQL (offline-ready)
    │   ├── entrypoint.sh            # Vòng lặp quản lý Reset & tự phục hồi Checkpoint
    │   └── spark_job.py             # Job Structured Streaming & 4 bước ghi ACID Sink
    └── web/
        ├── Dockerfile
        ├── requirements.txt
        ├── app.py                   # Kafka Producer, bộ đếm/tiêm lỗi & HTTP API (/api/state, /api/*)
        └── static/index.html        # Giao diện Web Dashboard tối giản
```

---

## 6. Hướng dẫn chạy Live Demo

### Yêu cầu môi trường
- Đã cài **Docker Desktop** hoặc **OrbStack** (hỗ trợ `docker compose`).
- Kiểm tra nhanh:
  ```bash
  docker --version && docker compose version
  ```

### Khởi chạy hệ thống
```bash
cd demo
docker compose up --build -d
```
- Lần build đầu tải sẵn toàn bộ gói phụ thuộc & 5 file JAR vào image Spark (~3–5 phút). Các lần sau khởi động lại chỉ mất ~20–30 giây và chạy được hoàn toàn **offline**.
- Kiểm tra trạng thái container & log Spark:
  ```bash
  docker compose ps
  docker compose logs -f spark
  ```
- Mở trình duyệt tại: **http://localhost:8000**

### Xem nhanh giao diện Dashboard (không cần Docker)
```bash
python3 demo/web/app.py --preview --port 8765
```
Sau đó mở `http://127.0.0.1:8765`.

### Dọn dẹp sau khi demo
```bash
cd demo
docker compose down -v
```

---

## 7. Mô tả giao diện Web Dashboard & Hướng dẫn sử dụng

Khi truy cập **http://localhost:8000**, Web Dashboard tự động cập nhật mỗi giây và được chia thành **5 khu vực chính** từ trên xuống dưới:

### 5 khu vực trên giao diện Web Demo
1. **Thanh trạng thái đầu trang:**
   - **`THỜI GIAN DATASET`:** Đồng hồ chạy theo mốc thời gian thực của tập REES46 (`2019-10-14 12:00:00 UTC`), dùng làm gốc tính cửa sổ và Watermark.
   - **`LUỒNG`:** `PAUSED` (đang dừng) hoặc `RUNNING` (đang phát sự kiện vào Kafka).
   - **`SPARK`:** `STARTING` (đang khởi động) → `RUNNING` (sẵn sàng) → `RECOVERING` (màu đỏ khi đang phục hồi sau crash ở Kịch bản 3).
   - **`ĐÃ PHÁT`:** Tổng số sự kiện đã đẩy vào Kafka trong phiên hiện tại.
2. **Thanh điều khiển & Thông báo Toast:**
   - Nhóm **Điều khiển:** Nút **`Bắt đầu / Tạm dừng`**, nút chuyển tốc độ **`Tốc độ: Bình thường (1x) / Flash Sale (5x)`**, và nút **`Reset`** (xoá sạch Spark Checkpoint, các bảng PostgreSQL và đồng hồ về `12:00:00 UTC`).
   - Nhóm **Kịch bản tiêm lỗi:** 3 nút viền đỏ để bơm lỗi trực tiếp vào luồng. Khi bấm thành công, góc trên bên phải tự bật **thông báo Toast** xác nhận (tự ẩn sau ~4 giây).
3. **Hàng 4 ô KPI đối chiếu trực tiếp:**
   - **`Số giao dịch (Orders)`:** Tổng đơn `purchase` duy nhất đã ghi xuống bảng `result`.
   - **`Tổng doanh thu (GMV)`:** Tổng giá trị hàng hoá (`$`) từ PostgreSQL Sink.
   - **`Tỷ lệ chuyển đổi (Funnel)`:** Tính theo tỷ lệ `purchase / view` kèm bộ đếm `view → cart → buy`.
   - **`Sai lệch doanh thu (GMV)`:** Ô trọng tâm đối chiếu kết quả của Spark với bảng gốc `ground_truth_events` theo đúng mốc offset đã commit. Hiển thị **`$0.00`** màu xanh khi khớp tuyệt đối (chuyển đỏ nếu có lệch), kèm dòng phụ **`Dữ liệu gốc · Chờ batch · Quá hạn`**.
4. **Bảng thống kê theo cửa sổ thời gian (`20s`) & danh mục:**
   - Hiển thị từng khung thời gian `[start, end)` và danh mục (`category_code`) với `View`, `Cart`, `Orders`, `GMV ($)` và cột **`Trạng thái`**.
   - Các cửa sổ đang trong vùng chờ trễ hiển thị `PROVISIONAL`; ngay khi vượt qua mốc Watermark **`W`** (lùi `25s` sau `THỜI GIAN DATASET`), hệ thống tự chốt sang **`FINAL`** (chữ xanh đậm).
5. **Nhật ký sự kiện & kiểm chứng hệ thống:**
   - Khung log tự cuộn ở cuối trang, phân biệt nguồn bằng màu chữ (`PRODUCER`, `SPARK`, `FAULT` đỏ, `SYSTEM`), ghi lại từng micro-batch commit, thông báo tiêm lỗi (`FAULT-DUP`, `LATE-OK`, `LATE-DROP`) và quá trình Replay/bỏ qua ghi lặp (`batch_control DONE`).

### Trình tự sử dụng Web Demo khi thuyết trình (~5–6 phút)
1. **Chuẩn bị:** Đợi góc trên chuyển **`SPARK: RUNNING`** (xanh), bấm **`Reset`** để đưa toàn bộ số liệu về `$0.00` và đồng hồ về `2019-10-14 12:00:00 UTC` (kiểm tra nút tốc độ đang ở `Bình thường (1x)`).
2. **Chạy luồng nền & Flash Sale:** Bấm **`Bắt đầu`** (chờ ~4 giây cho 2 batch đầu lên số), sau đó bấm chuyển **`Flash Sale (5x)`**. Quan sát trong ~25–30 giây để thấy bảng cửa sổ chuyển dần từ `PROVISIONAL → FINAL` trong khi **`Sai lệch doanh thu (GMV)`** giữ vững **`$0.00`**.
3. **Kích hoạt lần lượt 3 kịch bản lỗi (`1 → 2 → 3`):**
   - Bấm **`1. Tiêm trùng event_id`** → chờ ~3–5 giây quan sát toast, log `FAULT-DUP` và sai lệch vẫn `$0.00`.
   - Bấm **`2. Tiêm đơn đến muộn`** → chờ ~3–5 giây chỉ vào log `LATE-OK ($350)`, `LATE-DROP ($420)` và bộ đếm `Quá hạn: 1` (sai lệch vẫn `$0.00`).
   - Bấm **`3. Tắt đột ngột Spark`** → chờ ~13 giây để xem `SPARK` chuyển `RECOVERING → RUNNING`, log báo `exit 137` rồi phục hồi `DONE → bỏ qua ghi lặp`, sai lệch vẫn `$0.00`.
4. **Kết thúc:** Bấm **`Tạm dừng`** và chuyển về Slide 21 để tổng kết đánh đổi thiết kế.

---

## 8. Ba kịch bản kiểm chứng trực tiếp trên Dashboard

Sau khi bấm **Bắt đầu** (chế độ `Bình thường 1x` ~25 sự kiện/s) và chuyển sang **Flash Sale (5x)** (~125 sự kiện/s) để quan sát cửa sổ tự động chuyển từ `PROVISIONAL` sang `FINAL` sau Watermark 25s, Dashboard hỗ trợ 3 nút tiêm lỗi (kèm thông báo toast xác nhận khi kích hoạt thành công):

| Kịch bản | Thao tác giả lập | Cơ chế kiểm chứng | Kết quả quan sát trên Dashboard |
| :--- | :--- | :--- | :--- |
| **1. Tiêm trùng `event_id`** | Bấm **`1. Tiêm trùng event_id`** | Bơm lặp lại `6` đơn `purchase` đã phát trước đó (giữ nguyên `event_id`) vào Kafka. Spark khử trùng bằng `dropDuplicatesWithinWatermark`. | Log hiện `FAULT-DUP`; **Orders** & **GMV** không cộng đúp; **Sai lệch doanh thu (GMV)** giữ nguyên **`$0.00`** (xanh). |
| **2. Tiêm đơn đến muộn** | Bấm **`2. Tiêm đơn đến muộn`** | Bơm cùng lúc 1 đơn `$350` trễ `20s` (< Watermark `25s`) và 1 đơn `$420` trễ `120s` (> Watermark `25s`). | Đơn `$350` (`LATE-OK`) cộng đúng vào cửa sổ cũ; đơn `$420` (`LATE-DROP`) tách sang `Quá hạn: 1`; sai lệch vẫn **`$0.00`**. |
| **3. Tắt đột ngột Spark** | Bấm **`3. Tắt đột ngột Spark`** | Ngắt tiến trình Spark (`exit 137`) **sau khi PostgreSQL đã `COMMIT`**, nhưng **trước khi Spark ghi `commit log`**. | `SPARK` chuyển `RECOVERING → RUNNING`; Checkpoint replay lại batch cũ nhưng `batch_control` thấy `DONE → bỏ qua ghi lặp`; sai lệch giữ **`$0.00`**. |

Chi tiết lời thoại thuyết trình từng phút xem tại [demo/DEMO_SCRIPT.md](demo/DEMO_SCRIPT.md).

---

## 9. Trình chiếu Slide HTML & Quy trình làm việc nhóm trên GitHub

### Phím tắt trình chiếu (`slides/index.html` hoặc `Gki/index.html`)
- `←` / `→` (hoặc `Space`, `PageUp`, `PageDown`): Chuyển slide
- `O`: Mở lưới tổng quan 22 slide
- `N`: Bật / tắt ngăn ghi chú thuyết trình (*Speaker Notes*)
- `F`: Toàn màn hình
- Xuất PDF chuẩn 16:9: Bật **Print → Save as PDF** trên Chrome (đã cấu hình sẵn `@media print` giữ nguyên màu nền & không tạo trang trắng thừa).

### Workflow chỉnh sửa slide nhóm (0% conflict)
1. Mỗi thành viên clone đúng nhánh của mình và **chỉ sửa đúng 1 file** được phân công trong `Gki/parts/`:
   ```bash
   git clone -b <ten-nhanh> https://github.com/tungduongnguyenle9-dev/Database.git
   ```
2. Sau khi sửa, chạy lệnh ghép để xem trước trên Chrome:
   ```bash
   python3 Gki/build.py
   ```
3. Khi tạo Pull Request về `main`, **chỉ `git add` file của mình trong `Gki/parts/`** (không commit đè `Gki/index.html` hay file `.pdf`). Người tổng hợp merge đủ các PR vào `main`, chạy `python3 Gki/build.py` và xuất lại PDF một lần duy nhất.
