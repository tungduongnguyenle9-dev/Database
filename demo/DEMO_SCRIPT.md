# Kịch bản Live Demo trên Lớp (~6 phút)

> **Điểm nối từ Slide 20:** Chuyển từ màn hình slide sang trình duyệt đang mở sẵn `http://localhost:8000` (trước khi lên thuyết trình đã chạy sẵn `docker compose up -d` và bấm **Reset** về `$0.00`).

---

## Phút 0:00 – 1:15 | Bước 1: Luồng bình thường & Flash Sale 10x (`PROVISIONAL → FINAL`)

- **Thao tác:**
  1. Nhấn **Bắt đầu** (tốc độ *Bình thường*). Chờ ~4 giây để 2 micro-batch đầu cập nhật bảng cửa sổ và 4 ô KPI.
  2. Nhấn **Tốc độ: Bình thường** để chuyển sang **Flash Sale (10x)**.
  3. Quan sát bảng cửa sổ trong ~25–30 giây: các hàng đầu tiên ở trạng thái `PROVISIONAL` tự động chuyển sang **`FINAL`** (chữ xanh đậm).
- **Lời nói gợi ý:**
  > *"Trên màn hình là toàn bộ hệ thống Kafka, Spark Structured Streaming và PostgreSQL đang chạy thật bằng Docker. Nhóm đang bơm luồng sự kiện REES46 gồm `view`, `cart` và `purchase` đã được gán sẵn `event_id`. Khi bật **Flash Sale 10x**, dữ liệu tăng vọt nhưng các cửa sổ 20 giây vẫn cập nhật liên tục ở trạng thái `PROVISIONAL`, và ngay khi vượt qua ngưỡng Watermark 25 giây, hệ thống tự động chốt sang `FINAL`. Ở ô thứ tư, **Đối chiếu Ground Truth** luôn bằng **$0.00**."*

---

## Phút 1:15 – 2:30 | Bước 2: Kịch bản 1 — Tiêm trùng `event_id`

- **Thao tác:**
  1. Nhấn nút đỏ **`1. Tiêm trùng event_id`**.
  2. Chỉ thẳng vào khung **Nhật ký sự kiện** (dòng `[PRODUCER] FAULT-DUP: Đã bơm lặp 6 đơn purchase...`) và ô **Đối chiếu Ground Truth**.
- **Lời nói gợi ý:**
  > *"Bây giờ nhóm giả lập lỗi phía nguồn gửi lặp — bấm tiêm lại 6 đơn hàng đã thanh toán, giữ nguyên `event_id`, vào Kafka. Ở khung log có thể thấy 6 sự kiện lặp đã đi vào Kafka, nhưng sau khi micro-batch chạy qua, cả **Orders** và **GMV** trên PostgreSQL đều không bị cộng đúp — độ lệch so với **Ground Truth vẫn giữ đúng $0.00** nhờ state khử trùng `dropDuplicatesWithinWatermark` của Spark."*

---

## Phút 2:30 – 4:00 | Bước 3: Kịch bản 2 — Tiêm đơn đến muộn (Trong & Ngoài Watermark)

- **Thao tác:**
  1. Nhấn nút đỏ **`2. Tiêm đơn đến muộn`**.
  2. Chờ ~3 giây để batch kế tiếp commit.
  3. Chỉ vào 2 dòng log mới (`LATE-OK` và `LATE-DROP`) cùng giá trị cửa sổ cũ vừa tăng thêm `$350.00` và bộ đếm `Đối soát quá hạn: 1`.
- **Lời nói gợi ý:**
  > *"Tiếp theo là tình huống đơn hàng xác nhận thanh toán trễ. Nhóm vừa bơm đồng thời 2 đơn: đơn thứ nhất trị giá **$350** bị trễ khoảng 20 giây — vẫn nằm trong ngưỡng Watermark 25 giây nên Spark tự động đưa về cộng đúng vào cửa sổ `PROVISIONAL` trước đó, **Ground Truth vẫn khớp $0.00**. Đơn thứ hai trị giá **$420** bị trễ 120 giây — vượt quá ngưỡng Watermark nên Spark chủ động lọc ra khỏi luồng trực tuyến để giải phóng RAM và đẩy sang hàng **Đối soát quá hạn**, đúng như nguyên lý đã trình bày ở Slide 15."*

---

## Phút 4:00 – 5:30 | Bước 4: Kịch bản 3 — Tắt đột ngột Spark ngay sau Sink COMMIT

- **Thao tác:**
  1. Nhấn nút đỏ **`3. Tắt đột ngột Spark`**.
  2. Chỉ cho người xem góc phải trên: trạng thái `SPARK` chuyển sang **`RECOVERING`** màu đỏ (~4 giây), dòng log `[FAULT] Spark sập đột ngột (exit 137) ngay sau Sink COMMIT Batch #..., TRƯỚC khi ghi Spark commit log!`.
  3. Sau ~4 giây, `SPARK` quay lại **`RUNNING`**, khung log hiện dòng màu xanh `[SPARK] Phục hồi từ Checkpoint: Batch #... đã DONE ở batch_control -> bỏ qua ghi lặp!`.
  4. Chỉ vào ô **Đối chiếu Ground Truth**: vẫn **`$0.00`**.
- **Lời nói gợi ý:**
  > *"Kịch bản khó nhất là sập giữa chừng ngay tại ranh giới Spark và PostgreSQL. Nhóm vừa đặt bẫy ngắt nóng tiến trình Spark ngay khoảnh khắc bảng `result` trong PostgreSQL đã `COMMIT`, tức là Spark chưa kịp ghi `commit log` vào Checkpoint. Khi Spark tự khởi động lại, nó đọc Checkpoint và chạy lại đúng batch vừa rồi — nhưng nhờ bước tra sổ `batch_control` thấy trạng thái **`DONE`**, Sink bỏ qua việc ghi lặp. Kết quả cuối cùng trên Dashboard **không mất đơn nào và cũng không bị cộng đúp, sai lệch vẫn là $0.00**."*

---

## Phút 5:30 – 6:00 | Bước 5: Chuyển tiếp quay lại Slide 21

- **Thao tác:** Nhấn **Tạm dừng** và chuyển cửa sổ về **Slide 21**.
- **Lời nói gợi ý:**
  > *"Như vậy cả 3 kịch bản lỗi thực tế đều đã được kiểm chứng trực tiếp. Quay lại slide, nhóm xin tổng kết nhanh các đánh đổi thiết kế và nghiệm thu lại 5 tiêu chí độ tin cậy đã đặt ra từ đầu."*
