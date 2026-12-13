# Đề cương Slide Thuyết trình Giữa kỳ

- **Tên đề tài:** Ứng dụng Apache Kafka và Spark trong xử lý luồng sự kiện và đảm bảo độ tin cậy dữ liệu thương mại điện tử theo thời gian thực
- **Nhóm thực hiện:** Nhóm 19 (Trường Đại học Khoa học Tự nhiên, ĐHQGHN)
- **Dataset Live Demo:** REES46 eCommerce Behavior Data (Kaggle — ~42 triệu sự kiện/tháng: `view`, `cart`, `purchase` kèm `price`, `category_code`, `brand`, `user_session`, `event_time`; gán `event_id` cố định tại producer)
- **Thời lượng mục tiêu:** Tối đa 25 phút (**21 slides** ~16 phút + **Live Demo** ~6 phút)

---

## Mạch logic tổng thể (SCQA + Problem–Solution–Evaluation)

- **[S] Situation:** Big Data & xử lý luồng phân tán với 4 khó khăn tổng quát (*Mất, Trùng, Đến muộn, Sập giữa chừng*).
- **[C] Complication:** Gắn vào bối cảnh TMĐT giờ cao điểm (Flash Sale / Black Friday kiểu Shopify) → hụt GMV, phồng GMV, sai khung giờ.
- **[Q] Question:** *Làm thế nào để nền tảng TMĐT xử lý hàng chục triệu sự kiện liên tục theo thời gian thực mà không làm sai lệch số liệu doanh thu khi xảy ra lỗi mạng, gửi lại hoặc sập hệ thống?*
- **[A] Answer:** Kiến trúc **Kafka – Spark – PostgreSQL** (`Why` chọn → `How` từng lớp vá lỗ hổng của nhau → `Live Demo` trên REES46 → `Evaluation` đánh đổi & nghiệm thu 5 tiêu chí).

---

## Bảng chốt 21 Slides + Live Demo

| Slide | Phần | Vai trò | Nội dung trình bày |
| :---: | :--- | :--- | :--- |
| **1** | Phần 1 | Mở đầu | Trang bìa: Tên đề tài, Nhóm 19, danh sách thành viên, GVHD. |
| **2** | Phần 1 | `[S]` Big Data theo NIST | 4 đặc trưng cốt lõi của Big Data theo NIST (**Khối lượng, Tính đa dạng, Tốc độ, Tính biến thiên**) & chuyển dịch từ *Batch* sang *Streaming*. |
| **3** | Phần 1 | `[S]` Khó khăn xử lý luồng | 4 khó khăn tổng quát khi xử lý luồng phân tán: **Mất, Trùng, Đến muộn, Sập giữa chừng**. |
| **4** | Phần 1 | `[C]` Gắn vào TMĐT | Đưa 4 khó khăn trên vào bối cảnh TMĐT giờ cao điểm (Flash Sale / Black Friday kiểu Shopify): hụt GMV, phồng GMV, sai khung giờ. |
| **5** | Phần 1 | `[Q]` Câu hỏi điểm nhấn | *“Làm thế nào để nền tảng TMĐT xử lý hàng chục triệu sự kiện liên tục theo thời gian thực mà không làm sai lệch số liệu doanh thu khi xảy ra lỗi mạng, gửi lại hoặc sập hệ thống?”* |
| **6** | Phần 1 | `[A]` Hé lộ lời giải | Sơ đồ 1 dòng `Luồng sự kiện → Kafka → Spark → PostgreSQL → Dashboard` + 3 chỉ số đầu ra (*Số giao dịch, GMV, Tỷ lệ chuyển đổi*). |
| **6** | Phần 2 | Đặt tiêu chuẩn “đúng” | Phân biệt *At-most / At-least / Exactly-once* (ở kết quả cuối) và **5 tiêu chí độ tin cậy** (*Đầy đủ, Chống trùng, Phục hồi, Chịu trễ, Kịp thời*). |
| **7** | Phần 2 | Chỉ rõ điểm gãy hệ thường | Vì sao hệ thống truyền thống (ghi thẳng 1 DB, cron batch cuối ngày) thất bại trước lưu lượng Big Data và lỗi phân tán. |
| **8** | Phần 2 | `[Why]` Lý do chọn công cụ | Năng lực Big Data đặc trưng của **Kafka** (log phân vùng chịu tải & replay), **Spark** (tính toán song song có state/watermark/checkpoint), **PostgreSQL** (chốt hiển thị ACID). |
| **9** | Phần 3 | Kafka (1/3) — Tiếp nhận | Kiến trúc Topic, Partition, Offset, Consumer Group, KRaft — cách chia tải luồng sự kiện lớn. |
| **10** | Phần 3 | Kafka (2/3) — Chống mất | Bảo vệ dữ liệu khi lỗi broker: Replication (`RF=3, ISR, minISR=2, HW, acks=all`) và bầu leader an toàn (`ELR`). |
| **11** | Phần 3 | Kafka (3/3) — Chống lặp mạng & Giới hạn | `idempotence` (`PID/epoch/seq`) chặn retry mạng + `retention` để replay → **chốt lỗ hổng:** không khử trùng nghiệp vụ. |
| **12** | Phần 3 | Spark (1/4) — Tiếp nhận & Micro-batch | Vòng lặp micro-batch của Structured Streaming, kiểm tra đầu vào và phân biệt `offset` (log) với `event_id` (nghiệp vụ). |
| **13** | Phần 3 | Spark (2/4) — Khử trùng & State | Hai loại state (*tập `event_id` đã thấy* & *tổng hợp số đơn, GMV, chuyển đổi*) và phạm vi thời gian giữ state. |
| **14** | Phần 3 | Spark (3/4) — Dữ liệu đến muộn | Trục *event time vs processing time*, **Watermark** ($W \approx T_{\max} - L$), Output Mode (*Update/Append*) và bảo đảm một chiều. |
| **15** | Phần 3 | Spark (4/4) — Phục hồi & Giới hạn | Cơ chế **Checkpoint** (`offset log → xử lý → sink → commit log`) → **chốt lỗ hổng:** không rollback được database ngoài. |
| **16** | Phần 3 | Ghép toàn tuyến | Sơ đồ phối hợp 5 lớp, bộ cấu hình chuẩn và luồng trạng thái hiển thị `PROVISIONAL → FINAL` trên dashboard. |
| **17** | Phần 3 | Sink (1/2) — Nguyên lý & Cấu trúc | Vì sao phải **ghi đè giá trị tuyệt đối** thay vì cộng dồn + vai trò 4 bảng (`result`, `stage`, `batch_control`, `registry`). |
| **18** | Phần 3 | Sink (2/2) — Công bố nguyên tử | Quy trình 4 bước (`đếm M → tra DONE → ghi stage → COMMIT sang result`) chặn hoàn toàn ghi lặp và ghi nửa batch. |
| **19** | Phần 4 | Cầu nối Live Demo | Giới thiệu nhanh dataset thật **REES46** (42M sự kiện/tháng) & 3 kịch bản tiêm lỗi sẽ chứng minh trực tiếp *(trùng `event_id`, đến muộn, sập Spark)*. |
| *Demo* | *Phần 4* | *Thực nghiệm trực tiếp* | ***Chuyển màn hình Live Demo (~6 phút) trên Docker: Kafka + Spark + PostgreSQL + REES46.*** |
| **20** | Phần 4 | Đánh đổi & Nghiệm thu | Đánh đổi thiết kế (Watermark $\Delta$ lớn vs nhỏ; an toàn vs độ trễ/I/O ở Kafka & Sink) + bảng đối chiếu lại **5 tiêu chí độ tin cậy** đã đặt ở Slide 6. |
| **21** | Phần 4 | Kết thúc | Cảm ơn & Q&A. |
