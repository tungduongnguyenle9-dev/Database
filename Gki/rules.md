# Quy tắc Thiết kế & Soạn thảo Slide (`rules.md`)

Tài liệu này quy định các nguyên tắc bắt buộc khi xây dựng bộ slide thuyết trình theo phong cách doanh nghiệp / tư vấn tối giản (tham chiếu phong cách Oliver Wyman). Mọi slide phải tuân thủ chặt chẽ các tiêu chí dưới đây.

---

## 1. Công nghệ & Định dạng
- **Định dạng:** Slide được viết bằng **HTML** (HTML/CSS/JS thuần hoặc template trình chiếu HTML tĩnh, tỷ lệ **16:9**, hỗ trợ chuyển slide bằng bàn phím).
- **Tính độc lập:** Mở trực tiếp trên trình duyệt là trình chiếu được ngay, hiển thị ổn định trên máy chiếu.

---

## 2. Nguyên tắc Truyền đạt Nội dung
- **Ưu tiên hiểu nhanh:** Câu từ **đơn giản, ngắn gọn, dễ hiểu** — người xem đọc lướt trong 5–10 giây là nắm được ý chính.
- **Quy tắc viết Tiêu đề (phân tích từ mẫu Oliver Wyman, không dùng phụ đề):**
  - Mỗi slide chỉ có **1 tiêu đề chính** viết hoa toàn bộ (**ALL CAPS**), đậm, căn trái góc trên; **không dùng dòng phụ đề** bên dưới.
  - **Mặc định dùng chữ đen toàn bộ (~80% số slide)** và linh hoạt 3 dạng tự nhiên theo nội dung, **không ép mọi slide theo khuôn `A: BCDEF`**:
    1. *Câu kết luận trực diện* (ví dụ: `LỖI PHÂN TÁN LÀM SAI LỆCH DOANH THU GIỜ CAO ĐIỂM`).
    2. *Cụm danh từ gọn* (ví dụ: `BỐN ĐẶC TRƯNG CỐT LÕI CỦA BIG DATA THEO NIST`).
    3. *Câu hỏi dẫn dắt* (ví dụ: `VÌ SAO CHỌN KIẾN TRÚC KAFKA – SPARK – POSTGRESQL?`).
  - **Chỉ dùng dạng `<NHÃN XANH>: NỘI DUNG` rất tiết chế** khi cần đánh dấu chuỗi nhiều slide thuộc cùng một cụm kỹ thuật (ví dụ cụm `KAFKA:`, `SPARK:`, `SINK:` ở Phần 3).
- **Tách slide khỏi lời nói:** Slide chỉ giữ khung ý cốt lõi. Những nội dung phụ, giải thích mở rộng có thể trình bày bằng miệng lúc thuyết trình **không đưa lên slide**.
- **Nhấn từ khóa bằng in đậm nội tuyến (*Inline Bold Scanning*):** Không tô nhiều màu chữ trong cùng một đoạn; chỉ **in đậm 3–5 từ khóa đắt nhất** trong mỗi ý để mắt người đọc quét nhanh.
- **Không dùng thẻ hay câu chốt thừa:** **Không sử dụng thẻ (badge/tag trang trí thừa) hoặc khung/câu chốt (takeaway box, callout banner) ở cuối slide.**

---

## 3. Mật độ Text, Bố cục & Ưu tiên Trực quan
- **Giới hạn mật độ text:** Phần chữ **không chiếm quá 50% diện tích slide**, luôn giữ khoảng trắng (*whitespace*) thoáng mắt.
  - *Ngoại lệ:* Với slide lý thuyết bất khả kháng nhiều ý, vẫn phải chắt lọc nội dung tối đa và chia bố cục gọn gàng.
- **Sơ đồ hơn văn bản:** Nội dung nào diễn đạt được bằng **sơ đồ luồng, kiến trúc, biểu đồ, trục thời gian hoặc bảng so sánh** thì luôn ưu tiên dùng thay cho gạch đầu dòng text.
- **Phong cách phẳng, tối giản (*Flat & Hairline Dividers*):**
  - Nền trắng tuyệt đối (`#FFFFFF`), **không dùng khung bo góc hay đổ bóng (no card shadows)**.
  - Phân tách khu vực và bảng bằng **đường kẻ ngang mảnh 1px** (bảng không kẻ dọc thừa).
- **4 mẫu bố cục ưu tiên (thay cho bullet truyền thống):**
  1. **Cột đánh số lớn (`1 | 2 | 3 | 4`) + thanh tiêu đề màu chủ đạo** (cho liệt kê thách thức, tiêu chí, thành phần).
  2. **Hàng ngang có icon tròn đặc bên trái + đường kẻ ngang mảnh** (cho trình bày cơ chế kỹ thuật).
  3. **Ma trận ô màu so sánh** (cho đối chiếu Hệ thường vs Kafka–Spark–Sink, nghiệm thu 5 tiêu chí).
  4. **Thanh mũi tên Chevron bên trái + giải thích bên phải** (cho các luận điểm lựa chọn giải pháp).

---

## 4. Màu sắc (Tối giản & Nhất quán)
- **Không màu mè:** Tránh phối nhiều màu, tránh gradient sặc sỡ hoặc hiệu ứng rối mắt.
- **Hệ màu cố định (1–2 màu chủ đạo xuyên suốt):**
  - **Nền:** Trắng `#FFFFFF` (nền phụ xám rất nhạt `#F4F5F7` khi cần tách vùng nhẹ).
  - **Chữ:** Đen/than `#111111` có độ tương phản cao.
  - **Màu chủ đạo (Primary):** Xanh dương đậm doanh nghiệp (`#0018A8` hoặc `#0A2E73`) dùng cho nhãn tiêu đề, thanh tiêu đề cột, số thứ tự lớn, icon tròn, ô ma trận.
  - **Màu nhấn tiết chế (Accent):** Chỉ dùng 1 màu phụ (ví dụ đỏ trầm `#C62828`) khi cần đánh dấu lỗi hoặc rủi ro.

---

## 5. Kiểu chữ (Typography)
- **Cặp font tương phản chuẩn doanh nghiệp** (hỗ trợ đầy đủ dấu tiếng Việt):
  - **Tiêu đề (ALL CAPS):** Font không chân dáng hẹp, đậm — **Barlow Condensed** hoặc **Oswald**.
  - **Nội dung thân:** Font sans-serif hiện đại, sạch — **Inter** hoặc **Be Vietnam Pro**.
  - **Từ khóa kỹ thuật / cấu hình:** Font monospace sạch — **JetBrains Mono**.
- **Phân cấp nhất quán:** Cỡ chữ tiêu đề, tiêu đề cột, nội dung và chú thích đồng nhất xuyên suốt toàn bộ deck.

---

## 6. Footer, Nguồn & Slide Bìa / Kết
- **Footer tối giản:** Không dùng thanh màu dày ở đáy slide. Góc trái dưới chỉ đặt tên nhóm/đề tài cỡ nhỏ; góc phải dưới đặt **số trang** cỡ nhỏ.
- **Ghi chú nguồn:** Slide có trích dẫn số liệu hoặc chuẩn kỹ thuật (NIST, REES46 Kaggle, Kafka 4.1, Spark 4.0.1...) đặt dòng `Nguồn:` cỡ rất nhỏ ngay phía trên footer.
- **Slide 1 (Bìa):** Tiêu đề ALL CAPS cỡ lớn căn trái trên nền tối/đồ hoạ doanh nghiệp phủ lớp mờ mượt, kèm tên nhóm và danh sách thành viên gọn gàng.
- **Slide cuối (Cảm ơn):** Nền trắng sạch, chỉ đặt thông điệp cảm ơn và tên nhóm căn giữa, tối giản tuyệt đối.

---

## 7. Quy tắc Ghi nhận Kinh nghiệm (Agent Self-Improvement)
- **Bắt buộc cập nhật sau mỗi lần sửa lỗi / góp ý:** Mỗi khi agent phát hiện lỗi sai và tự sửa, hoặc nhận được góp ý/chỉnh sửa từ người dùng (về bố cục, câu chữ, màu sắc, sơ đồ, HTML/CSS...), agent **phải tự động đúc kết ngắn gọn bài học kinh nghiệm đó và ghi bổ sung vào mục `Nhật ký Kinh nghiệm` bên dưới** trong `rules.md` để không bao giờ lặp lại ở các slide hoặc lần chỉnh sửa sau.

---

## Nhật ký Kinh nghiệm (Lessons Learned)
- **Tránh rớt 1 từ đơn lẻ (widow word) ở thanh mô tả ngang:** Khi viết câu 1 dòng trong dải nhấn đầu slide, căn độ dài để câu nằm trọn trên đúng 1 hàng, không để rớt 1 từ sang dòng thứ hai.
- **Không để text gợi ý phím tắt (HUD hint) đè lên góc slide bìa tối:** Giữ khung hình 16:9 sạch tuyệt đối khi trình chiếu và khi chụp ảnh kiểm tra.
- **Trích dẫn nguồn nào phải có nội dung tương ứng trên slide:** Nếu đã ghi nguồn NIST thì phải trình bày rõ 4 đặc trưng NIST (*Khối lượng, Tính đa dạng, Tốc độ, Tính biến thiên*) trên slide riêng, không chỉ nhắc thoáng qua.
- **Đồng bộ tuyệt đối các khối cùng hàng / cùng cấp:** Không tô kín nền xanh đậm, không gắn viền/thanh màu chỉ cho một vài box trong cùng một hàng; mọi box đồng cấp phải dùng chung một kiểu nền (`#F4F5F7` hoặc `#FFFFFF`), cùng cấu trúc khung và cùng chữ đen `#111111`. Chỉ dùng thanh tiêu đề xanh `#0018A8` khi toàn bộ cột/khối cùng nhóm dùng đồng nhất (như Slide 3).
- **Không lặp khuôn tiêu đề `A: BCDEF` trên mọi slide:** Phần lớn tiêu đề (~80%) phải là chữ đen toàn bộ (câu kết luận, cụm danh từ hoặc câu hỏi); chỉ dùng nhãn xanh trước dấu hai chấm khi đánh dấu một chuỗi nhiều slide cùng cụm kỹ thuật.
- **Đảm bảo khoảng đệm (padding) cho nhãn trên mũi tên và chữ trong hộp SVG:** Luôn giữ khoảng hở tối thiểu 12–16px hai bên nhãn mũi tên và lề trong hộp SVG để chữ không bị sát viền khi trình chiếu.
- **Mọi slide kỹ thuật phải gắn trực tiếp với ngữ cảnh bài toán TMĐT:** Dùng trực tiếp sự kiện (`view`, `cart`, `purchase $499`), danh mục (`electronics`, `apparel`), khung giờ `Flash Sale [20:00, 20:05)` và chỉ số `GMV / Funnel` trong sơ đồ & giải thích thay vì ví dụ trừu tượng kiểu sách giáo khoa.
- **Chuẩn hóa CSS xuất PDF (`@media print`):** Luôn đặt `print-color-adjust: exact !important` (kèm `-webkit-print-color-adjust`) để giữ nguyên màu nền trang bìa tối/khối màu khi xuất PDF, đặt `overflow: hidden` trên `.slide`, và dùng `.slide:last-child { break-after: auto; page-break-after: auto; }` để không sinh thêm trang trắng thừa ở cuối file PDF.
- **Tránh dùng `Barlow Condensed` đậm (`800`) cho chữ tiếng Việt nhiều dấu (`.stat-val`):** Dùng `--font-body` (`Inter`, `font-weight: 700`) cho số liệu/nhãn ngắn tiếng Việt có dấu mũ (như `TRIỆU`, `trường`) để tránh lỗi fallback glyph không đồng đều trên trình duyệt.
