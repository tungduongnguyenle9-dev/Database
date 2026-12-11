# Slide Giữa Kỳ — Nhóm 19

## 1. Phân công file sửa (mỗi người chỉ sửa đúng 1 file)

| Thành viên | Nhánh | Slide | File cần sửa |
| :--- | :--- | :---: | :--- |
| **Q.Trang** | `qtrang-s1-5` | 1 – 5 | `Gki/parts/01_qtrang.html` |
| **T.Dương** | `tduong-s6-12` | 6 – 12 | `Gki/parts/02_tduong.html` |
| **Hiệp** | `hiep-s13-17` | 13 – 17 | `Gki/parts/03_hiep.html` |
| **Bảo** | `bao-s18-22` | 18 – 22 + Demo | `Gki/parts/04_bao.html` |

## 2. Cách sửa và xem trước trên máy

```bash
# 1. Clone đúng nhánh của mình (chỉ làm lần đầu)
git clone -b <ten-nhanh> https://github.com/tungduongnguyenle9-dev/Database.git
cd Database

# 2. Mở đúng file trong Gki/parts/ để sửa nội dung slide của mình

# 3. Ghép thành Gki/index.html để xem trước trên trình duyệt
python3 Gki/build.py
```

Mở `Gki/index.html` bằng Chrome/Edge để kiểm tra hiển thị (dùng phím `←` `→` chuyển slide, `O` tổng quan, `N` ghi chú).

## 3. Lưu ý quan trọng khi push (để không bao giờ conflict)

- **Chỉ `git add` đúng file của mình trong `Gki/parts/`**:
  ```bash
  git add Gki/parts/03_hiep.html
  git commit -m "Update slides 13-17"
  git push
  ```
- **KHÔNG commit** `Gki/index.html`, `Gki/template.html` hay `Gki/slide_nhom19_kafka_spark.pdf` trong PR của từng người.
- Sau khi tạo Pull Request vào `main`, **T.Dương** sẽ merge cả 4 phần, chạy `python3 Gki/build.py` để cập nhật `Gki/index.html` và xuất lại PDF một lần duy nhất trên `main`.
