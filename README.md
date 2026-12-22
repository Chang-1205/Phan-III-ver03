# Hệ thống thu thập và phân tích dữ liệu giá cổ phiếu kết hợp cảm xúc tin tức tài chính

## 1. Giới thiệu

Dự án xây dựng hệ thống thu thập dữ liệu giá cổ phiếu gần thời gian thực và phân tích cảm xúc tin tức tài chính.

Người dùng có thể:
- Chọn danh sách mã cổ phiếu cần theo dõi trên Streamlit.
- Theo dõi dữ liệu giá được cập nhật từ Alpaca.
- Phân tích cảm xúc tin tức bằng FinBERT.
- Đối chiếu thời điểm xuất hiện tin tức với biến động giá cổ phiếu.

## 2. Công nghệ sử dụng

| Công nghệ | Vai trò |
|---|---|
| Python | Ngôn ngữ lập trình |
| Streamlit | Giao diện trực quan |
| Alpaca API | Thu thập dữ liệu giá |
| Redpanda | Truyền dữ liệu dạng luồng |
| Apache Flink | Xử lý dữ liệu theo cửa sổ thời gian |
| FinBERT | Phân tích cảm xúc tin tức |
| SQLite | Lưu trữ dữ liệu |

## 3. Cách hệ thống hoạt động

**Luồng dữ liệu giá:**

Alpaca → Producer → Redpanda → Flink → Consumer → SQLite → Streamlit.

**Luồng phân tích tin tức:**

Nguồn tin tức → Collector → Redpanda → FinBERT → SQLite → Streamlit.

## 4. Các chức năng chính

Dự án gồm 4 trang:

1. **Tổng quan hệ thống:** Chọn mã cổ phiếu, lưu cấu hình và quản lý trạng thái dịch vụ.
2. **Luồng dữ liệu giá:** Theo dõi giá cổ phiếu và dữ liệu tổng hợp theo từng phút.
3. **Cảm xúc tin tức:** Hiển thị tin tức, kết quả phân loại cảm xúc và điểm số FinBERT.
4. **Đối chiếu tin tức và giá:** Phân tích mối liên hệ giữa cảm xúc tin tức và biến động giá sau khi tin được công bố.

## 5. Cài đặt và chạy chương trình

**Bước 1.** Cài đặt các thư viện:

```bash
pip install -r requirements.txt
```

**Bước 2.** Tạo file `.env` và cấu hình Alpaca API Key, Secret Key cùng các thông số cần thiết theo `.env.example`.

**Bước 3.** Khởi động Docker/Redpanda và các dịch vụ cần thiết theo cấu hình dự án.

**Bước 4.** Chạy giao diện:

```bash
streamlit run app.py
```

**Bước 5.** Truy cập địa chỉ Streamlit hiển thị trên terminal để sử dụng hệ thống.

## 6. Nguyên tắc xử lý dữ liệu

- Danh sách mã cổ phiếu do người dùng lựa chọn, không cố định ở 5 mã.
- Dữ liệu giá chính trên giao diện lấy từ luồng Alpaca Live.
- FinBERT là mô hình phân tích cảm xúc chính.
- Flink tổng hợp dữ liệu theo cửa sổ 1 phút, watermark mặc định 5 giây.
- Phân tích đối chiếu chỉ phản ánh mối liên hệ giữa tin tức và biến động giá, không khẳng định quan hệ nhân quả hoặc dự báo giá.

## 7. Cấu trúc thư mục

```text
Financial_Big_Data/
├── app.py
├── requirements.txt
├── .env.example
├── views/
│   ├── tong_quan.py
│   ├── luong_gia.py
│   ├── cam_xuc.py
│   └── doi_chieu.py
├── modules/
│   ├── data_pipeline/
│   ├── sentiment/
│   └── ui.py
├── tests/
└── data/
```

## 8. Kiểm thử

Chạy toàn bộ kiểm thử bằng lệnh:

```bash
python -m pytest -v
```

**Lưu ý:** Kết quả thực tế phụ thuộc vào kết nối Alpaca, nguồn tin tức, trạng thái Redpanda và các dịch vụ xử lý dữ liệu.