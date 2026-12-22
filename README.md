# Hệ thống thu thập và phân tích dữ liệu giá cổ phiếu gần thời gian thực kết hợp phân tích cảm xúc tin tức tài chính

## 1. Giới thiệu

Dự án thực hiện **Phần III** môn **Phân tích dữ liệu tài chính quy mô lớn**, gồm hai luồng tuần tự tách biệt và tích hợp trực quan:

- **Phần III.A — Thu thập, truyền tải và xử lý dữ liệu giá cổ phiếu gần thời gian thực**: Alpaca (IEX) → Redpanda → Apache Flink (cửa sổ 1 phút) → SQLite.
- **Phần III.B — Thu thập và phân tích cảm xúc tin tức tài chính, tích hợp và trực quan hóa dữ liệu**: Alpaca News / Yahoo Finance RSS → Redpanda → FinBERT (`ProsusAI/finbert`) → SQLite → Trực quan hóa & Tích hợp tin tức với giá.

Mọi số liệu trên bảng điều khiển đều lấy từ nguồn dữ liệu thực, không trộn dữ liệu phát lại (Replay) hoặc bản thử nghiệm (demo).

## 2. Công nghệ sử dụng

| Công nghệ | Vai trò |
|---|---|
| Python | Ngôn ngữ lập trình chính |
| Streamlit + Plotly | Giao diện trực quan và biểu đồ tài chính |
| Alpaca API (IEX) | Thu thập dữ liệu giá giao dịch gần thời gian thực |
| Alpaca News / Yahoo Finance RSS | Thu thập tin tức tài chính tiếng Anh |
| Redpanda | Trung gian truyền thông điệp theo luồng |
| Apache Flink | Tổng hợp cửa sổ thời gian 1 phút (OHLCV) |
| FinBERT (`ProsusAI/finbert`) | Phân tích cảm xúc tin tức tài chính (3 nhãn) |
| SQLite | Lưu trữ dữ liệu bền vững (chế độ WAL) |

## 3. Cấu trúc giao diện (4 trang theo luồng tuần tự)

1. **Tổng quan hệ thống:** Sơ đồ luồng dữ liệu giá & tin tức, cấu hình danh sách mã cổ phiếu theo dõi, điều phối dịch vụ và báo cáo tóm tắt ở chế độ Lịch sử.
2. **Dữ liệu giá:** Bảng thẻ giá, tùy chọn hiển thị **Gộp trên 1 biểu đồ / Tách từng mã / Xem 1 mã** áp dụng cho cả **Giá (USD)**, **% thay đổi** và **Nến OHLC**, so sánh hiệu suất trong kỳ (chế độ Lịch sử), bảng tổng hợp OHLC và xuất CSV.
3. **Cảm xúc tin tức:** Thống kê định lượng theo mô hình FinBERT (`Điểm = P(Tích cực) − P(Tiêu cực) ∈ [−1, +1]`), bộ lọc loại cảm xúc đồng bộ toàn trang, biểu đồ số lượng theo nhãn kết hợp **điểm cảm xúc trung bình theo mã**, diễn biến theo thời gian và danh sách tin kèm xác suất.
4. **Tích hợp tin & giá:** Tổng quan ma trận cảm xúc × biến động giá theo mã và khu vực phân tích chi tiết gọn gồm 2 thẻ: **Dòng thời gian (1 mã)** và **Phản ứng sau tin (1 / 3 / 5 phút)** (kèm mục kiểm định thống kê & cảm xúc tích lũy thu gọn).

### Hai chế độ xem

- **Trực tiếp:** Theo dõi dữ liệu mới nhất (giá: toàn bộ đã lưu / 30 phút / 2 giờ / 6 giờ / 24 giờ; tin tức: 6 giờ / 24 giờ / 3 ngày / 7 ngày) với tùy chọn tự động làm mới.
- **Lịch sử:** Báo cáo tổng hợp (không tự làm mới) hỗ trợ 3 kiểu lọc linh hoạt theo giờ Việt Nam:
  1. **Theo ngày**
  2. **Theo giờ:phút:giây** (hỗ trợ cả khung qua đêm như phiên Mỹ `21:30:00 – 04:00:00`)
  3. **Cả ngày và giờ:phút:giây**

## 4. Cài đặt và chạy chương trình

**Bước 1.** Cài đặt thư viện:

```bash
pip install -r requirements.txt
```

*(Tùy chọn cho FinBERT)*:

```bash
pip install -r requirements-finbert.txt
```

**Bước 2.** Tạo file `.env` từ `.env.example` và điền `ALPACA_API_KEY`, `ALPACA_API_SECRET`.

**Bước 3.** Chạy giao diện:

```bash
streamlit run app.py
```

**Bước 4.** Trên trang **Tổng quan hệ thống**, nhập danh sách mã cổ phiếu theo dõi, bấm **Lưu danh sách mã** rồi bấm **Khởi động hệ thống**.

## 5. Kiểm chứng & đánh giá kỹ thuật (dòng lệnh)

Để giữ giao diện chính gọn và tập trung, các công cụ đối soát học thuật chạy qua dòng lệnh:

- Kiểm thử đơn vị:

```bash
python -m pytest -v
```

- Đối soát Flink – Python (mục 3.6):

```bash
python -m modules.data_pipeline.evaluate_pipeline
```

- Sinh báo cáo end-to-end:

```bash
python -m modules.e2e_report
```

## 6. Nguyên tắc khoa học và giới hạn

- Dữ liệu giá chỉ lấy từ luồng Alpaca Live (feed IEX) — khối lượng giao dịch thấp hơn tổng thị trường hợp nhất.
- FinBERT được huấn luyện trên văn bản tài chính tiếng Anh; hệ thống tự động lọc bỏ tin ngoài tiếng Anh khỏi mô hình này.
- Phân tích tích hợp tin tức và giá chỉ mang tính mô tả mối liên hệ trong dữ liệu quan sát, không chứng minh quan hệ nhân quả hay khả năng dự báo giá.

## 7. Cấu trúc thư mục

```text
Phan-III-ver03/
├── app.py
├── requirements.txt
├── requirements-finbert.txt
├── .env.example
├── .streamlit/config.toml
├── views/
│   ├── tong_quan.py
│   ├── luong_gia.py
│   ├── cam_xuc.py
│   └── doi_chieu.py
├── modules/
│   ├── data_pipeline/
│   ├── sentiment/
│   ├── theme.py
│   └── ui.py
├── tests/
└── data/
```