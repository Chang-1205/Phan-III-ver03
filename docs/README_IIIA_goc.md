# Phần III.A: Pipeline giá cổ phiếu gần thời gian thực

```
Alpaca WebSocket ─► Producer ─► Redpanda: stock.raw ─► Flink (Tumbling Window 1 phút)
                                                              │
Streamlit (pages/3_Luồng_dữ_liệu_giá.py) ◄─ SQLite ◄─ Consumer ◄─ Redpanda: stock.agg.1m
                                                   └─ CSV tải xuống khi cần trao đổi/báo cáo
```

## Hợp đồng dữ liệu giữa III.A và III.B

Nguồn dữ liệu chính là bảng `agg_prices` trong `data/stock/pipeline.db`. CSV chuẩn hoá
`processed_prices.csv` là bản tải xuống tùy chọn để hai thành viên trao đổi dữ liệu trên máy riêng:

| Cột | Ý nghĩa |
|---|---|
| `symbol` | Mã cổ phiếu |
| `timestamp` | Thời điểm **kết thúc** cửa sổ, UTC, dạng `2026-12-14T14:31:00Z` |
| `price` | Giá giao dịch **cuối cùng** trong cửa sổ (close) |
| `volume` | **Tổng** khối lượng trong cửa sổ |
| `data_source` | `live`, hoặc `unknown` cho dữ liệu cũ không xác định được nguồn |
| `run_id` | Mã lần chạy Producer |
| `trade_count` | Số giao dịch trong cửa sổ |

Một dòng cho mỗi mã và mỗi cửa sổ 1 phút. III.B đọc trực tiếp SQLite trên cùng máy; CSV có cùng schema và được dùng làm fallback khi trao đổi file. Bản ghi cũ được nâng cấp tự động khi Consumer chạy lại; dữ liệu không nhận diện được nguồn được đánh dấu `legacy`.

Open, high, low, số giao dịch, nguồn, run ID và độ trễ được lưu trong SQLite. Consumer không ghi CSV liên tục nên file đang mở trong Excel không thể chặn pipeline.

## Cài đặt (một lần)

Cần: Docker, **Java 17 hoặc 21**, **Python 3.9 đến 3.12** (PyFlink chưa chạy trên 3.13). Trên Windows nên dùng WSL2.

```bash
python3.12 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
cp .env.example .env        # rồi điền ALPACA_API_KEY và ALPACA_API_SECRET
```

Tải file JAR Kafka connector cho Flink, **khớp phiên bản `apache-flink` đã cài** (xem `pip show apache-flink`), từ Maven Central: nhóm `org.apache.flink`, artifact `flink-sql-connector-kafka`. Đặt vào `jars/flink-sql-connector-kafka.jar` (hoặc sửa `FLINK_KAFKA_JAR` trong `.env`).

## Chạy từng bước (mở nhiều terminal, đều ở thư mục gốc dự án)

```bash
# 0. Dữ liệu giả lập (tuỳ chọn, để phát triển khi thị trường đóng cửa)

# 1. Redpanda
docker compose up -d                       # Console: http://localhost:8080
python -m modules.data_pipeline.create_topics

# 2. Job Flink (giữ chạy)
python -m modules.data_pipeline.flink_job

# 3. Consumer ghi CSV/SQLite (giữ chạy)
python -m modules.data_pipeline.consumer

# 4. Producer: chọn MỘT trong hai; không chạy đồng thời
python -m modules.data_pipeline.producer                         # Alpaca IEX Live, chỉ có dữ liệu khi thị trường mở

# 5. Giao diện giám sát
streamlit run pages/3_Luồng_dữ_liệu_giá.py
```

Thứ tự khuyến nghị: Flink chạy **trước** Producer (Flink đọc từ `latest-offset`). Consumer dùng `earliest` cho group chưa có offset nên vẫn nhận được các kết quả Flink đã ghi vào topic trước khi Consumer khởi động.
Producer dùng file lock để chặn hai phiên chạy song song. Dashboard hiển thị nguồn/lần chạy; dữ liệu cũ không xác định được nguồn sẽ hiện `unknown`.

Consumer xác nhận offset sau khi xử lý xong từng message; bản ghi lỗi được ghi log và tính vào `invalid`. SQLite được ghi trước CSV để khi ghi file thất bại, Kafka có thể phát lại message mà không làm mất kết quả. Khóa `(symbol, timestamp)` giúp phát lại không tạo dòng CSV trùng. `--from-beginning` dùng consumer group riêng để đọc lại topic.
Dashboard hiển thị heartbeat Flink riêng với Consumer; trạng thái xanh chỉ phản ánh tiến trình còn cập nhật heartbeat, không thay thế kiểm tra số liệu đầu ra thực tế.

### Giờ giao dịch

Thị trường Mỹ mở **21:30 đến 04:00 giờ Việt Nam** (mùa đông, T2 đến T6). Ngoài giờ này không có giao dịch mới. Gói Alpaca Basic chỉ dùng sàn IEX và **một kết nối websocket đồng thời**, nên chỉ chạy một Producer Live.

### Chế độ dự phòng không cần Kafka/Flink

```bash
```

Gom cửa sổ bằng Python thuần ra cùng định dạng CSV. Dùng làm đáp án chuẩn để đối chiếu với Flink ở mục 3.6 của báo cáo, hoặc làm phương án cứu nguy.

## Kiểm thử

```bash
pytest -q tests
```

## Những gì đã được kiểm chứng và chưa

| Thành phần | Trạng thái |
|---|---|
| Gom cửa sổ Python, schema CSV, parse timestamp, khử trùng | Có unit test (6 test) |
| Câu SQL TUMBLE của Flink | Đã chạy trên PyFlink 2.3.1 với file CSV (nguồn có giới hạn): 150/150 cửa sổ khớp với bản Python (OHLC, volume, số giao dịch) |
| Trang Streamlit | Đã chạy qua `AppTest`, không lỗi, hiển thị đủ phần |
| **Kafka connector, Redpanda thật, Producer Live Alpaca** | Cần chạy trong phiên giao dịch Mỹ để xác minh thực tế |

Lưu ý khi chạy trên dữ liệu thật: `FIRST_VALUE` và `LAST_VALUE` trong Flink lấy theo **thứ tự đến**, còn bản Python lấy theo thời gian sự kiện. Với dữ liệu đến lộn xộn, open và close có thể lệch nhau. Đây là điểm đáng ghi vào mục 3.6.

## Xử lý sự cố

| Triệu chứng | Cách xử lý |
|---|---|
| `ClassNotFoundException` hoặc không thấy connector `kafka` | JAR sai phiên bản hoặc sai đường dẫn `FLINK_KAFKA_JAR` |
| Flink không ra kết quả | Cửa sổ chỉ đóng khi watermark vượt `window_end`; cần có dữ liệu mới đến sau cửa sổ. Đợi thêm 1 phút hoặc cho Producer chạy liên tục |
| Producer không kết nối được | `docker compose ps`; `KAFKA_BOOTSTRAP` phải là `localhost:19092` khi chạy ngoài Docker |
| Alpaca báo quá số kết nối | Đang có một Producer live khác (hoặc script khác) dùng cùng key |
| Python 3.13 cài `apache-flink` lỗi | Dùng Python 3.12 |
