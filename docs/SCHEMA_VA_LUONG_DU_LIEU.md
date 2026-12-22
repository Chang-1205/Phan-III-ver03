# Schema, luồng dữ liệu, quy tắc ghép tin–giá và mã lỗi

## 1. Luồng dữ liệu

```
III.A  Alpaca WS ─► Producer ─(stock.raw, key=symbol)─► Flink (TUMBLE, watermark) ─(stock.agg.1m)─► Consumer ─► SQLite agg_prices
                       └► raw_trades.csv (log thô, để đối chiếu/đo trễ)         └► checkpoint (data/stock/flink_checkpoints)
III.B  Alpaca News/Yahoo ─► Collector ─(news.raw, key=news_id)─► Worker FinBERT ─┐
                                                              └► Worker Lexicon ─┴─► SQLite news_scored ─► (news.scored)
Dashboard (Streamlit) chỉ ĐỌC SQLite và các file trạng thái *_status.json.
```

Bảo đảm giao hàng:

| Đoạn | Cơ chế | Hệ quả |
|---|---|---|
| Producer → stock.raw | `enable.idempotence`, delivery callback đếm lỗi | không trùng do retry nội bộ của Kafka |
| stock.raw → Flink → stock.agg.1m | checkpoint EXACTLY_ONCE; sink Kafka `at-least-once`; khôi phục từ checkpoint | có thể phát lại một cửa sổ sau sự cố |
| stock.agg.1m → SQLite | tắt auto commit; commit sau khi ghi; khóa chính `(symbol, timestamp)` + `INSERT OR IGNORE` | phát lại không sinh dòng trùng (effectively-once) |
| Collector → news.raw | delivery callback; `seen` chỉ cập nhật khi được xác nhận; gửi lại tối đa `NEWS_MAX_SEND_ATTEMPTS`; truy vấn chồng lấn | không mất tin khi broker lỗi tạm thời |
| news.raw → Worker → SQLite/news.scored | tắt auto commit; commit sau khi lưu + xác nhận gửi `news.scored`; khóa `(news_id, symbol, model)` | at-least-once, ghi idempotent |

## 2. Schema

**`data/stock/pipeline.db` · bảng `agg_prices`** (khóa chính `(symbol, timestamp)`; chỉ mục theo `timestamp` và `(data_source, run_id, timestamp)`)

| Cột | Ý nghĩa |
|---|---|
| symbol, timestamp | mã; thời điểm KẾT THÚC cửa sổ (UTC, `YYYY-MM-DDTHH:MM:SSZ`) |
| price, open, high, low, volume, trade_count | giá cuối (close) và OHLC theo thời gian sự kiện; tổng khối lượng; số giao dịch |
| last_event_ms, last_ingest_ms, written_ms | giao dịch cuối của cửa sổ, lúc Producer nhận, lúc Consumer ghi (đo độ trễ) |
| data_source, run_id, run_count | `live`; mã lần chạy Producer của giao dịch cuối cửa sổ; số lần chạy khác nhau trong cửa sổ (>1: qua khởi động lại) |

Giao dịch trong `stock.raw`/`raw_trades.csv` có thêm `trade_id` (mã giao dịch của sàn) và `seq` (thứ tự trong lần chạy Producer); thứ tự xác định giá mở/đóng cửa là `(event_ms, trade_id, seq, ingest_ms)`.

**`data/news/news_sentiment.db` · bảng `news_scored`** (khóa chính `(news_id, symbol, model)`; chỉ mục theo `published_at`, `collected_at`, `(symbol, published_at)`, `(model, published_at)`)

| Cột | Ý nghĩa |
|---|---|
| news_id, symbol, published_at | id bài (`alpaca:…`/`yahoo:…`), mã, thời điểm nguồn đăng (UTC) |
| collected_at | thời điểm Collector thực sự lấy tin từ nguồn (UTC, `NULL` cho bản ghi cũ trước cập nhật) |
| provider, source, headline, summary, url | nguồn và nội dung |
| relevance | `headline` (tiêu đề nhắc công ty) > `summary` > `tag` (chỉ được gắn mã) |
| language | `en`, `vi` hoặc `other` (FinBERT chỉ nhận `en`) |
| label, p_neg, p_neu, p_pos, score, model, scored_at | kết quả; `score = p_pos − p_neg` |

**Tệp phụ**: `invalid_records.jsonl` (bản ghi giá lỗi do Consumer loại), `dead_letter.jsonl` (message/bài III.B không xử lý được hoặc gửi lỗi quá số lần), `source_log.jsonl` (mỗi lần gọi nguồn tin), `*_status.json` (trạng thái tiến trình, có heartbeat).

## 3. Quy tắc ghép tin với cửa sổ giá và tránh dữ liệu tương lai

Ký hiệu: `W = WINDOW_SECONDS`; một hàng giá có `timestamp = T` là cửa sổ `[T − W, T)` và `price` là giá cuối cửa sổ đó.

1. Tin đăng lúc `t` (UTC, `published_at`). Mốc cơ sở mặc định `T0 = floor_W(t) ≤ t`; `P0` là giá cuối cửa sổ kết thúc tại `T0`, tức là giá đã quan sát được trước hoặc đúng lúc tin ra. Không dùng giá nào có thời điểm quan sát sau `t`.
2. `Pk` là giá cuối của cửa sổ kết thúc tại `T0 + k·W`; chỉ `Pk` nằm sau tin và đóng vai trò biến kết quả. Lợi suất `ret = (Pk/P0 − 1)·100`.
3. Lợi suất điều chỉnh theo nhóm cổ phiếu so sánh: `excess = ret − peer_ret`, trong đó `peer_ret` là trung bình lợi suất `P0 → Pk` của các mã còn lại trong danh sách (4 mã khi chạy đúng 5 mã), cùng hai mốc thời gian. Đây không phải lợi suất vượt thị trường (chỉ số rộng), vì nhóm so sánh là các cổ phiếu công nghệ tương quan cao.
4. Kiểm tra độ nhạy (`baseline="next"`): `T0 = floor_W(t) + W`, mọi giá dùng đều sau tin.
5. Chỉ số cảm xúc tích lũy tại `T` chỉ cộng tin có `published_at ≤ T` (trọng số `0.5^(tuổi/chu kỳ bán rã)`); biến kết quả là lợi suất điều chỉnh của `horizon` cửa sổ SAU `T` (có kiểm thử `test_state_panel_has_no_lookahead`).
6. Gom cảm xúc theo cửa sổ (`bucket_sentiment`) gán tin vào cửa sổ chứa nó (nhãn là thời điểm kết thúc cửa sổ). Nhãn này chỉ dùng để hiển thị; không dùng làm biến giải thích cho giá của chính cửa sổ đó.
7. Phân tích theo ngày: tin sau 16:00 giờ New York hoặc cuối tuần chuyển sang phiên kế tiếp; `ex_next` (ngày R+1) là biến không rò rỉ, `ex_same` có thể gồm phần giá trước khi tin ra.
8. Kết luận thống kê chỉ khi đủ ≥ 30 cụm độc lập (mã × cửa sổ) và ≥ 5 phiên giao dịch (`MIN_N_FOR_INFERENCE`, `MIN_SESSIONS_FOR_INFERENCE`); p hoán vị/nhị thức tính cả theo tin và theo cụm, Bonferroni theo số chân trời `k` áp dụng cho p theo cụm. Danh sách giới hạn kèm số liệu của lần chạy do `price_link.inference_limits` sinh ra.

## 4. Bảng mã lỗi (log dạng `... ERROR [module] [E-XXXX] nội dung`)

| Mã | Ý nghĩa | Xử lý gợi ý |
|---|---|---|
| E-S001 | Số mã cổ phiếu ≠ 5 | Sửa `SYMBOLS` trong `.env` |
| E-S002 | Không kết nối được Redpanda | `docker compose ps`, kiểm tra `KAFKA_BOOTSTRAP` |
| E-A101 | Producer gửi `stock.raw` thất bại | Kiểm tra broker; xem `errors` trong `producer_status.json` |
| E-A102 | Alpaca WebSocket lỗi/thiếu khóa | Điền khóa trong `.env` |
| E-A201 | Consumer loại bản ghi giá lỗi | Xem `data/stock/invalid_records.jsonl` |
| E-A202 | Lỗi ghi SQLite (offset không commit) | Giải phóng khóa/dung lượng rồi chạy lại Consumer |
| E-A301 | Flink không khởi tạo được (thiếu PyFlink/JAR) | Cài `apache-flink`, đặt `FLINK_KAFKA_JAR` |
| E-A302 | Flink lỗi khi khôi phục checkpoint | Chạy `flink_job --fresh` |
| E-B101 | Nguồn tin lỗi sau khi đã retry | Xem `source_log.jsonl`; để `NEWS_SOURCE=auto` |
| E-B102 | Gửi `news.raw` thất bại, sẽ gửi lại | Theo dõi `awaiting_retry` trong `collector_status.json` |
| E-B103 | Bài bị loại sau quá số lần gửi lại | Xem `dead_letter.jsonl` (`collector_send_failed`) |
| E-B201 | Message `news.raw` không phải JSON | `dead_letter.jsonl` (`invalid_json`) |
| E-B202 | Lô tin chưa lưu được, đọc lại | Kiểm tra khóa SQLite/Redpanda |
| E-B203 | Bài hỏng bị cô lập | `dead_letter.jsonl` (`processing_error`) |
| E-B204 | Gửi `news.scored` thất bại | Kiểm tra broker |
