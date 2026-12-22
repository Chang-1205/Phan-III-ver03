# Ảnh minh họa cần chụp từ lần chạy thật

Thư mục này chưa có ảnh vì ảnh phải chụp từ hệ thống đang chạy; không dùng ảnh mô phỏng. Chạy `python -m modules.e2e_report --bundle` rồi chụp NGAY (cùng một lần chạy với `data/evidence/<thời điểm>/`), lưu đúng tên:

Bổ sung: `sqlite_agg_prices.png` (bảng `agg_prices` trong SQLite, đối chiếu `sqlite/agg_prices_summary.csv`).

| File | Nội dung chụp |
|---|---|
| `redpanda_console_topics.png` | Redpanda Console (http://localhost:8080) trang Topics: `stock.raw`, `stock.agg.1m`, `news.raw`, `news.scored` có số message |
| `redpanda_console_groups.png` | Trang Consumer Groups: `csv-writer-live`, `sentiment-finbert-live`, `sentiment-lexicon-live` với lag ≈ 0 |
| `flink_checkpoint_dir.png` | Thư mục `data/stock/flink_checkpoints/<job>/chk-N` có `_metadata`; kèm log dòng "Khôi phục job từ checkpoint" sau khi chạy lại |
| `dashboard_iiia.png` | Trang III.A: trạng thái cập nhật dữ liệu, bảng cửa sổ, chỉ số vận hành |
| `dashboard_iiib.png` | Trang III.B: trạng thái Collector/Worker, bảng tin, biểu đồ cảm xúc – giá |
| `e2e_report.png` | `data/e2e_report.md` với các tiêu chí ĐẠT |
