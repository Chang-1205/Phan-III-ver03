# Kiểm tra bằng chứng bàn giao

| Hạng mục | Kết quả | Chi tiết |
|---|---|---|
| Flink nạp được connector JAR 5.1.0-2.3 (`setup_flink.py --check`) | THIẾU | chưa có docs/kiem_thu/setup_flink_check_ket_qua.txt (chạy qua scripts/run_and_log.py) |
| Checkpoint và khôi phục sau kill trên Flink của máy bạn (`verify_flink_checkpoint.py`) | THIẾU | chưa có docs/kiem_thu/flink_checkpoint_ket_qua.txt (chạy qua scripts/run_and_log.py) |
| Câu SQL gom cửa sổ khớp đáp án Python trên Flink của máy bạn (`verify_flink_sql.py`) | THIẾU | chưa có docs/kiem_thu/flink_sql_ket_qua.txt (chạy qua scripts/run_and_log.py) |
| Diễn tập Redpanda + Flink: kill, khôi phục checkpoint, offset, không có message bất thường | THIẾU | chưa có docs/kiem_thu/drill_redpanda_ket_qua.txt (chạy qua scripts/run_and_log.py) |
| Dữ liệu thật ở stock.raw và stock.agg.1m (`verify_redpanda_flow.py`) | THIẾU | chưa có docs/kiem_thu/verify_redpanda_ket_qua.txt (chạy qua scripts/run_and_log.py) |
| FinBERT thật chạy và ghi vào SQLite (`verify_finbert.py`) | THIẾU | chưa có docs/kiem_thu/verify_finbert_ket_qua.txt (chạy qua scripts/run_and_log.py) |
| Toàn bộ pytest trong môi trường sạch | THIẾU | chưa có docs/kiem_thu/pytest_ket_qua.txt (chạy qua scripts/run_and_log.py) |
| FinBERT: torch và transformers đã ghim | THIẾU | chưa ghim: torch, transformers |
| Tập nhãn tay `gold_labeled.csv` (≥ 100 mẫu, mỗi nhãn ≥ 10, có kappa) | THIẾU | chưa có data/news/gold_labeled.csv và gold_labeled.meta.json (gán nhãn rồi `gold_labeling merge`) |
| Báo cáo E2E Live và gói bằng chứng cùng lần chạy | THIẾU | chưa có data/evidence/<thời điểm>/ (chạy `e2e_report --bundle`) |
| Lockfile đầy đủ + bản ghi runtime (Python, Java, PyFlink, JAR, FinBERT) từ môi trường đã chạy | THIẾU | chưa có requirements.lock.txt và environment_lock.json (chạy `python scripts/freeze_lock.py` sau khi hệ thống chạy thành công trên máy bạn) |
| Môi trường hiện tại khớp lockfile (`freeze_lock.py --check`) | KHÔNG ĐẠT | chưa có requirements.lock.txt (chạy `python scripts/freeze_lock.py`) |

**0/12 hạng mục đạt.** Mục THIẾU/KHÔNG ĐẠT phải có kết quả thật trước khi nộp; không điền tay.
