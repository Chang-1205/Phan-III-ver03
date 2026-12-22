# Kết quả kiểm thử ở MÔI TRƯỜNG SOẠN CODE (không phải máy của nhóm)

Các file này do `scripts/run_and_log.py` tạo trong môi trường soạn code (Linux, Python 3.12.3, Java 21, apache-flink 2.3.1, không có Docker/Redpanda,
không có mạng tới Maven Central, Hugging Face hay Alpaca). Chúng chứng minh logic đúng ở mức đó, **không thay thế** bằng chứng chạy trên máy nhóm.

| File | Nội dung |
|---|---|
| `pytest_ket_qua.txt` | Toàn bộ pytest trong môi trường sạch (chỉ cài `requirements-dev.txt`) |
| `flink_sql_ket_qua.txt` | Câu SQL gom cửa sổ trên Flink thật (nguồn tệp JSON) khớp đáp án Python ở hai bộ dữ liệu |
| `flink_checkpoint_ket_qua.txt` | Kill đột ngột rồi khôi phục từ checkpoint trên Flink thật (nguồn `datagen`) |

`scripts/handover_check.py` chỉ đọc `docs/kiem_thu/*_ket_qua.txt` (thư mục cha), nên các file này KHÔNG được tính vào kiểm tra bàn giao: nhóm phải tự chạy
lại bằng `scripts/run_and_log.py` trên máy của mình.

| `requirements.lock.sandbox.txt`, `environment_lock.sandbox.json` | Ví dụ đầu ra của `scripts/freeze_lock.py` ở môi trường soạn code: 83 gói Python (cả gián tiếp). Bản ghi runtime còn thiếu JAR connector và FinBERT (chưa cài/chưa chạy), nên **không** thay lockfile của nhóm |
