# Dữ liệu trong repo: demo, thử nghiệm cũ và thực nghiệm chính thức

Quy ước: **chỉ dữ liệu sinh ra bởi lần chạy chính thức (Producer `live`, tin thật không phải `demo`) mới được dùng làm số liệu báo cáo.** Mọi thứ trong `data/archive/` chỉ để tham khảo/tái lập và không được trộn vào kết quả.

| Đường dẫn | Loại | Ghi chú |
|---|---|---|
| `data/stock/`, `data/news/` | **Thư mục làm việc của lần chạy hiện tại** | Producer/Consumer/Worker ghi vào đây (SQLite, `raw_trades.csv`, `*_status.json`, `dead_letter.jsonl`, `invalid_records.jsonl`). Mọi file sinh ra đều bị `.gitignore` hoặc do bạn tự quyết định lưu trữ |
| `data/news/gold_mini.csv` | Bộ kiểm tra nhanh | 45 câu nhóm tự viết, chỉ là smoke test; bộ chuẩn là `gold_labeled.csv` (xem `docs/HUONG_DAN_GAN_NHAN.md`) |
| `data/archive/demo_replay/` | **DEMO** | Dữ liệu phát lại (`replay`) để thử giao diện khi thị trường đóng cửa; không phải giao dịch thật |
| `data/archive/demo_tin_tuc/` | **DEMO** | 35 tin minh hoạ (`provider = demo`) và báo cáo sinh từ chúng; kết quả không dùng để kết luận |
| `data/archive/thu_nghiem_cu/` | **Thử nghiệm cũ, không dùng làm số liệu** | `source_log_cu_chua_phan_loai.jsonl` là nhật ký gọi nguồn tin của các lần chạy trước (chưa phân loại thật/giả). Các lần chạy live trước khi có `run_id` thống nhất và log thô chỉ gồm giao dịch đã được xác nhận. `raw_trades_legacy_chua_xac_nhan_ack.csv` ghi giao dịch NGAY LÚC GỬI nên chưa biết Redpanda đã nhận hay chưa; không có cột `run_id`/`data_source` |

Cách đảm bảo không trộn dữ liệu:

- **Test không bao giờ ghi vào `data/`**: `tests/conftest.py` chuyển mọi đường dẫn dưới `data/` sang thư mục tạm cho từng test, và một chốt chặn cuối phiên làm `pytest` báo lỗi nếu có test nào làm đổi `data/`.
- **ZIP bàn giao do `scripts/package_zip.py` tạo** và tự kiểm tra: loại `.env` (khóa Alpaca), file trạng thái (`*_status.json`), SQLite, checkpoint, nhật ký chạy, gói bằng chứng, JAR; thư mục làm việc `data/stock/`, `data/news/` chỉ còn `.gitkeep` và `gold_mini.csv`.

- Producer tự đổi tên `raw_trades.csv` có định dạng cũ thành `raw_trades_legacy_<ts>.csv` khi khởi động.
- Đánh giá III.A mặc định chỉ lấy `data_source = live`, có thể chỉ định `--run-id` và `--since`.
- Đánh giá III.B loại tin `provider = demo` khỏi mọi kết luận; dashboard hiển thị cảnh báo khi toàn bộ tin là demo.
- Muốn bắt đầu lần thực nghiệm mới sạch sẽ: chuyển `data/stock/*.db` và `data/news/*.db` sang `data/archive/<tên-lần-chạy>/` thay vì xóa.
