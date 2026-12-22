# Kết quả đánh giá pipeline (mục 3.6)

Cửa sổ: 60 giây

## 1. Thông lượng

Chưa có dữ liệu giao dịch thô (raw_trades.csv).

## 2. Độ trễ (giây)

Chưa có kết quả Flink trong SQLite.

## 3. Độ chính xác (Flink so với Python tính lại từ giao dịch thô)

Chưa đủ dữ liệu để so sánh.

## 4. Tính liên tục

Chưa đủ dữ liệu.

## 5. Giao dịch đến muộn so với Watermark

Chưa có giao dịch thô để thống kê.

## 6. Bản ghi lỗi và số mã cổ phiếu

- Bản ghi lỗi Consumer đã loại (invalid_records.jsonl): 587 — Bản ghi giá thiếu trường hoặc sai kiểu: Mã cổ phiếu không được cấu hình: AAPL ×293; Bản ghi giá thiếu trường hoặc sai kiểu: Mã cổ phiếu không được cấu hình: AMZN ×294
- Mã quan sát được: — (0 mã; yêu cầu không ép) → ĐẠT
- Tập tham chiếu (log thô): chưa có log thô; run_id trong log thô: —; trong kết quả Flink: —
- Cửa sổ trải qua khởi động lại Producer (run_count > 1; vẫn là MỘT dòng): 0
- `trade_id` trùng trong log thô (giao dịch bị đếm đôi nếu > 0): 0
