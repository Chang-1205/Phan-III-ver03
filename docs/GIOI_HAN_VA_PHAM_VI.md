# Giới hạn của dữ liệu và phương pháp (dùng cho mục Hạn chế của báo cáo)

## 1. Dữ liệu giá (Alpaca, feed IEX)
- IEX là một sàn trong hệ thống thị trường Mỹ, nên giao dịch IEX chỉ chiếm một phần khối lượng toàn thị trường. `volume`, `trade_count` và độ dày giao dịch từng phút thấp hơn thực tế; cổ phiếu ít thanh khoản có thể không có giao dịch trong nhiều cửa sổ liên tiếp (cửa sổ trống, không phải lỗi pipeline).
- Giá cuối cửa sổ là giá giao dịch IEX cuối cùng, có thể khác giá niêm yết hợp nhất (NBBO/SIP).
- Dữ liệu chỉ phát sinh trong phiên giao dịch Mỹ (thường 09:30–16:00 giờ New York, thứ Hai–thứ Sáu). Ngoài phiên hoặc ngày nghỉ lễ không có giao dịch mới; kết quả thực nghiệm phải ghi rõ khung giờ chạy.
- Gói miễn phí của Alpaca giới hạn số kết nối WebSocket; chỉ chạy một Producer tại một thời điểm.
- Flink dùng thời gian sự kiện và watermark 5 giây: giao dịch đến muộn hơn watermark bị loại khỏi cửa sổ (đã có thống kê trong báo cáo `evaluate_pipeline` mục 5).

- Theo tài liệu hướng dẫn Alpaca (gói Basic, miễn phí): WebSocket tối đa 30 mã, 200 lời gọi API/phút, feed IEX, lịch sử trên 7 năm; gói Algo Trader Plus có mọi sàn lớn của Mỹ. Dự án dùng 5 mã nên nằm trong giới hạn, nhưng số liệu chỉ là phần IEX của thị trường.
- Giao dịch Alpaca có `id` (mã giao dịch, dùng làm `trade_id`), `exchange`, `conditions`, `tape`. Dự án không lọc theo `conditions`; nến lịch sử của Alpaca có thể loại một số điều kiện nên `volume`/`trade_count` có thể lệch nhẹ khi đối chiếu bằng `scripts/crosscheck_alpaca_history.py`.

## 2. Dữ liệu tin tức
- **Alpaca News (Benzinga)**: cần khóa API; phạm vi phủ và độ trễ phụ thuộc gói dịch vụ; tin được gắn mã bởi nhà cung cấp, nên có tin chỉ nhắc mã trong danh sách liên quan (nhãn `tag`), không nói riêng về công ty.
- **Yahoo Finance RSS**: kênh không chính thức, không có cam kết dịch vụ; mỗi mã chỉ trả khoảng vài chục tin gần nhất, nên không lấy được lịch sử dài; nội dung chủ yếu là tiêu đề, thiếu tóm tắt; định dạng/chặn truy cập có thể đổi mà không báo trước (HTTP 429/403). Tin Yahoo vì vậy chỉ dùng làm nguồn dự phòng, và báo cáo phải nêu nguồn nào cung cấp bao nhiêu tin (`source_quality_report`).
- Thời điểm tin là `published_at` do nguồn công bố, không phải lúc thị trường thực sự biết tin; tin có thể đã được phản ánh vào giá trước thời điểm này.
- Bảng `news_scored` đã được bổ sung cột `collected_at` (UTC, có thể `NULL`) để ghi nhận thời điểm thu thập đối với các tin mới kể từ sau bản cập nhật; các bản ghi cũ không có `collected_at` vẫn giữ `NULL` (không suy diễn ngược từ `published_at`/`scored_at`). Vì vậy chế độ Historical mặc định lọc theo `published_at` (ngày xuất bản) và chưa thể tái dựng đầy đủ point-in-time cho dữ liệu cũ.
- Độ bao phủ khác nhau giữa các mã: mã nổi tiếng có nhiều tin hơn, nên số mẫu từng mã không đồng đều.

## 3. Mô hình cảm xúc
- FinBERT (ProsusAI) huấn luyện trên văn bản tài chính tiếng Anh; chỉ nhận tiếng Anh. Bộ từ điển đơn giản hơn, không hiểu phủ định phức tạp hoặc ngữ cảnh.
- Nhãn cảm xúc của tiêu đề chưa chắc là tác động lên giá (ví dụ "doanh thu tăng nhưng thấp hơn kỳ vọng").
- Độ chính xác chỉ có ý nghĩa khi đo trên bộ nhãn tay thật (`gold_labeled.csv`, tối thiểu 100 mẫu, mỗi nhãn tối thiểu 10 mẫu). `gold_mini.csv` do nhóm tự viết, chỉ là smoke test.

## 4. Phân tích sự kiện và nhóm cổ phiếu so sánh
- Lợi suất "điều chỉnh theo nhóm cổ phiếu so sánh" = lợi suất mã trừ trung bình các mã còn lại. Với 5 mã công nghệ cùng chịu biến động ngành, nhóm so sánh chỉ loại được phần biến động chung của nhóm này, không phải biến động toàn thị trường. Không gọi là "vượt thị trường" hay "lợi suất bất thường (abnormal return)" theo mô hình thị trường.
- Nhóm so sánh chứa các mã cũng có thể nhận tin cùng lúc (tin ngành, tin vĩ mô), làm lệch lợi suất điều chỉnh.
- Cửa sổ ngắn (phút) dễ nhiễu do vi cấu trúc thị trường (chênh lệch mua–bán, giao dịch thưa trên IEX); nên hiểu kết quả là mô tả quan hệ, không phải quan hệ nhân quả.
- **Quan sát độc lập là cụm, không phải tin**: các tin cùng mã cùng cửa sổ dùng chung một giá trị kết quả (cùng P0 và Pk). Báo cáo đếm số cụm và chỉ cho phép kết luận khi có ≥ 30 cụm và ≥ 5 phiên giao dịch; p theo tin chỉ để so sánh và thường quá lạc quan.
- **Không độc lập giữa các phép thử**: chân trời k = 1, 3, 5 chồng lấn, các tin liên tiếp chồng lấn khoảng quan sát; Bonferroni chỉ hiệu chỉnh theo số chân trời, chưa phủ các phân tích khác (trạng thái tích luỹ, theo ngày) và hai mô hình.
- **Phụ thuộc chéo**: nhóm so sánh là 4 mã còn lại tương quan cao nên lợi suất điều chỉnh của các mã phụ thuộc lẫn nhau; hoán vị trong từng mã không phá được phụ thuộc theo thời điểm.
- **Ít phiên, sức mạnh thấp**: biến động chung vài phiên chi phối; không có ý nghĩa thống kê không có nghĩa là không có tác động; kết quả chỉ mô tả, không chứng minh nhân quả hay khả năng dự báo.
- Nhiều tin có thể trùng chủ đề trong cùng cửa sổ (tự tương quan), làm mẫu không độc lập hoàn toàn.
