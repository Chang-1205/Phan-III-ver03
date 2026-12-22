# Tạo `gold_labeled.csv` từ tin thật

## Quy tắc gán nhãn: cảm xúc của văn bản, KHÔNG phải tác động lên giá

FinBERT và bộ từ điển ước lượng **cảm xúc của văn bản**. Vì vậy nhãn tay phải đo đúng khái niệm đó; nếu gán theo việc giá tăng hay giảm (hoặc sau khi nhìn giá), phép đo độ chính xác và phép kiểm định tin–giá trở thành vòng luẩn quẩn.

1. Nhãn = cảm xúc của chính văn bản đối với **công ty được nêu tên**, như một nhà đầu tư đọc riêng nội dung tin: có lợi (positive), bất lợi (negative), không đổi triển vọng (neutral). Đây cũng là quy ước của Financial PhraseBank dùng để huấn luyện FinBERT.
2. **Không** nhìn biểu đồ giá, **không** dùng điều đã biết về giá sau đó. Tin tốt mà giá vẫn giảm vẫn là positive.
3. Chỉ dựa vào chữ trong tiêu đề và tóm tắt; tin vừa tốt vừa xấu gán theo ý chính, thật cân bằng thì neutral.
4. Chọn **skip (không đánh giá được)** khi tin chỉ được gắn mã mà không nói về công ty đó, khi tin chỉ thuật lại biến động giá ("cổ phiếu giảm 2%", vì nhãn trùng biến kết quả của kiểm định), hoặc khi thiếu thông tin. Mục skip của bất kỳ ai đều bị loại khỏi tập vàng và khỏi tính kappa; số mục bị loại được báo cáo.

Ví dụ: "Nvidia reports record quarterly revenue" → positive (kể cả khi giá sau đó giảm); "Tesla recalls 100,000 vehicles" → negative; "Microsoft to hold annual shareholder meeting on Dec 10" → neutral; "Amazon shares fall 2% in early trading" → skip.

Quy tắc này hiển thị ngay trên trang gán nhãn. Khi gộp xong, `gold_labeled.meta.json` ghi số mẫu, phân bố nhãn, đồng thuận, kappa và số mục skip để làm bằng chứng.

## Quy trình

Mục tiêu: có bộ nhãn do người gán để đo FinBERT và bộ từ điển trên cùng tập mẫu.

1. Chạy Collector và worker trong phiên giao dịch cho đến khi có đủ tin thật (khuyến nghị > 300 bài).
2. Tạo mẫu: `python -m modules.sentiment.evaluate --export-sample 150` (tin thật, bỏ tin demo) hoặc nút **Tạo mẫu** trên trang **Gán nhãn tin** của dashboard.
3. Mỗi người mở trang **Gán nhãn tin** (`streamlit run app.py`, trang 5), nhập tên rồi gán nhãn **độc lập** theo quy tắc dưới đây. Trang không hiển thị điểm của mô hình; nhãn lưu ngay vào `data/news/gold_labels_<tên>.csv`, có thể dừng và làm tiếp.
4. Gộp hai người: `python -m modules.sentiment.gold_labeling merge data/news/gold_labels_a.csv data/news/gold_labels_b.csv`. Lệnh in tỷ lệ đồng thuận ban đầu và hệ số Cohen's kappa (ghi vào báo cáo) và, nếu có bất đồng, ghi `data/news/gold_disagreements.csv`. Hai người thảo luận từng mục bất đồng và điền cột `final_label`.
5. Chạy lại lệnh gộp thêm `--resolved data/news/gold_disagreements.csv`: khi hết bất đồng, lệnh ghi `data/news/gold_labeled.csv`. Yêu cầu tối thiểu: ≥ 100 mẫu, mỗi nhãn ≥ 10 mẫu (công cụ sẽ cảnh báo nếu thiếu).
6. Chạy `python -m modules.sentiment.evaluate --gold data/news/gold_labeled.csv`. Mọi mô hình được chấm trên cùng các mẫu mà tất cả mô hình hỗ trợ (tin không phải tiếng Anh bị loại khỏi phép so sánh với FinBERT và được báo số lượng).

Lưu ý: đây là bước bắt buộc phải do người thật làm trên tin thật (chỉ có sau khi chạy Collector); công cụ chỉ giúp gán nhanh, không thiên lệch và tính độ đồng thuận.
