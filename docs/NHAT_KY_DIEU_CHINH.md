# Nhật ký rà soát và điều chỉnh (vòng duyệt theo 5 nhận xét)

## A. Phần III.A: kết quả rà soát và cập nhật
| Hạng mục | Kết luận |
|---|---|
| Hợp đồng dữ liệu giá | Bảng SQLite `agg_prices` là nguồn chính cho III.A/III.B; CSV cùng schema chỉ là bản xuất tùy chọn để trao đổi giữa các máy |
| Khử trùng ở Consumer | Khử trùng SQLite theo `(symbol, timestamp)`; không ghi CSV liên tục nên file đang mở không thể chặn luồng |
| Độ tin cậy ghi Consumer | Bắt đầu từ `earliest` cho group mới; xác nhận offset sau xử lý; commit bản ghi hợp lệ vào SQLite trước khi xác nhận Kafka; đếm và log bản ghi không hợp lệ |
| Trạng thái Flink trên dashboard | Thêm heartbeat riêng cho Flink; Consumer và Flink không còn dùng chung một trạng thái hiển thị |
| Watermark 5 giây, idle-timeout 10 giây, cửa sổ Tumbling 60 giây | Ổn, đã được đối chiếu với Python thuần ở báo cáo III.A |
| Giá mở/đóng theo event time | Flink gom timestamp/giá thành khoá chuỗi cố định độ rộng, sắp xếp bằng `ARRAY_SORT`, rồi lấy giá đầu/cuối. Đã kiểm tra kết quả batch và kế hoạch streaming với Kafka schema cục bộ; chưa chạy lại toàn pipeline Redpanda sau thay đổi. |
| Thu thập Live duy nhất | Producer sinh `run_id`, gắn `data_source=live`; file lock chặn hai Producer chạy đồng thời; dashboard lọc nguồn/lần chạy |
| Cấu trúc thư mục | Bản zip gốc bị dàn phẳng (`data_pipeline/` ở gốc) trong khi code import `modules.data_pipeline`: đã đưa về `modules/data_pipeline/` (không sửa nội dung file) |
| Bảo mật | File `.env` chứa khóa thật không đưa vào zip; thêm `.env.example` |
| Dữ liệu cũ | Các file giá/CSDL của các lần chạy thử trước chuyển vào `data/stock/archive/` |
| Điểm nối với III.B | Độ trễ ghi kết quả trung bình 7,22 giây trong lần đo trước được nêu ở mục 4.5 báo cáo III.B; cần đo lại khi chạy thực nghiệm mới |

### Cập nhật sau khi chuyển nguồn giá chính sang SQLite

Consumer lưu cửa sổ Flink trực tiếp vào `data/stock/pipeline.db`; trang III.A cho phép tải
CSV chuẩn hoá khi cần trao đổi/báo cáo. III.B đọc SQLite trực tiếp khi cùng máy và chỉ dùng
CSV làm phương án tương thích cho triển khai tách máy. Dashboard phân biệt Producer đang
chạy/chờ giao dịch với việc đã nhận dữ liệu giá; khi một lần chạy Live mới chưa có cửa sổ,
không mặc định hiển thị giá cũ của lần chạy trước.

## B. Phần III.B: các điều chỉnh sau nhận xét
| Nhận xét | Điều chỉnh |
|---|---|
| 1. Quá dài | Báo cáo Word rút còn 5 trang (có chừa chỗ cho kết quả); chuyển bảng cấu trúc JSON, bảng các bước tiền xử lý, mã nguồn dashboard sang README |
| 2. Ô [ĐIỀN] chưa có số liệu | Không bịa số. Thêm `python -m modules.sentiment.evaluate --bang-bao-cao` xuất đúng 4 bảng thật theo khuôn Bảng 4.1 đến 4.4; lệnh **từ chối chạy nếu chỉ có tin demo** |
| 3. Ánh xạ tin vào cửa sổ giá, không dùng thông tin tương lai | Mô tả quy tắc ở mục 4.5; thêm tham số `baseline="next"` (mốc cơ sở chỉ dùng giá sau tin) làm kiểm tra độ nhạy; thêm test `test_state_panel_has_no_lookahead` và `test_event_study_baseline_next_...` |
| 4. Kiểm định yếu | Thêm hiệu chỉnh Bonferroni (`p_bonf`), cờ `enough_n` (ngưỡng n >= 30; dưới ngưỡng chỉ mô tả), đổi mọi lời lẽ thành "thực nghiệm minh hoạ"; dashboard cảnh báo tương ứng. Đối chứng âm bằng tin demo ngẫu nhiên cho thấy vẫn có p < 0,05 ở một số cấu hình, đã đưa vào phần hạn chế (không kèm số) |
| 5. Nguồn tin | Thêm `data/news/source_log.jsonl`: mỗi lần gọi nguồn ghi thành công/lỗi, mã HTTP (kể cả 403), số tin; collector ghi `by_provider`; dashboard có mục "Nhật ký nguồn tin"; Bảng 4.1 lấy số từ nhật ký này |
| Phát hiện khi rà soát | Báo cáo bản trước ghi "khoảng 90 từ mỗi chiều" cho từ điển, thực tế là 72 từ tích cực, 93 từ tiêu cực, 18 cụm: đã sửa. `load_prices` nay chịu được dòng cuối đang được Consumer ghi dở |


# Vòng sửa theo checklist P0/P1/P2 (nhận xét mới)

Trạng thái "Mã/Test" chỉ nghĩa là đã có mã và test đơn vị; mục cần chạy trên hạ tầng thật được ghi rõ ở README ("Đã kiểm chứng và chưa kiểm chứng").

## P0
| Hạng mục | Điều chỉnh | Mã/Test |
|---|---|---|
| III.A checkpoint và phục hồi Flink | Checkpoint EXACTLY_ONCE 10 giây, giữ khi hủy job, restart fixed-delay, tự khôi phục checkpoint mới nhất khi chạy lại (`--fresh` để bỏ); sink Kafka `at-least-once` + Consumer khử trùng | `flink_job.py`; test hàm tìm checkpoint; test tích hợp Flink (tùy chọn) |
| III.A giao dịch đến muộn | `late_data_report`: mô phỏng theo thứ tự đến và đối chiếu số giao dịch thô với `trade_count` Flink ở cửa sổ đã đóng; ghi vào báo cáo mục 5 | `evaluate_pipeline.py`; `test_late_data_report_...` |
| III.A đúng 5 mã | Ép `EXPERIMENT_SYMBOL_COUNT=5` ở mọi điểm khởi động, ở trang chủ và trong báo cáo; có cờ nới cho chế độ phát triển | `symbols.py`; `test_official_experiment_...` |
| III.B tắt auto commit | Commit offset thủ công chỉ sau khi lưu SQLite và xác nhận gửi `news.scored`; lỗi tạm thời seek về đầu lô; bài hỏng cô lập vào dead-letter | `sentiment_worker.py`; `test_reliability_iiib.py` |
| III.B delivery callback cho Collector | `DeliveryTracker`: chỉ đánh dấu đã gửi khi được xác nhận, gửi lại tối đa 5 lần rồi dead-letter | `news_collector.py`; test |
| III.B retry và truy vấn chồng lấn | `get_with_retry` (429/5xx/mạng, tôn trọng Retry-After, không retry 401/403); mỗi lượt lấy từ mốc thành công − 600 giây; mốc chỉ tiến khi mọi tin được xác nhận; phân trang Alpaca bị cắt được phát hiện | `news_sources.py`, `news_collector.py`; test |
| III.B FinBERT đúng phạm vi ngôn ngữ | `supported_languages`, `detect_language` (vi/en/other), lọc trong `pipeline.py`, cột `language` trong SQLite, đếm `skipped_language` | test |
| Tích hợp: chạy lại toàn hệ thống | Chưa thể chạy trong môi trường soạn code. Thêm `modules/e2e_report.py` để sinh báo cáo PASS/FAIL từ lần chạy thật và test tích hợp Redpanda | xem README |

## P1
| Hạng mục | Điều chỉnh |
|---|---|
| Thống kê bản ghi lỗi, đến muộn, độ trễ | `invalid_records.jsonl` + báo cáo mục 5–6 trong `evaluate_pipeline` (độ trễ đã có ở mục 2) |
| Chạy lại và chống ghi trùng | `INSERT OR IGNORE`, WAL; test chạy lại Consumer kể cả khi mất cache khử trùng |
| FinBERT và Lexicon cùng tập tin | `model_coverage` trong báo cáo, giải thích phần lệch bằng ngôn ngữ |
| So sánh hai mô hình bằng nhãn tay | `evaluate_gold_common`: cùng tập mẫu mà mọi mô hình hỗ trợ; báo cáo n bị loại |
| Chất lượng và độ bao phủ nguồn tin | `source_quality_report` (độ phủ mã, bài/mã; tỷ lệ headline/chỉ-tag, thiếu tóm tắt, tiếng Anh) |
| Đổi tên lợi suất so sánh | "lợi suất điều chỉnh theo nhóm cổ phiếu so sánh" (`peer_ret`) ở mã, báo cáo, dashboard, README |
| Ghép tin với cửa sổ giá, không dùng tương lai | Mục 3 của `docs/SCHEMA_VA_LUONG_DU_LIEU.md` |
| Dashboard | Trạng thái cập nhật dữ liệu (mới/cũ/nhàn rỗi), checkpoint Flink, thống kê giao hàng của Collector/Worker, nêu tên mã thiếu dữ liệu, cảnh báo số mã |

## P2
Chỉ mục và WAL cho SQLite, tham số `since` khi đọc tin; test tích hợp Redpanda/Flink (tùy chọn); `docs/SCHEMA_VA_LUONG_DU_LIEU.md`; chuẩn hóa log và mã lỗi `E-xxxx` (`modules/logging_utils.py`); `modules/e2e_report.py`; README bổ sung dừng/khởi động lại/xử lý sự cố. Đã xóa hai file rỗng `modules/runtime.py` và `tests/test_runtime.py`.

# Vòng sửa theo nhận xét P0/P1/P2 lần 2 (chuẩn bị nộp/demo)

| Mức | Nhận xét | Điều chỉnh | Trạng thái |
|---|---|---|---|
| P0 | Thiếu JAR Kafka connector; cố định phiên bản | `requirements.txt` ghim `apache-flink==2.3.1`; `scripts/setup_flink.py` tải `flink-sql-connector-kafka 4.0.1-2.0` từ Maven Central, kiểm tra SHA-1, và `--check` kiểm tra JAR, Flink khởi động, nạp connector. Đã sửa câu sai "JAR đã có sẵn" trong README (JAR bị `.gitignore`) | Mã và test đơn vị cho tải/SHA-1; **chưa tải/nạp JAR thật** (không truy cập được Maven Central) |
| P0 | Cài requirements, chạy lại pytest, xác nhận test Worker | `requirements-dev.txt`; 71 test qua, gồm các test worker (commit, không commit khi lỗi, đọc lại không trùng, cô lập tin hỏng, lỗi gửi tức thời) | Đã chạy (xem README) |
| P0 | Chạy thử checkpoint, dừng và khởi động lại | `scripts/verify_flink_checkpoint.py` chạy Flink thật (PyFlink 2.3.1, Java 21): kill đột ngột rồi khôi phục, bộ đếm tiếp tục từ checkpoint. Phát hiện và xác nhận đúng kiểu đối tượng cấu hình (`t_env.get_config()`) | **Đạt** với nguồn datagen; chưa với Kafka |
| P0 | Chạy end-to-end, tạo `e2e_report.md` | Công cụ đã có từ vòng trước | **Chưa có** dữ liệu thật |
| P1 | Xử lý riêng `BufferError`/lỗi gửi tức thời | `produce_with_backpressure`: `BufferError` thì `poll` xả hàng đợi rồi thử lại tối đa 5 lần; lỗi khác tính là gửi thất bại, không commit; dùng cho cả worker và Collector | Test |
| P1 | Hướng dẫn reset consumer group | README mục "Chạy lại toàn bộ tin từ đầu" (`rpk group seek/delete/describe`) | Lệnh `rpk` chưa chạy thử trên Redpanda thật |
| P1 | Tạo `gold_labeled.csv` từ tin thật | Không thể thay nhóm gán nhãn. Thêm `docs/HUONG_DAN_GAN_NHAN.md` và cảnh báo khi bộ nhãn < 100 mẫu hoặc nhãn < 10 mẫu | Nhóm phải làm |
| P1 | Kiểm chứng FinBERT, so sánh hai mô hình cùng tập | Đã có `evaluate_gold_common`; cần chạy FinBERT thật trên `gold_labeled.csv` | Chờ dữ liệu |
| P1 | Đo giao dịch muộn, độ trễ, độ chính xác Flink | Đã có trong `evaluate_pipeline` | Chờ chạy thật |
| P2 | Tên file, ZIP UTF-8 | Tên trang Streamlit giữ tiếng Việt để nhãn sidebar có dấu; ZIP tạo bằng `zipfile` của Python có cờ UTF-8 (đã kiểm tra) | Xong |
| P2 | Giới hạn IEX/Yahoo RSS; làm rõ phân tích sự kiện | `docs/GIOI_HAN_VA_PHAM_VI.md` | Xong |
| P2 | Ảnh minh họa; kết quả thực tế trong README | `docs/hinh/README.md` (danh sách ảnh cần chụp); README có bảng kết quả với trạng thái thật, ghi rõ mục chưa chạy | Ảnh chờ chạy thật |


# Vòng sửa theo nhận xét P0/P1/P2 lần 3

| Mức | Nhận xét | Điều chỉnh | Trạng thái |
|---|---|---|---|
| P0 | Đổi Kafka connector sang `5.1.0-2.3`, tải và kiểm tra lại | `setup_flink.py` ưu tiên `5.1.0-2.3`, chỉ lùi `5.1.0-2.2`/`5.0.0-2.2` khi 404, kiểm tra SHA-1, ghi phiên bản đã cài | Mã và test đã có; **chưa tải/nạp được** vì không truy cập được Maven Central. Chưa xác minh `-2.3` tồn tại |
| P0 | Sửa khóa restore checkpoint theo Flink 2.3 | Dùng `execution.state-recovery.path` (+ `claim-mode=NO_CLAIM`), `execution.checkpointing.dir`, `execution.checkpointing.num-retained`, `state.backend.type`; đối chiếu tên khóa trong `flink-dist-2.3.1.jar` | **Đã chạy lại thật và ĐẠT** (kill rồi khôi phục) |
| P0 | Chạy Flink + Connector + Redpanda thật | Đã chạy phần không cần Kafka: câu SQL thật trên Flink thật so với đáp án Python (`verify_flink_sql.py`) | Phần Kafka/Redpanda **chưa chạy** |
| P0 | Cài đủ dependencies, chạy lại pytest, lưu kết quả | Ghim phiên bản, cài vào venv sạch, 77 test qua; lưu `docs/kiem_thu/moi_truong_soan_code/pytest_ket_qua.txt` | Xong |
| P0 | End-to-end Live, `e2e_report.md` | Thêm `--bundle` gom bằng chứng cùng lần chạy | **Chưa có** dữ liệu thật |
| P1 | Thống nhất `run_id` giữa Producer, Flink, SQLite | **Lỗi thật đã sửa**: trước đây Flink gom theo `run_id`, Producer khởi động lại giữa cửa sổ tạo hai dòng cùng `(symbol, window_end)` và Consumer giữ dòng đến trước, bỏ dòng sau (mất giao dịch). Nay gom theo `(symbol, cửa sổ)`, thêm `run_count`, Python và SQL đồng nhất | Test đơn vị + **kiểm chứng trên Flink thật** |
| P1 | Chỉ dùng giao dịch Redpanda đã xác nhận làm tham chiếu | `raw_trades.csv` chỉ ghi trong delivery callback thành công; `acked` trong trạng thái Producer; xử lý `BufferError` khi gửi | Test mức logic; chưa với Redpanda thật |
| P1 | Thêm `data_source`, `run_id` vào `raw_trades.csv`, lọc theo lần thực nghiệm | Cột mới, tự đổi tên log cũ, `evaluate_pipeline --run-id/--data-source`, báo cáo nguồn gốc dữ liệu và số cửa sổ qua restart | Xong |
| P1 | Kiểm thử retry Collector khi nguồn lỗi kéo dài | Tách `run_cycle`/`CollectorState`; test 10 lượt lỗi liên tiếp: mốc không tiến, giãn khoảng chờ, hồi phục lấy bù tin trong thời gian lỗi; test broker từ chối; 503 kéo dài | Xong |
| P1 | Delivery callback, offset commit với Redpanda thật | Test tích hợp đã có | **Chưa chạy** (không có Redpanda) |
| P1 | `gold_labeled.csv` và đánh giá cùng tập nhãn | Công cụ và hướng dẫn đã có | **Nhóm phải gán nhãn từ tin thật** |
| P2 | Đồng bộ Java 17/21 | README, docstring, thông báo lỗi, test tích hợp, tài liệu gốc | Xong |
| P2 | Cố định thêm phiên bản thư viện | `requirements.txt`/`requirements-dev.txt` ghim theo bản đã chạy test; `requirements-finbert.txt` chưa ghim vì chưa chạy FinBERT (có ghi chú) | Xong một phần |
| P2 | Điều kiện chạy `--fresh` | Dấu vân tay pipeline; từ chối khôi phục khi đổi cửa sổ, watermark, SQL, topic hoặc phiên bản Flink; mục "Khi nào bắt buộc chạy `--fresh`" trong README | Test đơn vị |
| P2 | Chuẩn hóa `archive`, phân biệt demo và thực nghiệm | `data/archive/{demo_replay,demo_tin_tuc,thu_nghiem_cu}/` và `data/README.md` | Xong |
| P2 | Ảnh từ cùng một lần chạy | Gói bằng chứng `e2e_report --bundle` kèm checklist ảnh; ảnh phải chụp từ lần chạy thật | Ảnh **chưa có** |


# Vòng sửa theo nhận xét P0/P1/P2 lần 4

| Mức | Nhận xét | Điều chỉnh | Trạng thái |
|---|---|---|---|
| P0 | Cố định connector 5.1.0-2.3, không tự lùi | Bỏ cơ chế lùi phiên bản; 404/SHA-1 sai thì báo lỗi và dừng; JAR đã có sẵn không bị ghi đè (`--force` mới tải lại); `--check` cảnh báo nếu JAR ghi nhận khác 5.1.0-2.3 | Test; **chưa tải được** (Maven Central không truy cập được) |
| P0 | Giữ phiên bản đã cài từ bản gốc, chỉ cần điền khóa Alpaca | `requirements.txt` trả về đúng các dòng của bản gốc (không ghim), chỉ thêm `apache-flink>=2.3,<2.4`; bộ đã chạy thử chuyển sang `requirements.lock.txt` (tham khảo); README "Bắt đầu nhanh" | Xong |
| P0 | Chạy Flink với Redpanda thật; xác nhận `stock.raw`, `stock.agg.1m` | `scripts/verify_redpanda_flow.py` (đếm message, kiểm tra trường và OHLC) | **Chưa chạy** (không có Docker) |
| P0 | Cài `requirements-dev.txt`, chạy lại pytest, lưu kết quả mới | 85 test qua, lưu `docs/kiem_thu/moi_truong_soan_code/pytest_ket_qua.txt` | Xong |
| P0 | End-to-end Live, `e2e_report.md`, gói bằng chứng | Công cụ có từ vòng trước; thêm tiêu chí P95/tỷ lệ muộn | **Chưa có** dữ liệu thật |
| P0 | Chạy FinBERT thật, xác nhận ghi vào SQLite | `scripts/verify_finbert.py` (+ `--pin`) | **Chưa chạy** (không truy cập được Hugging Face) |
| P1 | Trade sequence/ID phân định trùng `event_ms` | `trade_id` (Alpaca) và `seq` (Producer) đi qua Producer, log thô, DDL, SQL và bản Python; khử trùng khi kết nối lại; kiểm chứng trên Flink thật với hai giao dịch cùng `event_ms` | **Đạt** (SQL + test) |
| P1 | Ghim torch/transformers sau khi xác minh FinBERT | `verify_finbert.py --pin` ghim khi đạt | Chờ chạy thật |
| P1 | `gold_labeled.csv`, so sánh cùng tập | Công cụ/hướng dẫn đã có | Nhóm gán nhãn |
| P1 | Alias công ty khi đổi 5 mã | `aliases.json` (kèm GOOGL, META, AMD, COST, WMT), cảnh báo `E-B301` ở Collector, worker, dashboard, e2e_report | Test |
| P1 | Redpanda thật: delivery callback, phục hồi offset | Test tích hợp đã có | **Chưa chạy** |
| P1 | Đo late data, P95, độ khớp OHLCV khi Live | Đã có trong `evaluate_pipeline`; thêm tiêu chí vào `e2e_report` | Chờ chạy Live |
| P2 | Hướng dẫn cho người chưa chạy | README "Bắt đầu nhanh" + `scripts/preflight.py` | Xong |
| P2 | Ảnh chụp, biểu đồ độ trễ/thông lượng, tối ưu `ARRAY_AGG` | Không làm trong vòng này: ảnh cần lần chạy thật; biểu đồ và tối ưu không bắt buộc ở quy mô 5 mã. Lưu ý `ARRAY_AGG` giữ mọi giao dịch trong cửa sổ trong bộ nhớ trạng thái; với lưu lượng lớn hơn nhiều nên thay bằng tổng hợp tăng dần (UDAF) | Hoãn |


# Vòng sửa theo nhận xét lần 5 (5 việc ưu tiên)

| # | Nhận xét | Điều chỉnh | Trạng thái |
|---|---|---|---|
| 1 | Khử trùng Producer: chỉ xác nhận `trade_id` sau khi Redpanda nhận | **Lỗi thật đã sửa**: trước đây `trade_id` bị ghi nhớ ngay lúc gửi, nên giao dịch gửi lỗi (hoặc `BufferError`) bị coi là đã có và các bản gửi lại bị bỏ, mất giao dịch vĩnh viễn. Nay có ba trạng thái (chưa thấy, đang chờ xác nhận, đã xác nhận); lỗi thì nhả khóa; lỗi tức thời (`KafkaException`...) không còn làm sập callback websocket | Có 5 test mới; chưa với Redpanda thật |
| 2 | Test ghi trạng thái giả; loại khỏi ZIP | **Lỗi thật đã sửa**: `pytest` để lại `data/stock/producer_status.json` và làm đổi `data/news/source_log.jsonl`. `tests/conftest.py` cô lập mọi đường dẫn dưới `data/` sang thư mục tạm và có chốt chặn cuối phiên (đã thử với một test cố tình ghi vào `data/`: báo lỗi). `scripts/package_zip.py` đóng gói và tự kiểm tra, loại `.env`, trạng thái, SQLite, checkpoint, nhật ký, JAR; `source_log.jsonl` cũ chuyển vào `data/archive/thu_nghiem_cu/` | Xong, có test |
| 3 | Kiểm thử Redpanda–Flink thật: topic, checkpoint, phục hồi, offset | `scripts/drill_redpanda_flink.py` tự động hóa kịch bản kill → gửi dữ liệu khi Flink tắt → khôi phục → đối chiếu từng cửa sổ; dữ liệu và đáp án của bài diễn tập đã kiểm chứng trên Flink thật (30/30). Thêm biến `STOCK_DATA_DIR` để cô lập | Script **chưa chạy với Redpanda** (không có Docker) |
| 4 | Live đủ 5 mã, `e2e_report.md` | Công cụ có sẵn; thêm `scripts/crosscheck_alpaca_history.py` đối chiếu độc lập với nến 1 phút và giao dịch lịch sử của Alpaca (theo hướng dẫn Alpaca đính kèm), đo tỷ lệ bắt giao dịch theo `trade_id` | Logic có test; **chưa chạy Live** |
| 5 | FinBERT thật, ghim phiên bản, đánh giá trên tập nhãn | `verify_finbert.py --pin` và hướng dẫn gán nhãn | **Chưa chạy** (không truy cập được Hugging Face; chưa có tập nhãn) |


# Vòng sửa theo nhận xét lần 6

| Mức | Nhận xét | Điều chỉnh | Trạng thái |
|---|---|---|---|
| P1 | Khử trùng `trade_id` in-memory, trần 200.000, không xuyên qua restart | Trần theo SỐ LƯỢNG bỏ; thay bằng khoảng nhớ theo THỜI GIAN SỰ KIỆN (`TRADE_ID_DEDUP_SECONDS`, 900 giây) + trần cứng bộ nhớ. Lý do: giao dịch đến lại muộn hơn cửa sổ + watermark thì Flink đã loại, nên chỉ cần nhớ trong khoảng đó. Khi khởi động lại Producer nạp lại các `(symbol, trade_id)` ĐÃ xác nhận từ `raw_trades.csv`. Báo cáo đếm `trade_id` trùng trong log thô để kiểm chứng thực tế. Không thêm cơ sở dữ liệu/Flink-level dedup vì Alpaca không phát lại lịch sử khi kết nối lại và hai Producer đã bị khóa | Test: xuyên restart, bộ nhớ có biên, báo cáo trùng |
| P1 | `compare()` của drill chưa báo cáo message ngoài tập kỳ vọng | `compare()` kiểm tra MỌI message: cửa sổ ngoài tập kỳ vọng, mã lạ, lệch biên, OHLC bất nhất/thiếu trường, sai `data_source`/`run_id`/`run_count`, JSON hỏng; `summarize_problems()`; bài diễn tập không đạt nếu có bất thường | Test với 8 loại bất thường; chưa chạy với Redpanda thật |
| P1 | Ghim `torch`/`transformers` sau khi chạy FinBERT (?) | Giải thích trong README: chỉ ghim được bản đã chạy thật nên phải làm sau; một lệnh `verify_finbert.py --pin`. Không ghim phỏng đoán vì không có bản đã kiểm chứng | Chờ máy bạn |
| P1 | Tạo tập nhãn tin thật (?) | Không thể thay người gán, nhưng thêm công cụ giảm công: trang **Gán nhãn tin** (không hiện điểm mô hình, lưu từng mục), `gold_labeling merge` (đồng thuận, Cohen's kappa, danh sách bất đồng, tạo `gold_labeled.csv`) | Test; cần người gán trên tin thật |
| P2 | Tối ưu báo cáo dashboard, biểu đồ độ trễ và độ chính xác | Trang III.A: biểu đồ độ trễ (sàn → SQLite, Producer → SQLite) và thông lượng theo thời gian; nút tính theo yêu cầu: khớp mọi trường, P95, tỷ lệ muộn, biểu đồ độ khớp từng trường. Sửa lỗi trang không chạy khi thư mục dữ liệu nằm ngoài thư mục dự án | Test + chạy qua `streamlit.testing` với dữ liệu giả lập |
| P2 | Làm đẹp giao diện, chuẩn hóa ảnh minh họa | Không làm: mang tính thẩm mỹ, và ảnh phải chụp từ lần chạy thật (checklist ở `docs/hinh/README.md` và gói bằng chứng) | Hoãn |


# Vòng sửa theo nhận xét lần 7 (5 việc ưu tiên)

| # | Nhận xét | Điều chỉnh | Trạng thái |
|---|---|---|---|
| 1 | Sửa quy tắc gán nhãn: cảm xúc văn bản khác tác động lên giá | **Lỗi thật trong hướng dẫn cũ**: yêu cầu gán nhãn "theo tác động lên giá, không theo giọng văn", trong khi FinBERT/từ điển ước lượng cảm xúc văn bản, nên phép đo độ chính xác sai khái niệm và dễ luẩn quẩn với kiểm định tin–giá. Quy tắc mới (`gold_labeling.RULES_MD`, hiển thị trên trang gán nhãn và trong hướng dẫn): nhãn = cảm xúc của chính văn bản đối với công ty được nêu tên, không nhìn giá; thêm nhãn **skip** (không liên quan/chỉ thuật lại biến động giá/thiếu thông tin) bị loại khỏi tập vàng và khỏi kappa; `gold_labeled.meta.json` ghi số mẫu, phân bố, kappa, số mục skip; báo cáo đánh giá nói rõ tin–giá khác độ chính xác mô hình | Test |
| 2 | Chạy Redpanda–Flink thật | `scripts/drill_redpanda_flink.py` đã có; thêm `run_and_log.py` để lưu kết quả thật | **Chưa chạy** (không có Docker) |
| 3 | Live đủ 5 mã, E2E và đối chiếu | Công cụ đã có; gói bằng chứng nay gom cả log kiểm chứng của cùng lần chạy | **Chưa chạy Live** |
| 4 | FinBERT thật, ghim, đánh giá nhãn tay | `verify_finbert.py --pin`, công cụ gán nhãn đã sửa quy tắc | **Chưa chạy**; cần người gán nhãn |
| 5 | Hoàn thiện dependency và bằng chứng bàn giao | `freeze_lock.py` (khóa phiên bản từ môi trường đã chạy), `preflight` thêm `pip check`, `run_and_log.py` + `handover_check.py` (bảng ĐẠT/THIẾU/KHÔNG ĐẠT, chỉ nhận log thật mã thoát 0); kết quả ở môi trường soạn code tách riêng khỏi bằng chứng của nhóm | Test; bản bàn giao hiển thị 0/11 một cách trung thực |


# Vòng sửa theo nhận xét lần 8 (mục 4.4, 4.5, 4.6)

| Mục | Điều chỉnh | Trạng thái |
|---|---|---|
| 4.4 Loại ID cũ theo `event_ms` | **Lỗi thật đã sửa**: `OrderedDict` loại theo thứ tự chèn nên giao dịch đến muộn (chèn sau, `event_ms` cũ) bị giữ quá khoảng nhớ, và khi chạm trần ID mới có thể bị loại trước ID cũ. Thay bằng `RecentTradeIds` (`trade_dedup.py`): bảng tra cứu + min-heap theo `event_ms`, xóa lười mục lỗi thời; hết hạn và chạm trần đều loại ID cũ nhất theo `event_ms` | Test: giao dịch đến muộn, trần cứng, 3.000 thao tác ngẫu nhiên có 30% đến muộn |
| 4.5 Độ bền raw log | Chọn phương án SQLite: bảng `producer_trade_acks(symbol, trade_id, event_ms, acked_at)` khóa chính `(symbol, trade_id)` (`AckStore`), ghi theo lô nguyên tử, WAL; Producer nạp lại từ bảng này khi khởi động; khử trùng không còn dựa vào CSV. Ghi rõ giới hạn: mất tối đa lô chưa flush khi kill, vài giây khi mất điện; CSV chỉ là log tham chiếu (flush ~1 giây, dòng cuối có thể bị cắt). Bộ đọc log thô bỏ dòng cụt | Test: khóa chính, lô, kill không `close()`, nạp lại, prune, dòng cụt |
| 4.6 Lockfile tái lập | `freeze_lock.py` viết lại: khóa bao đóng phụ thuộc đầy đủ (kể cả gián tiếp, tôn trọng marker/extra) vào `requirements.lock.txt` (`closure=full`) và `environment_lock.json` (Python, hệ điều hành, Java, PyFlink, JAR + SHA-256, tag Docker, FinBERT model/revision/torch/transformers); `--check` phát hiện lệch. Tài liệu không còn nói "tái lập hoàn toàn": lock chỉ khóa phụ thuộc Python, phần còn lại là ghi nhận. `handover_check` chỉ nhận lock `closure=full` có đủ bản ghi runtime. `requirements.lock.txt` cũ (chỉ gói trực tiếp, do mình soạn) đã gỡ khỏi bản giao | Test; chưa có lockfile của nhóm vì chưa có môi trường đã chạy |


# Vòng sửa theo nhận xét lần 9 (6 việc ưu tiên cuối)

| # | Việc | Điều chỉnh | Trạng thái |
|---|---|---|---|
| 1–3 | Chạy Redpanda–Flink thật; Live đủ 5 mã + đối chiếu Alpaca; FinBERT thật + tập nhãn vàng | Công cụ đã đủ (`drill_redpanda_flink.py`, `e2e_report --bundle`, `crosscheck_alpaca_history.py`, `verify_finbert.py --pin`, trang gán nhãn, `run_and_log.py`); không thêm gì mới vì cần máy, Docker, giờ giao dịch Mỹ và người gán nhãn của nhóm | **Chưa chạy**, nhóm phải chạy |
| 4 | Xử lý lỗi `AckStore` | **Khoảng trống thật đã vá**: trước đây lỗi SQLite (đĩa đầy, file hỏng, khóa) có thể nổi ra ở delivery callback và làm sập luồng. Nay: mở bền bỉ (file hỏng → cách ly và tạo mới; lỗi khác → `disabled`), ghi lỗi thì giữ bộ đệm + thử lại tăng dần + trần bộ đệm, mọi phương thức không ném lỗi, lớp bảo vệ thứ hai ở `Sink`, lỗi ghi `raw_trades.csv` chỉ được đếm; trạng thái ở `producer_status.json` (`ack_store`, `raw_log_errors`), cảnh báo trên trang III.A, tiêu chí trong `e2e_report`, mã `E-A103` | Test 6 kịch bản (đĩa đầy rồi hồi phục, trần bộ đệm, file hỏng, thư mục không dùng được, callback ném lỗi, đĩa đầy raw log) |
| 5 | Giới hạn kiểm định thống kê | **Vấn đề thật đã sửa**: `enough_n` và p-value trước đây tính trên số TIN, trong khi tin cùng mã cùng cửa sổ dùng chung một kết quả (giả lặp mẫu). Nay có số CỤM độc lập và số PHIÊN; `enough_n` đòi ≥ 30 cụm và ≥ 5 phiên; p hoán vị/nhị thức theo cụm; Bonferroni áp dụng cho p theo cụm; báo cáo và dashboard in danh sách giới hạn kèm số liệu thật của lần chạy (`inference_limits`) | Test: cụm, ngưỡng cụm/phiên, p theo cụm ≥ p theo tin khi tin trùng lặp |
| 6 | Hoàn thiện lockfile và bằng chứng bàn giao | Gói bằng chứng chứa lockfile và SHA-256 của chúng trong `MANIFEST.json`; `handover_check` thêm: môi trường hiện tại khớp lockfile (`freeze_lock --check`), lockfile hiện hành trùng lockfile trong gói bằng chứng, kho xác nhận Producer không lỗi trong lần chạy Live. README thêm mục "Phạm vi cố ý không làm" (Kafka riêng, Spark, mô hình AI khác, thêm cổ phiếu, thêm biểu đồ, tối ưu Flink) | Test; bản nộp vẫn hiển thị 0 mục đạt vì nhóm chưa chạy |
