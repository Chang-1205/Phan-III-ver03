# Chủ đề III: giá cổ phiếu gần thời gian thực + cảm xúc tin tức tài chính

Redpanda · Apache Flink (PyFlink) · Streamlit · FinBERT. Số mã tùy chọn (1 đến 30), lưu trên Streamlit. Các đoạn bên dưới nhắc đến “5 mã” là mô tả của bản cũ.
Giao diện và hướng dẫn sử dụng bằng tiếng Việt; tên công nghệ, thuật ngữ chuẩn và khóa cấu hình được giữ nguyên khi cần.

```
 III.A  Alpaca ─► Bộ thu thập giá (Producer) ─► Redpanda stock.raw ─► Flink (TUMBLE WINDOW_SECONDS) ─► Redpanda stock.agg.1m ─► Bộ lưu dữ liệu (Consumer) ─┐
                                                                                                             ▼
                                                              data/stock/pipeline.db (SQLite: dữ liệu giá III.A)
                                                              processed_prices.csv (CSV xuất tuỳ chọn)
                                                                                                             ▼
 III.B  Nguồn tin ─► Bộ thu thập tin ─► Redpanda news.raw ─► Bộ phân tích (FinBERT/từ điển) ─► data/news/news_sentiment.db|csv
                                                                                                             ▼
                                                              Trang tổng quan (pages/4_Cảm_xúc_tin_tức.py): giá + cảm xúc + đối chiếu
```

## Cách chạy (bản 4 trang)

1. Mở Docker Desktop. Lần đầu: `python -m pip install -r requirements.txt`.
2. `python -m streamlit run app.py` (tự tạo `.env` nếu chưa có).
3. Điền `ALPACA_API_KEY`, `ALPACA_API_SECRET` vào `.env`, lưu file.
4. Trên trang **Tổng quan hệ thống**: nhập mã (1 đến 30 mã bất kỳ), bấm **Lưu cài đặt**, rồi **Khởi động hệ thống**.

Không cần mở terminal cho từng dịch vụ (phần hướng dẫn chạy tay bên dưới chỉ dùng khi gỡ lỗi).
Giao diện chỉ dùng FinBERT; Lexicon giữ trong code để kiểm thử. Gán nhãn: `streamlit run tools/gan_nhan_tin.py`.

## Hai phần hiển thị trong cùng một hệ thống

| | III.A — Dữ liệu giá | III.B — Tin tức và cảm xúc |
|---|---|---|
| Mã nguồn | `modules/data_pipeline/`, `pages/3_Luồng_dữ_liệu_giá.py` | `modules/sentiment/`, `pages/4_Cảm_xúc_tin_tức.py` |
| Chủ đề Redpanda | `stock.raw`, `stock.agg.1m` | `news.raw`, `news.scored` |
| Dữ liệu đầu ra | `data/stock/pipeline.db` (SQLite; CSV xuất khi cần) | `data/news/` |
| Kiểm thử | `tests/test_windowing.py` | `tests/test_sentiment_iiib.py` |
| Màn hình | `3_Luồng_dữ_liệu_giá`: trạng thái Producer/Flink/Consumer, giá và khối lượng | `4_Cảm_xúc_tin_tức`: thống kê cảm xúc, bảng tin và đối chiếu giá-tin |

Một cá nhân chạy cả hai phần trên cùng máy. III.B đọc trực tiếp SQLite của III.A; CSV chỉ để tải xuống khi cần. Danh sách mã lấy từ cùng một biến cấu hình `SYMBOLS`. Producer gắn `data_source=live` và `run_id`; Consumer lưu dữ liệu vào SQLite. Chỉ chạy một Producer tại một thời điểm.

## Bắt đầu nhanh cho người chưa từng chạy dự án

Máy đã chạy được bản phát triển ban đầu (đã cài thư viện, Java, Docker và JAR connector) thì **chỉ cần điền khóa Alpaca vào `.env`** rồi chạy theo mục "Chạy toàn bộ hệ thống". Các bước dưới đây dành cho máy mới.

1. **Cài sẵn**: Docker Desktop, Java 17 hoặc 21 (`java -version`), Python 3.9–3.12.
2. **Tạo môi trường** (PowerShell tại thư mục dự án):

```powershell
py -3.12 -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
if (-not (Test-Path .env)) { Copy-Item .env.example .env }
```

3. **Điền khóa Alpaca** trong `.env`: `ALPACA_API_KEY=...` và `ALPACA_API_SECRET=...` (tài khoản Alpaca miễn phí, mục API Keys). Không cần sửa gì khác.
4. **JAR Kafka connector** (chỉ khi `jars/` chưa có JAR; JAR đã có thì script giữ nguyên, không ghi đè):

```powershell
.\.venv\Scripts\python.exe scripts\setup_flink.py          # tải flink-sql-connector-kafka 5.1.0-2.3 (cố định), kiểm tra SHA-1
.\.venv\Scripts\python.exe scripts\setup_flink.py --check  # xác nhận Flink khởi động và nạp được connector
```

5. **Kiểm tra toàn bộ môi trường** (liệt kê ĐẠT/CẢNH BÁO/LỖI kèm cách sửa): `.\.venv\Scripts\python.exe scripts\preflight.py`
6. Chạy theo mục "Chạy toàn bộ hệ thống trên Windows", rồi xác nhận dữ liệu đã chảy: `python scripts\verify_redpanda_flow.py --wait 300`.

**Phiên bản:** `requirements.txt` giữ nguyên các dòng của bản ban đầu (không ép cài lại gói bạn đã có), chỉ giới hạn `apache-flink>=2.3,<2.4` vì connector 5.1.0-2.3 chỉ khớp Flink 2.3.x. Lockfile đầy đủ do `scripts/freeze_lock.py` sinh sau khi hệ thống chạy thành công trên máy bạn (xem mục "Bằng chứng bàn giao"). **Connector được cố định ở 5.1.0-2.3 và không bao giờ tự lùi phiên bản**: nếu Maven Central không có artifact đó hoặc SHA-1 sai, script báo lỗi và dừng. Mình chưa xác minh được artifact này có trên Maven Central (không truy cập được từ môi trường soạn code); nếu tải lỗi 404, đừng đổi phiên bản vội mà kiểm tra trên https://central.sonatype.com/artifact/org.apache.flink/flink-sql-connector-kafka rồi quyết định.

Kiểm chứng riêng lẻ không cần Redpanda: `python scripts\verify_flink_checkpoint.py` (checkpoint/khôi phục), `python scripts\verify_flink_sql.py` (câu SQL gom cửa sổ so với đáp án Python).

Để chạy so sánh cả FinBERT và Lexicon, cài thêm `.\.venv\Scripts\python.exe -m pip install -r requirements-finbert.txt` rồi chạy `python scripts\verify_finbert.py --pin` (nạp FinBERT thật, ghi thử vào SQLite, ghim phiên bản torch/transformers khi đạt).

Nhập `ALPACA_API_KEY` và `ALPACA_API_SECRET` trong `.env`; Streamlit không yêu cầu nhập khóa. Khi Streamlit chạy, mở **Mã cổ phiếu đang theo dõi** trên trang chủ để thêm/bớt/đổi mã trực tiếp. Thực nghiệm chính thức dùng **đúng 5 mã**: Producer, Flink, Consumer, Collector và Worker từ chối khởi động (mã lỗi `E-S001`) nếu `SYMBOLS` không đủ 5 mã, và trang chủ không cho lưu danh sách khác 5 mã. Có thể đổi sang 5 mã khác; chỉ khi chạy thử nghiệm phát triển mới đặt `ALLOW_ANY_SYMBOL_COUNT=1`. Nhập mã phân cách bằng dấu phẩy, ví dụ:

```dotenv
SYMBOLS=AAPL,MSFT,NVDA,TSLA,AMZN
# Ví dụ 5 mã khác: GOOGL,META,AMD,COST,WMT
```

Mặc định là 5 mã lớn, phổ biến và có thanh khoản cao. Tên công ty dùng để đo mức liên quan của tin (alias) có sẵn cho 5 mã mặc định và cho 5 mã ví dụ `GOOGL,META,AMD,COST,WMT` trong `aliases.json` ở thư mục gốc. Nếu đổi sang mã khác, thêm mục tương ứng vào `aliases.json` (chữ thường); mã thiếu alias bị cảnh báo (`E-B301`, trang III.B, `preflight`, `e2e_report`) và mọi tin của mã đó chỉ đạt mức `tag`. Khi lưu lựa chọn, hệ thống cập nhật `.env`: Producer thêm/bỏ đăng ký WebSocket trong lúc chạy, Consumer và sentiment workers nạp cấu hình mới, Collector dùng danh sách đó ở lần lấy tin tiếp theo (mặc định tối đa 60 giây). Không cần khởi động lại pipeline. Có thể xác nhận trạng thái đồng bộ ở trang III.A/III.B.

`WINDOW_SECONDS` điều khiển cùng một cửa sổ Flink và phân tích III.B; mặc định là `60` giây, watermark mặc định `5` giây. Giữ `WINDOW_SECONDS=60` khi cần kết quả đúng cấu hình tumbling 1 phút trong báo cáo; đổi giá trị này chỉ khi muốn thử độ trễ khác. Trang chủ hiển thị giá trị đang chạy.

Chương trình đang dùng dữ liệu **cổ phiếu Mỹ** từ Alpaca với feed IEX. Đổi sang mã cổ phiếu khác không đổi lịch giao dịch của sàn Mỹ; ngoài phiên, không thể có giao dịch cổ phiếu mới. IEX cũng chỉ là một phần thị trường nên độ dày dữ liệu có thể thấp hơn feed SIP. Nếu cần dữ liệu 24/7 phải chuyển sang tài sản crypto và sửa đề tài/pipeline tương ứng, không thể coi crypto là cổ phiếu.

Luồng chính chỉ ghi dữ liệu giá Live từ Alpaca; không phát dữ liệu Replay hay giá mẫu. Mỗi trang III.A/III.B trình bày kết quả của module tương ứng, còn trang chủ cho biết tổng quan.

Phần **Cài đặt hiển thị** trên trang III.B có nút **Lưu toàn bộ cài đặt**; lựa chọn được lưu riêng tại `data/news/dashboard_settings.json` (không chứa khóa API). Mô hình và mã ở đây chỉ lọc nội dung hiển thị; chu kỳ làm mới và chu kỳ bán rã điều khiển cách trang trình bày dữ liệu. Không có bộ lọc mức liên quan tối thiểu. Bảng tin vẫn giữ nhãn `headline`, `summary` hoặc `tag` để mô tả căn cứ gán mã cho từng bài; nhãn này không đánh giá độ uy tín của nguồn. Nguồn và đường dẫn được hiển thị riêng để người đọc kiểm tra.

## Chạy toàn bộ hệ thống trên Windows

Mỗi dịch vụ chạy trong một terminal riêng để log không bị trộn và có thể dừng riêng. Mở các terminal trong VS Code từ thư mục dự án.

### Terminal 1 — Redpanda và tạo topic

```powershell
docker compose up -d
docker compose ps
```

Chờ `redpanda-0` báo `healthy`, rồi tạo topic:

```powershell
.\.venv\Scripts\python.exe -m modules.data_pipeline.create_topics
.\.venv\Scripts\python.exe -m modules.sentiment.create_topics
```

### Các terminal dịch vụ — chạy theo thứ tự

Mỗi lệnh sau chạy lâu dài, nhập vào **một terminal riêng**:

| Thứ tự | Terminal | Lệnh |
|---|---|---|
| 1 | Flink — III.A | `.\.venv\Scripts\python.exe -m modules.data_pipeline.flink_job` (chạy lại sau sự cố: tự khôi phục checkpoint; thêm `--fresh` để bỏ checkpoint cũ) |
| 2 | Price consumer — III.A | `.\.venv\Scripts\python.exe -m modules.data_pipeline.consumer` |
| 3 | Lexicon worker — III.B | `.\.venv\Scripts\python.exe -m modules.sentiment.sentiment_worker --model lexicon --from-beginning` |
| 4 | FinBERT worker — III.B | `.\.venv\Scripts\python.exe -m modules.sentiment.sentiment_worker --model finbert --from-beginning` |
| 5 | Streamlit | `.\.venv\Scripts\python.exe -m streamlit run app.py` |
| 6 | News Collector — III.B | `.\.venv\Scripts\python.exe -m modules.sentiment.news_collector --lookback-hours 24` |
| 7 | Alpaca Live Producer — III.A | `.\.venv\Scripts\python.exe -m modules.data_pipeline.producer` |

Khởi động hai worker trước Collector để cả hai nhận cùng tin từ `news.raw`; mỗi worker có consumer group và kết quả riêng. Điền khóa Alpaca vào `.env` trước khi chạy Producer và Collector. Mở `http://localhost:8501`, xem riêng trang III.A và III.B. Hai trang tự làm mới; giá được tổng hợp theo `WINDOW_SECONDS` (mặc định 60 giây).

Ngoài giờ giao dịch Mỹ, Producer vẫn có thể chạy nhưng giá mới không xuất hiện cho đến khi Alpaca phát trade. Không có cách chọn mã khác để tránh lịch này. Để dừng, nhấn `Ctrl+C` trong từng terminal dịch vụ, sau đó chạy `docker compose down` trong Terminal 1 (không thêm `-v` để giữ dữ liệu Redpanda).

## Lấy khóa Alpaca và các kiểm chứng dùng dữ liệu Alpaca

1. Tạo tài khoản Alpaca miễn phí, vào Dashboard → **API Keys → Generate**, lưu ngay cả key lẫn secret (secret chỉ hiện một lần). Khóa của tài khoản paper dùng được cho dữ liệu thị trường (WebSocket và REST lịch sử); không cần nạp tiền.
2. Điền `ALPACA_API_KEY`, `ALPACA_API_SECRET` vào `.env`. Gói miễn phí: feed IEX, WebSocket tối đa 30 mã, 200 lời gọi API/phút (dự án dùng 5 mã).
3. Đối chiếu **độc lập** sau phiên Live bằng dữ liệu lịch sử của Alpaca (`StockBarsRequest` nến 1 phút và `StockTradesRequest` theo `id`):

```powershell
python scripts\crosscheck_alpaca_history.py --since 2026-12-19T14:35:00Z --until 2026-12-19T15:35:00Z
python scripts\crosscheck_alpaca_history.py --since ... --until ... --trades --symbol AAPL   # tỷ lệ bắt giao dịch theo trade_id
```

Script so open/high/low/close/volume/trade_count của từng cửa sổ pipeline với nến Alpaca (đã căn nhãn: pipeline gắn nhãn cuối cửa sổ, Alpaca gắn nhãn đầu nến) và báo tỷ lệ khớp từng trường. Lệch nhỏ ở volume/trade_count là bình thường vì nến Alpaca có thể loại một số điều kiện giao dịch; chưa chạy được ở môi trường soạn code (không có mạng tới Alpaca).

## Diễn tập Redpanda + Flink thật (không cần Alpaca, không cần giờ giao dịch)

```powershell
docker compose up -d
python scripts\setup_flink.py --check
python scripts\drill_redpanda_flink.py
```

Kịch bản: chạy Flink, gửi pha 1 cho 5 mã, chờ checkpoint, **kill cả cây tiến trình Flink**, gửi pha 2 khi Flink đang tắt, chạy lại Flink (phải khôi phục từ checkpoint và đọc tiếp từ offset đã lưu), rồi đối chiếu từng cửa sổ trên topic `agg` với đáp án Python. Ngoài các cửa sổ kỳ vọng, script báo cáo MỌI message bất thường trên topic (cửa sổ ngoài tập kỳ vọng, mã lạ, cửa sổ lệch biên, OHLC bất nhất, sai `data_source`/`run_id`/`run_count`, JSON hỏng) và coi đó là không đạt. Dùng topic và thư mục tạm riêng nên không đụng dữ liệu thật. Đáp án của bộ dữ liệu diễn tập đã được kiểm chứng trên Flink thật (30/30 cửa sổ, `scripts/verify_flink_sql.py`); bản thân bài diễn tập với Redpanda **chưa chạy được** ở môi trường soạn code.

## Gán nhãn tin thật và ghim phiên bản FinBERT (việc của người, không tự động hóa được)

- **Tập nhãn tay**: chỉ có thể làm sau khi Collector đã thu tin thật. **Quy tắc: nhãn đo cảm xúc của CHÍNH VĂN BẢN đối với công ty được nêu tên, không phải tác động lên giá.** Đây là thứ FinBERT và từ điển ước lượng (đúng quy ước Financial PhraseBank); gán nhãn theo giá, hoặc sau khi nhìn giá, làm phép đo độ chính xác và kiểm định tin–giá thành vòng luẩn quẩn. Tin chỉ được gắn mã, tin chỉ thuật lại biến động giá hoặc thiếu thông tin chọn **skip** (bị loại khỏi tập vàng). Trang **Gán nhãn tin** hiển thị quy tắc này, cho hai người gán độc lập (không hiện điểm mô hình), rồi `python -m modules.sentiment.gold_labeling merge ...` tính đồng thuận, Cohen's kappa, ghi `gold_labeled.csv` và `gold_labeled.meta.json`. Quy trình đầy đủ: `docs/HUONG_DAN_GAN_NHAN.md`.
- **Ghim `torch`/`transformers`**: chỉ ghim được phiên bản đã THỰC SỰ chạy được FinBERT trên máy bạn, nên làm sau cùng bằng một lệnh: `python scripts/verify_finbert.py --pin` (nạp FinBERT thật, ghi thử vào SQLite, rồi ghi đúng phiên bản đang chạy vào `requirements-finbert.txt`). Khi chưa ghim, hệ thống vẫn chạy (FinBERT là tuỳ chọn, mặc định dùng từ điển).

## Phạm vi cố ý KHÔNG làm

Quy mô là 5 mã và cửa sổ 60 giây nên các việc sau không mang lại giá trị tương xứng và đã được loại khỏi phạm vi: dựng thêm Kafka riêng (Redpanda đã tương thích Kafka), thêm Spark, thêm mô hình AI khác ngoài FinBERT và từ điển, tăng số cổ phiếu, thêm biểu đồ chỉ để dashboard phức tạp hơn, tối ưu quá mức Flink (ví dụ thay `ARRAY_AGG` bằng hàm tổng hợp tăng dần). Nếu mở rộng quy mô mới cần xem lại các mục này.

## Bằng chứng bàn giao (chỉ nhận kết quả chạy thật)

**Về lockfile:** `scripts/freeze_lock.py` khóa **toàn bộ phụ thuộc Python** (cả gián tiếp) của môi trường đã chạy vào `requirements.lock.txt`, và ghi `environment_lock.json` gồm Python, Java, hệ điều hành, PyFlink, JAR connector (phiên bản + SHA-256), tag Docker image, FinBERT (model, revision, torch, transformers). Đây là *khóa phụ thuộc Python đầy đủ cộng ghi nhận runtime*, **không phải tái lập hoàn toàn môi trường** (Python, Java, hệ điều hành, Docker image theo tag và trọng số mô hình chỉ được ghi lại). `requirements.txt` vẫn là file cài thường ngày. Bản này **không kèm** lockfile của nhóm (chưa có môi trường đã chạy); lockfile minh họa của môi trường soạn code nằm ở `docs/kiem_thu/moi_truong_soan_code/`.

Chạy từng bước qua `run_and_log.py` để lưu kết quả thật (thời điểm, môi trường, lệnh, đầu ra, mã thoát) vào `docs/kiem_thu/`:

```powershell
python scripts\run_and_log.py setup_flink_check -- python scripts\setup_flink.py --check
python scripts\run_and_log.py flink_checkpoint  -- python scripts\verify_flink_checkpoint.py
python scripts\run_and_log.py flink_sql         -- python scripts\verify_flink_sql.py
python scripts\run_and_log.py drill_redpanda    -- python scripts\drill_redpanda_flink.py
python scripts\run_and_log.py verify_redpanda   -- python scripts\verify_redpanda_flow.py --wait 300
python scripts\run_and_log.py verify_finbert    -- python scripts\verify_finbert.py --pin
python scripts\run_and_log.py pytest            -- python -m pytest -v -rs
# sau phiên Live: python -m modules.e2e_report --since <mốc UTC> --bundle, chụp ảnh theo checklist, gán nhãn và gộp (gold_labeling merge)
python scripts\freeze_lock.py            # lockfile đầy đủ + environment_lock.json từ môi trường ĐÃ chạy thành công
python scripts\handover_check.py         # bảng ĐẠT/THIẾU/KHÔNG ĐẠT -> docs/kiem_thu/BAN_GIAO_KIEM_TRA.md
python scripts\package_zip.py            # ZIP sạch
```

`handover_check.py` chỉ tính đạt khi log có mã thoát 0, `requirements-finbert.txt` đã ghim `torch`/`transformers`, `gold_labeled.csv` có ≥ 100 mẫu (mỗi nhãn ≥ 10) và kappa, gói bằng chứng Live có `e2e_report` đạt mọi tiêu chí, `MANIFEST.json` và đủ 7 ảnh chụp, và lockfile đầy đủ (`closure=full`) cùng `environment_lock.json` đủ Python, Java, PyFlink, JAR (SHA-256) và FinBERT (revision, torch, transformers). Bản này nộp kèm `docs/kiem_thu/BAN_GIAO_KIEM_TRA.md` đang hiển thị **0/12** vì các bước trên chưa chạy ở máy nhóm. Kết quả ở môi trường soạn code nằm riêng ở `docs/kiem_thu/moi_truong_soan_code/` và không được tính.

## Khi nào bắt buộc chạy `flink_job --fresh`

Checkpoint chỉ khôi phục được cho đúng pipeline đã tạo ra nó. Job lưu dấu vân tay (`pipeline_fingerprint.json` trong thư mục checkpoint) gồm: `WINDOW_SECONDS`, `WATERMARK_SECONDS`, tên hai topic, phiên bản `apache-flink` và mã băm của toàn bộ câu SQL/DDL. Nếu **bất kỳ mục nào đổi** (đổi cửa sổ hoặc watermark trong `.env`, sửa SQL/cấu trúc bảng/cột, nâng `apache-flink`, đổi topic), job từ chối khởi động (mã `E-A302`, thoát với mã 3) và in danh sách khác biệt; chạy lại với `--fresh`. `--fresh` xóa checkpoint nên **mất trạng thái các cửa sổ đang mở**; làm vào lúc không có giao dịch hoặc chấp nhận cửa sổ cuối bị thiếu. Đổi danh sách `SYMBOLS` (cùng 5 mã) không cần `--fresh` vì SQL không phụ thuộc mã.

## Quản lý `run_id` và Producer khởi động lại

- Mỗi lần Producer chạy sinh một `run_id` riêng, gắn vào từng giao dịch cùng `data_source`.
- Flink gom theo `(symbol, cửa sổ)` **không** theo `run_id`: nếu Producer khởi động lại giữa một cửa sổ, giao dịch của hai lần chạy vẫn nằm trong MỘT dòng (đúng khóa chính `(symbol, timestamp)` của SQLite, không mất giao dịch). Dòng đó mang `run_id` của giao dịch cuối cửa sổ và `run_count = 2` để biết cửa sổ đã trải qua khởi động lại.
- Mỗi giao dịch có `trade_id` (mã giao dịch của sàn, tăng dần theo từng mã) và `seq` (số thứ tự của Producer trong lần chạy). Hai giao dịch cùng `event_ms` được sắp theo `(event_ms, trade_id, seq, ingest_ms)` để xác định giá mở/đóng cửa, không dựa vào thời điểm nhận. Alpaca gửi lại giao dịch sau khi kết nối lại thì Producer bỏ bản trùng `(symbol, trade_id)` (đếm ở `duplicates_skipped`).
- **Khử trùng chỉ sau khi Redpanda xác nhận:** `trade_id` chỉ được ghi nhớ khi delivery callback báo thành công; gửi thất bại (callback lỗi, `BufferError`, lỗi tức thời) thì nhả khóa để bản gửi lại vẫn được nhận, bản đến lại trong lúc còn chờ xác nhận hoặc đã xác nhận thì bị bỏ.
- **Xử lý lỗi kho xác nhận:** `AckStore` không bao giờ làm sập Producer. File hỏng ("not a database"/"malformed") được đổi tên `producer_acks.db.corrupt-<thời điểm>` rồi tạo kho mới; lỗi quyền/thư mục chỉ đọc thì kho chuyển sang `disabled` (khử trùng trong bộ nhớ vẫn chạy, khử trùng xuyên khởi động lại tắt); ghi lô lỗi (đĩa đầy, khóa) thì giữ lô trong bộ đệm, thử lại với thời gian chờ tăng dần (tối đa 30 giây), bộ đệm có trần 50.000 bản ghi (bỏ cũ trước, có đếm). Lỗi ghi `raw_trades.csv` (đĩa đầy) cũng chỉ được đếm. Trạng thái nằm ở khoá `ack_store` và `raw_log_errors` của `producer_status.json`, hiện cảnh báo trên trang III.A, là một tiêu chí của `e2e_report`, và log mang mã `E-A103`.
- **Phạm vi khử trùng và khởi động lại:** bộ nhớ khử trùng theo **thời gian sự kiện** (`TRADE_ID_DEDUP_SECONDS`, mặc định 900 giây) chứ không theo số lượng, cài bằng bảng tra cứu + **hàng đợi ưu tiên theo `event_ms`** (không theo thứ tự chèn): giao dịch đến muộn vẫn hết hạn đúng lúc, và khi chạm trần `TRADE_ID_DEDUP_MAX` thì ID cũ nhất theo `event_ms` bị loại trước. Mỗi giao dịch được Redpanda xác nhận còn được ghi vào bảng SQLite `producer_trade_acks(symbol, trade_id, event_ms, acked_at)` (khóa chính `(symbol, trade_id)`, file `data/stock/producer_acks.db`); khi Producer khởi động lại nó nạp lại các ID trong khoảng nhớ từ bảng này. Mức bền vững: ghi theo lô (100 bản ghi hoặc 1 giây) trong một giao dịch SQLite nguyên tử, WAL; tiến trình bị kill không làm hỏng CSDL nhưng mất tối đa lô chưa flush; mất điện đột ngột có thể mất vài giây xác nhận gần nhất (hậu quả chỉ xảy ra nếu Alpaca gửi lại đúng các giao dịch đó, điều Alpaca không làm). `raw_trades.csv` KHÔNG phải kho nguyên tử: chỉ là log tham chiếu để đánh giá, flush mỗi ~1 giây, dòng cuối có thể bị cắt khi kill (bộ đọc báo cáo tự bỏ dòng hỏng); khử trùng không còn dựa vào CSV. Giao dịch đến lại muộn hơn cửa sổ + watermark thì Flink vốn đã loại vì quá muộn, nên không cần nhớ lâu hơn. Không có `trade_id` (bằng 0) thì không khử trùng được. Kiểm tra thực tế: báo cáo `evaluate_pipeline`/`e2e_report` đếm số `trade_id` trùng trong log thô (phải bằng 0).
- `raw_trades.csv` có thêm `data_source`, `run_id`, `trade_id`, `seq` và **chỉ ghi giao dịch đã được Redpanda xác nhận** (delivery callback), nên tập tham chiếu để đánh giá Flink không chứa giao dịch gửi lỗi. Log định dạng cũ tự được đổi tên `raw_trades_legacy_<ts>.csv`.
- Đánh giá theo lần thực nghiệm: `evaluate_pipeline --since <mốc UTC> --run-id id1,id2` (liệt kê MỌI run_id của thực nghiệm, kể cả sau khi khởi động lại); mặc định chỉ lấy `data_source = live`.

## Chạy lại toàn bộ tin từ đầu (reset consumer group)

Offset của mỗi worker được lưu theo consumer group nên chạy lại cùng lệnh chỉ đọc tiếp phần chưa commit. Muốn xử lý lại toàn bộ tin trong `news.raw`:

| Cách | Lệnh |
|---|---|
| Nhóm riêng, đọc từ đầu (không đụng offset cũ) | `sentiment_worker --model lexicon --from-beginning` (group `sentiment-lexicon-live-from-beginning`; lần sau chạy lại lệnh này nó sẽ đọc tiếp chứ không đọc lại từ đầu) |
| Đặt lại offset của group đang dùng (dừng worker trước) | `docker exec redpanda-0 rpk group seek sentiment-finbert-live --to start --topics news.raw` |
| Xóa hẳn group để đọc lại | `docker exec redpanda-0 rpk group delete sentiment-finbert-live` (rồi chạy lại với `--from-beginning`, vì group mới không có offset thì mặc định đọc `latest`) |
| Xem tình trạng group | `docker exec redpanda-0 rpk group describe sentiment-finbert-live` |

Group của Consumer giá là `csv-writer-live` (tương tự). Đọc lại là an toàn: SQLite dùng khóa chính `(news_id, symbol, model)` (tin) và `(symbol, timestamp)` (giá) nên không sinh dòng trùng. Redpanda giữ tin theo thời hạn lưu trữ (retention) của topic; tin quá hạn không đọc lại được.

## Đóng gói ZIP bàn giao

`python scripts/package_zip.py` tạo `dist/Phan-III-hoan-chinh.zip` (UTF-8) và tự kiểm tra: không chứa `.env`, file trạng thái, SQLite, checkpoint, nhật ký chạy, gói bằng chứng hay JAR. Kiểm tra một ZIP có sẵn: `python scripts/package_zip.py --verify <file.zip>`.

## Dừng, khởi động lại và phục hồi sau sự cố

| Tình huống | Cách xử lý |
|---|---|
| Dừng bình thường | `Ctrl+C` từng terminal dịch vụ (Producer trước, Flink sau cùng); `docker compose down` (không thêm `-v`) |
| Khởi động lại sau khi dừng | Làm lại đúng thứ tự bảng trên. Flink tự khôi phục từ checkpoint hoàn tất mới nhất trong `data/stock/flink_checkpoints` (offset Kafka và trạng thái cửa sổ); trạng thái trên trang III.A hiển thị checkpoint mới nhất và nguồn khôi phục |
| Muốn chạy mới hoàn toàn | `flink_job --fresh` (xóa checkpoint). Dữ liệu SQLite cũ giữ nguyên; để tách lần chạy mới dùng bộ lọc **Lần chạy** trên dashboard |
| Consumer/Worker chết giữa chừng | Chạy lại cùng lệnh: offset chỉ được commit sau khi đã ghi SQLite nên message dở dang được đọc lại; khóa chính chặn ghi trùng |
| Redpanda tạm mất | Producer/Collector giữ tin chưa được xác nhận để gửi lại (Collector tối đa `NEWS_MAX_SEND_ATTEMPTS` lần rồi ghi `dead_letter.jsonl`). Lỗi gửi tức thời: `BufferError` (hàng đợi đầy) được xả hàng đợi rồi thử lại; các lỗi khác (topic sai, message quá lớn) tính là gửi thất bại nên worker không commit và đọc lại lô |
| Bản ghi/tin lỗi | `data/stock/invalid_records.jsonl`, `data/news/dead_letter.jsonl`; tra mã lỗi `E-xxxx` trong `docs/SCHEMA_VA_LUONG_DU_LIEU.md` |

Chỉ chạy một Producer tại một thời điểm (file lock). Không xóa `data/stock/flink_checkpoints` khi Flink đang chạy.

## Phân loại dữ liệu: demo, thử nghiệm cũ, thực nghiệm

Xem `data/README.md`. Dữ liệu demo và các lần chạy thử cũ nằm trong `data/archive/` (`demo_replay/`, `demo_tin_tuc/`, `thu_nghiem_cu/`); `data/stock/` và `data/news/` chỉ chứa lần chạy hiện tại. Chỉ dữ liệu `live` và tin thật mới được dùng làm số liệu báo cáo.

## Ghi nhận kết quả end-to-end

Sau khi vận hành đủ 7 dịch vụ trong một phiên giao dịch Mỹ:

```bash
python -m modules.data_pipeline.evaluate_pipeline --since 2026-12-19T14:30:00Z   # thông lượng, độ trễ, độ chính xác, dữ liệu muộn
python -m modules.e2e_report --since 2026-12-19T14:30:00Z --bundle               # -> data/e2e_report.md + data/evidence/<thời điểm>/ (báo cáo, trạng thái, cây checkpoint, tóm tắt SQLite, phiên bản) cùng một lần chạy
python -m modules.sentiment.evaluate --bang-bao-cao                                # Bảng 4.1–4.4 (chỉ tin thật)
```

`e2e_report` chỉ đọc dữ liệu thật; mục nào chưa có dữ liệu được ghi là "CHƯA CÓ DỮ LIỆU", không tự điền số. Chụp ảnh Redpanda Console, checkpoint, SQLite và dashboard **ngay sau lệnh `--bundle`** (danh sách ở `data/evidence/<thời điểm>/screenshots/CHECKLIST.md`) để mọi bằng chứng thuộc cùng một lần chạy.

## Quy tắc thời gian khi ghép tin với giá (mục 4.5)

- Thời điểm tin = `published_at` do nguồn ghi (UTC).
- Tin lúc t dùng P0 = giá cuối cửa sổ kết thúc tại mốc `WINDOW_SECONDS` gần nhất <= t; Pk = giá sau k cửa sổ. Kiểm tra độ nhạy bằng mốc "next" (chỉ dùng giá sau tin).
- Giới hạn của phân tích sự kiện (mẫu nhỏ, nhiễu vi cấu trúc, tin ngành tác động chung): `docs/GIOI_HAN_VA_PHAM_VI.md`.
- "Lợi suất điều chỉnh theo nhóm cổ phiếu so sánh" = lợi suất của mã trừ trung bình lợi suất các mã còn lại (4 mã khi đủ 5 mã) trong cùng khoảng P0→Pk. Đây không phải lợi suất vượt thị trường vì nhóm so sánh là cổ phiếu công nghệ tương quan cao.
- Chỉ số cảm xúc tích luỹ tại T chỉ gồm tin có thời điểm <= T. Giá sau tin chỉ là biến kết quả.
- **Kết luận thống kê chỉ khi đủ CỤM độc lập và đủ PHIÊN**: các tin cùng mã cùng cửa sổ dùng chung một giá trị kết quả nên chỉ là một quan sát; điều kiện là ≥ 30 cụm (mã × cửa sổ) và ≥ 5 phiên giao dịch (theo giờ New York), nếu không chỉ mô tả. Giá trị p hoán vị và nhị thức được tính cả theo tin (thường quá lạc quan) và theo cụm; Bonferroni (theo số chân trời k) áp dụng cho p theo cụm. Báo cáo và dashboard in kèm số tin, số cụm, số phiên và danh sách giới hạn (chân trời chồng lấn, Bonferroni chưa phủ các phân tích khác, 5 mã tương quan cao và phụ thuộc chéo qua nhóm so sánh, ít phiên, sức mạnh thấp, không chứng minh nhân quả).
- Giải thích đầy đủ, schema và mã lỗi: `docs/SCHEMA_VA_LUONG_DU_LIEU.md`.

## Đánh giá cho báo cáo (mục 4.6)

```bash
python -m modules.sentiment.evaluate                       # -> data/news/evaluation_report.md
python -m modules.sentiment.evaluate --bang-bao-cao        # -> data/news/bang_so_lieu_bao_cao.md: Bảng 4.1 đến 4.4 (chỉ tin THẬT)
python -m modules.sentiment.evaluate --export-sample 100   # xuất 100 tin thật để NHÓM GÁN NHÃN TAY
#   điền cột human_label (positive/negative/neutral), lưu thành data/news/gold_labeled.csv
python -m modules.sentiment.evaluate --gold data/news/gold_labeled.csv   # accuracy, macro-F1, ma trận nhầm lẫn
```

Chạy `sentiment_worker --model lexicon --from-beginning` rồi `--model finbert --from-beginning` để có cả hai mô hình trên cùng tin, sau đó so sánh. Báo cáo kiểm tra hai mô hình có nhận cùng tập (bài × mã) hay không và phần lệch do đâu. FinBERT (ProsusAI) chỉ chấm tiếng Anh: tin tiếng Việt/ngôn ngữ khác chỉ được bộ từ điển chấm; khi so sánh trên bộ nhãn tay, mọi mô hình được đo trên CÙNG các mẫu mà tất cả mô hình hỗ trợ.

## Nguồn tin

1. **Alpaca News API** (Benzinga), dùng chung khóa với III.A. Một số tài khoản miễn phí bị từ chối (HTTP 403).
2. **Yahoo Finance RSS**, không cần khóa, nguồn không chính thức, chỉ vài chục tin mới nhất mỗi mã.
`NEWS_SOURCE=auto` thử Alpaca trước, lỗi thì chuyển sang Yahoo.

## Kết quả thử nghiệm thực tế và trạng thái kiểm chứng

Phần này chỉ ghi những gì đã thật sự chạy. Số liệu thực nghiệm (thông lượng, độ trễ, độ chính xác Flink, giao dịch muộn, bảng tin) **chưa có** vì chưa chạy trong phiên giao dịch Mỹ; khi chạy xong, dán nguyên `data/e2e_report.md` vào mục này.

| Hạng mục | Kết quả | Môi trường / cách tái lập |
|---|---|---|
| Kiểm thử đơn vị | **122 test qua, 3 test tích hợp tự bỏ qua** (cần Redpanda/Flink). Test không còn ghi vào `data/` (chốt chặn trong `tests/conftest.py`). Kết quả đầy đủ ở môi trường soạn code: `docs/kiem_thu/moi_truong_soan_code/pytest_ket_qua.txt` (bằng chứng của nhóm phải do `run_and_log.py` tạo ở `docs/kiem_thu/`) | Môi trường sạch cài `requirements-dev.txt` (Python 3.12.3). Lệnh: `python -m pytest -v -rs` |
| Khử trùng Producer chỉ sau xác nhận | Đã sửa và có test (gửi lỗi rồi gửi lại, đang chờ xác nhận, `BufferError`, lỗi tức thời, log thô chỉ có giao dịch đã xác nhận) | Test với Kafka producer giả; chưa với Redpanda thật |
| Checkpoint và khôi phục Flink (khóa Flink 2.3) | **ĐẠT** trên Flink 2.3.1 thật (kill đột ngột rồi khôi phục). Nhật ký: `docs/kiem_thu/moi_truong_soan_code/flink_checkpoint_ket_qua.txt` | PyFlink 2.3.1, Java 21, nguồn `datagen`; `scripts/verify_flink_checkpoint.py` |
| Câu SQL gom cửa sổ | **ĐẠT** trên Flink thật ở hai bộ dữ liệu: kịch bản restart giữa cửa sổ + cùng `event_ms` (4/4) và bộ dữ liệu diễn tập (30/30 cửa sổ). Nhật ký: `docs/kiem_thu/moi_truong_soan_code/flink_sql_ket_qua.txt` | `scripts/verify_flink_sql.py` |
| Tải JAR 5.1.0-2.3, `setup_flink.py --check` | **Chưa chạy được** (Maven Central không truy cập được từ môi trường soạn code) | Máy bạn: `scripts/setup_flink.py` rồi `--check` |
| Đọc/ghi topic, checkpoint, phục hồi, offset với Redpanda + Flink thật | **Chưa chạy** (không có Docker). Đã viết `scripts/drill_redpanda_flink.py` tự động hóa toàn bộ kịch bản kill/khôi phục/đối chiếu, kiểm tra cả mọi message bất thường ngoài tập kỳ vọng (cửa sổ lạ, mã lạ, lệch biên, sai OHLC/nguồn gốc, JSON hỏng) | Máy bạn: `python scripts/drill_redpanda_flink.py` |
| Live đủ 5 mã: `e2e_report.md`, thông lượng, độ trễ, độ chính xác OHLCV, tỷ lệ giao dịch muộn | **Chưa có** | `python -m modules.e2e_report --since <mốc UTC> --bundle`, rồi `scripts/crosscheck_alpaca_history.py` để đối chiếu độc lập với Alpaca |
| FinBERT thật, ghim phiên bản, đánh giá trên tập nhãn | **Chưa chạy** (không truy cập được Hugging Face; chưa có tập nhãn) | `python scripts/verify_finbert.py --pin`; `docs/HUONG_DAN_GAN_NHAN.md` |
| Dashboard `app.py`, trang III.A, III.B | Chạy qua `streamlit.testing`, không có exception | Chạy thủ công `streamlit run app.py` |

Ảnh minh họa (Redpanda Console, checkpoint Flink, SQLite, dashboard) phải chụp từ chính lần chạy tạo `e2e_report`: danh sách ở `docs/hinh/README.md` và trong gói bằng chứng. Giới hạn của IEX, Yahoo RSS và phân tích sự kiện: `docs/GIOI_HAN_VA_PHAM_VI.md`.

Nhật ký rà soát III.A và các điều chỉnh: `docs/NHAT_KY_DIEU_CHINH.md`. Nhật ký các lần gọi nguồn tin: `data/news/source_log.jsonl`.

## Xử lý sự cố

| Triệu chứng | Cách xử lý |
|---|---|
| `Alpaca News từ chối (HTTP 403)` | Gói không cho phép; để `NEWS_SOURCE=auto` hoặc `yahoo` |
| FinBERT báo thiếu `transformers`/`torch` | `pip install -r requirements-finbert.txt`, hoặc dùng `--model lexicon` |
| Dashboard báo "chưa có tin nào trong vùng dữ liệu giá" | Tin phải được công bố trong khoảng thời gian có giá III.A; chạy Collector và Producer đồng thời trong phiên giao dịch |
| `news.raw` không tồn tại | `python -m modules.sentiment.create_topics` |
| Không có giá mới | Kiểm tra Producer, phiên giao dịch Mỹ và tin nhắn ở IEX; trạng thái tiến trình chạy không đồng nghĩa đã nhận giao dịch |
| `E-S001` khi khởi động | `SYMBOLS` không đủ đúng 5 mã |
| Flink không khôi phục được | `flink_job --fresh`; xem `latest_checkpoint` trên trang III.A |
| Dashboard báo dữ liệu "quá cũ" dù Producer nhận giao dịch | Flink hoặc Consumer đã dừng; xem trạng thái các thành phần và log mã `E-A2xx/E-A3xx` |
| Các lỗi của III.A | Xem `docs/README_IIIA_goc.md` |
