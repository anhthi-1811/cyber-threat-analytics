# Quyết định kỹ thuật: Detection / Airflow / Dashboard

Người phụ trách: Thành viên 3 · Cập nhật: 2026-12-27

Trạng thái: **đã chốt** (nhóm hoặc kế hoạch đã thống nhất) · **đề xuất** (TV3 đề xuất, chờ nhóm) · **thay thế** (bị quyết định sau thay thế).

| # | Quyết định | Trạng thái |
|---|---|---|
| D1 | Mọi timestamp lưu và hiển thị theo UTC | đã chốt (cả nhóm, 01/12/2026) |
| D2 | Silver là đầu vào chính thức của Detection; Raw chỉ cho POC EDA | đã chốt (kế hoạch) |
| D3 | After-flow scoring; `alert_time = event_end_time` | đề xuất |
| D4 | `Label`/`Attack` chỉ dùng để đánh giá, không nằm trong bảng alert | đã chốt (kế hoạch) + đề xuất về schema |
| D5 | Tạm loại IAT / `*_AVG_THROUGHPUT` / `*_SECOND_BYTES` khỏi luật | đề xuất |
| D6 | Chia theo thời gian, purge theo END, validation nằm sau train | đã chốt (kế hoạch) |
| D7 | Làm việc trên mẫu/dev trước vì giới hạn phần cứng | đề xuất |
| D8 | Kiểm chứng "chia thời gian ≈ chia nguồn" trước khi chốt validation | đề xuất |
| D9 | ID flow = `_source_file` + `_source_row` | đề xuất (cần TV1) |
| D10 | Tham số sampling/split v1 đóng băng trong `split_v1.json`; không kiểm tra hash file `.ipynb` | đã áp dụng (TV3) |
| D11 | Baseline v1 là kết quả âm, không triển khai; không tối ưu tiếp trên Validation v1 | đã áp dụng (TV3) |
| D12 | Scanning per-flow không phải hướng ưu tiên | đề xuất |
| D13 | Tiêu chí chọn baseline v2: chính FPR ≤ 1% (≤ 5% mỗi file ≥ 100 Benign), Recall ≥ 10% (theo flow); thêm 2 mức phụ chỉ để báo cáo; là tiêu chí chấp nhận nội bộ, không chứng nhận triển khai; chốt trước khi chạy v2 | ✅ **đã khoá 11/12/2026** (TV3; chốt tạm 08/12, nhóm không phản đối đến hết 10/12; làm rõ diễn đạt 10/12) |
| D14 | Airflow chạy trên máy, gọi job Spark bằng `docker exec` vào container `cta-jupyter` (Spark 3.5.3); không thêm service vào `docker-compose.yml` | đã áp dụng (TV3, 08/12/2026); chờ nhóm biết |
| D15 | Khung Detection v2: mốc validation suy ra từ timestamp rồi đóng băng (`split_v2.json`); tiêu chí D13 nằm trong `protocol_v2.json`; `select` từ chối chạy khi tiêu chí chưa `locked` | split đã đóng băng (TV3, 09/12/2026) trên Silver tuần 2; thành phần nhãn Train/Validation đã ghi (10/12); `select` đã chạy một lần 11/12 (D16) |
| D16 | Detection v2 cho kết quả âm ở mức chính: không chọn rule, không nới tiêu chí, không làm v3/v4; chuyển sang tích hợp. (Test: xem D18) | ✅ ghi nhận (TV3, 11/12/2026) |
| D17 | Dashboard mặc định hiển thị run Gold đủ 67 file mới nhất, không phải run mới nhất; luôn ghi run ID và phạm vi | ✅ áp dụng (TV3, 20/12/2026) |
| D18 | Chấm Test **một lần** cho 2 rule mức phụ đã khoá (chỉ báo cáo, không đổi kết luận âm D16); đọc vùng Test từ Raw sau khi chứng minh Raw ≡ Silver từng dòng trên Silver 2 file | ✅ ghi trước khi chạy (commit `0468e8f`), đã chạy 27/12: kết luận âm giữ nguyên |

---

### D1. UTC cho mọi timestamp
- **Trạng thái:** ✅ cả nhóm thống nhất ngày 01/12/2026 (TV1 Batch/Gold, TV2 Streaming, TV3 Detection/Dashboard). Tương ứng §6 Q5 trong `docs/streaming_contract_v1.md` (file của TV2).
- **Lý do:** hợp đồng Streaming đã dùng `spark.sql.session.timeZone=UTC`. `FLOW_START_MILLISECONDS` là epoch ms (đã xác minh ở `reports/week1/event_time_check_verdict.csv`). Dùng giờ địa phương sẽ làm lệch khung giờ giữa Gold, Streaming và Dashboard.
- **Áp dụng:** Spark session UTC, pandas `pd.to_datetime(..., unit="ms", utc=True)`, Dashboard ghi "UTC" trên trục thời gian.

### D2. Silver là đầu vào Detection
- **Lý do:** Silver chuẩn hoá kiểu (2 cột rate bigint/double), xử lý ±Infinity và quarantine bản ghi lỗi. Detection trên Raw sẽ khác Batch/Streaming về dữ liệu đầu vào và không tái lập được.
- **Hệ quả:** kết quả notebook `00_raw_detection_eda` chỉ là tạo giả thuyết; mọi số liệu cần chạy lại trên Silver.

### D3. After-flow scoring, `alert_time = event_end_time`
- **Lý do:** các feature (tổng byte/packet, duration, flags tích luỹ) chỉ biết khi flow kết thúc. Gắn alert vào `event_time` (START) sẽ ngầm cho rằng detector biết trước tương lai.
- **Hệ quả:** không gọi hệ thống là "detector real-time ở đầu flow". Trên Streaming, độ trễ phát hiện ≥ duration của flow.

### D4. Tách ground truth khỏi alert
- **Lý do:** tránh leakage (nhãn lọt vào logic dự đoán) và tránh nhầm lẫn khi trình bày ("flow có nhãn Attack" khác "flow bị cảnh báo").
- **Áp dụng:** bảng alert không có `Label`/`Attack`; đánh giá join theo `flow_id` vào bảng riêng; Dashboard tách trang ground truth và trang alert.

### D5. Tạm loại IAT / throughput / second-bytes
- **Lý do:** chưa xác minh độc lập đơn vị và công thức. Hai cột `*_SECOND_BYTES` có kiểu khác nhau giữa các file và chứa NULL/+Infinity ([F] notebook 00). Không mặc định `_SECOND_BYTES = IN_BYTES / duration`.
- **Điều kiện mở lại:** tìm được tài liệu nguồn của dataset hoặc kiểm chứng công thức trên dữ liệu.

### D6. Chia theo thời gian, purge theo END
- **Lý do:** khoảng thời gian của các file chồng lấn và tỷ lệ Attack theo file rất lệch (4,38%–99,98%), nên chia ngẫu nhiên hay chia theo file đều cho kết quả lạc quan giả tạo. Flow vắt qua ranh giới chưa quan sát đầy đủ tại thời điểm cắt nên bị loại.
- **Tham số v1 (POC trên Raw, đã đóng băng, D10):** test START ≥ `1556226571343` ms (2019-04-25 21:09:31.343 UTC); validation START ≥ `1556083366577` ms (2019-04-24 05:22:46.577 UTC). Mốc validation ban đầu là quantile 80% START trên mẫu v1, nay là hằng số; không suy ra lại. Split của v2/Silver sẽ chốt riêng bằng timestamp cố định trước khi tuning.

### D7. Làm việc trên mẫu/dev trước
- **Lý do:** máy TV3 có 8 GB RAM, ổ đĩa còn ~9,5 GiB, host không có pyspark. Bronze + Silver full + spill của Spark vượt dung lượng còn trống.
- **Áp dụng:** EDA bằng PyArrow đọc theo batch hoặc chiếu cột ([F] mẫu 100k dòng: 34 s, RSS đỉnh 442 MiB). Chạy full trên Codespaces hoặc máy có đủ tài nguyên. Không chạy Kafka cùng lúc với Airflow trên máy local.

### D8. Kiểm chứng cấu trúc nguồn trước khi chốt validation
- **Vấn đề [A]:** tên loại tấn công gợi ý dataset gộp từ nhiều nguồn ở các giai đoạn khác nhau. [F] Validation trên mẫu POC chỉ nằm trong 2019-04-24..25, và test chứa 4 loại chưa thấy ở train.
- **Đề xuất:** (1) kiểm tra rẻ: khoảng thời gian theo file (footer) + độ phủ `Attack` chỉ trên vùng trước điểm cắt. (2) Nếu xác nhận: phương án A là validation theo từng giai đoạn (20% cuối mỗi giai đoạn); phương án B là giữ thiết kế hiện tại và ghi rõ giới hạn trong báo cáo.
- **Cần nhóm chốt** vì thay đổi thiết kế đánh giá trong kế hoạch.

### D9. ID flow = `_source_file` + `_source_row`
- **Lý do:** Silver hiện chưa có ID; dataset có khoảng 2,46 triệu dòng trùng nên không dùng hash nội dung làm ID được. Replay set của TV2 và notebook Detection đã dùng cặp này, nên batch và streaming join được với nhau.
- **Cần TV1** mang hai cột này qua Bronze → Silver.

### D10. Tham số sampling/split v1 trong `split_v1.json`
- **Vấn đề:** notebook 01 assert hash toàn file `00_raw_detection_eda.ipynb`, trong khi 00 lại đọc `baseline_config.json` (đầu ra của 01). Kết quả là phụ thuộc vòng; chỉ cần chạy lại 00 (output đổi) là 01 lỗi ngay ở cell đầu.
- **Quyết định:** trích seed, số dòng, danh sách file, `positions_sha256`, hai mốc cutoff, quy tắc purge và split counts từ `baseline_config.json` (sha256 `56062f6e…`) vào `notebooks/detection/split_v1.json`. Cả 00 và 01 đọc file này và assert lại từ dữ liệu: positions hash, cutoff, counts. Không còn assert hash file `.ipynb`.
- **Hướng phụ thuộc:** `split_v1.json` → 00, 01. Notebook 01 → `baseline_config.json` → mục 11–12 của 00 (chỉ đọc). Không còn vòng.
- **Provenance:** output đang lưu trong 01 là của lần chạy với code SHA256 `3670cddb…` (khớp `notebook_code_sha256` trong JSON). Ngày 2026-11-30 chỉ sửa phần kiểm tra, không chạy lại; code SHA256 hiện tại `f3b819f0…`. `baseline_config.json` giữ nguyên byte. Notebook 01 chỉ chạy lại khi đặt `CTA_REPRODUCE_BASELINE_V1=1`; khi đó nó so kết quả với JSON v1 và **không ghi đè**.
- **Kiểm chứng [F]:** chạy lại notebook 00 trên bản sao (19 s, RSS đỉnh 458 MiB). Tất cả assert với `split_v1.json` đều đạt; mọi số liệu và bảng giống output gốc. Với 01 chỉ chạy cell cấu hình, không chạy 57 candidates.

### D11. Baseline v1: kết quả âm, không triển khai
- **Bằng chứng [F]:** rule được chọn `total_bytes ≥ 30.691,78` bắt 3/6.236 Attack trên Validation v1 (Recall 0,05%, FPR 0,30%). 14/15 cấu hình đạt FPR cap có 0 TP. Chi tiết: `DETECTION_CONTEXT.md` §5.2.
- **Quyết định:** giữ `baseline_config.json` làm lịch sử với status `research_reference_only_validation_tuned_not_tested`. Không gọi đây là detector. Không chạy lại, không thêm conjunction, không nới cap trên Validation v1 (đã dùng để chọn, không còn là holdout).
- **Bài học cho v2:** tiêu chí chọn phải có Recall tối thiểu; chỉ `TP>0` cho phép chọn ra rule suy biến (xem D13).

### D12. Scanning per-flow không phải hướng ưu tiên
- **Bằng chứng [F]:** matched Benign/scanning trong 2019-04/TCP: TPR tại FPR ≤1% chỉ 0–2,6% với 4 feature volume/duration/packet; median `total_bytes` của cả hai nhãn đều là 44.
- **Giới hạn:** chỉ đo một tập feature hữu hạn trên mẫu POC; không khẳng định mọi rule đều bất khả thi. Rủi ro label noise ở Benign SYN-only (`DETECTION_CONTEXT.md` §5.1) là giả thuyết chưa xác minh.
- **Hướng đi:** scanning để cho hướng aggregate (fan-out theo cửa sổ thời gian) khi Silver có đủ flow liên tục. Detection tạm dừng nghiên cứu cho tới khi có Silver hoặc blocker mới.

### D13. Tiêu chí Evaluation v2 chốt trước thử nghiệm
- **Bắt buộc ghi trước khi chạy:**
  - FPR tối đa toàn tập và mỗi context có ít nhất N Benign.
  - **Recall tối thiểu** cho hành vi mục tiêu và cho nhị phân toàn phạm vi.
  - Số TP tối thiểu.
  - Thứ tự ưu tiên khi nhiều ứng viên đạt.
  - Hành động khi không ứng viên nào đạt: báo kết quả âm, không fallback rồi gọi là detector.
- **Ý nghĩa (làm rõ 10/12/2026 theo góp ý):** đây là *minimum acceptance criteria for the project's rule baseline*, tức tiêu chí chấp nhận nội bộ do nhóm tự đặt. Không phải tiêu chuẩn ngành, không chứng nhận detector đủ để triển khai thực tế. Recall và FPR tính **theo flow** (Recall = số flow Attack bắt được / tổng flow Attack), không theo số cuộc tấn công.
- **Trạng thái:** ✅ khoá ngày 11/12/2026 (`protocol_v2.json`: `criteria_status = locked`), commit trước khi chạy `select`. Từ đây không đổi tiêu chí.
- **Giá trị chốt tạm (08/12/2026, TV3; đã gửi nhóm, góp ý đến hết 10/12):**
  - FPR ≤ 1% trên toàn validation; FPR ≤ 5% ở mỗi file có ít nhất 100 Benign.
  - Recall nhị phân ≥ 10%. Rule phải có TP > 0 (đã bao hàm trong mốc Recall).
  - Nhiều rule đạt: Recall cao nhất → Precision cao nhất → ít điều kiện hơn → id.
  - Không rule nào đạt: báo kết quả âm; v1 giữ làm mốc tham chiếu.
  - Chọn trên train/validation của Silver (không dùng Validation v1), đóng băng rồi mới chạy test một lần.
- **Mức phụ (khai báo trước, chỉ để báo cáo, không dùng để chọn baseline):**

  | | FPR toàn validation | FPR mỗi file (≥ 100 Benign) | Recall | Vai trò |
  |---|---|---|---|---|
  | **Chính** | ≤ 1% | ≤ 5% | ≥ 10% | Chọn baseline chính thức |
  | Phụ 1 | ≤ 2% | ≤ 5% | ≥ 10% | Cho thấy nới báo nhầm thì bắt thêm được bao nhiêu |
  | Phụ 2 | ≤ 1% | ≤ 5% | ≥ 5% | Cho thấy hạ mốc Recall thì có rule nào không |

  Báo cáo v2 ghi kết quả cả 3 dòng (rule tốt nhất mỗi mức, hoặc "không có"). Mức phụ không được dùng để "cứu" baseline: muốn baseline chính thức theo mức khác thì phải đổi dòng **Chính** trước khi chạy v2.
- **Lý do chọn số:**
  - FPR 1% giữ như v1. Trên Test (6.085.926 Benign) đã tương ứng khoảng 60.900 alert nhầm; nới lên 2% là khoảng 122.000.
  - Recall 10%: mức sàn nội bộ (10% flow Attack), không phải mục tiêu. Rule đạt mốc vẫn được xếp theo Recall cao nhất. Không có mốc này thì rule v1 (0,05%) vẫn được chọn (D11).
  - Số cảnh báo nhầm quy đổi trên Test chỉ là phép tính minh hoạ (giả định FPR Test đúng bằng FPR validation), không phải dự đoán.
  - Đã cân nhắc làm tiêu chí **chính**: Recall ≥ 5% (không giúp gì vì trên v1 nút thắt là FPR); FPR ≤ 2% (có rule v1 đạt). Rút kinh nghiệm từ v1 để thiết kế v2 là bình thường (chính mốc Recall được thêm vì v1); lý do không chọn hẹp hơn: kết quả v1 đo trên Validation v1, cửa sổ này nằm trong Validation v2 (D15), nên chọn mức chính theo rule v1 là dùng dữ liệu trùng với tập sẽ chọn rule. Cả hai được giữ lại làm mức phụ để báo cáo.
- **Được phép:** thử nhiều rule/ứng viên trong v2; sửa tiêu chí **trước** khi chạy v2 trên validation (ghi lại lý do và ngày).
- **Báo cáo thêm (khai báo 10/12, chỉ báo cáo, không dùng để chọn):** đường đánh đổi FPR–Recall của mọi ứng viên trên validation; Recall tách theo exact label đã/chưa có trong Train; số alert (TP + FP). Không thêm mức tiêu chí nào khác.
- **Sau khi chạy:** chạy `select` một lần. Kết quả âm thì ghi nhận và chuyển trọng tâm sang tích hợp (Spark, Airflow, Dashboard), không tạo v3/v4 chỉ để có rule đạt.
- **Cấm:** đổi tiêu chí sau khi xem metric v2; dùng lại Validation v1 làm holdout. Nếu buộc phải đổi sau khi xem, báo cáo công khai cả kết quả theo tiêu chí ban đầu và tiêu chí mới, kèm lý do.

### D14. Airflow trên máy, Spark trong container nhóm
- **Bối cảnh:** C7 còn mở (Airflow chạy ở đâu, gọi Spark thế nào). Handoff Batch ghi job chạy trong image Jupyter Spark 3.5.3 (`local[2]`, driver 1g, UTC). Máy TV3 không có Java/PySpark trên host.
- **Quyết định:** Airflow 2.10.5 chạy trong venv riêng trên máy; bước Spark chạy bằng `docker exec cta-jupyter` vào service `jupyter` có sẵn của `docker-compose.yml`, chỉ bật service này (`--no-deps`, không bật Kafka). Repo được mount ở `/home/jovyan/work` nên đường dẫn tương đối dùng chung.
- **Lý do:** đúng môi trường nhóm đã thống nhất cho job Batch; không sửa hạ tầng chung; không phải cài Java trên máy.
- **Kết quả kiểm chứng (08/12/2026):** `airflow dags test` chạy `src.batch.week1` trong container: 20.000 dòng Silver, 0 quarantine, `_SUCCESS` + `manifest.json`, Spark 3.5.3; 55 cột trùng khớp hoàn toàn với mẫu `dev-v1` Nhiên tạo bằng Spark 3.5.7 trên WSL. Detection chạy tiếp trên Silver vừa build: 14 alert (giống chạy trên `dev-v1`). Cả DAG 28 giây; RAM container cao nhất khoảng 0,9 GiB.
- **Lưu ý:**
  - Image cần nạp Spark trước khi chạy ngoài Jupyter (`source /usr/local/bin/before-notebook.d/10spark-config.sh`). DAG đã làm việc này.
  - Image chiếm khoảng 4,4 GB đĩa.
  - Job tuần 1 từ chối ghi đè, nên chạy lại cùng logical date sẽ lỗi; `silver_build` không retry.
  - Silver build từ `data/BigFlow-NIDS-V2-Merged-Parquet/` có `_source_file` = tên file, khác `dev-v1` (đường dẫn lồng nhau); Detection đã chuẩn hoá về tên file (C8 vẫn mở).
- **Cập nhật 09/12/2026:** DAG chuyển sang job tuần 2 `src/batch/week2.py` (Raw → Bronze → Silver trong một lệnh), gộp 2 task `bronze` + `silver_build` thành `bronze_silver_build`. Vẫn gọi qua `docker exec cta-jupyter` như trên. Lượt chạy thật `manual__2026-12-09T13:00:00+00:00`: thành công trong 17 giây, Silver trùng khớp fixture `dev-v2` của TV1, biên bản ghi số dòng Bronze/Silver/quarantine từ manifest. Job tuần 2 cũng từ chối ghi đè và bắt buộc output tên `run_id=<id>`; DAG dùng `af-<ts_nodash>`.
- **Mở lại khi:** nhóm muốn chạy Airflow trong container (cần sửa compose, cả nhóm duyệt) hoặc chạy full trên Codespaces.

### D15. Khung Detection v2: đóng băng split và tiêu chí trước khi chọn rule
- **Bối cảnh:** D13 yêu cầu chốt tiêu chí trước khi chạy v2; §9 DETECTION_CONTEXT yêu cầu mốc thời gian cố định trước tuning. V1 chỉ ghi các quy tắc này trong tài liệu, code không kiểm tra.
- **Quyết định [P]:**
  - **Hai bước tách rời.** `freeze-split` chỉ đọc START/END/`_source_file`, suy ra mốc validation bằng quantile 0,80 (nearest) START vùng development, giống cách v1, rồi ghi `split_v2.json` kèm sha256 các file Silver. Không ghi đè split đã có. `select` đọc split đã đóng băng, không suy ra lại.
  - **Tiêu chí là file, không phải hằng số trong code.** `protocol_v2.json` chứa 3 mức của D13, thứ tự ưu tiên, họ ứng viên H1–H3, ngưỡng screen trên Train. Sha256 của file được ghi vào report. `select` từ chối chạy khi `criteria_status ≠ locked`; cờ `--allow-tentative` chỉ dùng cho dữ liệu dev hoặc giả lập, và report ghi lại việc đó.
  - **Test không được đọc.** Dòng Test bị bỏ trong từng batch ngay sau khi gán split, trước khi tính feature, hash hay đếm nhãn; chỉ số dòng được ghi lại. Không có metric Test.
  - **Ngưỡng chỉ từ Train** (quantile). Validation chỉ dùng để chọn. Số ứng viên vượt `max_candidates` thì dừng, không cắt bớt ngầm.
  - **Trùng lặp:** khoá là hash 55 cột nguồn. Báo số dòng trùng trong Train và trong Validation. Rule tốt nhất mỗi mức được đánh giá lại trên Validation đã bỏ trùng, chỉ để báo cáo.
- **Đã đóng băng (09/12/2026, TV3):** `notebooks/detection/split_v2.json` từ Silver tuần 2 `run_id=two-files-handoff-v2` (2.000.000 dòng). Mốc validation **2019-04-24 03:33:10.373 UTC** (`1556076790373`). Train 1.599.999 dòng (toàn bộ `merged_part_10`, 2015-02→2018-03, và 599.999 dòng của `merged_part_0`); Validation 400.001 dòng, **chỉ thuộc `merged_part_0`** (2019-04-24→25); Test 0; purge 0. Lúc đóng băng chỉ đọc timestamp.
- **Kiểm tra thành phần nhãn (10/12/2026, trước khi khoá tiêu chí, theo góp ý):** đọc 4 cột (START, END, `Label`, `Attack`) của Train/Validation; 2 file này không có dòng Test. Không đọc feature, không tính metric rule nào.

  | | Train | Validation |
  |---|---|---|
  | Flow | 1.599.999 | 400.001 |
  | Attack | 167.763 (10,5%) | 154.178 (38,5%) |
  | Loại Attack (exact label) | 16 | 4: `scanning` 58.555, `DDoS` 46.832, `injection` 31.802, `DoS` 16.989 |

  - `DDoS` và `injection` (78.634 flow, 51% Attack validation) là **unseen exact labels**: tên nhãn không có trong Train. Train có `DDOS_attack-HOIC` (75.771) và `DoS` (188); chưa chuẩn hoá taxonomy nên không gọi là "họ tấn công mới".
  - Recall 10% = 15.418 flow. Rule có thể đạt mốc chỉ nhờ `scanning` nếu bắt ≥ 26,3% flow `scanning`, dù bỏ sót hoàn toàn `DDoS` và `injection`. Phải đọc Recall theo loại trước khi diễn giải.
  - **Class prevalence shift:** tỉ lệ Attack validation 38,5% so với Train 10,5%. Precision phụ thuộc tỉ lệ này; chưa biết tỉ lệ Test nên không suy ra Precision trên Test.
- **Phạm vi kết quả:** Silver dev có 2/67 file, nên kết quả `select` là "Detection v2 trên Silver dev", không phải metric toàn dataset.
- **Lý do:** biến các quy tắc "không dùng Test", "chốt tiêu chí trước" thành kiểm tra trong code. Sha256 protocol và split trong report truy vết đúng phiên bản đã dùng; tự chúng không chứng minh mọi quyết định độc lập với các thí nghiệm trước (v1, EDA).
- **Tính độc lập của Test:** điều kiểm chứng được là rule v2 không dùng dòng Test để chọn feature, ngưỡng hay rule (dòng Test bị bỏ khi đọc). Không tuyên bố Test chưa từng được xem: EDA trong kế hoạch và Raw EDA đã xem một phần thống kê nhãn vùng Test (DETECTION_CONTEXT §3).
- **Giới hạn:**
  - Mốc validation suy ra từ Silver tuần 2 (`merged_part_0` + `merged_part_10`) phản ánh 2 file, không phải toàn dataset. Khi có Silver full (tuần 3) **giữ nguyên** mốc đã đóng băng, không suy ra lại.
  - Trùng tuyệt đối giữa Train và Validation luôn bằng 0 vì START nằm trong khoá. Trùng hành vi (cùng feature, khác thời điểm) chưa kiểm tra.
  - Đếm trùng giữa development và Test cần đọc feature Test, nên để sau khi đóng băng rule.
  - Họ ứng viên H1–H3 mới dùng 11 feature v1; chưa thêm feature mới vào allowlist.
  - **Validation chỉ có 1 file** (`merged_part_0`), nên điều kiện "FPR ≤ 5% mỗi file ≥ 100 Benign" của D13 trùng với FPR toàn tập. Vẫn giữ trong protocol để chạy đúng khi có nhiều file; báo cáo phải ghi rõ.
  - **Chồng với Validation v1:** cửa sổ validation v2 (từ 2019-04-24 03:33) gần trùng cửa sổ Validation v1 (từ 2019-04-24 05:22), nơi đã xem metric rule v1. Mẫu v1 lấy khoảng 1,25% dòng của `merged_part_0`, nên vài nghìn dòng có thể nằm trong cả hai. Rủi ro chính là kiến thức đã thấy (ví dụ hướng SYN + bytes/packet), không phải số dòng. Báo cáo v2 phải nêu điều này.
  - Validation cùng giai đoạn 04/2019 với Test, nên gần Test về **thời gian**; nhưng gần về thời gian không bảo đảm giống về loại tấn công. Theo thống kê đã có từ EDA kế hoạch, Test gồm Backdoor, DDoS, mitm, password, ransomware, xss; Validation gồm scanning, DDoS, injection, DoS; chỉ trùng `DDoS`. Train lẫn hai giai đoạn (2015–2018 và 04/2019).
  - Validation không cần đại diện cho cả 67 file (split theo thời gian), nhưng cũng không đại diện cho Test về loại tấn công. Báo cáo phải nêu.
  - `protocol_v2.json` đổi sang `detection-v2-protocol-2` ngày 10/12 (chỉ diễn đạt + mục reporting); `split_v2.json` ghi sha256 của protocol-1 lúc đóng băng. Khối split không đổi.
- **Mở lại khi:** nhóm góp ý D13 trước 10/12, hoặc Silver tuần 2 cho thấy validation quá nhỏ (ví dụ < 100 Benign mỗi file).

### D16. Detection v2: kết quả âm ở mức chính
- **Bằng chứng [F]:** `select` chạy một lần ngày 11/12/2026 (`data/detection/v2/v2-select-20261211/report.json`), tiêu chí khoá trước ở commit `11cb7e4`. 48 ứng viên; 0 đạt mức chính. Rule tốt nhất mức Phụ 1: FPR 1,92%, Recall 14,8%; mức Phụ 2: FPR 0,28%, Recall 7,7%. Gần nhất với mức chính: FPR 1,17%, Recall 14,0%. Chi tiết: `DETECTION_CONTEXT.md` §5.3.
- **Quyết định:** báo kết quả âm. Không chọn rule, không dùng mức phụ để "cứu", không nới FPR lên 1,17% hay 2% sau khi xem số, không tạo v3/v4. Test giữ đóng vì không có rule được chọn để đánh giá.
- **Lý do:** đúng D13 (chốt trước, không fallback). Recall của các rule tốt nhất gần như chỉ đến từ nhãn chưa có trong Train (`injection`); nhãn đã học (`scanning`, `DoS`) gần như không bắt được, nên dù nới tiêu chí cũng không thành detector học được từ Train.
- **Giới hạn:** kết quả trên Silver dev 2/67 file, 3 họ giả thuyết H1–H3, tối đa 3 điều kiện/rule, 11 feature. Không chứng minh mọi per-flow rule hay mọi phương pháp ML đều thất bại.
- **Bước tiếp:** trọng tâm chuyển sang tích hợp Big Data (Gold → Dashboard, Airflow, chạy full). Trang Detection của Dashboard đã có tab v2 (20/12): âm ở mức chính, kèm bảng mức phụ; đọc bản sao nguyên văn ở `notebooks/detection/v2_select_20261211/`.

### D17. Dashboard mặc định chọn run Gold đủ 67 file
- **Vấn đề [F]:** chọn "run mới nhất" thì mỗi lần DAG dev chạy sau run full, Traffic Overview tụt từ 66.935.021 xuống 20.000 flow trong khi trang vẫn ghi "toàn dataset".
- **Quyết định:** run có `input_rows` = 66.935.021 (manifest) đứng trước, sau đó mới xét `created_at_utc`. Người xem đổi run được; trang luôn ghi run ID, số flow, đường dẫn, và cảnh báo khi run chỉ là một phần dataset. Dashboard cũng báo nếu tổng `flow_count` khác `input_rows`.
- **Giới hạn:** "đủ dataset" được nhận biết bằng số dòng Silver. Nếu sau này Silver full có dòng quarantine thì phải sửa hằng số này.
- **Ground truth theo giờ:** Gold full có `flow_counts_by_hour` theo `Label`, gồm cả khoảng thời gian Test. Bảng này chỉ để hiển thị; không dùng để chọn rule, ngưỡng hay split (`select` v2 đã chạy xong ngày 11/12, trước khi có Gold full).

### D18. Chấm Test một lần cho 2 rule mức phụ (ghi trước khi chạy)
- **Vấn đề [F]:** kế hoạch yêu cầu tập dự phòng (Test) có dữ liệu ở hai phía mốc chia. `select` v2 chạy trên Silver tuần 2 (2 file) nên Test = 0 dòng (`report.json`: `test_evaluated: false`). Vùng Test trên 67 file có 13.407.952 dòng (20,0%), nằm trong 26 file (đếm 27/12 chỉ từ `FLOW_START_MILLISECONDS`, không đọc nhãn hay feature). Thi chỉ ra điểm này khi rà soát (27/12).
- **Quyết định:** chấm Test **đúng một lần** cho đúng 2 rule mà `report.json` ghi ở mức Phụ 1 và Phụ 2 (ngưỡng khoá từ 11/12; không thêm, bớt hay sửa rule). Lệnh `evaluate-test` lấy rule từ `report.json`, kiểm sha256 của protocol và split khớp report, từ chối chạy nếu kết quả đã tồn tại.
- **Kết luận không đổi theo kết quả Test:** D16 vẫn là kết quả âm, vì mức chính không có rule. Test đẹp cũng không "nâng" rule mức phụ thành rule được chọn; Test xấu cũng không dẫn tới chỉnh rule. Test chỉ để báo cáo rule đã khoá giữ được hay không trên dữ liệu rộng hơn.
- **Nguồn dữ liệu Test:** Silver full nằm trên Codespace của TV1; máy TV3 không đủ đĩa để dựng lại (Bronze + Silver khoảng 6,6 GB, còn 8,9 GiB trống). Vì vậy đọc vùng Test từ **Raw**, với hai điều kiện kiểm được:
  1. Silver full có 0 dòng quarantine (manifest TV1: Bronze = Silver = 66.935.021), nên cùng tập dòng với Raw.
  2. Trước khi chấm, lệnh so Raw với Silver tuần 2 trên toàn bộ 2.000.000 dòng (nối bằng tên file + `_source_row`): 9 cột đầu vào feature, `Label`, `Attack`, feature và dự đoán của 2 rule phải giống **từng dòng**. Lệch một dòng thì dừng, không chấm.
  Đây là lệch khỏi quy ước "metric chính thức trên Silver" (D2); báo cáo phải nêu kèm bằng chứng ở điều kiện 2.
- **Lệch kế hoạch phải nêu trong báo cáo:** Validation chỉ lấy từ 1 file (`merged_part_0`) vì lúc chọn rule chỉ có Silver 2 file; Test lấy từ 26 file. Theo EDA kế hoạch (D15), loại tấn công trong Test gần như không trùng Train/Validation (chỉ trùng `DDoS`), nên Test đo khả năng tổng quát sang loại tấn công mới, không phải lặp lại Validation.
- **Kết quả [F] (chạy 27/12/2026, sau commit `0468e8f`):** Raw ≡ Silver PASS trên 2.000.000 dòng. Test 13.407.952 flow (26 file), 54,6% Attack, khớp số EDA Batch tại cùng điểm cắt. Phụ 1: FPR 3,36% (Validation 1,92%), Recall 16,5% (14,8%), không đạt mức của nó (FPR > 2%). Phụ 2: FPR 0,97% (0,28%), Recall 8,4% (7,7%), đạt mức phụ của nó. Phần bắt được là nhãn chưa có trong Train (`password`, `xss`, `DDoS`); `Backdoor` (có trong Train) < 0,1%. **Kết luận D16 giữ nguyên.** Chi tiết: `DETECTION_CONTEXT.md` §5.4; kết quả `notebooks/detection/v2_test_20261227/`.
