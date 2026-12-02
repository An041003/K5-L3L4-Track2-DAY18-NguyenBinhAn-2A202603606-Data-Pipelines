# Báo cáo cá nhân — Lab 18: Data Pipelines

## 1. Thông tin

- Họ và tên: Nguyễn Bình An.
- MSSV: 2A202603606.
- Lớp/track của bài: K5 — L3/L4 — Track2.
- Repo bài nộp: [K5-L3L4-Track2-DAY18-NguyenBinhAn-2A202603606-Data-Pipelines](https://github.com/An041003/K5-L3L4-Track2-DAY18-NguyenBinhAn-2A202603606-Data-Pipelines).
- Phiên bản đề làm mốc: `a48b062756478b15f392eddf489dfef4789abcc8`. Phiên bản bài làm được xác định bằng commit chứa báo cáo, code và log này; SHA-256 code đã chạy được ghi bên dưới. Chưa xác nhận nộp link LMS.
- SHA-256 của code đã chạy: `9be59aa7615d375db3d2ead0d202b88e7702d612640c061f40405eb3fa5e700f`.
- Môi trường: Windows 11, Python 3.12.10, pytest 8.4.2; dependency đầy đủ trong [measurements.json](../../lab/results/measurements.json).
- Thời điểm kiểm thử: 17:13 GMT+7 ngày 02/12/2026; thu số liệu bổ sung M2 lúc 17:14. Log và metadata đi kèm bên dưới.

## 2. Tóm tắt cách làm

Bài Lab 18 triển khai Data Pipeline trên dữ liệu vận đơn LogiX-VN bằng Python, sử dụng engine mô phỏng SQLite, WAL, Kafka và Schema Registry. Quá trình triển khai gồm 5 milestone:
- M1 – Delete Visibility: So sánh Batch Polling với Log-based CDC, chứng minh CDC có khả năng ghi nhận sự kiện xóa và các trạng thái trung gian mà Batch bỏ sót.
- M2 – Transactional Outbox: Ghi dữ liệu vận đơn và sự kiện Outbox trong cùng một ACID Transaction, đảm bảo tính nguyên tử và định tuyến Kafka theo aggregateid.
- M3 – Crash-and-Replay: Thực hiện bốn lượt đối chứng giữa Merge Sink và Append Sink trong điều kiện bình thường và crash/replay. So sánh số dòng, tổng tiền COD và SHA-256 để kiểm chứng tính toàn vẹn dữ liệu.
- M4 – Replication Slot Hygiene: Mô phỏng WAL tăng khi connector ngừng hoạt động, sử dụng Heartbeat và Drop Slot để xử lý WAL tồn đọng.
- M5 – Schema Evolution: Kiểm tra tính tương thích BACKWARD, chấp nhận trường mới có giá trị mặc định và từ chối các thay đổi không tương thích.
Toàn bộ logic được triển khai trong lab/src/template.py, giữ nguyên engine, dữ liệu và bộ kiểm thử gốc. Hệ thống chạy cục bộ, không yêu cầu API key, Docker hoặc dịch vụ cloud. Phạm vi bài Lab là mô phỏng nguyên lý Data Pipeline, chưa triển khai trên hệ thống PostgreSQL, Kafka và Debezium thực tế.

## 3. Kết quả và bằng chứng

Code: [template.py](../../lab/src/template.py). Kết quả dưới đây gắn với SHA-256 tại mục 1, không phải kết quả của riêng commit đề gốc. Các lệnh chạy từ root, dùng `.venv/Scripts/python.exe`.

| Kiểm tra | Kết quả thực chạy | Bằng chứng |
|---|---|---|
| `lab/tools/check_frozen.py` | FROZEN OK, 17/17 file | [frozen.txt](../../lab/results/frozen.txt) |
| `lab/src/template.py` | Exit code 0 | [smoke.txt](../../lab/results/smoke.txt) |
| `lab/tools/test_lab.py lab/tests/autograder -v` | 10 passed | [pytest-core.txt](../../lab/results/pytest-core.txt) |
| `lab/tools/test_lab.py lab/tests/test_edge_cases.py lab/tests/test_frozen.py -v` | 18 passed | [pytest-edge.txt](../../lab/results/pytest-edge.txt) |
| `lab/tools/test_lab.py lab/tests/test_content_scope.py -v` | 5 passed | [pytest-content.txt](../../lab/results/pytest-content.txt) |

### M1 — Delete Visibility

Batch còn 9 vận đơn, không có `LX-DEL-001` và không thấy trạng thái trung gian `DELIVERY_FAILED`. CDC ghi nhận đúng 1 delete (`op="d"`, `after=null`), 1 tombstone và chuỗi `CREATED → IN_TRANSIT → DELIVERY_FAILED → COD_COLLECTED` của `LX-HOP-001`. Snapshot chỉ giữ trạng thái cuối; CDC đọc lịch sử thay đổi đã ghi trong WAL. Code kiểm tra `value is None` trước khi truy cập payload.

Bằng chứng: mục M1 trong [smoke.txt](../../lab/results/smoke.txt); 2 tests M1 trong [pytest-core.txt](../../lab/results/pytest-core.txt).

### M2 — Transactional Outbox

Với dòng `LX-1001` lấy trực tiếp từ seed, transaction thành công để lại 1 order và 1 outbox event. Khi tiêm `RuntimeError` giữa hai lần ghi trên một database mới, cả hai bảng đều có 0 dòng. Lỗi được truyền ra để caller biết transaction đã thất bại.

Routing quan sát được: topic `logix.outbox.event.Shipment`, key `LX-1001`, partition 1, headers `event_id=evt-LX-1001` và `event_type=ShipmentCreated`. Payload là order đã parse từ JSON. Khóa aggregate giữ các sự kiện cùng vận đơn trên cùng partition trong broker mô phỏng; test routing còn kiểm chuỗi ba trạng thái của cùng một khóa.

Bằng chứng: 3 tests M2 trong [pytest-core.txt](../../lab/results/pytest-core.txt); mục `M2 Outbox Atomic` trong [measurements.json](../../lab/results/measurements.json).

### M3 — Crash-and-Replay Proof

Crash được tiêm sau 4 thông điệp: các thay đổi sink đã ghi nhưng offset chưa commit. Khi bắt `SimulatedCrashError`, consumer chạy lại với cùng broker, group và sink. Offset chỉ commit sau khi toàn batch thành công; tombstone cũng được tính là thông điệp tiêu thụ nhưng không tạo dòng sink.

| Đối chứng | Số dòng | Tổng COD (VND) | SHA-256 |
|---|---:|---:|---|
| Merge không crash — golden | 5 | 2.650.000 | `f5f296713454475e004e49ab7498628792136ceb80a7d33386b326610398fa56` |
| Merge có crash/replay | 5 | 2.650.000 | `f5f296713454475e004e49ab7498628792136ceb80a7d33386b326610398fa56` |
| Append không crash | 12 | 7.850.000 | `36500a95a427a657bf933683aac3d732066c0058c726718eccfc95d3eb9b17a9` |
| Append có crash/replay | 16 | 10.900.000 | `dee53df504e0ee3aac0a9cf1693b59cbd8e6546148a0b3c4fa2dfb324e94b65b` |

Merge sau replay khớp cả count, COD và checksum của golden. Engine upsert theo `shipment_id`, kiểm tra LSN và lưu watermark delete để chặn replay cũ làm sống lại dòng đã xóa.

Append không crash đã nhiều hơn golden 7 dòng và 5.200.000 VND: nó giữ các phiên bản cập nhật, duplicate retry có sẵn trong dữ liệu và không xóa dòng cũ. Phần tăng thêm riêng do crash/replay là **16 − 12 = 4 dòng**, **10.900.000 − 7.850.000 = 3.050.000 VND**. Bốn thông điệp đầu có COD lần lượt 500.000, 850.000, 1.200.000 và 500.000 VND; đây là phần bị append lại. Không quy toàn bộ chênh lệch 11 dòng so với golden cho replay.

Bằng chứng: mục M3 trong [smoke.txt](../../lab/results/smoke.txt), 2 tests M3 trong [pytest-core.txt](../../lab/results/pytest-core.txt) và kiểm tra append baseline/crash tại các vị trí khác trong [pytest-edge.txt](../../lab/results/pytest-edge.txt).

### M4 — Replication Slot Hygiene

Sau 12 noise writes khi connector dừng, lag đo được là **50.918 byte**, vượt ngưỡng 32.768 byte. Kích thước này gồm cả metadata/payload mà engine cộng vào WAL, không chỉ 12 × 4.096 byte tải bổ sung. Resume và heartbeat đưa lag về **0 byte**. Sau drop slot và reclaim, retained WAL còn **0 byte**.

Heartbeat tiến vị trí xác nhận khi connector hoạt động; drop slot bỏ cơ chế giữ WAL của lượt CDC đó và chỉ phù hợp khi không cần tiếp tục từ vị trí cũ. Bằng chứng: mục M4 trong [smoke.txt](../../lab/results/smoke.txt) và test M4 trong [pytest-core.txt](../../lab/results/pytest-core.txt).

### M5 — Schema Evolution BACKWARD

| Schema | Chấp nhận | Version đăng ký | Trường/lý do khi từ chối |
|---|---|---:|---|
| v1 baseline | Có | 1 | — |
| v2 thêm trường có default | Có | 2 | — |
| v3 thêm trường bắt buộc thiếu default | Không | Không đăng ký | `customs_clearance_code`: new required field without default |
| v4 đổi kiểu | Không | Không đăng ký | `cod_amount_vnd`: type changed from int to string |

Schema chỉ được đưa vào registry khi không có breaking field; v3/v4 bị từ chối trước khi đăng ký. Bộ kiểm này thực hiện các quy tắc giản lược của đề, không đại diện toàn bộ compatibility của Avro/Schema Registry production. Bằng chứng: bốn output M5 trong [smoke.txt](../../lab/results/smoke.txt) và 2 tests M5 trong [pytest-core.txt](../../lab/results/pytest-core.txt).

### Tham khảo Docker/dbt (tùy chọn, không cộng điểm)

Không triển khai phần stretch trong lần chạy này. Không có bằng chứng chạy cụm Docker/dbt và không tính phần này vào kết quả core.

## 4. Quyết định kỹ thuật

Commit offset được đặt sau khi ghi toàn batch vào sink. Với thứ tự này, crash giữa chừng có thể phát lại thông điệp đã ghi, nên sink phải xử lý lặp lại an toàn. Đổi lại, không xác nhận trước những thông điệp chưa áp dụng thành công. Merge dùng khóa nghiệp vụ và LSN của engine để đạt cùng trạng thái cuối sau replay; kết quả đó không có nghĩa việc giao nhận thông điệp trở thành exactly-once trong production.

Lượt append không crash là đối chứng cần thiết để tách sự khác nhau giữa lưu lịch sử và lưu trạng thái cuối khỏi lỗi cộng dồn do replay. Count/tổng tiền/checksum đều tính từ sink, không gán sẵn các số của rubric.

## 5. Khó khăn và cách xử lý

Starter chạy smoke không crash nhưng cả 10 core tests đều fail vì còn placeholder. Sau khi tích hợp overlay, 10 core tests pass ngay; không cần vá thêm code overlay. Baseline chỉ dùng để đối chiếu nội bộ, không được trình bày như lỗi của bản code được cung cấp.

Python hệ thống đang có pytest 9.1.1, khác phiên bản đề. Đã tạo `.venv` và cài pytest 8.4.2 theo requirements; lỗi kết nối khi cài trong sandbox được xử lý bằng lượt cài có quyền mạng. `pip check` báo không có dependency lỗi. Mọi kiểm thử chính thức của lần chạy dùng Python trong venv.

Không sửa engine/test/raw-data hoặc cập nhật checksum để xử lý lỗi. FROZEN khớp 17/17 và toàn bộ 33 tests được cấp đã pass theo ba nhóm log.

## 6. Tự đánh giá và sử dụng AI

Đối chiếu kỹ thuật theo bằng chứng: M1 đạt hành vi batch/CDC; M2 đạt atomic commit/rollback và routing; M3 đạt đủ cả merge khớp golden và append tăng thêm khi replay, có bốn lượt đối chứng; M4 đạt cảnh báo/phục hồi; M5 đạt accept/reject.
Codex đã hỗ trợ đọc contract, tạo venv, thu log/số liệu và tổng hợp báo cáo kỹ thuật này. Học viên đã kiểm tra lại.

## 7. Tài liệu tham khảo

- [Repo đề bài Lab 18](https://github.com/VinUni-AI20k/K5-L3L4-Track2-Day18-Data-Pipelines): engine, dữ liệu tổng hợp và tests của bản đề.
- [Student Guide](../../docs/student_guide.md), [Exercises](../../docs/exercises.md), [Rubric](../../docs/RUBRIC.md), [Submission](../../docs/SUBMISSION.md), [Rules](../../docs/RULES.md): contract, yêu cầu bằng chứng và giới hạn bài nộp.
- Gói `Day18_Data_Pipelines_Code_Reference` do học viên cung cấp, gồm `HUONG_DAN.md` và overlay `lab/src/template.py`; giữ khai báo nguồn/AI trong file tích hợp.
- [pipeline_engine.py](../../lab/src/pipeline_engine.py): cách tính checksum, cơ chế LSN/delete watermark, transaction và WAL mô phỏng.
