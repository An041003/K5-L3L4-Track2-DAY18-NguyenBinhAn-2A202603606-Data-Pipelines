# Bằng chứng chạy bài — Lab 18

Kết quả chạy cục bộ ngày 02/12/2026 (GMT+7), sau khi tích hợp `template.py` từ gói code do học viên cung cấp. Môi trường Python 3.12.10, Windows 11, pytest 8.4.2. Code tích hợp giữ nguyên nội dung overlay có khai báo AI hỗ trợ; không thay engine, raw-data hoặc tests.

- [pytest-core.txt](pytest-core.txt): **10 passed**, M1–M5.
- [pytest-edge.txt](pytest-edge.txt): **18 passed**, gồm 5 kiểm tra biên và 13 kiểm tra FROZEN.
- [pytest-content.txt](pytest-content.txt): **5 passed**, kiểm tra tài liệu của gói lab.
- [frozen.txt](frozen.txt): **FROZEN OK: 17/17**.
- [smoke.txt](smoke.txt): output nguyên bản khi chạy `lab/src/template.py`, gồm số liệu M1, M3, M4 và M5.
- [measurements.json](measurements.json): số liệu đọc từ smoke, quan sát thêm commit/rollback/routing M2, môi trường, exit code, thời điểm và SHA-256 của code/dữ liệu/log.
- [Báo cáo cá nhân](../../report/individual/2A202603606_NguyenBinhAn.md): giải thích và đối chiếu rubric, có khai báo nguồn code và AI.

## Bốn lượt đối chứng M3

| Lượt | Số dòng | Tổng COD (VND) | SHA-256 |
|---|---:|---:|---|
| merge không crash | 5 | 2.650.000 | `f5f296713454475e004e49ab7498628792136ceb80a7d33386b326610398fa56` |
| merge có replay | 5 | 2.650.000 | `f5f296713454475e004e49ab7498628792136ceb80a7d33386b326610398fa56` |
| append không crash | 12 | 7.850.000 | `36500a95a427a657bf933683aac3d732066c0058c726718eccfc95d3eb9b17a9` |
| append có replay | 16 | 10.900.000 | `dee53df504e0ee3aac0a9cf1693b59cbd8e6546148a0b3c4fa2dfb324e94b65b` |

Crash được tiêm sau 4 thông điệp, sau khi ghi sink và trước commit offset. Append không crash đã lệch golden **7 dòng, 5.200.000 VND** vì lưu lịch sử cập nhật/retry và không xóa bản ghi cũ. Riêng replay làm tăng thêm **4 dòng, 3.050.000 VND** so với append không crash.

## Chạy lại từ root bằng PowerShell

```powershell
.venv/Scripts/python.exe lab/tools/check_frozen.py
.venv/Scripts/python.exe lab/src/template.py
.venv/Scripts/python.exe lab/tools/test_lab.py lab/tests/autograder -v
.venv/Scripts/python.exe lab/tools/test_lab.py lab/tests/test_edge_cases.py lab/tests/test_frozen.py -v
.venv/Scripts/python.exe lab/tools/test_lab.py lab/tests/test_content_scope.py -v
```

Các file `.txt` là stdout/stderr của subprocess được lưu trực tiếp; không sửa tay output. `measurements.json` lưu `base_commit` để nhận diện bản đề và SHA-256 của `template.py` để gắn log với code đã chạy. `submission_commit=null` phản ánh thời điểm thu số liệu trước khi commit; phiên bản công bố được xác định bằng commit chứa bộ code, báo cáo và log này. Đây là kết quả tự kiểm, không phải điểm chính thức hay xác nhận nộp LMS.

Không sửa tay log, bịa số liệu hoặc nộp kết quả của người khác. Không commit secret. Phần Docker/dbt là tham khảo kiến thức và không yêu cầu log pytest stretch.
