# Báo cáo cá nhân — Lab 18

Đổi tên thành MSSV_HoTen.md. Thay hướng dẫn bằng phần trình bày của bạn; không dùng AI viết thay báo cáo hoặc tạo kết quả.

## 1. Thông tin

- Họ và tên: Đào Vũ Minh Khánh
- MSSV: 2A202603878
- Lớp: L3B
- Repo bài nộp: https://github.com/iamdvmk/K5-L3L4-Track2-DAY18-DaoVuMinhKhanh-2A202603878-Data-Pipelines
- Commit được nộp:
- Python, hệ điều hành và phiên bản dependency thực tế:

## 2. Tóm tắt cách làm

Mô tả luồng CDC → outbox → sink, bốn lượt đối chứng crash/replay và các checkpoint đã hoàn thành của Lab 18. Nêu giới hạn mô phỏng SQLite/Kafka/WAL cục bộ.

## 3. Kết quả và bằng chứng

Dẫn đến code `../../lab/src/template.py` và log đã tạo trong `../../lab/results`. Không thay hướng dẫn bằng số mẫu của đề nếu chưa chạy ra kết quả đó.

### M1 — Delete Visibility

**Code:** `run_delete_visibility_drill` trong [template.py](../../lab/src/template.py) — commit `[hash]`
**Lệnh kiểm tra:** `python lab/tools/test_lab.py lab/tests/autograder -k m1 -q` → 2 passed, 8 deselected in 0.03s
**Log:** [lab/results/pytest-m1.txt](../../lab/results/pytest-m1.txt)

**Kịch bản:** tạo slot `logix_m1_slot` (start_lsn=0) → insert 10 vận đơn seed → cập nhật `LX-HOP-001`
qua IN_TRANSIT → DELIVERY_FAILED → COD_COLLECTED → hard delete `LX-DEL-001`.

| Quan sát | Nightly batch | Log-based CDC |
|---|---|---|
| Số dòng / sự kiện | 9 dòng | 15 sự kiện |
| Thấy LX-DEL-001 bị xóa? | Không thấy | delete op='d' tại LSN 14, after=None; tombstone: 1 |
| Trạng thái của LX-HOP-001 | COD_COLLECTED | ['CREATED', 'IN_TRANSIT', 'DELIVERY_FAILED', 'COD_COLLECTED'] |

**Giải thích:**
- Batch không thấy DELETE là do dữ liệu được trả về là None sau khi đã bị xóa trong DB
- Tombstone để đánh dấu xem những dữ liệu nào đã bị xóa phục vụ cho log của Kafka
- Kho phân tích vẫn giữ LX-DEL-001 (1.500.000đ) vì batch không bao giờ báo xóa, nên tổng COD bị đếm thừa. Không ai biết LX-HOP-001 từng giao thất bại, nên không đối soát hay phân tích được tỷ lệ giao thất bại.

**Giới hạn mô phỏng:** WAL/slot là bảng SQLite trong engine, không phải Postgres/Debezium thật

### M2 — Transactional Outbox

Ghi hành vi quan sát được, lệnh kiểm tra, commit và đường dẫn log. Giải thích bằng kết quả của bạn: Ghi thành công có cả hai bảng; khi lỗi cả hai bảng rỗng; routing đúng topic, key và headers.

### M3 — Crash-and-Replay Proof

Ghi hành vi quan sát được, lệnh kiểm tra, commit và đường dẫn log. Giải thích bằng kết quả của bạn: Merge sau replay khớp golden: 5 dòng, 2.650.000 đồng và cùng SHA-256. Append từ 12 lên 16 dòng khi replay 4 thông điệp.

### M4 — Replication Slot Hygiene

Ghi hành vi quan sát được, lệnh kiểm tra, commit và đường dẫn log. Giải thích bằng kết quả của bạn: Lag vượt 32.768 byte; heartbeat đưa lag về 0; drop slot và reclaim đưa retained WAL về 0.

### M5 — Schema Evolution BACKWARD

Ghi hành vi quan sát được, lệnh kiểm tra, commit và đường dẫn log. Giải thích bằng kết quả của bạn: v1 và v2 được chấp nhận; v3 và v4 bị từ chối với lý do và tên trường cụ thể.

### Tham khảo Docker/dbt (tùy chọn, không cộng điểm)

Nếu đọc phần tham khảo, giải thích publication, replication slot, Outbox Event Router và dbt đối chiếu với engine của Lab 18. Không cần nộp log pytest stretch; nếu bỏ qua, ghi rõ.

## 4. Quyết định kỹ thuật

Chọn một quyết định ảnh hưởng kết quả, giải thích đầu vào/đầu ra và đánh đổi. Phân biệt khái niệm production với phần engine mô phỏng.

## 5. Khó khăn và cách xử lý

Ghi lỗi thực tế, cách tái hiện, sửa đổi và kiểm tra lại.

## 6. Tự đánh giá và sử dụng AI

Đối chiếu từng CP với docs/RUBRIC.md, nêu phần chưa đạt. Ghi công cụ AI, mục đích sử dụng và việc bạn đã tự kiểm chứng.

## 7. Tài liệu tham khảo

Liệt kê nguồn và phần tham khảo, hoặc ghi không dùng nguồn ngoài.
