# Báo cáo cá nhân — Lab 18

Đổi tên thành MSSV_HoTen.md. Thay hướng dẫn bằng phần trình bày của bạn; không dùng AI viết thay báo cáo hoặc tạo kết quả.

## 1. Thông tin

- Họ và tên: Đào Vũ Minh Khánh
- MSSV: 2A202603878
- Lớp: L3B
- Repo bài nộp: https://github.com/iamdvmk/K5-L3L4-Track2-DAY18-DaoVuMinhKhanh-2A202603878-Data-Pipelines
- Commit được nộp:
- Python, hệ điều hành và phiên bản dependency thực tế: Python 3.13.17, hệ điều hành Window, phiên bản dependency 8.4.2

## 2. Tóm tắt cách làm

Mô tả luồng CDC → outbox → sink, bốn lượt đối chứng crash/replay và các checkpoint đã hoàn thành của Lab 18. Nêu giới hạn mô phỏng SQLite/Kafka/WAL cục bộ.

## 3. Kết quả và bằng chứng

Dẫn đến code `../../lab/src/template.py` và log đã tạo trong `../../lab/results`. Không thay hướng dẫn bằng số mẫu của đề nếu chưa chạy ra kết quả đó.

### M1 — Delete Visibility

**Code:** `run_delete_visibility_drill` trong [template.py](../../lab/src/template.py) — commit `65e40d0`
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
- Batch không thấy DELETE là do dữ liệu không có mặt trong câu lệnh SELECT sau khi đã bị xóa trong DB, khiến cho DELIVERY_FAILED bị mất: lần update sau đã ghi đè lên trạng thái đó trước khi batch chạy
- Tombstone đi sau những dữ liệu đã bị xóa nhằm phục vụ cho log của Kafka, báo cho Kafka log compaction biết key LX-DEL-001 có thể dọn khỏi topic.
- Kho phân tích vẫn giữ LX-DEL-001 (1.500.000đ) vì batch không bao giờ báo xóa dẫn đến tổng COD bị đếm thừa. Không ai biết LX-HOP-001 từng giao thất bại vậy nên không thể đối soát hay phân tích được tỷ lệ giao thất bại.

**Giới hạn mô phỏng:** WAL/slot là bảng SQLite trong engine, không phải Postgres/Debezium thật

### M2 — Transactional Outbox

**Code:** `write_order_and_outbox_atomic`, `route_outbox_event` trong [template.py](../../lab/src/template.py) — commit `[hash]`
**Lệnh kiểm tra:** `python lab/tools/test_lab.py lab/tests/autograder -k m2 -q` → `3 passed, 7 deselected in 0.01s`
**Log:** [lab/results/pytest-m2.txt](../../lab/results/pytest-m2.txt)

**1. Ghi nguyên tử (order + outbox trong một transaction)**

| Kịch bản | Kết quả hàm | `cod_shipments` | `outbox_events` |
|---|---|---:|---:|
| Ghi bình thường (`LX-OBX-01`) | `True` | 1 | 1 |
| Lỗi sau khi ghi order (`fail_after_order=True`) | `RuntimeError` | 0 | 0 |

Khi db.transaction() mở BEGIN thì lệnh insert_shipment bên trong thấy đã có transaction nên không tự commit. Khi exception thoát khỏi khối with, engine gọi ROLLBACK và xóa luôn lệnh insert order. Nếu không có outbox thì sẽ xảy ra dual write: order đã lưu nhưng event bị mất, nên hệ thống phía sau không bao giờ biết đơn này tồn tại.

**2. Định tuyến kiểu Outbox Event Router (3 event cùng vận đơn `LX-KEY-99`)**

| Event | Topic | Key | Partition | Offset | Headers |
|---|---|---|---:|---:|---|
| CREATED | logix.outbox.event.Shipment | LX-KEY-99 | 4 | 0 | event_id=evt-0, event_type=ShipmentCREATED |
| IN_TRANSIT | logix.outbox.event.Shipment | LX-KEY-99 | 4 | 1 | event_id=evt-1, event_type=ShipmentIN_TRANSIT |
| COD_COLLECTED | logix.outbox.event.Shipment | LX-KEY-99 | 4 | 2 | event_id=evt-2, event_type=ShipmentCOD_COLLECTED |

Broker chọn partition bằng hash(key) % số partition, nếu cùng key thì luôn ra cùng partition. Kafka chỉ đảm bảo thứ tự trong một partition, nên offset 0→1→2 tương ứng đúng CREATED→IN_TRANSIT→COD_COLLECTED, hàm chạy insert_shipment xong mới raise, vậy mà cod_shipments vẫn là 0.
event_id là id duy nhất của event. Consumer dùng nó để nhận ra event bị gửi lại trong cơ chế at-least-once (dedupe), nếu không có thì khi gặp lỗi có rủi ro bị ghi nhận/đối soát COD hai lần cho cùng một vận đơn.

**Giới hạn mô phỏng:** router là hàm Python thay cho SMT EventRouter của Debezium; partition chọn bằng MD5 của key, khác hàm băm murmur2 của Kafka thật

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
