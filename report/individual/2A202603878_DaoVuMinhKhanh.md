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

**Code:** `write_order_and_outbox_atomic`, `route_outbox_event` trong [template.py](../../lab/src/template.py) — commit `7060b7f`
**Lệnh kiểm tra:** `python lab/tools/test_lab.py lab/tests/autograder -k m2 -q` → `3 passed, 7 deselected in 0.01s`
**Log:** [lab/results/pytest-m2.txt](../../lab/results/pytest-m2.txt)

**1. Ghi nguyên tử (order + outbox trong một transaction)**

| Kịch bản | Kết quả hàm | `cod_shipments` | `outbox_events` |
|---|---|---:|---:|
| Ghi bình thường (`LX-OBX-01`) | `True` | 1 | 1 |
| Lỗi sau khi ghi order (`fail_after_order=True`) | `RuntimeError` | 0 | 0 |

Khi db.transaction() mở BEGIN thì lệnh insert_shipment bên trong thấy đã có transaction nên không tự commit. Khi exception thoát khỏi khối with, engine gọi ROLLBACK và xóa luôn lệnh insert order. Nếu không có outbox thì sẽ xảy ra dual write: order đã lưu nhưng event bị mất, nên hệ thống phía sau không bao giờ biết đơn này tồn tại. Hàm chạy insert_shipment xong mới raise, vậy mà cod_shipments vẫn là 0.

**2. Định tuyến kiểu Outbox Event Router (3 event cùng vận đơn `LX-KEY-99`)**

| Event | Topic | Key | Partition | Offset | Headers |
|---|---|---|---:|---:|---|
| CREATED | logix.outbox.event.Shipment | LX-KEY-99 | 4 | 0 | event_id=evt-0, event_type=ShipmentCREATED |
| IN_TRANSIT | logix.outbox.event.Shipment | LX-KEY-99 | 4 | 1 | event_id=evt-1, event_type=ShipmentIN_TRANSIT |
| COD_COLLECTED | logix.outbox.event.Shipment | LX-KEY-99 | 4 | 2 | event_id=evt-2, event_type=ShipmentCOD_COLLECTED |

Broker chọn partition bằng hash(key) % số partition, nếu cùng key thì luôn ra cùng partition. Kafka chỉ đảm bảo thứ tự trong một partition, nên offset 0→1→2 tương ứng đúng CREATED→IN_TRANSIT→COD_COLLECTED.
event_id là id duy nhất của event. Consumer dùng nó để nhận ra event bị gửi lại trong cơ chế at-least-once (dedupe), nếu không có thì khi gặp lỗi có rủi ro bị ghi nhận/đối soát COD hai lần cho cùng một vận đơn.

**Giới hạn mô phỏng:** router là hàm Python thay cho SMT EventRouter của Debezium; partition chọn bằng MD5 của key, khác hàm băm murmur2 của Kafka thật

### M3 — Crash-and-Replay Proof

**Code:** `consume_batch_with_sink`, `run_crash_and_replay_proof` trong [template.py](../../lab/src/template.py) — commit `[hash]`
**Lệnh kiểm tra:** `python lab/tools/test_lab.py lab/tests/autograder -k m3 -q` → `2 passed, 8 deselected in 0.02s`;
edge: `python lab/tools/test_lab.py lab/tests/test_edge_cases.py -q` → `5 passed in 0.02s`
**Log:** [lab/results/pytest-m3.txt](../../lab/results/pytest-m3.txt)

**Kịch bản:** 14 dòng trong `logix_cod_events.jsonl` (6 create, 5 update, 1 delete + 1 tombstone của LX-2003, 1 bản trùng LX-2002 LSN 109) → topic `logix.public.cod_shipments`, 6 partition. Consumer ghi sink trước, commit offset sau; crash sau message thứ 4 (LSN 101–104), chưa commit → replay từ offset 0.

**Bốn lượt đối chứng (crash_after_n=4)**

| Lượt | Sink | Crash | Dòng | Tổng COD (VND) | SHA-256 (8 ký tự đầu) |
|---|---|---|---:|---:|---|
| 1. Golden | merge | không | 5 | 2.650.000 | f5f29671 |
| 2. Merge replay | merge | sau 4 msg | 5 | 2.650.000 | f5f29671 |
| 3. Append baseline | append | không | 12 | 7.850.000 | 36500a95 |
| 4. Append replay | append | sau 4 msg | 16 | 10.900.000 | dee53df5 |

`merge_matches_golden = True`, `append_corrupted = True`, `replay_extra_rows = 4`

**Tách hai nguồn sai lệch của append**

| So sánh | Chênh dòng | Chênh COD | Nguyên nhân |
|---|---:|---:|---|
| Lượt 3 so với Lượt 1 | +7 | +5.200.000 | Kiểu sink append |
| Lượt 4 so với Lượt 3 | +4 | +3.050.000 | Replay at-least-once |

**Giải thích:**
- Merge khớp golden là do upsert theo khóa chính shipment_id, ghi lại cùng dữ liệu thì không tạo dòng mới. Đồng thời có điều kiện last_lsn, nên bản LSN cũ không ghi đè được bản mới, và có delete watermark, nên khi replay thì LX-2003 không xuất hiện lại.
- Append baseline lệch là do append lưu mọi phiên bản của một vận đơn (create + các update) và không xóa được LX-2003. Phần lệch này do kiểu sink, không liên quan đến crash.
- 4 dòng thừa đó là LSN 101–104, gồm LX-2001 tạo, LX-2002 tạo, LX-2003 tạo, LX-2001 → DELIVERY_FAILED. Tự cộng COD của 4 dòng này để kiểm xem có ra 3.050.000 không. Chúng đã vào sink nhưng offset chưa commit, nên replay đọc lại và append chèn thêm.
- Phải ghi sink trước rồi mới commit là do nếu commit offset trước rồi mới crash thì message bị mất (at-most-once). Ghi sink trước thì có thể bị trùng, nhưng sink merge xử lý được trùng.

**Kiểm thêm:** append bị ghi trùng đúng bằng số message trước lúc crash, cụ thể crash@2 cho 14 dòng và crash@8 cho 19 dòng. Như vậy số dòng thừa phụ thuộc vào thời điểm crash, còn merge thì luôn giữ nguyên.

**Giới hạn mô phỏng:** Crash được tiêm bằng exception, không phải tiến trình chết thật. Offset được lưu trong bộ nhớ của broker giả lập. Trong thực tế còn có rebalance và commit ngầm định (auto-commit), bài này không mô phỏng.

### M4 — Replication Slot Hygiene

**Code:** `run_slot_hygiene_drill` trong [template.py](../../lab/src/template.py) — commit `26c96e7`
**Lệnh kiểm tra:** `python lab/tools/test_lab.py lab/tests/autograder -k m4 -q` → `1 passed, 9 deselected in 0.01s`
**Log:** [lab/results/pytest-m4.txt](../../lab/results/pytest-m4.txt)

**Kịch bản:** tạo slot `logix_cod_slot` (LSN 0) → pause connector → ghi 12 noise event × 4.096 byte
vào bảng `audit_noise` → đo lag → (A) resume + heartbeat → đo lag → (B) drop slot + reclaim WAL → đo WAL còn giữ.

| Giai đoạn | Chỉ số | Giá trị | Ngưỡng / kỳ vọng |
|---|---|---:|---|
| Connector dừng, nguồn vẫn ghi | `lag_while_paused_bytes` | 50918 | > 32.768 → `alert_triggered = True` |
| Phục hồi A: resume + heartbeat | `lag_after_heartbeat_bytes` | 0 | 0 |
| Phục hồi B: drop slot + reclaim | `retained_wal_after_drop_bytes` | 0 | 0 |

**Giải thích:**
- Slot ghi vị trí connector đã xác nhận đọc xong nên mọi dòng WAL sau vị trí đó phải được giữ lại để connector đọc tiếp. Connector dừng thì vị trí đứng yên, còn WAL vẫn tăng. Ngoài thực tế, tình huống này có thể làm đầy đĩa và sập DB nguồn.
- Mỗi noise event có 4.096 byte phần đệm, cộng 128 byte phần header mô phỏng, cộng 19 byte JSON ở 10 noise đầu và 20 byte ở 2 noise cuối. Nhân với 12 sẽ ra 50918.
- audit_noise không nằm trong publication, nên CDC không phát ra sự kiện nào từ bảng này để connector xác nhận. Kết quả là slot không tiến lên được dù connector đang chạy. Heartbeat ghi vào debezium_heartbeat, bảng này có trong publication, nên slot được đẩy lên tới LSN của heartbeat.
- heartbeat dùng khi connector vẫn cần chạy tiếp. Drop slot dùng khi ngừng hẳn CDC: dọn được hết WAL, nhưng mất vị trí đọc, nên muốn chạy lại phải snapshot lại toàn bộ và có thể lỡ các thay đổi xảy ra trong lúc dừng.

**Giới hạn mô phỏng:** Byte WAL ở đây là kích thước JSON cộng phần cố định, không phải segment WAL 16 MB của Postgres. reclaim_wal là thao tác xóa dòng trong SQLite. Ngoài production, nên đặt thêm max_slot_wal_keep_size (file docker-compose tham khảo của bài để 2GB) và cảnh báo trên pg_replication_slots.

### M5 — Schema Evolution BACKWARD

**Code:** `check_schema_evolution_backward` trong [template.py](../../lab/src/template.py) — commit `[hash]`
**Lệnh kiểm tra:** `python lab/tools/test_lab.py lab/tests/autograder -k m5 -q` → `2 passed, 8 deselected in 0.01s`
**Log:** [lab/results/pytest-m5.txt](../../lab/results/pytest-m5.txt)

| Schema | Thay đổi so với bản trước | compatible | registered_version | breaking_fields / lý do |
|---|---|---|---|---|
| v1 | baseline | True | 1 | – |
| v2 | thêm cod_fee_vnd (int, không bắt buộc, default 0) | True | 2 | – |
| v3 | thêm customs_clearance_code (string, bắt buộc, không có default) | False | None | ['customs_clearance_code'], New required field 'customs_clearance_code' has no default; old records cannot be read |
| v4 | đổi cod_amount_vnd từ int sang string | False | None | ['cod_amount_vnd'], Field 'cod_amount_vnd' changed type int -> string |

Số version trong registry sau 4 lần thử: 2

**Giải thích:**
- BACKWARD: bên đọc dùng schema mới, bên ghi dữ liệu là producer cũ. Thường thì consumer được nâng cấp trước producer.
- so với v2 thì ở v3 consumer đọc một record cũ không có cod_fee_vnd → nó điền default 0 và chạy tiếp. Record cũ cũng không có customs_clearance_code → nhưng field này bắt buộc mà không có giá trị thay thế, nên consumer deserialize lỗi.
- phép SUM(cod_amount_vnd) dùng để đối soát COD nên nếu đổi thành string thì hàm sum bị lỗi
- v3 bị từ chối nên không được register_raw. Vì vậy get_latest_schema vẫn trả về v2, và v4 được so với v2. Version chỉ tăng khi schema được chấp nhận.

**Giới hạn mô phỏng:** đây là bộ quy tắc giản lược. Schema Registry thật (Avro) còn xét xóa field, kiểu được phép "nới rộng" như int → long, union với null, alias… nên không suy rộng kết quả này ra production.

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
