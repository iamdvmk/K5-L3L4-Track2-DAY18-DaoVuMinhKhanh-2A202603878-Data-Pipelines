# Báo cáo cá nhân — Lab 18

Đổi tên thành MSSV_HoTen.md. Thay hướng dẫn bằng phần trình bày của bạn; không dùng AI viết thay báo cáo hoặc tạo kết quả.

## 1. Thông tin

- Họ và tên: Đào Vũ Minh Khánh
- MSSV: 2A202603878
- Lớp: L3B
- Repo bài nộp: https://github.com/iamdvmk/K5-L3L4-Track2-DAY18-DaoVuMinhKhanh-2A202603878-Data-Pipelines
- Commit được nộp: 786f4e9
- Python, hệ điều hành và phiên bản dependency thực tế: Python 3.13.17, hệ điều hành Window, phiên bản dependency 8.4.2

## 2. Tóm tắt cách làm
 
**Luồng dữ liệu:** thay đổi ở bảng nguồn `cod_shipments` → WAL → replication slot → sự kiện CDC
(c/u/d + tombstone) + outbox → Kafka topic theo key → consumer ghi vào sink.
 
**Các checkpoint đã hoàn thành:**
- CP1: chứng minh log-based CDC tốt hơn batch polling (thấy hard delete, tombstone và trạng thái trung gian DELIVERY_FAILED)
- CP2: Tác dụng của bảng outbox nhằm tránh dual writing (order + outbox cùng commit/rollback, route theo `aggregateid`)
- CP3: Crash-and-Replay với bốn lượt đối chứng: merge không crash (golden), merge crash + replay, append không crash (baseline), append crash + replay
- CP4: Slot Hygiene (lag vượt ngưỡng khi connector dừng, phục hồi bằng heartbeat hoặc drop slot)
- CP5: Schema BACKWARD (chấp nhận v1, v2; từ chối v3, v4)

**Giới hạn mô phỏng:** toàn bộ chạy trong `pipeline_engine.py`: Postgres/WAL/slot là bảng SQLite in-memory, Kafka là
`LocalKafkaBroker` trong bộ nhớ (6 partition, offset lưu trong dict), Schema Registry là bộ quy tắc BACKWARD giản lược.
Không có Debezium, Kafka Connect hay mạng thật, nên kết quả chứng minh khái niệm chứ không đo hiệu năng hay độ bền production.

## 3. Kết quả và bằng chứng

- Code: [lab/src/template.py](../../lab/src/template.py) — commit nộp `[hash cuối]`
- Log tổng: [pytest-core.txt](../../lab/results/pytest-core.txt) (autograder M1–M5),
  [pytest-edge.txt](../../lab/results/pytest-edge.txt) (edge cases + FROZEN)
- Log từng milestone: [M1](../../lab/results/pytest-m1.txt) · [M2](../../lab/results/pytest-m2.txt) ·
  [M3](../../lab/results/pytest-m3.txt) · [M4](../../lab/results/pytest-m4.txt) · [M5](../../lab/results/pytest-m5.txt)
- `python lab/tools/check_frozen.py` → FROZEN OK: 17/17 protected files match.

| Milestone | Commit | Test | Kết quả chính |
|---|---|---|---|
| M1 Delete Visibility | 65e40d0 | 2/2 | batch 9 dòng, không thấy delete; CDC 15 sự kiện, có delete + tombstone |
| M2 Transactional Outbox | 7060b7f | 3/3 | thành công 1/1, lỗi 0/0; 3 event cùng partition 4 |
| M3 Crash-and-Replay | 7bceb57 | 2/2 | merge 5 dòng / 2.650.000 = golden; append 12 → 16 (+4 do replay) |
| M4 Slot Hygiene | 26c96e7 | 1/1 | lag 50.918 > 32.768; heartbeat → 0; drop → 0 |
| M5 Schema BACKWARD | 68d7681 | 2/2 | v1, v2 nhận; v3, v4 từ chối; registry còn 2 version |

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

**Code:** `check_schema_evolution_backward` trong [template.py](../../lab/src/template.py) — commit `68d7681`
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
 
**Quyết định:** trong `consume_batch_with_sink` (M3), ghi sink **trước**, commit offset **sau**, và chỉ commit một lần ở cuối batch
(offset cao nhất + 1 cho từng partition đã đọc). Kết hợp với sink kiểu merge (upsert theo `shipment_id`, có điều kiện `last_lsn`).
 
**Đầu vào / đầu ra:**
- Đầu vào: 14 message trong `logix_cod_events.jsonl` trên 6 partition, `crash_after_n=4`.
- Khi crash sau message thứ 4: 4 message đã vào sink nhưng chưa có offset nào được commit → lần chạy lại `poll_ordered_by_lsn` trả lại đủ 14 message từ offset 0.
- Đầu ra: merge vẫn ra 5 dòng / 2.650.000đ / SHA `f5f29671…` giống golden; append ra 16 dòng thay vì 12 (thừa đúng 4 dòng bị replay).
**Đánh đổi:**
- So với commit trước rồi ghi sink (at-most-once): nếu crash giữa chừng thì 4 message LSN 101–104 sẽ mất vĩnh viễn, mất luôn vận đơn LX-2003 và lần DELIVERY_FAILED. Với COD (tiền thật), mất dữ liệu tệ hơn trùng dữ liệu, nên em chọn at-least-once.
- Cái giá là có trùng lặp: đúng như lượt 4, nên sink **bắt buộc** phải idempotent. Append không dùng được cho bảng đối soát.
- Commit một lần ở cuối batch thì đơn giản nhưng cửa sổ replay lớn: crash ở message thứ 13 sẽ phải đọc lại 13 message. Commit thường xuyên hơn (mỗi N message) thì replay ít hơn nhưng tốn thêm lần ghi offset.
- Không chọn exactly-once (Kafka transactions + ghi offset chung transaction với sink) vì phức tạp hơn nhiều mà merge idempotent đã cho kết quả đúng.
**Production vs mô phỏng:**
- Production: offset lưu trong topic `__consumer_offsets`, consumer thường bật `enable.auto.commit` theo chu kỳ hoặc Kafka Connect tự commit sau `flush`; sink idempotent là JDBC sink `insert.mode=upsert` hoặc `MERGE` trong warehouse (như `dbt_fct_cod_settlement.sql` tham khảo dùng incremental/merge).
- Mô phỏng: offset là dict trong `LocalKafkaBroker`, crash là exception `SimulatedCrashError` chứ không phải tiến trình chết; điều kiện `last_lsn` và delete watermark nằm sẵn trong `CodSinkTable` của engine, em chỉ gọi đúng hàm theo `op`.
## 5. Khó khăn và cách xử lý
 
**1. Log pytest bị lưu sai encoding (UTF-16)**
- Hiện tượng: file `lab/results/pytest-m1.txt` ở commit CP1 (`65e40d0`) là UTF-16 LE có BOM (230 byte, GitHub hiển thị là file binary, không đọc được trên web).
- Tái hiện: trên Windows PowerShell 5.1 chạy `python lab/tools/test_lab.py lab/tests/autograder -k m1 -q > lab/results/pytest-m1.txt`, toán tử `>` mặc định ghi UTF-16.
- Sửa: chạy lại test và ghi bằng `... | Out-File -Encoding utf8 lab/results/pytest-m1.txt`. Ở commit CP2 (`7060b7f`) file còn 115 byte, mở được dạng text; các log m2–m5 sau đó đều dùng cách này.
- Kiểm tra lại: xem file trên GitHub hiển thị được nội dung `2 passed, 8 deselected`.
**2. Tombstone có `value=None`**
- Hiện tượng: trong luồng CDC (M1) và topic Kafka (M3), sau sự kiện delete của LX-DEL-001 / LX-2003 có một bản ghi tombstone với `value=None`; truy cập `e["value"]["op"]` sẽ gây `TypeError: 'NoneType' object is not subscriptable`.
- Sửa: M1 lọc bằng `isinstance(e["value"], dict)` trước khi đọc payload; M3 kiểm `if msg.value is not None` và bỏ qua tombstone nhưng vẫn tính vào `processed` và vẫn ghi nhận offset để commit.
- Kiểm tra lại: `test_edge_cases.py` → 5 passed; M1 đếm đúng 1 tombstone.
**3. Thứ tự tạo replication slot ở M1**
- Slot phải được tạo **trước** khi insert seed, nếu không WAL của các lệnh insert/update đầu không được slot giữ để đọc. Em đặt `create_replication_slot("logix_m1_slot", start_lsn=0)` ngay sau khi tạo `SourceDatabase()`, rồi kiểm tra `cdc_hop_statuses` đủ 4 trạng thái CREATED → IN_TRANSIT → DELIVERY_FAILED → COD_COLLECTED.
**4. M5: v4 phải so với v2, không phải v3**
- Ban đầu dễ nghĩ v4 so với bản thử liền trước (v3). Nhưng v3 bị từ chối nên không được `register_raw`; `get_latest_schema` vẫn trả về v2. Em kiểm tra lại bằng số version trong registry sau 4 lần thử = 2.
 
## 6. Tự đánh giá và sử dụng AI
 
**Đối chiếu RUBRIC**
 
| Tiêu chí | Điểm | Bằng chứng | Tự đánh giá |
|---|---:|---|---|
| CP1 / M1 — Delete Visibility | 15 | `65e40d0`, `pytest-m1.txt` 2 passed | Đạt: batch không thấy LX-DEL-001 và DELIVERY_FAILED; CDC có op='d', 1 tombstone, đủ 4 trạng thái |
| CP2 / M2 — Transactional Outbox | 20 | `7060b7f`, `pytest-m2.txt` 3 passed | Đạt: thành công 1/1 dòng, lỗi 0/0 dòng; topic, key, headers đúng |
| CP3 / M3 — Crash-and-Replay | 35 | `7bceb57`, `pytest-m3.txt` 2 passed | Đạt cả hai tiêu chí bắt buộc: merge = golden (5 dòng, 2.650.000đ, cùng SHA); append 12 → 16 |
| CP4 / M4 — Slot Hygiene | 15 | `26c96e7`, `pytest-m4.txt` 1 passed | Đạt: lag 50.918 > 32.768; heartbeat → 0; drop + reclaim → 0 |
| CP5 / M5 — Schema BACKWARD | 15 | `68d7681`, `pytest-m5.txt` 2 passed | Đạt: v1, v2 chấp nhận; v3, v4 từ chối kèm tên trường và lý do |
 
**Phần chưa đạt / còn thiếu so với SUBMISSION.md:**
- Không làm phần tham khảo Docker/dbt (không cộng điểm).
**Sử dụng AI**
- Công cụ: Claude
- Mục đích: hỏi khái niệm tombstone, replication slot, BACKWARD compatibility; gợi ý lỗi khi test fail.
- Tự kiểm chứng: tự chạy lại từng lệnh `-k m1`…`-k m5` và lưu log; tự cộng tay COD của 4 message LSN 101–104 = 3.050.000đ; tự tính 12 × (4.096 + 128 + JSON) = 50.918 byte; thử thêm crash@2 và crash@8 để thấy số dòng thừa của append thay đổi theo thời điểm crash còn merge giữ nguyên.

## 7. Tài liệu tham khảo

Liệt kê nguồn và phần tham khảo, hoặc ghi không dùng nguồn ngoài.
