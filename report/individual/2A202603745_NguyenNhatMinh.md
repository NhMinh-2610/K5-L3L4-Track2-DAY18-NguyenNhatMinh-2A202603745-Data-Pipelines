# Báo cáo cá nhân — Lab 18: Data Pipelines

## 1. Thông tin và phiên bản bằng chứng

- Họ và tên: Nguyễn Nhật Minh.
- MSSV: 2A202603745.
- Lớp/phòng: 3B/H202; chương trình K5 · L3/L4 · Track2.
- Repo bài nộp: [K5-L3L4-Track2-DAY18-NguyenNhatMinh-2A202603745-Data-Pipelines](https://github.com/NhMinh-2610/K5-L3L4-Track2-DAY18-NguyenNhatMinh-2A202603745-Data-Pipelines).
- Ngày kiểm chứng: 02/12/2026, múi giờ GMT+7.
- Môi trường: Python 3.13.7, Windows 11 (`Windows-11-10.0.26200-SP0`), `pytest==8.4.2` trong `.venv`, theo dependency của đề.
- Commit nền trước lượt hoàn thiện: `a48b062756478b15f392eddf489dfef4789abcc8`. Phiên bản bài làm và bằng chứng được lưu trong commit chứa báo cáo này; dùng `git log -1 --format=%H -- report/individual/2A202603745_NguyenNhatMinh.md` để lấy hash commit tương ứng. Việc nộp link trên LMS do học viên thực hiện riêng.
- SHA-256 code `lab/src/template.py` tạo bằng chứng: `55403343f4ce1bd364c570896b2c8c8562453bbd9df38c247227342f378b66e4`. Metadata trong [lab-evidence.json](../../lab/results/lab-evidence.json) lưu thời gian UTC, môi trường và hash code, dữ liệu, manifest.

Bản trình bày kỹ thuật được Codex hỗ trợ soạn từ code và kết quả chạy thực tế. Học viên cần tự đọc, kiểm chứng và diễn đạt lại phần giải thích trước khi dùng làm báo cáo cá nhân theo quy định của lớp; phạm vi AI được khai ở mục 6.

## 2. Tóm tắt cách làm

[template.py](../../lab/src/template.py) giữ nguyên tên và chữ ký bảy hàm M1–M5. M1 đối chiếu batch với lịch sử CDC. M2 ghi vận đơn và outbox trong một transaction rồi định tuyến theo aggregate. M3 ghi sink trước commit offset và chạy bốn đối chứng độc lập. M4 đo WAL khi connector dừng rồi phục hồi bằng heartbeat và drop slot. M5 chỉ đăng ký schema tương thích với bộ quy tắc BACKWARD của bài.

Tùy chọn `--evidence-dir` tái tạo bằng chứng bằng chính các hàm bài làm, gồm rollback M2 và cả v1–v4 ở M5. Các số liệu đích không được gán cứng vào kết quả. Các kết nối SQLite tạo trong phần diễn tập được đóng sau khi dùng.

SQLite trong RAM, WAL, slot, broker Kafka và registry là mô hình giảng dạy. Bài không vận hành PostgreSQL/Kafka/Debezium thật và không chứng minh khả năng chịu lỗi của một cụm production.

## 3. Kết quả và bằng chứng

### Lệnh tái hiện và tự kiểm

Chạy từ root repo bằng PowerShell, dùng Python trong `.venv` để có đúng `pytest==8.4.2`:

```powershell
.venv/Scripts/python.exe lab/tools/check_frozen.py
.venv/Scripts/python.exe lab/src/template.py --evidence-dir lab/results
.venv/Scripts/python.exe lab/tools/test_lab.py lab/tests/autograder -q
.venv/Scripts/python.exe lab/tools/test_lab.py lab/tests/test_edge_cases.py lab/tests/test_frozen.py -q
.venv/Scripts/python.exe lab/tools/test_lab.py lab/tests/test_content_scope.py -q
```

| Kiểm tra | Kết quả thực tế | Bằng chứng |
|---|---|---|
| FROZEN | 17/17 file khớp manifest | [frozen.txt](../../lab/results/frozen.txt) |
| Smoke M1–M5 | Hoàn tất, exit code 0 | [smoke.txt](../../lab/results/smoke.txt) |
| Core M1–M5 | 10 passed | [pytest-core.txt](../../lab/results/pytest-core.txt) |
| Edge cases và FROZEN | 18 passed | [pytest-edge.txt](../../lab/results/pytest-edge.txt) |
| Nội dung package | 5 passed | [pytest-content.txt](../../lab/results/pytest-content.txt) |

Log được lưu trực tiếp từ stdout/stderr bằng `Tee-Object`, không sửa tay. Cả ba lệnh pytest có exit code 0. Tổng cộng 33 test đạt; điểm còn phụ thuộc đánh giá code, bằng chứng và vấn đáp của TA.

### M1 — Delete Visibility (15 điểm)

`run_delete_visibility_drill` tạo slot tại LSN 0 trước khi nạp 10 vận đơn, cập nhật `LX-HOP-001` qua ba trạng thái và xóa cứng `LX-DEL-001`.

| Quan sát | Kết quả |
|---|---|
| Batch cuối | 9 vận đơn; không có `LX-DEL-001` |
| Batch thấy `DELIVERY_FAILED` | `False` |
| Delete của `LX-DEL-001` | 1 sự kiện `op='d'`, LSN 14, `before.shipment_id='LX-DEL-001'`, `after=None` |
| Tombstone của `LX-DEL-001` | 1 sự kiện `value=None` |
| Lịch sử CDC của `LX-HOP-001` | `CREATED → IN_TRANSIT → DELIVERY_FAILED → COD_COLLECTED` |

Batch đọc trạng thái hiện tại nên mất dấu dòng đã xóa và trạng thái trung gian. CDC giữ lịch sử WAL; delete chứa ảnh trước khi xóa, còn tombstone không có payload và phải được kiểm tra trước khi truy cập `op` hoặc `after`.

Bằng chứng: phần `m1` trong [lab-evidence.json](../../lab/results/lab-evidence.json), hai test M1 trong core. Chạy riêng bằng `-k m1 -q`.

### M2 — Transactional Outbox (20 điểm)

Hai lần ghi nằm trong cùng `with db.transaction():`. Khi `fail_after_order=True`, `RuntimeError` được ném giữa hai lần ghi, làm rollback và truyền lỗi ra bên gọi.

| Tình huống độc lập | `cod_shipments` | `outbox_events` | Kết quả |
|---|---:|---:|---|
| Ghi thành công | 1 | 1 | Trả về `True` |
| Lỗi sau ghi vận đơn | 0 | 0 | Bắt được `RuntimeError` |

Router parse payload JSON thành dictionary. Bản ghi smoke được gửi tới topic `logix.outbox.event.Shipment`, key `LX-SMOKE-1`, partition `2`, headers `event_id='evt-smoke-1'` và `event_type='ShipmentCreated'`.

Cùng aggregate ID làm key đưa các sự kiện của một vận đơn vào cùng partition khi cấu hình partition không đổi. Test M2 còn gửi ba trạng thái của `LX-KEY-99`, kiểm cùng topic/key/partition và đúng thứ tự giá trị. Điều này không chứng minh thứ tự toàn cục giữa mọi partition của Kafka thực. Transaction bảo đảm dữ liệu nghiệp vụ và ý định phát sự kiện cùng commit/rollback; consumer vẫn cần chịu được việc nhận lại sự kiện.

Bằng chứng: phần `m2` trong [lab-evidence.json](../../lab/results/lab-evidence.json), [smoke.txt](../../lab/results/smoke.txt), ba test core M2 (`-k m2 -q`).

### M3 — Crash-and-Replay Proof (35 điểm)

Mỗi đối chứng tạo broker, offsets và sink mới; topic `logix.public.cod_shipments` có 6 partition. Đầu vào có 14 thông điệp: 12 create/update, một delete và một tombstone; có duplicate retry của `LX-2002` tại LSN 109.

Consumer gọi `poll_ordered_by_lsn`, ghi sink trước và chỉ commit sau khi cả batch hoàn tất. Mỗi partition commit offset lớn nhất đã chạm cộng 1. Crash sau thông điệp thứ 4 xảy ra sau ghi sink nhưng trước mọi commit offset của batch. Replay giữ nguyên broker/group/sink của lượt crash và đọc lại các thông điệp chưa commit.

| Lượt đối chứng | Số dòng | Tổng COD (VND) | SHA-256 |
|---|---:|---:|---|
| Merge không crash — golden | 5 | 2.650.000 | `f5f296713454475e004e49ab7498628792136ceb80a7d33386b326610398fa56` |
| Merge crash sau 4 thông điệp rồi replay | 5 | 2.650.000 | `f5f296713454475e004e49ab7498628792136ceb80a7d33386b326610398fa56` |
| Append không crash — baseline | 12 | 7.850.000 | `36500a95a427a657bf933683aac3d732066c0058c726718eccfc95d3eb9b17a9` |
| Append crash sau 4 thông điệp rồi replay | 16 | 10.900.000 | `dee53df504e0ee3aac0a9cf1693b59cbd8e6546148a0b3c4fa2dfb324e94b65b` |

`merge_matches_golden=True`, `append_corrupted=True`, `replay_extra_rows=4`.

**Phân biệt nguyên nhân sai lệch:** Append không crash đã nhiều hơn golden 7 dòng và 5.200.000 VND vì giữ lịch sử cập nhật, duplicate retry và không xóa dòng cũ khi nhận delete. Riêng replay làm append tăng thêm 4 dòng và 3.050.000 VND so với append baseline. Bốn thông điệp đầu có COD lần lượt 500.000, 850.000, 1.200.000 và 500.000 VND. Không quy toàn bộ chênh lệch append/golden cho crash.

Merge upsert theo `shipment_id`, truyền LSN để engine không cho sự kiện cũ ghi đè trạng thái mới. Delete truyền LSN để engine giữ dấu xóa, chặn sự kiện cũ/cùng LSN làm sống lại dòng. Tombstone không ghi sink nhưng vẫn được đếm và commit offset khi batch thành công.

Engine tính SHA-256 trên snapshot sắp xếp ổn định, serialize JSON với thứ tự key và dấu phân cách cố định; snapshot có cả `last_lsn`. So count, tổng COD và checksum cùng lúc giúp phát hiện khác biệt nội dung. Tổng COD của bài cộng mọi dòng còn trong sink, không lọc riêng trạng thái `COD_COLLECTED`.

Bằng chứng: [m3-proof.json](../../lab/results/m3-proof.json), phần `m3` trong [lab-evidence.json](../../lab/results/lab-evidence.json), hai test core M3 và các test biên về tombstone-only, crash sớm/muộn, LSN cũ, dấu xóa và append baseline. Test crash sớm/muộn chạy hai proof độc lập ở mốc 2 và 8, không phải hai crash nối tiếp trên cùng sink.

### M4 — Replication Slot Hygiene (15 điểm)

Tạo slot `logix_cod_slot` tại LSN 0, pause connector, ghi 12 noise event với tải bổ sung 4.096 byte/event. `audit_noise` nằm ngoài publication nhưng vẫn sinh WAL cần giữ.

| Phép đo | Kết quả |
|---|---:|
| Ngưỡng cảnh báo | 32.768 byte |
| Lag khi pause | 50.918 byte |
| `alert_triggered` | `True` |
| Lag sau resume và heartbeat | 0 byte |
| Retained WAL sau drop slot và reclaim | 0 byte |

Lag gồm tải noise và overhead envelope nên lớn hơn `12 × 4.096` byte. Heartbeat tiến vị trí đã xác nhận sau khi resume; lag bằng 0 không đồng nghĩa WAL đã được thu hồi. Drop slot rồi reclaim mới đưa retained WAL về 0. Drop slot làm mất vị trí tiếp tục của lượt CDC đó, nên chỉ dùng khi có kế hoạch dừng/tái khởi tạo phù hợp.

Bằng chứng: phần `m4` trong [lab-evidence.json](../../lab/results/lab-evidence.json), [smoke.txt](../../lab/results/smoke.txt), test core M4 (`-k m4 -q`).

### M5 — Schema Evolution BACKWARD (15 điểm)

Các ứng viên được xét tuần tự với schema mới nhất đã đăng ký của subject `logix.public.cod_shipments-value`.

| Ứng viên | Compatible | Registered version | Trường/lý do |
|---|---|---|---|
| v1 baseline | `True` | 1 | Subject chưa có schema |
| v2 additive | `True` | 2 | Thêm `cod_fee_vnd` có default `0` |
| v3 required thiếu default | `False` | `None` | `customs_clearance_code`: `New required field customs_clearance_code has no default` |
| v4 đổi type | `False` | `None` | `cod_amount_vnd`: `Field cod_amount_vnd changes type from int to string` |

Registry chỉ có 2 version được chấp nhận. v4 được so với v2 vì v3 đã bị từ chối. Kiểm tra sự có mặt của key `default` thay vì truthiness để không loại nhầm default `0` hoặc `None`.

BACKWARD ở đây xét reader mới đọc dữ liệu writer cũ theo bộ luật giản lược của đề; không triển khai đầy đủ Avro, union, alias hoặc transitive compatibility với mọi version lịch sử.

Bằng chứng: phần `m5` trong [lab-evidence.json](../../lab/results/lab-evidence.json), [smoke.txt](../../lab/results/smoke.txt), hai test core M5 (`-k m5 -q`).

### S1 — Docker/dbt tham khảo, không cộng điểm

Đã đọc [các file Docker/dbt](../../docs/references/docker); không chạy cụm Docker/dbt và không coi cấu hình là bằng chứng triển khai thành công.

- Compose khai báo PostgreSQL 18 với `wal_level=logical`, `max_wal_senders=10`, `max_replication_slots=10`, `max_slot_wal_keep_size=2GB`. Kafka dùng KRaft, vai trò `broker,controller`, không khai báo ZooKeeper.
- Connector có `topic.prefix='logix'`, `plugin.name='pgoutput'`, slot `logix_cod_slot`, publication `logix_pub`, include shipments/outbox/heartbeat. Publication filter và slot tương ứng mô hình engine; noise không thuộc tập bảng CDC.
- `tombstones.on.delete='true'` tương ứng M1/M3. Heartbeat interval 30.000 ms và action query cập nhật bảng heartbeat; engine chỉ phát heartbeat khi gọi hàm, không tự lập lịch nền.
- `signal.data.collection='public.debezium_signal'` khai báo kênh tín hiệu DBLog, chunk size snapshot 1.024; core không triển khai hai cơ chế thật này.
- EventRouter lấy `aggregateid` làm key, `aggregatetype` để route tới `logix.outbox.event.${routedByValue}`. Predicate chỉ áp dụng SMT cho topic outbox. Headers Python tuân theo contract của bài; không khẳng định cấu hình connector đã ánh xạ headers hoàn toàn tương đương.

Model dbt chọn `on_schema_change='append_new_columns'` để bổ sung cột mới ở bảng incremental theo hướng additive; cấu hình này không thay thế bộ kiểm M5. `where op is not null` loại tombstone trước khi `row_number()` chọn bản ghi mới nhất theo shipment, LSN và timestamp. `unique_key='shipment_id'` cùng merge hợp nhất kết quả đã khử trùng lặp; delete ở model thành `is_deleted`/`DELETED`, khác xóa vật lý và dấu xóa trong sink Python.

## 4. Quyết định kỹ thuật

1. **Ghi sink trước, commit offset sau toàn batch:** giữ at-least-once và tái hiện đúng cửa sổ crash. Đổi lại sink phải chịu được ghi lặp; batch lớn làm tăng khối lượng replay khi lỗi.
2. **Merge theo khóa nghiệp vụ và LSN:** dùng API upsert/delete của engine để tận dụng kiểm soát thứ tự và dấu xóa. Append phù hợp lưu lịch sử nhưng không thể xem trực tiếp như bảng trạng thái hiện tại.
3. **Bốn đối chứng độc lập:** mỗi lượt có broker/sink mới; riêng crash và replay trong một lượt giữ cùng broker/group/sink. Append baseline tách ảnh hưởng kiểu sink khỏi phần tăng thêm do replay.
4. **Bằng chứng sinh từ chương trình:** JSON ghi số đo và hash, log pytest lưu trực tiếp output thực. Thời gian metadata thay đổi giữa các lần chạy; kết quả xác định M3 trên cùng đầu vào phải giữ nguyên. Hash local không thay đối chiếu bản đề tin cậy của TA.

## 5. Khó khăn và cách xử lý

| Phát hiện thực tế | Cách xử lý | Kiểm chứng |
|---|---|---|
| Báo cáo ban đầu còn hướng dẫn, thiếu diễn giải và bốn đối chứng M3 | Bổ sung kết quả đo, nguồn bằng chứng và tách sai lệch baseline/replay | Đối chiếu số trong JSON và báo cáo |
| Python hệ thống có `pytest 9.2.0`, khác dependency khóa `8.4.2` | Dùng `.venv/Scripts/python.exe` cho mọi lượt kiểm tra | Metadata ghi `pytest 8.4.2`; 33 test đạt |
| Smoke cũ chỉ hiển thị commit thành công M2 và v1 M5 | Bổ sung đo rollback/routing và thử v1–v4; thêm xuất JSON | Rollback 0/0, v3/v4 có trường và lý do cụ thể |
| So append/golden dễ quy sai toàn bộ độ lệch cho replay | Dùng append không crash làm đối chứng | Replay tăng đúng 4 dòng, 3.050.000 VND |

Không ghi nhận lỗi chức năng hoặc FROZEN trong lượt này; không dựng lịch sử lỗi hoặc commit milestone không có bằng chứng.

## 6. Tự đánh giá và sử dụng AI

| Checkpoint | Điểm rubric đối chiếu | Bằng chứng hiện có |
|---|---:|---|
| CP0 | Không cộng điểm | Đúng dependency; smoke xong; FROZEN 17/17 |
| CP1/M1 | 15 | Batch mất delete/trạng thái trung gian; CDC giữ đủ lịch sử |
| CP2/M2 | 20 | Commit 1/1, rollback 0/0, routing đúng contract |
| CP3/M3 | 35 | Merge khớp count/tổng/hash; append baseline 12, replay 16 |
| CP4/M4 | 15 | Lag vượt ngưỡng; heartbeat 0; drop/reclaim 0 |
| CP5/M5 | 15 | v1/v2 được chấp nhận, v3/v4 bị từ chối; 2 version đăng ký |
| Tổng tiêu chí kỹ thuật đã có bằng chứng | 100 | Tự đối chiếu, không phải điểm TA đã chấm |

**Công cụ AI:** OpenAI Codex được sử dụng để đọc yêu cầu, rà soát code M1–M5, chạy test, bổ sung bằng chứng và hỗ trợ viết báo cáo. Số liệu và log lấy từ thực thi thực tế, không sử dụng lời giải supporter hoặc chỉnh sửa dữ liệu, engine, test để vượt qua chấm điểm.
## 7. Tài liệu tham khảo

Chỉ dùng tài liệu và mã nguồn trong repo cho lượt hoàn thiện này:

- [README](../../README.md), [hướng dẫn](../../docs/student_guide.md), [bài tập](../../docs/exercises.md): contract và cách tự kiểm.
- [Rubric](../../docs/RUBRIC.md), [quy định](../../docs/RULES.md), [cách nộp](../../docs/SUBMISSION.md): tiêu chí, phạm vi sửa và sản phẩm nộp.
- [pipeline_engine.py](../../lab/src/pipeline_engine.py): API transaction, WAL/slot, broker, sink và registry; chỉ đọc.
- [Bộ kiểm thử](../../lab/tests): kiểm chứng core, trường hợp biên và tính toàn vẹn; giữ nguyên.
- [Phạm vi mô phỏng](../../docs/references/README.md), [Docker/dbt](../../docs/references/docker): đối chiếu S1, chỉ đọc.
- [lab-evidence.json](../../lab/results/lab-evidence.json), [m3-proof.json](../../lab/results/m3-proof.json), [các log](../../lab/results): bằng chứng chạy thực tế.
