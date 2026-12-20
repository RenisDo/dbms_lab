# Database Transaction Correctness Lab

**Evaluating Database Transaction Correctness Under Concurrency and Failure Conditions**
Bài tập lớn học phần Hệ quản trị cơ sở dữ liệu (INT3202 1), Trường Đại học Công nghệ – ĐHQGHN.

- **Nhóm:** 19
- **Giảng viên hướng dẫn:** TS. Nguyễn Thị Cẩm Vân

| Họ và tên | Mã sinh viên |
|---|---|
| Đinh Hồng Khanh | 22025516 |
| Đỗ Huy Hoàng | 24022792 |

## Tài liệu và kết quả

📁 **[Google Drive: báo cáo, phụ lục và kết quả chạy](https://drive.google.com/drive/folders/1v1ONIyiXFYBA-uIa-AUT_Lj8KfsxGTWD?usp=sharing)**


## Đề tài

Dùng một cơ sở dữ liệu thương mại điện tử, nhóm so sánh **PostgreSQL 18.7** và
**MySQL 8.4.13 (InnoDB)** qua ba câu hỏi:

| | Câu hỏi | Cách làm |
|---|---|---|
| **RQ1** | Overselling: hai khách cùng mua sản phẩm cuối cùng | Hai phiên giao dịch xen kẽ, thử các phương án: đọc rồi ghi, `UPDATE` có điều kiện, `SELECT … FOR UPDATE` |
| **RQ2** | Write skew: ràng buộc tổng tồn của hai kho | Chạy cùng kịch bản ở READ COMMITTED, REPEATABLE READ, SERIALIZABLE |
| **RQ3** | Phục hồi sau sự cố (crash recovery) | Kill máy chủ giữa lúc đang có giao dịch, đo giao dịch đã xác nhận bị mất, thời gian phục hồi và chi phí của các cấu hình độ bền |

RQ1 và RQ2 làm bằng tay qua hai phiên SQL song song; câu lệnh và ảnh chụp kết quả có trong báo cáo (Chương 3, mục 3.1–3.2).
Mã nguồn trong repo phục vụ RQ3.

## Cấu trúc repository

```text
dbms_lab/
├── ecommerce_database/              # CSDL mẫu gốc (dump PostgreSQL và MySQL)
├── ecommerce-recovery-lab-schema/   # Bảng và cột bổ sung cho thực nghiệm phục hồi + script reset/verify fixture
├── ecommerce-recovery-lab-phase2/   # Runner một worker, dừng tại failpoint (thực nghiệm ban đầu)
├── ecommerce-recovery-lab-phase3/   # Runner nhiều worker theo worker plan CSV (thực nghiệm ban đầu)
├── ecommerce-lab-phase3-results.zip # Log và snapshot của các batch phase3
├── recovery-bench/                  # Script chạy tự động, dùng cho kết quả chính của RQ3
└── docs/superpowers/                # Bản kế hoạch thiết kế recovery-bench
```

### `ecommerce_database/`
Dump `ecommerce-postgres.sql` và `ecommerce-mysql.sql` của CSDL mẫu (người dùng, sản phẩm, kho, đơn hàng,
thanh toán, mã giảm giá…). Cả hai hệ quản trị dùng cùng dữ liệu này.

### `ecommerce-recovery-lab-schema/`
Script SQL cho từng engine (`postgresql/`, `mysql/`):
- `01_schema_setup.sql`: thêm bộ đếm cho coupon (`reserved_count`, `used_count`), các bảng
  `coupon_redemptions`, `inventory_reservations`, `recovery_lab_fixture`, khoá idempotency
  `orders.client_request_id`, và fixture riêng cho thực nghiệm.
- `02_reset_fixture.sql`: đưa fixture về trạng thái ban đầu trước mỗi lần chạy.
- `03_verify_fixture.sql`: truy vấn chỉ đọc để kiểm tra trạng thái fixture.

### `ecommerce-recovery-lab-phase2/` và `ecommerce-recovery-lab-phase3/` (thực nghiệm ban đầu)
Cài đặt hai giao dịch nghiệp vụ bằng Python, chạy ngoài DBMS:
- **T1 – Đặt hàng:** tạo đơn `pending`, thêm `order_items`, giữ tồn kho, giữ coupon.
- **T2 – Thanh toán:** ghi payment, chuyển tồn giữ thành đã bán, coupon thành đã dùng, đơn thành `paid`.

Có 12 failpoint (6 trong T1, 6 trong T2). Worker dừng tại failpoint, người chạy tự crash máy chủ, khởi động lại,
rồi lệnh `verify` đối chiếu trạng thái sau phục hồi với kỳ vọng.
- **phase2:** một worker, từng failpoint.
- **phase3:** nhiều worker (12 → 1000) theo `configs/worker_plan_*.csv`. Mỗi worker là một tiến trình với fixture riêng,
  có start barrier, snapshot trước và sau crash, ghi mốc thời gian phục hồi (`recovery_timeline.py`),
  và so sánh PostgreSQL với MySQL (`compare_metrics.py`).

### `recovery-bench/` (kết quả chính của RQ3)
Script viết lại để khắc phục hạn chế của phase3. PostgreSQL và MySQL chạy trong Docker. Controller Python chạy trên host.

| Thành phần | Vai trò |
|---|---|
| `bench/snapshot.py` | Tạo snapshot (dữ liệu + fixture benchmark) và khôi phục trước mỗi run |
| `bench/docker_ctl.py` | Bật/tắt container, `docker kill -s KILL` để gây crash |
| `bench/workloads/` | **W1** checkout liên tục (tới 1 000 kết nối); **W2** giao dịch lớn đang dở lúc crash; **W3** crash khi lượng WAL/redo đạt ngưỡng (0,5 / 2 / 6 GB) |
| `bench/workers.py`, `bench/ledger.py` | Chạy worker; mỗi tiến trình ghi sổ JSONL với dấu thời gian ns cho từng giao dịch |
| `bench/probe.py` | Thăm dò mỗi 50 ms: thời điểm DB nhận kết nối và thời điểm dòng bị khoá dùng lại được |
| `bench/verify.py`, `bench/checks.py` | Đối chiếu sổ với CSDL sau phục hồi: `OK_DURABLE`, `LOST_ACKED`, `INFLIGHT_*`, `PARTIAL`… và 3 bất biến toàn cục |
| `bench/logparse.py` | Đọc log DB để lấy thời gian pha redo và rollback |
| `bench/stats.py` | Đo CPU, RAM, I/O của container và client theo từng pha |
| `bench/matrix.py` | Chạy ma trận cấu hình từ YAML, trộn thứ tự với seed cố định, tiếp tục được khi gián đoạn |
| `bench/summary.py`, `bench/report.py` | Gộp các run thành `summary.csv`, sinh bảng và biểu đồ |
| `configs/matrix_*.yaml` | `smoke` (~16 run), `full` (226 run, ~7 giờ), `os` (crash tầng hệ điều hành) |
| `sql/*/bench_setup.sql` | Dữ liệu cho benchmark: restock, 9 999 coupon, bảng `bench_stock` 1 triệu dòng |
| `tests/` | 46 test (unit và integration với Docker) |
| `report/` | Script vẽ hình cho báo cáo và slide |

Các profile độ bền được so sánh (`bench/config.py`):

| Profile | PostgreSQL | MySQL (InnoDB) |
|---|---|---|
| `durable` | `fsync=on`, `synchronous_commit=on` | `innodb_flush_log_at_trx_commit=1`, `sync_binlog=1` |
| `relaxed` | `synchronous_commit=off` | `innodb_flush_log_at_trx_commit=2`, `sync_binlog=0` |
| `unsafe` | `fsync=off`, `synchronous_commit=off`, `full_page_writes=off` | `innodb_flush_log_at_trx_commit=0`, doublewrite `OFF` |
| `nofpw` (W3) | như `durable` nhưng `full_page_writes=off` | như `durable` nhưng doublewrite `OFF` |

