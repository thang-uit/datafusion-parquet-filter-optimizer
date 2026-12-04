# Parquet Filter Optimizer for Apache DataFusion

Bộ lựa chọn vị trí lọc Parquet theo chi phí, triển khai bằng Rust qua API mở rộng
kế hoạch vật lý của DataFusion. Python chạy thực nghiệm và kiểm tra kết quả.
Notebook trình bày thời gian trả đủ kết quả, kế hoạch, quyết định và các trường hợp lỗi.

**Bản v4 giữ nguyên TPC-H SF30 và 12 truy vấn NYC Yellow Taxi tháng 2025-02.**
Xem [thiết kế v4](docs/optimizer-v4.md) và mở
[`03_Optimizer_v4_SF30.ipynb`](notebooks/03_Optimizer_v4_SF30.ipynb).
Kết quả: **11/12 câu Taxi có trung vị thấp hơn**, trong đó 5 câu giảm ít nhất
5% kèm khoảng bootstrap thuận lợi. TPC-H có 14/20 câu so sánh được thấp hơn,
Q17 giảm **57,91%**. T12 Taxi tăng 3,05%, Q18/Q21 TPC-H lỗi bộ nhớ tại 4 GiB.
Xem [toàn bộ kết quả và đối chứng batch](docs/results-v4.md), không chỉ các câu thắng.
V3 được giữ riêng trong [báo cáo lịch sử](docs/results.md).

V4 thử metadata trước, chỉ lấy mẫu khi lợi ích dự báo bù chi phí, mô hình hóa
selection theo run và chọn lô đọc theo working set. Chỉ upstream được loại
residual đã xác nhận exact. Không đổi câu SQL, decoder, số luồng hoặc giới hạn
RAM để tạo lợi thế cho phương án mới. Không gắn quyết định với mã truy vấn.

## Phiên bản và môi trường

Mốc kiểm tra 04/12/2026: DataFusion **56.0.0**, DuckDB **2.0.1**, PostgreSQL **19.0**.
DataFusion và DuckDB là stable mới nhất được kiểm tra khi dựng đợt đo. Máy chạy
là Mac Apple Silicon M2 Pro, RAM 16 GiB. Rust 1.99.0 và Python 3.13.

`Cargo.lock` và `requirements.lock.txt` khóa dependencies. SQL TPC-H lấy nguyên
từ DataFusion tag 56.0.0, đủ Q1–Q22. Manifest giữ số dòng, layout và SHA256 dữ liệu.
Không tự nâng phiên bản hoặc sinh dữ liệu khi xem notebook. Kiểm tra release
bằng `python scripts/check_versions.py`, nâng cấp cần đợt đo riêng.

## 1. Cài đặt

Cần Cargo/Rust và Python 3.13. Docker chỉ cần cho đối chứng PostgreSQL tùy chọn.
Trên Mac dùng Python Homebrew, không dùng Python 3.9 hệ thống.

```bash
python3.13 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.lock.txt
python -m pip install --no-deps -e .
cargo build --release --locked
python -m ipykernel install --user --name parquet-filter-lab --display-name "Parquet Filter Lab (Python 3.13)"
```

Chạy các lệnh ở thư mục repository. Không build hoặc chạy tác vụ nặng khác trong
lúc benchmark. Không thay môi trường giữa một đợt đo.

## 2. Chuẩn bị đúng bộ dữ liệu

Chỉ chạy khi chưa có dữ liệu. Lệnh từ chối ghi đè thư mục không trống. Nếu bị
ngắt, kiểm tra thư mục dở dang và chọn đường dẫn mới, không tự xóa bản đang có.

```bash
pfbench prepare-tpch --output data/tpch/sf-30 --scale 30
pfbench prepare-taxi --output data/taxi/2025-02 --months 2025-02
pfbench taxi-queries --month 2025-02 --output data/workloads/taxi-2025-02
```

TPC-H dùng `dbgen` của DuckDB 2.0.1, xuất Parquet ZSTD, yêu cầu 131072 dòng mỗi
row group. SF30 có **179.998.372 dòng lineitem**. NYC Taxi giữ nguyên tệp TLC,
3.577.543 chuyến của tháng 02/2025. SQL Taxi do dự án định nghĩa, không phải
workload chuẩn do TLC công bố. Hai mẫu lọc thời gian được gắn đúng tháng, giữ
nguyên ngày, giờ và cấu trúc truy vấn.

Nguồn Taxi: [TLC Trip Record Data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page).
SQL TPC-H có sẵn trong `benchmarks/tpch/queries`, không cần tải lại.

## 3. Chạy đối chứng v4

Chạy tuần tự hai lệnh, dùng output chưa tồn tại:

```bash
pfbench run --manifest data/tpch/sf-30/manifest.json --queries benchmarks/tpch/queries --output results/tpch-v4-new --strategies default adaptive batched --model configs/model-v4.json --repeats 7 --warmups 1 --threads 4 --memory-mib 4096 --timeout 180
pfbench run --manifest data/taxi/2025-02/manifest.json --queries data/workloads/taxi-2025-02 --output results/taxi-v4-new --strategies default adaptive batched --model configs/model-v4.json --repeats 15 --warmups 1 --threads 4 --memory-mib 1024 --timeout 60
```

| Phương án | Thực hiện |
|---|---|
| `default` | DataFusion 56.0.0 nguyên bản, mặc định release |
| `adaptive` | Quy tắc v4 của dự án, có tính chi phí lựa chọn |
| `batched` | DataFusion gốc, chỉ đặt session batch size 32768 |
| `previous` | Chạy lại binary/model v3 lưu riêng, ghi SHA256 |
| `on`, `off` | Luôn bật hoặc luôn tắt reader filter |
| `duckdb` | DuckDB đọc cùng Parquet |
| `postgres` | PostgreSQL đọc bảng native đã nạp riêng |

Để thêm `previous`, cần binary release v3 và model v3 đã lưu từ trước, truyền
`--previous-binary` và `--previous-model`. Không chỉ đổi nhãn binary hiện tại
thành v3. Bản v3 được khóa ở commit `0f4d97c`.

Mỗi lượt dùng process mới. Thứ tự phương án được xáo trộn trong từng lượt với
seed cố định. Có warmup, không xóa cache OS. `total_ms` gồm đăng ký bảng, lập kế
hoạch, metadata, lấy mẫu, lựa chọn và thực thi thu đủ kết quả. Không tính xuất
JSON hoặc vẽ hình. Mọi lượt đều được đối chiếu kết quả, lỗi và timeout giữ trong
JSONL. Q15 chạy cả tạo view, SELECT và xóa view.

`adaptive` chọn trước từng scan, chưa đổi chiến lược giữa chừng. Đọc thêm
[quy trình thực nghiệm](docs/benchmark-protocol.md), đặc biệt giới hạn RAM, cache
và khoảng bootstrap. Số câu có trung vị thấp hơn khác với số câu cải thiện rõ.

## 4. Xem notebook

Mở `notebooks/03_Optimizer_v4_SF30.ipynb` trong VSCode, chọn kernel
**Parquet Filter Lab (Python 3.13)**, chạy lần lượt các cell.

- `RUN_AGAIN=False` chỉ đọc kết quả đã lưu. Sau clone cần chạy thực nghiệm trước
  và trỏ `RUNS` tới output tương ứng vì dữ liệu/kết quả thô không đưa vào Git.
- `RUN_AGAIN=True` chạy lại SF30 và tháng Taxi đã chuẩn bị, tạo output có timestamp.
- Có đủ 22 câu TPC-H và 12 câu Taxi, bảng thời gian chính xác, biểu đồ và status.
- Có đối chứng batch và v3, bảng quyết định, counters và kế hoạch thực thi thật.
- Chi phí lấy mẫu được tách riêng nhưng vẫn nằm trong thời gian toàn truy vấn.
- Interrupt dừng worker. Timeout và lỗi bộ nhớ được hiển thị, không biến thành 0 ms.

Notebook 01 là lab ban đầu. Notebook 02 giữ kết quả v3, chặn chạy lại bằng core v4
để tránh gán sai phiên bản. Bản đã chạy có output nằm trong `results`, notebook
nguồn trong Git giữ sạch output.

## 5. Đối chứng PostgreSQL tùy chọn

```bash
pfbench postgres-start
pfbench load-postgres --manifest data/tpch/sf-30/manifest.json --schema tpch_sf30
export PFBENCH_PG_SCHEMA=tpch_sf30
pfbench run --manifest data/tpch/sf-30/manifest.json --queries benchmarks/tpch/queries --output results/tpch-postgres-new --strategies default adaptive duckdb postgres --model configs/model-v4.json --repeats 7 --threads 4 --memory-mib 4096
pfbench postgres-stop
```

Container `pfbench-postgres19` chỉ mở `127.0.0.1:55432`, cap 4 CPU/2 GiB RAM,
shared memory 512 MiB. Mật khẩu sinh ngẫu nhiên, lưu quyền 0600 trong
`data/postgres/connection.json`, không đưa vào Git. Dừng container không xóa data.
Có thể dùng server riêng qua `PFBENCH_PG_DSN`, không dùng database production.

PostgreSQL dùng bảng native và ANALYZE, không tự tạo index. `work_mem` là ngân
sách theo toán tử/worker, không tương đương engine RAM cap. Docker Linux và Mac
native cũng khác môi trường. Đây là so sánh cách triển khai bổ sung. Đối chứng
chính để đánh giá thuật toán v4 là DataFusion nguyên bản cùng executable.

## 6. Tổ chức mã

| Đường dẫn | Trách nhiệm |
|---|---|
| `crates/filter-cost/src/lib.rs` | Đặc trưng, chi phí, lựa chọn lọc và batch |
| `crates/filter-cost/src/dynamic.rs` | Chi phí bộ lọc động từ hash join |
| `crates/datafusion-filter/src/probe.rs` | Metadata, lấy mẫu có ngân sách, đo mask |
| `crates/datafusion-filter/src/metadata_estimate.rs` | NULL, miền khóa, nội suy thời gian và locality |
| `crates/datafusion-filter/src/batch.rs` | Đặt lô đọc theo working set |
| `crates/datafusion-filter/src/join_statistics.rs` | Ghép dynamic filter với join qua expression ID |
| `crates/datafusion-filter/src/optimizer.rs` | Physical rule, exact-filter cleanup, log quyết định |
| `crates/bench-cli/src/main.rs` | Nhúng DataFusion, timing, kế hoạch có metrics |
| `python/pfbench/datasets.py` | Dữ liệu, manifest, SQL Taxi theo tháng |
| `python/pfbench/experiments.py` | Worker tuần tự, timeout, đo lặp, kiểm tra đáp án |
| `python/pfbench/validation.py` | So sánh kiểu, NULL, duplicate và sai số cho phép |
| `python/pfbench/reporting.py` | Bảng, biểu đồ và kế hoạch trong notebook |
| `benchmarks/tpch/queries` | 22 SQL upstream có provenance |
| `benchmarks/taxi/queries` | 12 SQL Taxi hẹp/rộng, lọc thưa/dày |
| `configs/model-v4.json` | Hệ số và ngân sách hiện tại |
| `configs/model-default.json` | Hệ số lịch sử v3 |
| `docs/optimizer-v4.md` | Cơ chế, đối chứng và giới hạn v4 |
| `docs/results-v4.md` | Số liệu v4 đầy đủ, regression và ảnh hưởng batch |
| `docs/results/2026-12-04-v4` | Timing từng lượt và biểu đồ đã bỏ đường dẫn cá nhân |
| `docs/code-walkthrough.md` | Các hàm theo luồng từ notebook tới reader |
| `docs/benchmark-protocol.md` | Timing, cache, tài nguyên và tính đúng |

## 7. Kiểm tra

```bash
cargo fmt --all --check
cargo clippy --workspace --all-targets --release --locked -- -D warnings
cargo test --workspace --release --locked
python -m ruff check python tests scripts
python -m pytest -q
```

Rust kiểm tra mô hình chi phí, NULL, AND/OR, IN, LIMIT, aggregate, sampler song
song, dynamic filter và batch reader thực tế. Python kiểm tra duplicate, kiểu,
NULL, decimal AVG và việc gọi đúng binary cũ. Benchmark kiểm tra đáp án mọi lượt.

Hai example hiệu chỉnh thành phần dùng dữ liệu tổng hợp riêng, không tự sửa model:

```bash
cargo run -p datafusion-filter --example calibrate_lookup --release --locked
cargo run -p datafusion-filter --example calibrate_pipeline --release --locked
```

## Phạm vi kết luận

SF30 và Taxi tháng 02 đã được xem trong phát triển v4. Đo lại trên chúng là kiểm
chứng kỹ thuật trên workload đã biết. Cần dữ liệu và máy khác trước khi khẳng
định tổng quát. Hệ số, nội suy và ngân sách working set có giới hạn, chưa chứng
minh tối ưu toàn cục hoặc tính mới. Không quy toàn bộ speedup cho dự đoán chi
phí khi đối chứng chỉ đổi batch cũng đạt cải thiện.

Thảo luận liên quan: [DataFusion issue #22883](https://github.com/apache/datafusion/issues/22883).
Chưa tự gửi issue, pull request hoặc push upstream.

License: Apache-2.0. Xem `NOTICE` cho SQL sử dụng lại.
