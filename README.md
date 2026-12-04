# Parquet Filter Optimizer for Apache DataFusion

Nghiên cứu lựa chọn vị trí lọc Parquet theo chi phí, triển khai bằng Rust và đánh
giá bằng TPC-H cùng NYC Yellow Taxi. Notebook trình bày số liệu chạy thật, kế hoạch
thực thi và quyết định của từng phép quét.

**Trạng thái:** đã chạy kiểm chứng TPC-H SF30 và Taxi tháng 2025-02 bằng mô hình
khóa sau giai đoạn phát triển. Có cải thiện trên một số truy vấn, đồng thời có
regression và truy vấn thiếu bộ nhớ. Chưa tuyên bố tối ưu toàn cục hay tính mới.

**Bản đang phát triển: v4, giữ nguyên SF30.** Xem
[thiết kế và đối chứng từng thành phần](docs/optimizer-v4.md), mở
`notebooks/03_Optimizer_v4_SF30.ipynb` để đọc số liệu hoặc chạy lại bản mới.

Kết quả lịch sử **v3** so với DataFusion 56.0.0: **Q17 SF30 nhanh hơn 2,38×**, Taxi
**T09 1,33×**, **T10 1,41×**, đã tính chi phí lựa chọn. T12 Taxi chậm hơn khoảng
6,5%. Xem [kết quả, toàn bộ bảng số liệu và giới hạn](docs/results.md).

## Phiên bản và môi trường

Mốc kiểm tra 04/12/2026: DataFusion **56.0.0**, DuckDB **2.0.1**, PostgreSQL **19.0**.
DataFusion và DuckDB là stable mới nhất được kiểm tra khi dựng dự án. PostgreSQL
Docker image được khóa bằng digest. Rust 1.99.0, Python 3.13 trên macOS Apple Silicon.

- Rust dependencies được khóa trong `Cargo.lock`.
- Python dependencies được khóa trong `requirements.lock.txt`.
- SQL TPC-H lấy nguyên từ DataFusion tag 56.0.0, đủ Q1–Q22, có checksum.
- Taxi giữ nguyên tệp TLC và ghi checksum trong manifest.
- Không tự nâng phiên bản khi chạy notebook. Kiểm tra phiên bản mới bằng
  `python scripts/check_versions.py`, sau đó lập đợt đo mới nếu nâng cấp.

## 1. Cài đặt

Cần Rust/Cargo, Python 3.13. Docker chỉ cần khi chạy PostgreSQL.
Trên Mac, dùng Python Homebrew thay vì Python 3.9 hệ thống.

```bash
python3.13 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.lock.txt
python -m pip install --no-deps -e .
cargo build --release --locked
python -m ipykernel install --user --name parquet-filter-lab --display-name "Parquet Filter Lab (Python 3.13)"
```

Nếu vừa clone trước khi có lock Python hoặc chủ động cập nhật môi trường phát
triển, dùng `python -m pip install -e '.[dev]'` rồi tạo lock mới cho đợt đo mới.
Không thay môi trường giữa một đợt thực nghiệm.

## 2. Mở notebook

Mở **`notebooks/03_Optimizer_v4_SF30.ipynb`** trong VSCode, chọn kernel
**Parquet Filter Lab (Python 3.13)**, rồi chạy lần lượt các cell.

Notebook 03 giữ SF30 và Taxi tháng 2025-02. Mặc định chỉ đọc kết quả lưu sẵn,
`RUN_AGAIN=True` tạo một đợt đo mới. Cần chuẩn bị dữ liệu và build trước.
Notebook 01 là lab phát triển ban đầu với cấu hình dưới đây. Notebook 02 giữ
kết quả lịch sử v3, không chạy mã v4 để thay thế các số đo v3.

- Mặc định SF1 để kiểm tra phát triển, Taxi tháng 2025-01, 7 lượt đo và 1 warmup.
- Cell chuẩn bị chỉ tải/sinh dữ liệu khi chưa có manifest.
- `INCLUDE_POSTGRES` điều khiển nhóm đối chứng PostgreSQL.
  Chạy `pfbench postgres-start` trước, rồi đổi giá trị này thành `True` nếu cần.
- Biểu đồ chính dùng tím, xám, xanh olive và hồng, có nhãn và khoảng biến động.
- Bảng status giữ lỗi, timeout và mismatch. Bảng quyết định giải thích lựa chọn.
- Kế hoạch thật của các engine được hiển thị cạnh nhau.
- Nút Interrupt dừng worker đang chạy, timeout được ghi lại thay vì chạy vô hạn.
- Kết quả và biểu đồ lưu trong `results/<timestamp>/`, không ghi vào Git.

SF0.1 không phải scale dùng cho kết quả TPC chuẩn. Đổi `SCALE=10`/`30` sau khi
đã chuẩn bị dung lượng và giới hạn tài nguyên phù hợp. Không bấm Run All với SF30
nếu chưa muốn sinh và xử lý dữ liệu lớn.

Notebook **`notebooks/02_SF30_Validation.ipynb`** đọc kết quả SF30 và tháng Taxi
chưa dùng để chỉnh mô hình. `RUN_AGAIN=False` xem số liệu đã lưu. Đặt thành `True`
để tạo đợt đo mới, giữ nguyên dữ liệu và các kết quả cũ.

## 3. Chuẩn bị dữ liệu từ terminal

```bash
pfbench prepare-tpch --output data/tpch/sf-0.1 --scale 0.1
pfbench prepare-taxi --output data/taxi/2025-01 --months 2025-01
pfbench taxi-queries --month 2025-01 --output data/workloads/taxi-2025-01
```

Dữ liệu được từ chối ghi đè nếu thư mục không trống. Nếu bước chuẩn bị bị ngắt,
kiểm tra thư mục dở dang và chọn thư mục mới để chạy lại. Không tự xóa dữ liệu.

TPC-H dùng `dbgen` trong DuckDB 2.0.1, xuất Parquet ZSTD với row group yêu cầu
131072 dòng. Manifest ghi generator, số dòng, số row group, dung lượng và SHA256.
SQL đã có trong repository. Chỉ khi cần tải lại vào thư mục MỚI:

```bash
pfbench fetch-tpch-queries --output benchmarks/tpch/queries-new
```

Chuẩn bị scale nghiên cứu bằng lệnh riêng, không dùng số liệu giả để thay thế:

```bash
pfbench prepare-tpch --output data/tpch/sf-10 --scale 10
pfbench prepare-tpch --output data/tpch/sf-30 --scale 30
pfbench prepare-taxi --output data/taxi/2025-02 --months 2025-02
pfbench taxi-queries --month 2025-02 --output data/workloads/taxi-2025-02
```

Nguồn Taxi: https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page

## 4. Chạy đối chứng DataFusion và DuckDB

```bash
pfbench run --manifest data/tpch/sf-0.1/manifest.json --queries benchmarks/tpch/queries --output results/tpch-run01 --strategies default on off adaptive duckdb --repeats 7 --warmups 1
pfbench run --manifest data/taxi/2025-01/manifest.json --queries data/workloads/taxi-2025-01 --output results/taxi-run01 --strategies default on off adaptive duckdb --repeats 7 --warmups 1
```

Hai lệnh chạy lần lượt. Không chạy benchmark đồng thời với build, sinh dữ liệu
hoặc benchmark khác. `--threads 4`, `--memory-mib 1024`, `--timeout 300` là mặc định.
`--model configs/model-v4.json` khóa hệ số v4 vào metadata của đợt đo. Đây cũng là
model mặc định của Python runner hiện tại. `model-default.json` giữ hệ số cũ.

Đợt kiểm chứng quy mô lớn, chạy sau khi đã chuẩn bị xong cả hai bộ dữ liệu:

```bash
pfbench run --manifest data/tpch/sf-30/manifest.json --queries benchmarks/tpch/queries --output results/tpch-sf30-v3 --strategies default on off adaptive duckdb --repeats 7 --warmups 1 --threads 4 --memory-mib 4096 --timeout 180
pfbench run --manifest data/taxi/2025-02/manifest.json --queries data/workloads/taxi-2025-02 --output results/taxi-feb-calendar-v3 --strategies default on off adaptive duckdb --repeats 7 --warmups 1 --threads 4 --memory-mib 1024 --timeout 60
```

Thư mục output phải mới. Đổi tên nếu đã có kết quả, không xóa để chạy đè.
Mỗi đợt lưu bản sao SQL và mô hình trong output để việc sửa tệp nguồn trong lúc
đo không làm thay đổi đầu vào giữa các lượt. `taxi-queries` chỉ gắn tháng vào hai
mẫu lọc thời gian, giữ nguyên ngày, giờ và cấu trúc SQL. Provenance ghi checksum
của mẫu và bản đã gắn tháng, từ chối ghi đè SQL đã sửa.

| Strategy | Ý nghĩa |
|---|---|
| `default` | DataFusion 56.0.0 nguyên bản, mặc định release |
| `on` | Luôn bật lọc trong bộ đọc Parquet |
| `off` | Luôn tắt lọc trong bộ đọc, giữ lọc phía sau |
| `adaptive` | Quy tắc lựa chọn theo chi phí của dự án |
| `duckdb` | DuckDB đọc cùng tệp Parquet |
| `postgres` | PostgreSQL truy vấn bảng native đã nạp riêng |

`adaptive` ở đây chọn trước khi chạy từng scan, chưa chuyển chiến lược giữa chừng.
Mặc định release hiện trùng `off`, vẫn giữ nhãn riêng để kiểm tra khi nâng phiên bản.

## 5. PostgreSQL trong Docker

```bash
pfbench postgres-start
pfbench load-postgres --manifest data/tpch/sf-0.1/manifest.json --schema tpch_dev
export PFBENCH_PG_SCHEMA=tpch_dev
pfbench run --manifest data/tpch/sf-0.1/manifest.json --queries benchmarks/tpch/queries --output results/tpch-postgres01 --strategies default adaptive duckdb postgres --repeats 7
pfbench postgres-stop
```

Container riêng `pfbench-postgres19`, chỉ mở `127.0.0.1:55432`, cap 4 CPU/2 GiB RAM.
Shared memory 512 MiB để hỗ trợ parallel hash join. Các cấu hình native được đo
trong đợt chính, PostgreSQL chạy riêng phía sau để giảm ảnh hưởng cache chéo.
Mật khẩu sinh ngẫu nhiên, lưu quyền 0600 trong `data/postgres/connection.json`.
Không in mật khẩu, không đưa credential vào Git. `postgres-stop` không xóa dữ liệu.
Schema đã tồn tại sẽ bị từ chối nạp lại. Chọn schema mới cho snapshot/scale khác.

Có thể dùng server riêng qua biến `PFBENCH_PG_DSN`. Không dùng database production.
`work_mem` của PostgreSQL là giới hạn theo toán tử, không tương đương engine RAM
cap. Docker Linux và macOS native là hai môi trường khác nhau. Kết quả PostgreSQL
phản ánh một cách triển khai bổ sung. Đối chứng chính của thuật toán là DataFusion.

## 6. Tổ chức mã

| Đường dẫn | Trách nhiệm |
|---|---|
| `crates/filter-cost/src/lib.rs` | Mô hình chi phí thuần và kiểm thử quyết định |
| `crates/filter-cost/src/dynamic.rs` | Chi phí bộ lọc động từ thống kê hash join |
| `crates/datafusion-filter/src/probe.rs` | Metadata, lấy mẫu có giới hạn, đánh giá điều kiện |
| `crates/datafusion-filter/src/metadata_estimate.rs` | Số NULL, nội suy thời gian có kiểm tra locality, miền khóa nguyên |
| `crates/datafusion-filter/src/batch.rs` | Chọn lô đọc theo working set, bỏ qua nguồn rất nhỏ |
| `crates/datafusion-filter/src/join_statistics.rs` | Ghép bộ lọc động với join qua expression ID và lấy thống kê |
| `crates/datafusion-filter/src/optimizer.rs` | Physical optimizer rule và log quyết định |
| `crates/bench-cli/src/main.rs` | Rust CLI, timing và kế hoạch có metrics |
| `python/pfbench/datasets.py` | Chuẩn bị dữ liệu, SQL Taxi theo tháng và checksum |
| `python/pfbench/experiments.py` | Worker tuần tự, timeout, đo lặp, kiểm tra kết quả |
| `python/pfbench/worker.py` | Đối chứng DuckDB/PostgreSQL |
| `python/pfbench/validation.py` | So sánh kết quả theo kiểu và độ chính xác |
| `python/pfbench/reporting.py` | Bảng, biểu đồ, kiến trúc và kế hoạch trong notebook |
| `benchmarks/tpch/queries` | 22 truy vấn upstream, có provenance |
| `benchmarks/taxi/queries` | 12 truy vấn Taxi, gồm đối chứng đầu ra hẹp/rộng và lọc thưa/dày |
| `configs/model-v4.json` | Hệ số và ngân sách của bản v4 |
| `configs/model-default.json` | Hệ số lịch sử v3 |
| `docs/optimizer-v4.md` | Thay đổi kỹ thuật, giới hạn và đối chứng batch |
| `docs/architecture.md` | Thiết kế, tính đúng và giới hạn |
| `docs/code-walkthrough.md` | Giải thích các hàm theo luồng chạy, từ notebook đến bộ đọc |
| `docs/benchmark-protocol.md` | Phạm vi timing, cache, tài nguyên và quy trình đo |

## 7. Kiểm tra

```bash
cargo fmt --all --check
cargo clippy --workspace --all-targets --release -- -D warnings
cargo test --workspace --release --locked
python -m ruff check python tests scripts
python -m pytest -q
```

Kiểm thử Rust kiểm tra NULL, AND/OR, IN, tổng hợp, LIMIT và đường dẫn có khoảng
trắng trên tệp Parquet thật, cùng đường bật pushdown cho bộ lọc tĩnh và hash join.
Kiểm tra Python giữ duplicate, phân biệt NULL/0,
kiểu text và khác biệt decimal AVG. Benchmark còn kiểm tra kết quả mọi lượt.

Đo riêng chi phí thành phần trên dữ liệu tổng hợp, tách khỏi đợt benchmark chính:

```bash
cargo run -p datafusion-filter --example calibrate_lookup --release --locked
cargo run -p datafusion-filter --example calibrate_pipeline --release --locked
```

Các lệnh này không tự sửa tham số và không dùng SQL TPC-H/Taxi để sinh số liệu.
Chúng giúp kiểm tra giả thuyết chi phí, không thay thế đo thời gian truy vấn đầy đủ.

## Nghiên cứu và đóng góp

Không giả định filter pushdown luôn tốt. Các hệ số ban đầu phải được hiệu chỉnh
trên tập train. Đo chi phí chọn chiến lược, không dùng kết quả test để quyết định
cho chính query đó. Đọc quy trình trước khi diễn giải biểu đồ là kết luận nghiên cứu.

Bộ lựa chọn có hai nhánh: lấy mẫu có giới hạn cho điều kiện tĩnh và dùng thống kê
cho bộ lọc động từ hash join. Nhánh thống kê không đọc mẫu, nhưng phụ thuộc chất
lượng ước lượng số dòng và miền khóa. Mô hình đã được chỉnh trên dữ liệu phát
triển SF0.1/SF1 và Taxi 2025-01, sau đó khóa trước khi đo SF30 và Taxi 2025-02.

Tham khảo: https://github.com/apache/datafusion/issues/22883

License: Apache-2.0. Xem `NOTICE` cho nguồn SQL được sử dụng lại.
