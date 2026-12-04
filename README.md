# DataFusion Parquet Filter Optimizer

Nghiên cứu lựa chọn vị trí lọc Parquet theo chi phí qua API mở rộng kế hoạch
vật lý của Apache DataFusion. Một bộ mã hiện hành, một model, một notebook.

**Mở [Parquet_Filter_Optimizer.ipynb](notebooks/Parquet_Filter_Optimizer.ipynb).**
Cả TPC-H SF30 và NYC Yellow Taxi dùng cùng tiêu chuẩn trong
[`configs/experiment.json`](configs/experiment.json):

| Lượt chính | Warmup | Threads | Memory pool | Timeout mỗi lượt |
|---:|---:|---:|---:|---:|
| 15 | 1 | 4 | 4096 MiB | 180 giây |

Đo đủ 22 câu TPC-H và 12 câu Taxi, ba phương án: DataFusion gốc, bộ lựa chọn
chi phí và đối chứng chỉ tăng batch 32K. Không tăng/giảm SF30, không đổi SQL hay
Parquet để tạo lợi thế. [Kết quả hiện hành](docs/results.md).

## 1. Cài đặt trên Mac

Mac Apple Silicon, Rust/Cargo và Python 3.13. Engine khóa ở DataFusion 56.0.0,
Arrow/Parquet 60.2.0, DuckDB 2.0.1. Dự án dùng Cargo.lock và requirements.lock.txt,
không tự nâng phiên bản giữa một đợt đo.

```bash
python3.13 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.lock.txt
python -m pip install --no-deps -e .
cargo build --release --locked
python -m ipykernel install --user --name parquet-filter-lab --display-name "Parquet Filter Lab (Python 3.13)"
```

## 2. Dữ liệu

Nếu đã có manifest thì dùng nguyên dữ liệu đó. Chỉ chạy các lệnh sau khi chưa có:

```bash
pfbench prepare-tpch --output data/tpch/sf-30 --scale 30
pfbench prepare-taxi --output data/taxi/2025-02 --months 2025-02
pfbench taxi-queries --month 2025-02 --output data/workloads/taxi-2025-02
```

Lệnh từ chối ghi đè thư mục không trống. TPC-H SF30 có 179.998.372 dòng lineitem,
dùng dbgen trong DuckDB, Parquet ZSTD, row group yêu cầu 131072 dòng. SQL lấy
nguyên từ DataFusion tag 56.0.0, đủ Q1–Q22 và checksum, Q15 chạy đủ view/SELECT/DROP.

Taxi dùng nguyên tệp TLC tháng 2025-02, 3.577.543 chuyến. 12 SQL do dự án định
nghĩa, không phải bộ truy vấn chuẩn của TLC. Hai mẫu thời gian đã gắn đúng tháng.
Nguồn: [TLC Trip Record Data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page).

## 3. Chạy một lệnh cho cả hai bộ

```bash
pfbench run-standard --output results/run-new
```

Output phải chưa tồn tại. Hai bộ và các worker chạy tuần tự, dùng chung model
đã chụp trước đợt đo. Không build, sinh dữ liệu hoặc chạy benchmark khác đồng thời.
Có lock chống chạy trùng workspace. Interrupt/timeout dừng worker và giữ log dở dang.

Chỉ khi cả hai suite hoàn tất mới cập nhật `results/current.json`. Notebook đọc
pointer này, từ chối tham số, model hoặc manifest khác. Không dùng kết quả cũ
để thay cho đợt chưa hoàn tất. Raw results, data, target và credentials ngoài Git.

15 lượt là ngân sách cố định của dự án, không phải quy định bắt buộc của TPC-H
hoặc bảo đảm thống kê hội tụ. Không tăng lượt riêng để tìm kết quả có lợi.

## 4. Xem notebook

Mở notebook duy nhất ở trên, chọn kernel **Parquet Filter Lab (Python 3.13)**.
`RUN_AGAIN=False` đọc kết quả hiện hành, `True` chạy lại cả hai bộ vào thư mục mới.
Có sơ đồ kiến trúc, manifest, trạng thái đủ truy vấn, thời gian thực đo, khoảng
bootstrap, đối chứng batch, quyết định từng scan, counters và kế hoạch thực thi.

Thời gian chính gồm đăng ký bảng, lập kế hoạch, metadata, pilot, quyết định và
thực thi thu đủ kết quả. Warmup không tính vào trung vị. Lỗi và timeout được
hiển thị, không biến thành thời gian 0 ms. Mức cải thiện rõ cần giảm ≥5% và khoảng
bootstrap tỷ số gốc/mới nằm trên 1. Có cả câu chậm, không chỉ các câu thắng.

## 5. Các phần mã

| Tệp/thư mục | Trách nhiệm |
|---|---|
| `configs/experiment.json` | Tiêu chuẩn đo chung cho mọi workload chính |
| `configs/model.json` | Model hiện hành, dùng cả từ Rust CLI và Python |
| `crates/filter-cost/src/lib.rs` | Chi phí lọc tĩnh, mặt nạ và batch |
| `crates/filter-cost/src/dynamic.rs` | Chi phí bộ lọc động của hash join |
| `crates/datafusion-filter/src/probe.rs` | Metadata và pilot có ngân sách |
| `crates/datafusion-filter/src/metadata_estimate.rs` | NULL, miền khóa, nội suy thời gian |
| `crates/datafusion-filter/src/batch.rs` | Lô đọc theo working set |
| `crates/datafusion-filter/src/join_statistics.rs` | Ghép expression ID với join tạo filter |
| `crates/datafusion-filter/src/optimizer.rs` | Physical rule, áp dụng quyết định, exact cleanup |
| `crates/bench-cli/src/main.rs` | Nhúng DataFusion và đo một lượt |
| `python/pfbench/protocol.py` | Nạp và định danh tiêu chuẩn, không phụ thuộc dataset |
| `python/pfbench/experiments.py` | Chạy tuần tự, cố định inputs, timeout, kiểm tra đáp án |
| `python/pfbench/validation.py` | So sánh NULL, duplicate, decimal và sai số float |
| `python/pfbench/reporting.py` | Bảng, hình và kế hoạch từ log thực đo |
| `notebooks/Parquet_Filter_Optimizer.ipynb` | Notebook hiện hành duy nhất |
| `docs/optimizer.md` | Cơ chế và giả định mô hình |
| `docs/code-walkthrough.md` | Hàm và luồng gọi mã |
| `docs/benchmark-protocol.md` | Điều kiện công bằng và cách diễn giải số đo |

`pfbench run` vẫn dùng cho thí nghiệm riêng, mặc định lấy cùng tiêu chuẩn. Nếu
override, metadata đánh dấu không khớp và notebook chính không nhận làm đợt hiện hành.
`on`/`off` là đối chứng cơ chế, không phải hai phiên bản thuật toán cũ. Công cụ
DuckDB/PostgreSQL được giữ cho nghiên cứu bổ sung, không nằm trong đợt chính này.
Docker chỉ cần cho PostgreSQL. Không có nhánh chạy binary/model cũ.

## 6. Kiểm tra

```bash
cargo fmt --all --check
cargo clippy --workspace --all-targets --release --locked -- -D warnings
cargo test --workspace --release --locked
python -m ruff check python tests scripts
python -m pytest -q
```

Kiểm thử bao gồm tính đúng của lọc, NULL, AND/OR, aggregate, LIMIT, batch reader,
dynamic filter, đóng băng inputs và việc dùng cùng protocol cho cả hai bộ.

## Phạm vi nghiên cứu

Bộ lựa chọn dùng đặc trưng dữ liệu và truy vấn, không dùng tên bảng hoặc mã query
để chọn câu thắng. Tuy nhiên SF30 và Taxi tháng 02 đã được xem khi phát triển,
nên kết quả chưa là kiểm chứng độc lập. Một máy và hệ số phát triển chưa chứng
minh tối ưu mọi dữ liệu hoặc tính mới. Đối chứng batch tách ảnh hưởng lô khỏi
lợi ích lựa chọn vị trí lọc.

[Kiến trúc](docs/architecture.md) · [Mô hình](docs/optimizer.md) ·
[Quy trình đo](docs/benchmark-protocol.md) · [Kết quả](docs/results.md).

License Apache-2.0. Xem NOTICE cho SQL sử dụng lại. Chưa push hoặc gửi PR upstream.
