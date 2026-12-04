# DataFusion Parquet Filter Optimizer

[English](#english) | [Tiếng Việt](#tiếng-việt)

## English

### Contents

1. [Overview](#overview)
2. [Upstream project and original paper](#upstream-project-and-original-paper)
3. [Measurement protocol](#measurement-protocol)
4. [Install on macOS](#install-on-macos)
5. [Prepare the fixed datasets](#prepare-the-fixed-datasets)
6. [Run both workloads](#run-both-workloads)
7. [Read the notebook](#read-the-notebook)
8. [Source layout](#source-layout)
9. [Verification](#verification)
10. [Scope and limitations](#scope-and-limitations)

### Overview

A Rust physical-optimizer extension that estimates whether a Parquet scan should
apply row filters inside the reader or retain filtering after decoding. It uses
metadata, bounded predicate-column sampling, selection-pattern estimates, and
join statistics. Python orchestrates experiments and validates results.

There is one current model and one notebook:

- [Current model](configs/model.json)
- [Measurement protocol](configs/experiment.json)
- [Parquet_Filter_Optimizer.ipynb](notebooks/Parquet_Filter_Optimizer.ipynb)
- [Published measurements](docs/results.md)

Reader batch sizing is also evaluated. A separate batch-only control prevents
attributing all improvements to the filter-placement model.

### Upstream project and original paper

Apache DataFusion is developed by the Apache Software Foundation community.
The engine, decoder, and standard operators remain upstream components.

**Original paper:** A. Lamb, Y. Shen, D. Heres, J. Chakraborty, M. O. Kabak,
L.-C. Hsieh, and C. Sun, “Apache Arrow DataFusion: A Fast, Embeddable, Modular
Analytic Query Engine,” in *Companion of the 2024 International Conference on
Management of Data*, 2024, pp. 5–17, doi:
[10.1145/3626246.3653368](https://doi.org/10.1145/3626246.3653368).
The authors are Andrew Lamb, Yijie Shen, Daniël Heres, Jayjeet Chakraborty,
Mehmet Ozan Kabak, Liang-Chi Hsieh, and Chao Sun.

Sources and attribution:

- [Apache DataFusion](https://github.com/apache/datafusion), the upstream engine.
- [Original benchmarking repository](https://github.com/JayjeetAtGithub/datafusion-duckdb-benchmark),
  a fork of [Andrew Lamb's repository](https://github.com/alamb/datafusion-duckdb-benchmark),
  is a methodological reference for the original DataFusion/DuckDB comparison.
- The 22 TPC-H SQL files are reused unchanged from DataFusion **56.0.0**.
  [Provenance and checksums](benchmarks/tpch/queries/provenance.json) and [NOTICE](NOTICE)
  identify the actual reused files.

This is a separate research implementation with a newer pinned engine and a
new experiment driver. Its measurements are not a reproduction of the 2024
paper's hardware/version setup and are not endorsed results from its authors.

### Measurement protocol

Both TPC-H SF30 and NYC Yellow Taxi use the same declared protocol:

| Parameter | Common value |
|---|---|
| Measured repetitions | 7 per query and strategy |
| Warmups | 1, recorded but excluded from primary statistics |
| Threads | 4 |
| Engine memory pool | 4096 MiB |
| Timeout | 180 seconds per invocation |
| Strategies | default, adaptive, batched |
| Order | Sequential workers, randomized strategy order, seed 42 |
| Primary metric | Median registration + planning + execution time |
| Descriptive interval | Paired bootstrap, 95%, 2000 resamples |
| Practical improvement | At least 5% lower time, with ratio interval above 1 |

Seven repetitions are this project's fixed budget, not a universal statistical
standard or a convergence guarantee. There is no early stopping based on a
favorable outcome. Metadata, sampling, and selection overhead are included.
OS caches are not flushed. A fresh process does not imply a cold cache.

### Install on macOS

Test environment: Apple Silicon Mac M2 Pro, 16 GiB RAM, Rust 1.99.0, Python 3.13.
Pinned engines are DataFusion 56.0.0 and DuckDB 2.0.1. Arrow/Parquet 60.2.0 and
other dependencies are locked in Cargo.lock and requirements.lock.txt.

```bash
python3.13 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.lock.txt
python -m pip install --no-deps -e .
cargo build --release --locked
python -m ipykernel install --user --name parquet-filter-lab --display-name "Parquet Filter Lab (Python 3.13)"
```

### Prepare the fixed datasets

Use existing manifests when available. Only prepare data if it is absent:

```bash
pfbench prepare-tpch --output data/tpch/sf-30 --scale 30
pfbench prepare-taxi --output data/taxi/2025-02 --months 2025-02
pfbench taxi-queries --month 2025-02 --output data/workloads/taxi-2025-02
```

Preparation refuses to overwrite a nonempty directory. SF30 contains
179,998,372 lineitem rows. Data are generated with DuckDB dbgen and exported as
ZSTD Parquet, requesting 131072 rows per row group. The Taxi file is the unchanged
TLC Yellow Taxi release for February 2025, containing 3,577,543 trips. Its 12 SQL
queries are project-defined, not an official TLC query benchmark.

Source: [TLC Trip Record Data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page).
Data and raw results are not distributed in Git.

### Run both workloads

```bash
pfbench run-standard --output results/run-new
```

Choose an output directory that does not exist. The command freezes the model,
runs both workloads sequentially, checks results, and publishes
`results/current.json` only after both suites finish. A workspace lock prevents
concurrent experiment workers. Interrupt/timeout stops the worker and retains
partial evidence. Do not build, generate data, or run another benchmark during
measurement. TPC-H Q15 includes CREATE VIEW, SELECT, and DROP VIEW.

`default` uses release defaults. `adaptive` adds the current cost-based rule.
`batched` uses the original engine with session batch size 32768 only.
`pfbench run` remains available for custom experiments, including on/off or
optional DuckDB/PostgreSQL controls. Overrides are marked nonstandard and are
not accepted as the official current result. Docker is needed only for the
optional PostgreSQL deployment.

### Read the notebook

Open the single notebook and select **Parquet Filter Lab (Python 3.13)**.
`RUN_AGAIN=False` reads current measurements. `True` creates a new complete run.
The notebook contains data scale, architecture, actual timings, visible errors,
bootstrap intervals, batch ablation, scan decisions, counters, and real plans.

It rejects mismatched protocol/model/manifest settings. The delivered notebook
also checks the measured binary and source hashes. Failed or incomplete groups
are not drawn as zero-time results. Successful outputs are checked against the
reference, preserving NULLs and duplicates with documented numeric tolerances.

### Source layout

| Path | Responsibility |
|---|---|
| configs/experiment.json | One measurement protocol for both workloads |
| configs/model.json | Current cost assumptions and budgets |
| crates/filter-cost | Pure static/dynamic filter cost models and batch estimates |
| crates/datafusion-filter/src/probe.rs | Metadata and bounded predicate-column sampling |
| crates/datafusion-filter/src/metadata_estimate.rs | NULL counts, integer domains, temporal locality |
| crates/datafusion-filter/src/join_statistics.rs | Match dynamic filter IDs to producing joins |
| crates/datafusion-filter/src/batch.rs | Reader batch size from projected working set |
| crates/datafusion-filter/src/optimizer.rs | Register decisions in the physical plan, exact cleanup |
| crates/bench-cli/src/main.rs | One isolated DataFusion execution and metrics |
| python/pfbench/protocol.py | Load and fingerprint the shared protocol |
| python/pfbench/experiments.py | Sequential execution, immutable inputs, timeout, validation |
| python/pfbench/validation.py | Result equivalence and numeric tolerances |
| python/pfbench/reporting.py | Measured tables, plots, decisions, and plans |
| notebooks/Parquet_Filter_Optimizer.ipynb | The only current notebook |
| docs/optimizer.md | Cost assumptions and mechanism |
| docs/benchmark-protocol.md | Timing scope, cache, resources, limitations |

### Verification

```bash
cargo fmt --all --check
cargo clippy --workspace --all-targets --release --locked -- -D warnings
cargo test --workspace --release --locked
python -m ruff check python tests scripts
python -m pytest -q
```

Tests cover NULL/AND/OR semantics, aggregation, limits, reader batches, dynamic
filters, frozen inputs, common protocol parameters, and stale-result rejection.
Every successful benchmark repetition is also validated.

### Scope and limitations

The policy uses scan/query features rather than benchmark query IDs or table
names. Nevertheless, SF30 and February Taxi data have been inspected during
development. They are known-workload verification, not independent holdout data.
Coefficients, interpolation, and sampling may mispredict. The rule chooses
before a scan rather than changing strategy continuously at runtime. Benefits
from larger batches must be separated from filter-placement benefits.

There is no claim of universal optimality, established research novelty, or
TPC-audited performance. Error, regression, and unsupported cases remain visible.
No upstream PR or push is performed automatically. License: Apache-2.0.

---

## Tiếng Việt

### Mục lục

1. [Tổng quan](#tổng-quan)
2. [Dự án nguồn và bài báo gốc](#dự-án-nguồn-và-bài-báo-gốc)
3. [Tiêu chuẩn đo](#tiêu-chuẩn-đo)
4. [Cài đặt trên macOS](#cài-đặt-trên-macos)
5. [Chuẩn bị dữ liệu cố định](#chuẩn-bị-dữ-liệu-cố-định)
6. [Chạy cả hai bộ](#chạy-cả-hai-bộ)
7. [Đọc notebook](#đọc-notebook)
8. [Tổ chức mã nguồn](#tổ-chức-mã-nguồn)
9. [Kiểm tra](#kiểm-tra)
10. [Phạm vi và giới hạn](#phạm-vi-và-giới-hạn)

### Tổng quan

Quy tắc tối ưu kế hoạch vật lý bằng Rust, ước lượng khi nào nên lọc dòng trong
bộ đọc Parquet và khi nào nên giữ lọc sau giải mã. Quy tắc dùng metadata, pilot
cột lọc có ngân sách, hình dạng mặt nạ và thống kê phép nối. Python điều phối
thực nghiệm và kiểm tra đáp án.

Dự án chỉ giữ một model và một notebook hiện hành:

- [Model hiện hành](configs/model.json)
- [Tiêu chuẩn đo](configs/experiment.json)
- [Notebook duy nhất](notebooks/Parquet_Filter_Optimizer.ipynb)
- [Kết quả đã công bố](docs/results.md)

Điều chỉnh batch được đo riêng, tránh gán mọi mức tăng tốc cho việc chọn vị trí lọc.

### Dự án nguồn và bài báo gốc

Apache DataFusion do cộng đồng thuộc Apache Software Foundation phát triển.
Bộ máy truy vấn, bộ giải mã và các toán tử chuẩn vẫn dùng thành phần upstream.

**Bài báo gốc:** A. Lamb, Y. Shen, D. Heres, J. Chakraborty, M. O. Kabak,
L.-C. Hsieh, and C. Sun, “Apache Arrow DataFusion: A Fast, Embeddable, Modular
Analytic Query Engine,” in *Companion of the 2024 International Conference on
Management of Data*, 2024, pp. 5–17, doi:
[10.1145/3626246.3653368](https://doi.org/10.1145/3626246.3653368).
Bảy tác giả gồm Andrew Lamb, Yijie Shen, Daniël Heres, Jayjeet Chakraborty,
Mehmet Ozan Kabak, Liang-Chi Hsieh và Chao Sun.

Nguồn và ghi công:

- [Apache DataFusion](https://github.com/apache/datafusion): bộ máy truy vấn gốc.
- [Kho benchmark gốc](https://github.com/JayjeetAtGithub/datafusion-duckdb-benchmark),
  fork từ [kho của Andrew Lamb](https://github.com/alamb/datafusion-duckdb-benchmark),
  là nguồn tham khảo về thực nghiệm DataFusion/DuckDB trong bối cảnh bài báo gốc.
- 22 SQL TPC-H được dùng lại nguyên bản từ tag DataFusion **56.0.0**.
  [Provenance và checksum](benchmarks/tpch/queries/provenance.json), cùng [NOTICE](NOTICE),
  ghi rõ những tệp thực sự được sử dụng lại.

Đây là triển khai nghiên cứu riêng, dùng engine và bộ điều phối mới. Số đo
không tái hiện đúng phần cứng/phiên bản của thực nghiệm năm 2024 và không phải
kết quả do nhóm tác giả bài báo xác nhận.

### Tiêu chuẩn đo

TPC-H SF30 và NYC Yellow Taxi dùng cùng tiêu chuẩn đã khai báo:

| Tham số | Giá trị chung |
|---|---|
| Lượt chính | 7 cho mỗi truy vấn và phương án |
| Warmup | 1, lưu log nhưng không tính thống kê chính |
| Threads | 4 |
| Memory pool | 4096 MiB |
| Timeout | 180 giây mỗi lượt |
| Phương án | default, adaptive, batched |
| Thứ tự | Worker tuần tự, xáo trộn phương án, seed 42 |
| Chỉ số chính | Trung vị thời gian đăng ký, lập kế hoạch và thực thi |
| Khoảng mô tả | Bootstrap 95% theo cặp, 2000 lần lấy mẫu lại |
| Cải thiện thực tiễn | Giảm ít nhất 5%, khoảng tỷ số gốc/mới trên 1 |

7 lượt là ngân sách cố định của dự án, không phải chuẩn thống kê phổ quát
hoặc bảo đảm hội tụ. Không dừng sớm theo kết quả có lợi. Chi phí metadata,
pilot và lựa chọn đã nằm trong thời gian đo. Không xóa cache OS. Process mới
không có nghĩa cache lạnh.

### Cài đặt trên macOS

Máy kiểm tra: Mac M2 Pro Apple Silicon, RAM 16 GiB, Rust 1.99.0 và Python 3.13.
Engine khóa ở DataFusion 56.0.0, DuckDB 2.0.1. Arrow/Parquet 60.2.0 và các
phụ thuộc khác được khóa bằng Cargo.lock và requirements.lock.txt.

```bash
python3.13 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.lock.txt
python -m pip install --no-deps -e .
cargo build --release --locked
python -m ipykernel install --user --name parquet-filter-lab --display-name "Parquet Filter Lab (Python 3.13)"
```

### Chuẩn bị dữ liệu cố định

Nếu đã có manifest thì dùng nguyên dữ liệu, chỉ chạy các lệnh sau khi chưa có:

```bash
pfbench prepare-tpch --output data/tpch/sf-30 --scale 30
pfbench prepare-taxi --output data/taxi/2025-02 --months 2025-02
pfbench taxi-queries --month 2025-02 --output data/workloads/taxi-2025-02
```

Lệnh từ chối ghi đè thư mục không trống. SF30 có 179.998.372 dòng lineitem,
dùng dbgen trong DuckDB và xuất Parquet ZSTD, yêu cầu 131072 dòng mỗi row group.
Taxi giữ nguyên tệp Yellow Taxi tháng 02/2025 của TLC, gồm 3.577.543 chuyến.
12 SQL do dự án định nghĩa, không phải bộ truy vấn chuẩn do TLC công bố.

Nguồn: [TLC Trip Record Data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page).
Dữ liệu và kết quả thô không đưa vào Git.

### Chạy cả hai bộ

```bash
pfbench run-standard --output results/run-new
```

Output phải chưa tồn tại. Lệnh chụp model, chạy tuần tự hai bộ, kiểm tra đáp án
và chỉ cập nhật `results/current.json` sau khi cả hai suite hoàn tất. Có lock
chống chạy trùng workspace. Interrupt/timeout dừng worker và giữ log dở dang.
Không build, sinh dữ liệu hoặc benchmark khác đồng thời. Q15 chạy đủ tạo view,
SELECT và xóa view.

`default` giữ mặc định release. `adaptive` thêm quy tắc lựa chọn chi phí hiện
hành. `batched` dùng DataFusion gốc, chỉ đặt session batch size 32768.
`pfbench run` phục vụ thực nghiệm riêng, gồm đối chứng on/off và DuckDB/PostgreSQL
tùy chọn. Override được đánh dấu không theo tiêu chuẩn và không được notebook
nhận làm kết quả hiện hành. Docker chỉ cần cho PostgreSQL tùy chọn.

### Đọc notebook

Mở notebook duy nhất, chọn kernel **Parquet Filter Lab (Python 3.13)**.
`RUN_AGAIN=False` đọc số liệu hiện hành, `True` tạo đợt đo đầy đủ mới. Notebook
có quy mô dữ liệu, kiến trúc, thời gian thực đo, lỗi, khoảng bootstrap, đối chứng
batch, quyết định từng scan, counters và kế hoạch thật.

Notebook từ chối protocol/model/manifest khác. Bản giao còn đối chiếu hash của
binary và source đã đo. Nhóm thiếu hoặc sai không được vẽ thành thời gian 0.
Mọi lượt thành công được kiểm tra với đối chứng, giữ NULL và duplicate, có
sai số số học được công bố.

### Tổ chức mã nguồn

| Đường dẫn | Trách nhiệm |
|---|---|
| configs/experiment.json | Một tiêu chuẩn đo chung cho hai bộ |
| configs/model.json | Giả định và ngân sách model hiện hành |
| crates/filter-cost | Chi phí lọc tĩnh/động và ước lượng batch |
| crates/datafusion-filter/src/probe.rs | Metadata và pilot cột lọc có ngân sách |
| crates/datafusion-filter/src/metadata_estimate.rs | Số NULL, miền khóa, locality thời gian |
| crates/datafusion-filter/src/join_statistics.rs | Ghép ID bộ lọc động với join tạo ra nó |
| crates/datafusion-filter/src/batch.rs | Lô đọc theo working set của cột chiếu |
| crates/datafusion-filter/src/optimizer.rs | Đổi kế hoạch, ghi quyết định, exact cleanup |
| crates/bench-cli/src/main.rs | Một lượt DataFusion độc lập và metrics |
| python/pfbench/protocol.py | Nạp và định danh tiêu chuẩn dùng chung |
| python/pfbench/experiments.py | Worker tuần tự, inputs bất biến, timeout, validation |
| python/pfbench/validation.py | Tương đương kết quả và sai số số học |
| python/pfbench/reporting.py | Bảng, hình, quyết định và kế hoạch thực đo |
| notebooks/Parquet_Filter_Optimizer.ipynb | Notebook hiện hành duy nhất |
| docs/optimizer.md | Giả định và cơ chế mô hình |
| docs/benchmark-protocol.md | Timing, cache, tài nguyên và giới hạn |

### Kiểm tra

```bash
cargo fmt --all --check
cargo clippy --workspace --all-targets --release --locked -- -D warnings
cargo test --workspace --release --locked
python -m ruff check python tests scripts
python -m pytest -q
```

Kiểm thử gồm NULL/AND/OR, aggregate, LIMIT, batch reader, dynamic filter, đóng
băng inputs, cùng protocol và từ chối dữ liệu cũ. Mọi lượt benchmark thành công
cũng được kiểm tra đáp án.

### Phạm vi và giới hạn

Chính sách dùng đặc trưng scan/truy vấn, không dùng mã query hay tên bảng để
chọn câu thắng. Tuy nhiên SF30 và Taxi tháng 02 đã được xem khi phát triển,
nên đây là kiểm chứng trên workload đã biết, không phải holdout độc lập.
Hệ số, nội suy và pilot có thể dự báo sai. Quy tắc chọn trước scan, chưa liên
tục đổi chiến lược trong lúc chạy. Cần tách lợi ích batch khỏi lợi ích vị trí lọc.

Chưa tuyên bố tối ưu mọi dữ liệu, chứng minh tính mới hoặc kết quả TPC được
audit. Giữ đủ lỗi, regression và trường hợp chưa hỗ trợ. Không tự push hoặc
mở PR upstream. Giấy phép Apache-2.0.
