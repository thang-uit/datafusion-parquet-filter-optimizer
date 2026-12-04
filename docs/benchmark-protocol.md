# Quy trình thực nghiệm

- `default`, `adaptive` và `batched` dùng cùng executable release, dependency
  và cấu hình tài nguyên. `previous` gọi binary v3 đã lưu riêng, có checksum. `default` giữ nguyên mặc định của release, `on`/`off`
  chỉ thay pushdown, `adaptive` thêm quy tắc của dự án.
- TPC-H SQL lấy từ tag 56.0.0, đủ Q1–Q22, có provenance và checksum. Q15 chạy cả
  CREATE VIEW, SELECT và DROP VIEW, không bị bỏ qua.
- TPC-H data dùng DuckDB 2.0.1 tpch/dbgen và export cùng một bản Parquet ZSTD,
  131072 dòng/row group yêu cầu. Scale 0.1 chỉ kiểm tra phát triển. Chính thức
  kiểm chứng đã chạy SF30, đây không phải kết quả TPC được audit.
- V3 dùng nguyên tệp Yellow Taxi 2025-01 để phát triển và 2025-02 để kiểm chứng.
  V4 đã dùng cả SF30 và tháng 02 trong phát triển, nên không gọi chúng là holdout
  độc lập cho v4. Mỗi phiên bản khóa mã/model trước đợt đo lặp của chính nó.
  Dữ liệu tháng được khóa bằng SHA256. SQL Taxi do dự án định nghĩa, không tuyên
  bố là bộ truy vấn chuẩn của TLC. Hai mẫu lọc thời gian đổi tháng theo tệp dữ liệu,
  giữ nguyên ngày/giờ. Mẫu gốc và bản đã gắn tháng có checksum riêng. Đợt giữ literal
  tháng 01 trên tệp tháng 02 vẫn lưu riêng làm đối chứng điều kiện không khớp.
- Sinh dữ liệu và nạp PostgreSQL ở ngoài thời gian truy vấn. PostgreSQL dùng
  native tables, ANALYZE, không tự tạo index. Đây là so sánh cách triển khai,
  không cô lập chi phí đọc Parquet của PostgreSQL.
- Mỗi lượt là một worker process mới. DataFusion và DuckDB chạy TUẦN TỰ trong
  đợt chính, thứ tự shuffle theo seed 42. PostgreSQL chạy ở đợt riêng phía sau,
  tránh để truy vấn Docker dài làm biến động cache của phép đo native tiếp theo.
  Metadata ghi rõ `execution_cohorts`. Không chạy dataset preparation, Rust build
  hoặc notebook khác đồng thời với lượt đo chính.
- Có warmup, không xóa cache OS, nên gọi đúng warm-cache/fresh-process.
  Warmup không bảo đảm toàn bộ tệp SF30 luôn nằm trong RAM. Chạy ít nhất 7 lượt
  chính cho báo cáo. Speedup dùng tỷ số hai median. CI bootstrap 95% lấy mẫu lại
  các cặp cùng số thứ tự lượt đo, 2000 lần với seed 42. Đây là mô tả độ biến động,
  không tự chứng minh ý nghĩa thống kê hay tính độc lập của mẫu.
- total_ms = đăng ký + lập kế hoạch + thực thi/materialize. Bao gồm lấy mẫu và
  quyết định. Loại JSON serialization, hiển thị kế hoạch và plotting. DuckDB/
  PostgreSQL chưa tách planning khỏi execute nên planning_ms=null.
- process_wall_ms tính cả khởi động worker, imports và xuất JSON. Dùng chỉ tiêu
  này nếu nghiên cứu trải nghiệm lần gọi ứng dụng. Không trộn với total_ms.
- Thời gian toán tử trong plan có thể cộng dồn nhiều phân vùng và chồng lấp với
  toán tử khác. Không cộng các số đó để suy ra wall time. Dùng counters số dòng
  và byte để kiểm tra cơ chế, dùng total_ms để kết luận nhanh/chậm.
- peak_worker_rss_mib lấy mẫu RSS mỗi 10ms, có thể bỏ lỡ đỉnh ngắn. Với PostgreSQL
  đây chỉ là RSS client, không phải server. work_mem là theo operator/worker,
  không phải giới hạn RAM giống DataFusion/DuckDB. Docker cap được báo cáo riêng.
- Kiểm tra mọi lượt với kết quả upstream default khi có, giữ multiplicity/NULL.
  Decimal cùng kiểu so sánh chính xác. Cross-engine decimal AVG với output scale
  khác nhau cho phép một đơn vị scale công bố. Float dùng rtol=1e-8, atol=1e-7.
- Lỗi, timeout và mismatch giữ trong JSONL. Biểu đồ chỉ dùng nhóm đo đầy đủ và
  đúng, bảng status hiển thị những nhóm thiếu. Không tổng hợp thành speedup chung
  khi bộ query giữa các phương án khác nhau.
- Không chỉnh tham số theo kết quả trên tập đánh giá. Mô hình, manifest, SQL hash,
  phiên bản và cấu hình được giữ cùng experiment.json. Worker đọc bản sao SQL và
  mô hình đã khóa trong output, không đọc lại tệp nguồn đang được biên tập.
  Ghi log sau kiểm tra tính đúng dùng thao tác thay tệp nguyên tử. Nếu không có
  kết quả đối chứng đáng tin cậy, trạng thái là unverified, không tự xác nhận adaptive.

## Quy mô và resource

Máy kiểm tra ban đầu: macOS Apple Silicon, M2 Pro, RAM 16 GiB. Default 4 threads,
DataFusion/DuckDB engine memory budget 1024 MiB. Tăng có kiểm soát trước SF30.
PostgreSQL chạy trong Docker Linux, cap 4 CPU và 2 GiB RAM, nên kết quả có yếu tố
khác môi trường. Shared memory của container là 512 MiB, nằm trong giới hạn RAM
của container. Đối chứng chính của thuật toán vẫn là các cấu hình DataFusion.

Mục tiêu: nhanh hơn upstream stable ở một nhóm truy vấn có thể tái lập và công
bố cả regression. Mục tiêu không phải một lời cam kết chưa được đo.

## Đợt v4 cố định SF30

Mã thực thi/model khóa ở commit `9491cd6`. TPC-H giữ nguyên SF30, 22 SQL, 4 threads,
4096 MiB, 7 lượt chính và 1 warmup cho mỗi phương án. Taxi giữ nguyên tháng
2025-02, 12 SQL, 4 threads, 1024 MiB, 15 lượt chính và 1 warmup. Không sinh hoặc
chuyển đổi lại Parquet. Hai đợt chạy tuần tự, giữ đủ `default`, `previous`,
`adaptive`, `batched` để kiểm tra cả lợi ích lẫn regression.

Ngưỡng cải thiện thực tiễn là giảm ít nhất 5% thời gian và khoảng bootstrap
của speedup nằm trên 1. Đây là quy tắc trình bày đã công bố trước đợt đo, không
phải khẳng định ý nghĩa thống kê trên một tập workload được lấy mẫu ngẫu nhiên.
Số câu có trung vị thấp hơn và số câu vượt ngưỡng này được báo cáo riêng.
