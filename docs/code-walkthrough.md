# Đọc mã theo luồng chạy

## 1. Từ notebook đến một lượt đo

Notebook gọi `run_suite()` trong `python/pfbench/experiments.py`. Hàm kiểm tra
checksum dữ liệu, ghi cấu hình thực nghiệm và chạy các chiến lược theo thứ tự
ngẫu nhiên có seed cố định. Mỗi chiến lược dùng một process mới. Warmup vẫn được
lưu nhưng không đưa vào biểu đồ.

`execute()` gọi Rust CLI cho các chiến lược DataFusion và Python worker cho
DuckDB/PostgreSQL. Timeout và Interrupt ngắt process. Kết quả, kế hoạch và lỗi
được giữ trong thư mục `results`, không thay lỗi bằng thời gian bằng không.

## 2. Chỗ nhúng vào DataFusion

`run()` trong `crates/bench-cli/src/main.rs` tạo `SessionContext`, đăng ký các
bảng Parquet và chạy nguyên SQL. `default`, `adaptive` và `batched` dùng chung binary. `previous` là ngoại lệ
có chủ đích, gọi binary v3 đã lưu riêng và ghi checksum vào metadata.
Chỉ `adaptive` đăng ký thêm:

```rust
builder.with_physical_optimizer_rule(Arc::new(FilterOptimizer::new(parameters, decisions)))
```

Đây là API mở rộng **kế hoạch vật lý**. Quy tắc nằm trong
`crates/datafusion-filter/src/optimizer.rs`. Nó chạy sau các quy tắc chuẩn,
duyệt cây bằng `transform_up()` và tìm `DataSourceExec` chứa `ParquetSource`.
Không cần fork hay sửa source DataFusion để đăng ký quy tắc này.

## 3. Trước hết kiểm tra có thể can thiệp an toàn không

`FilterOptimizer::optimize()` không đổi vị trí lọc cho nguồn không phải Parquet
local, scan có LIMIT và biểu thức chưa hỗ trợ. Lựa chọn lô đọc là bước riêng. Nếu upstream đã dùng exact filter,
quy tắc cũng không tắt nó vì bộ lọc SQL phía sau có thể đã được loại bỏ.

Nhánh nghiên cứu bắt đầu từ `pushdown_filters=false`. Khi quyết định bật, chỉ
thay `source.clone().with_pushdown_filters(true)`. Điều kiện SQL và điều kiện
nối bắt buộc vẫn còn, nên ước lượng sai có thể làm chậm hơn nhưng không được
làm thay đổi đáp án.

## 4. Nhánh A: điều kiện lọc đã biết từ SQL (v4)

`probe()` trong `probe.rs` thực hiện:

1. Đọc metadata và dùng bộ pruner công khai của DataFusion để xác định row group
   còn có thể chứa dữ liệu phù hợp.
2. Cộng dung lượng chưa nén của cột lọc và payload. Payload là các cột cần đọc
   ngoài cột dùng để kiểm tra điều kiện.
3. Thử ước lượng từ metadata NULL, miền khóa nguyên hoặc thời gian có kiểm tra
   locality. Những ước lượng phân bố là giả thuyết chi phí, không thay đáp án SQL.
4. Bỏ qua pilot nếu scan nhỏ hoặc lợi ích tốt nhất không đủ bù chi phí chunk
   nén cần đọc, overhead cố định và biên an toàn.
5. Nếu cần, đọc một cửa sổ 512 dòng theo cấu hình v4, chỉ giải mã cột lọc.
   Đánh giá cùng biểu thức vật lý. TRUE được giữ, FALSE và NULL bị loại.
6. Ghi nguồn ước lượng, tỷ lệ giữ lại, mức rải rác và chi phí lựa chọn. Metadata
   không đọc mẫu phải được phân biệt với mẫu có tỷ lệ khớp bằng không.

Khi cấu hình nhiều cửa sổ, các cửa sổ được đọc song song trong giới hạn worker
của scan. `std::thread::scope` đảm bảo worker đã kết thúc trước khi hàm trả về.
V4 mặc định chỉ có một cửa sổ. Probe vẫn là một pha phải trả chi phí wall trước
khi chạy truy vấn. Mô hình chia công việc scan theo mức
song song rồi mới cộng thời gian probe, không cộng lẫn hai loại đại lượng.

`choose()` trong `crates/filter-cost/src/lib.rs` so sánh hai ước lượng:

```text
Lọc sau đọc = giải mã cột lọc + giải mã toàn payload + đánh giá điều kiện
Lọc khi đọc = giải mã cột lọc + payload chọn lọc + đánh giá điều kiện
             + residual nếu chưa exact + selection + chi phí probe
```

Đường lấy mẫu dùng cận trên Wilson cho tỷ lệ giữ lại. Đường metadata ghi rõ
giả định nội suy hoặc miền khóa. Các dòng sống sót rải rác làm tăng chi phí
payload dự báo. Mô hình mask chuyển trạng thái dự báo tỷ lệ block công việc
có ít nhất một dòng cần lấy. Đoạn khớp ngắn vẫn có thể chạm hầu hết các block,
khác với các đoạn dài liên tiếp. Block là proxy hiệu chỉnh, không phải trang
Parquet vật lý. Đây là mô hình gần đúng, không phải số giây thực thi đo bằng
profiler. Mẫu liên tiếp không bảo đảm đại diện toàn tệp.

## 5. Nhánh B: bộ lọc được tạo khi hash join chạy

`collect_join_estimates()` trong `join_statistics.rs` tìm `HashJoinExec` và
bộ lọc động nó tạo ra. `expression_id()` dùng để ghép bộ lọc với phép nối,
không dựa vào tên bảng hoặc số câu truy vấn.

`StatisticsContext::compute_arc()` lấy thống kê của nhánh dựng bảng băm và
nhánh dò. Ưu tiên số khóa phân biệt NDV, thiếu thì ước lượng miền khóa số nguyên
bằng min/max. `choose_join_filter()` trong `filter-cost/src/dynamic.rs` dùng:

```text
tỷ lệ giữ lại dự báo = min(1, số dòng nhánh dựng / số khóa phân biệt nhánh dò)
```

Sau đó so sánh chi phí kiểm tra bộ lọc sớm với chi phí giải mã payload và dò
join có thể tiết kiệm. Nhánh này không đọc mẫu. DataFusion vẫn tự tạo và cập
nhật bộ lọc động theo dữ liệu build thật. Dự án chọn vị trí áp dụng bộ lọc.

Số dòng và tỷ lệ nêu trên là **ước lượng**. Khóa trùng, miền thưa, tương quan,
thống kê thiếu hoặc filter được truyền qua nhiều toán tử đều có thể gây sai số.
Đây là một nguyên nhân cần ghi cả regression, không chỉ các câu nhanh hơn.

## 6. Dọn residual và chọn lô đọc

`batch::resize_batches()` tính độ rộng cột Arrow được chiếu, chọn số dòng từ
ngân sách working set rồi đặt `FileScanConfig.batch_size`. Chỉ thay hint của
FileSource sẽ bị config ghi đè khi mở reader, nên có kiểm thử số lô thực tế.
Nguồn rất nhỏ hoặc LIMIT nhỏ giữ nguyên cách đọc.

Sau khi bật reader filter tĩnh, `FilterPushdown::new()` ở pha Pre và
`ProjectionPushdown` của DataFusion dọn residual mà upstream xác nhận exact,
đồng thời giữ đúng ánh xạ cột. Mẫu không được dùng để xóa điều kiện.

`filter_batch_rows()` chỉ đề xuất tăng ghép lô khi tỷ lệ giữ lại tĩnh dự báo
không quá 25%. Đầu ra dày giữ buffering upstream. Kéo nhiều dòng sống sót vào
một lô lớn có thể phải sao chép gần toàn bộ dữ liệu và chậm hơn. Bản v4 kiểm tra
riêng điểm này thay vì giả định lô càng lớn càng nhanh.

## 7. Kiểm chứng và xem kết quả

`validation.py` đối chiếu mọi lượt với DataFusion gốc, giữ số lần xuất hiện của
dòng và NULL. Số nguyên và decimal cùng scale được so sánh chính xác. Sai khác
floating point và scale AVG giữa engine có tolerance công bố trong protocol.

`reporting.py` vẽ thời gian, tỷ số tốc độ và bảng quyết định từ JSONL thực đo.
Tỷ số `default/adaptive > 1` nghĩa là nhanh hơn. Luôn đọc thêm chi phí lựa chọn,
bảng trạng thái và kế hoạch trước khi giải thích nguyên nhân.

Thời gian toàn bộ bao gồm đăng ký bảng, lập kế hoạch, lấy mẫu, quyết định và
thực thi. Bảng dự báo không thay thế thời gian thực đo. SF30 và Taxi tháng 02 đã được xem khi phát triển v4. Đợt đo lặp trên chúng
chưa chứng minh khả năng tổng quát hóa sang workload hoặc máy khác.
