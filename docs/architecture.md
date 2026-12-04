# Kiến trúc

## Phạm vi triển khai

Mã nghiên cứu dùng DataFusion 56.0.0, Arrow/Parquet 60.x được khóa trong Cargo.lock.
Đây là nguyên mẫu chạy được, chưa phải khẳng định mô hình tối ưu cho mọi dữ liệu.

`filter-cost` không phụ thuộc DataFusion. Crate này định nghĩa đặc trưng, tham số,
khoảng ước lượng tỷ lệ giữ lại và chính sách chọn chiến lược. Không nhận tên query.

`datafusion-filter` cung cấp `PhysicalOptimizerRule` chạy sau các quy tắc mặc định.
Đầu vào dùng pushdown=false. Quy tắc chỉ bật thêm lọc trong `ParquetSource` khi
ước lượng đủ lợi ích. Bộ lọc bắt buộc ở phía sau vẫn được giữ. Không tắt một bộ
lọc mà upstream đã xác nhận exact và có thể đã bỏ residual.

`bench-cli` tạo session mới, đăng ký bảng, thực thi từng câu SQL và xuất JSON.
`pfbench` chuẩn bị dữ liệu, chạy các worker tuần tự và kiểm tra kết quả. Notebook
gọi các hàm này, không chứa bản sao thuật toán.

## Mô hình ban đầu

Đọc metadata để ước lượng byte chưa nén của các cột lọc và cột đầu ra còn lại.
Với kiểu nguyên thủy, chi phí dùng `max(byte Parquet chưa nén, số dòng × độ rộng
kiểu Arrow)`. Parquet chưa nén vẫn có dictionary/RLE nên chưa phải kích thước
mảng Arrow. Đại lượng này là proxy công việc CPU, không phải byte đọc đĩa.
Lấy tối đa 3 cửa sổ ở các row group cách nhau, 2048 dòng/cửa sổ. Ngân sách mặc
định giới hạn 64 tệp và 32 MiB tổng dung lượng column chunk nén của nhóm mẫu.
Giới hạn số dòng không có nghĩa lượng IO đúng bằng số dòng đó: có thể phải đọc
cả trang/chunk. Hệ thống từ chối probe nếu ngân sách metadata vượt giới hạn.

Mẫu đo tỷ lệ TRUE (NULL bị loại), số lần mặt nạ đổi trạng thái, chi phí giải mã
và đánh giá biểu thức. Wilson upper bound làm ước lượng tỷ lệ giữ lại bảo thủ hơn.
Mẫu là cửa sổ liên tiếp nên không có đảm bảo IID hoặc đại diện toàn bộ dữ liệu.

Chi phí dự đoán gồm giải mã cột lọc, giải mã payload, đánh giá điều kiện, quản lý
selection và chi phí probe. Mô hình có penalty cho các dòng còn lại rải rác.
Mặt nạ mẫu được xấp xỉ bằng mô hình chuyển trạng thái bậc một: tỷ lệ giữ lại và
xác suất từ dòng bị loại sang dòng được giữ. Từ đó dự báo xác suất một block
công việc chứa ít nhất một dòng cần lấy. Điều này phân biệt đoạn khớp ngắn với
đoạn dài tốt hơn penalty tuyến tính theo số lần đổi trạng thái. Block 1024 dòng
là tham số của mô hình, không phải khẳng định kích thước trang Parquet thực tế.
Mẫu liên tiếp và xấp xỉ Markov vẫn có thể sai, cần công bố cả regression.

Các hệ số mặc định là giả định nghiên cứu, phải hiệu chỉnh trên tập train và
đánh giá trên tập holdout. Không coi các thời gian dự đoán là profiler chính xác.

Đoạn probe nhỏ có fixed overhead nên suy rộng tốc độ giải mã sang toàn tệp có
thể lệch. Tốc độ dùng trong dự báo được chặn bởi hệ số hiệu chỉnh
`decode_ns_per_byte`. Trước khi lấy mẫu, metadata phải cho thấy lợi ích tốt nhất
có thể bù chi phí selection và ngưỡng probe. Cần kiểm tra riêng sai số mô hình,
không chỉ số query thắng.

Chi phí xử lý theo dòng được chia theo số phân vùng quét có thể hoạt động,
nhưng thời gian wall của pha lấy mẫu được cộng riêng vì nó nằm trước thực thi.
Các cửa sổ mẫu được đọc bằng scoped worker, tối đa ba worker và không vượt số
phân vùng quét. Không giảm số cửa sổ để tạo speedup. Ngân sách IO là tổng của
các cửa sổ, không phải ngân sách riêng cho từng worker.

## Bộ lọc động từ hash join

Nhánh thứ hai không lấy mẫu Parquet. Quy tắc lấy thống kê qua
`StatisticsContext::compute_arc`, tìm bộ lọc do `HashJoinExec` tạo bằng
`PhysicalExpr::expression_id`. Chỉ hỗ trợ phép nối một khóa cột. Không dùng tên
bảng hoặc số truy vấn để quyết định.

Ước lượng tỷ lệ khóa được giữ là `min(1, build_rows / probe_distinct_keys)`.
Ưu tiên NDV từ thống kê, nếu thiếu thì dùng miền số nguyên min/max bị chặn bởi
số dòng nhánh dò. Đây là giả thuyết khóa phân bố đều, không phải số dòng thực đo.
Khóa trùng, miền thưa, tương quan và thống kê sai đều có thể làm dự đoán lệch.

Mô hình so sánh giải mã payload và dò hash join với kiểm tra bộ lọc động sớm,
giải mã payload còn lại và dò join cho các dòng sống sót. Chỉ bật khi cả tỷ lệ
giữ lại dự báo và biên lợi ích đạt ngưỡng. Bộ lọc động vẫn do DataFusion tạo và
cập nhật khi chạy. Dự án chỉ chọn bật lọc trong bộ đọc, không thay thuật toán join
và không tự tạo đáp án. Predicate bắt buộc và điều kiện nối vẫn được giữ.

Phiên bản mới đếm thêm grouped aggregate ở đường đơn từ scan tới join tạo bộ
lọc. Khi bộ lọc động được đẩy qua GROUP BY theo khóa nối, lọc ở reader có thể
tránh cả công việc gom nhóm. Lọc tĩnh SQL vốn đã có FilterExec trước aggregate
không có khoản tiết kiệm này. Đây là hai trường hợp chi phí khác nhau.

Chỉ hỗ trợ một tầng grouped aggregate. Chỉ tính pha Partial/Single trên dòng đầu vào, không tính lại pha Final trên
toàn bộ dòng thô. Số dòng dùng để tính chi phí lấy từ scan, không lấy số dòng
đã giảm sau aggregate. Đường đi qua một join khác chưa được mô hình hóa, nên
giữ mặc định. Các ước lượng vẫn phụ thuộc dữ liệu, kiểu cột và độ chính xác thống kê.

Các example `calibrate_lookup` và `calibrate_pipeline` đo thành phần trên dữ
liệu Arrow tổng hợp riêng. Chúng không tự sửa mô hình. Kết quả khác nhau giữa
microbenchmark và truy vấn đầy đủ cho thấy không thể coi một hệ số ns/dòng là
hằng số đúng trên mọi dữ liệu. Các hệ số hiện tại vẫn là hệ số phát triển.

Các hệ số mặc định được chỉnh trong giai đoạn phát triển trên SF0.1/SF1 và Taxi
2025-01. Kết quả trên các dữ liệu này là **kết quả phát triển**, không phải kiểm
chứng độc lập. Mô hình đã được khóa ở commit `0f4d97c` trước khi đo SF30 và Taxi
2025-02. Thay đổi sau đó chỉ hoàn thiện lớp thực nghiệm và trình bày kết quả.

## Giới hạn và tính đúng

Chỉ probe nguồn local, schema phẳng và biểu thức vật lý trong danh sách hỗ trợ.
Không probe UDF, biểu thức volatile, dynamic filter không hỗ trợ, nguồn từ xa,
scan có LIMIT, schema lồng nhau. Lỗi probe giữ nguyên kế hoạch và ghi rõ lý do.
Lấy mẫu chỉ phục vụ quyết định, không dùng để suy ra đáp án hay bỏ điều kiện SQL.

Chưa thay decoder của Arrow, chưa chuyển chiến lược giữa chừng khi chạy. Đây là
điểm mở rộng để thực nghiệm chọn chiến lược trước scan. Issue #22883 được dùng
làm nguồn thảo luận liên quan, không phải bằng chứng rằng kỹ thuật này có tính mới.

## Hướng đóng góp upstream

Sau khi xác định cải tiến ổn định, tách thay đổi tối thiểu kèm regression test,
microbenchmark, số liệu workload công khai và phân tích regression. Kiểm tra lại
DataFusion stable/main lúc đó. Chưa gửi issue hoặc PR tự động.

Nguồn: https://github.com/apache/datafusion/issues/22883

API: https://docs.rs/datafusion/56.0.0/datafusion/physical_optimizer/trait.PhysicalOptimizerRule.html

Thống kê: https://docs.rs/datafusion/56.0.0/datafusion/physical_plan/statistics/struct.StatisticsContext.html
