# Kiến trúc

## Phạm vi triển khai

Mã nghiên cứu dùng DataFusion 56.0.0, Arrow/Parquet 60.x được khóa trong Cargo.lock.
Đây là nguyên mẫu chạy được, chưa phải khẳng định mô hình tối ưu cho mọi dữ liệu.

`filter-cost` không phụ thuộc DataFusion. Crate này định nghĩa đặc trưng, tham số,
khoảng ước lượng tỷ lệ giữ lại và chính sách chọn chiến lược. Không nhận tên query.

`datafusion-filter` cung cấp `PhysicalOptimizerRule` chạy sau các quy tắc mặc định.
Đầu vào dùng pushdown=false. Quy tắc chỉ bật thêm lọc trong `ParquetSource` khi
ước lượng đủ lợi ích. Chỉ cơ chế exact-filter của upstream mới được loại bộ lọc lặp phía sau. Không
tắt một bộ lọc mà upstream đã xác nhận exact và có thể đã bỏ residual. Bộ lựa chọn
đồng thời chọn kích thước lô đọc và chỉ tăng ghép lô cho đầu ra lọc thưa.

`bench-cli` tạo session mới, đăng ký bảng, thực thi từng câu SQL và xuất JSON.
`pfbench` chuẩn bị dữ liệu, chạy các worker tuần tự và kiểm tra kết quả. Notebook
gọi các hàm này, không chứa bản sao thuật toán.

## Bộ lọc tĩnh

Ước lượng từ metadata trước. NULL dùng số đếm, khóa nguyên dùng giả định miền
khóa đều, thời gian dùng nội suy khi các khoảng min/max có dấu hiệu cục bộ.
Thống kê không phù hợp thì cân nhắc một pilot 512 dòng tại nhóm hàng đủ điều
kiện gần giữa tệp. Pilot chỉ giải mã cột lọc và có ngân sách chunk nén.

Mô hình so sánh công việc giải mã, đánh giá điều kiện, quản lý selection và
residual cần thiết. Các dòng còn lại rải rác có thể chạm nhiều block giải mã.
Chi phí pilot và metadata được tính vào quyết định và thời gian đo thực tế.
Chỉ bật reader filter khi lợi ích dự báo vượt biên an toàn 10%. Mẫu không được
quyết định đáp án hoặc dùng để bỏ điều kiện SQL.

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

## Chọn lô và tính đúng

`batch::resize_batches()` chọn số dòng theo working set và độ rộng kiểu Arrow,
đặt `FileScanConfig.batch_size`. Chỉ tăng ghép lô của FilterExec khi tỷ lệ giữ
lại tĩnh dự báo không quá 25%. Đầu ra dày giữ buffering chuẩn để tránh sao chép dư.

Khi bật lọc tĩnh, gọi `FilterPushdown` pha Pre và `ProjectionPushdown` của
DataFusion. Chỉ upstream xác nhận exact mới được loại residual lặp phía sau.
Không xóa bộ lọc theo tỷ lệ khớp của pilot.

Quy trình đo chính dùng một model, một notebook và một tiêu chuẩn từ
`configs/experiment.json`. DataFusion gốc, bộ lựa chọn và đối chứng batch dùng
cùng binary. Bộ dữ liệu không được dùng làm tên điều kiện trong chính sách chọn.

SF30 và Taxi tháng 02 đã được dùng trong phát triển, nên đo lại chúng chưa là
kiểm chứng độc lập. Giữ các giả định phân bố và hệ số trong `configs/model.json`.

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
