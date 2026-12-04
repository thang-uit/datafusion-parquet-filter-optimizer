# Một tiêu chuẩn đo cho cả hai bộ dữ liệu

Tiêu chuẩn nằm duy nhất tại `configs/experiment.json`. Notebook và lệnh
`pfbench run-standard` cùng đọc cấu hình này. Không chọn số lượt theo dataset,
không dừng khi thấy kết quả có lợi, không lấy một lượt nhanh nhất để báo cáo.

| Tham số | Giá trị chung |
|---|---|
| Lượt chính | 15 cho từng truy vấn và từng phương án |
| Warmup | 1, lưu log nhưng không đưa vào thống kê chính |
| Threads | 4 |
| Memory pool | 4096 MiB |
| Timeout | 180 giây mỗi lượt |
| Thứ tự | Xáo trộn phương án trong từng query/lượt, seed 42 |
| Phương án | default, adaptive, batched |
| Số đại diện | Trung vị đủ 15 lượt chính đúng |
| Khoảng mô tả | Bootstrap 95% theo cặp, 2000 lần lấy mẫu lại |
| Mức cải thiện thực tiễn | Giảm ít nhất 5% và khoảng tỷ số gốc/mới nằm trên 1 |

15 lượt là ngân sách cố định do dự án khai báo, không phải một chuẩn thống kê
phổ quát hoặc bảo đảm hội tụ. Khoảng bootstrap chỉ mô tả biến động trong đợt
đo, chưa chứng minh các lượt độc lập. Nhóm có khoảng đi qua 1 được coi là chưa
rõ, không tăng lượt riêng để tìm kết quả thuận lợi.

## Điều kiện công bằng

- Giữ TPC-H SF30, 22 SQL upstream và Parquet hiện có. Taxi giữ nguyên tháng
  2025-02, 12 SQL đã gắn tháng. Không sinh hoặc chuyển đổi lại dữ liệu.
- Ba phương án dùng cùng DataFusion 56.0.0, cùng executable release và dependency.
  `batched` chỉ đặt session batch size 32768, không có quy tắc chọn lọc của dự án.
- Mỗi lượt là process mới. Các phương án và hai bộ chạy tuần tự. Không build,
  sinh dữ liệu hoặc benchmark khác đồng thời. Có lock chống chạy trùng workspace.
- Không xóa cache OS. Warmup không bảo đảm toàn bộ SF30 nằm trong RAM. Không
  gọi đây là thí nghiệm cold-cache, hoặc đồng nhất process mới với cache lạnh.
- Khóa model trước khi chạy cả hai bộ. Mỗi suite còn lưu SQL, model, protocol,
  manifest hash, source hash, executable hash và cấu hình thực tế.
- Chỉ công bố current.json sau khi cả hai suite kết thúc. Notebook từ chối dữ
  liệu cũ nếu protocol, model, manifest hoặc tham số thực tế khác cấu hình hiện hành.

## Thời gian và tính đúng

`total_ms` gồm đăng ký bảng, lập kế hoạch, metadata, lấy mẫu, quyết định và thực
thi thu đủ kết quả. Không gồm JSON, hiển thị kế hoạch hoặc plotting. Dùng chỉ
số này để kết luận tốc độ, không cộng thời gian toán tử song song.

`process_wall_ms` đo thêm khởi động worker và xuất JSON, giữ riêng. RSS lấy mẫu
10 ms có thể bỏ lỡ đỉnh ngắn. Memory pool 4 GiB không phải tổng RSS của process.

Kiểm tra mọi lượt với kết quả DataFusion gốc khi có. Giữ multiplicity và NULL.
Số nguyên/decimal cùng kiểu so sánh chính xác, float dùng rtol=1e-8, atol=1e-7.
Lỗi, timeout và mismatch giữ trong log. Nhóm thiếu hoặc sai không có thanh thời
gian bằng 0 và không được ghép vào tỷ số tốc độ. Q15 chạy đủ tạo view, SELECT, DROP.

## Phạm vi kết luận

SF30 và Taxi tháng 02 đã được xem khi phát triển mô hình. Quy trình thống nhất
không biến chúng thành holdout. Đây vẫn là kiểm chứng trên workload đã biết,
một máy Mac M2 Pro, RAM 16 GiB. Cần dữ liệu và máy chưa dùng phát triển trước
khi khẳng định tính tổng quát hoặc tính mới.

Lệnh `pfbench run` cho thí nghiệm riêng vẫn cho phép override. Metadata đánh dấu
không khớp tiêu chuẩn và notebook chính không nhận kết quả đó làm đợt hiện hành.
Các đối chứng DuckDB/PostgreSQL là công cụ bổ sung, không nằm trong đợt chính này.
