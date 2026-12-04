# Bộ lựa chọn hiện hành: giảm chi phí dự đoán và đồng bộ lô xử lý

TPC-H giữ nguyên **SF30**, Parquet và 22 SQL. Taxi dùng nguyên tệp tháng
2025-02 và 12 SQL. Cả hai dùng cùng `configs/experiment.json` và
`configs/model.json`, không duy trì nhánh chạy mô hình cũ.

## Những thay đổi kỹ thuật

1. **Ước lượng từ metadata trước khi đọc mẫu.** `null_count` cung cấp số dòng
   NULL. Khoảng thời gian dùng nội suy min/max của các row group, chỉ khi các
   khoảng này có dấu hiệu cục bộ thay vì phủ gần toàn miền dữ liệu ở mọi nhóm.
   So sánh bằng trên khóa nguyên dùng ước lượng miền khóa và giả định mặt nạ
   rải rác. Không coi nội suy là số dòng chính xác.
2. **Tính cả chi phí lấy mẫu từ column chunk.** Giới hạn 512 dòng vẫn có thể cần
   đọc hoặc giải mã cả trang/chunk. Cổng đánh giá lợi ích tính thêm dung lượng
   nén của nhóm dự định lấy mẫu. Không lấy mẫu nếu lợi ích tốt nhất không đủ
   bù khoản chi phí dự báo này và biên an toàn.
3. **Pilot có ngân sách nhỏ.** Bản hiện hành mặc định lấy một cửa sổ 512 dòng ở nhóm
   hàng đủ điều kiện gần giữa nguồn dữ liệu. Đây là lựa chọn kỹ thuật để giảm
   overhead, có rủi ro không đại diện dữ liệu. Prefix có thể thiên lệch trên dữ
   liệu đã sắp xếp. Ước lượng chỉ chọn vị trí lọc, không quyết định đáp án SQL.
4. **Mô hình chi phí của mặt nạ.** Tách công việc quét bitmap theo từ 64 bit và
   công việc xử lý các ranh giới run. Các đoạn liên tiếp và các dòng sống sót
   rải rác không được gán cùng chi phí quản lý selection.
5. **Bỏ lọc lặp khi reader áp dụng chính xác.** Sau khi chọn bật reader, sử dụng
   `FilterPushdown::new()` và `ProjectionPushdown` của DataFusion để xử lý
   residual và ánh xạ cột. Chỉ upstream được xác nhận một điều kiện đã được áp
   dụng đầy đủ. Không xóa `FilterExec` bằng tỷ lệ khớp trong mẫu.
6. **Đồng bộ lô qua reader và FilterExec.** Mô hình chọn số dòng từ ngân sách
   working set và độ rộng kiểu Arrow, có cap trong model. Trường hợp chuỗi dùng
   độ rộng giả định 32 byte. Chỉ tăng mục tiêu coalesce của FilterExec khi ước
   lượng bộ lọc tĩnh giữ không quá 25% đầu vào. Bộ lọc giữ phần lớn dòng vẫn
   dùng cách buffering của upstream, tránh ghép và sao chép gần toàn bộ dữ liệu
   chỉ để lấp đầy một lô lớn. Không dùng tỷ lệ của dynamic filter để suy tỷ lệ
   của residual SQL khác biểu thức. Giữ nguyên số
   thread, giới hạn RAM và bộ giải mã. Thay đổi này cần đối chứng riêng vì một
   phần lợi ích có thể đạt được chỉ bằng cấu hình batch size.
7. **Nhận diện bộ lọc động trong phép AND.** Ghép từng expression ID với join
   tạo bộ lọc, kể cả khi nó đi cùng điều kiện SQL. Vẫn giới hạn đường thống kê
   ở join một khóa và pipeline được hỗ trợ. Không suy theo tên bảng hoặc mã query.

## Vì sao có đối chứng batch

Các phương án trong đợt mới:

| Tên | Thực hiện |
|---|---|
| `default` | Cấu hình release DataFusion 56.0.0 |
| `adaptive` | Bản hiện hành với metadata, pilot và lựa chọn lô |
| `batched` | DataFusion nguyên bản, chỉ đặt batch size toàn session thành 32768 |

Nếu `adaptive` chỉ hơn `default` nhưng ngang `batched`, chưa được gán toàn bộ
lợi ích cho dự đoán chi phí. Phải đọc đồng thời cả ba phương án.

## Tính đúng và giới hạn

Metadata NULL là số đếm. Phân bố của NULL bên trong nhóm hàng, tính đều của miền
khóa nguyên và tính gom cụm của thời gian vẫn là giả thuyết về chi phí. Khoảng
min/max hẹp chưa chứng minh các bản ghi bên trong đã sắp thứ tự. Thống kê sai
hoặc pilot không đại diện có thể gây chọn chậm hơn, nhưng mọi điều kiện SQL và
điều kiện nối bắt buộc vẫn phải được áp dụng.

`FileScanConfig::open` ghi đè batch hint của FileSource bằng batch size từ config
hoặc session. Vì vậy hiện hành đặt `FileScanConfig.batch_size`, kèm kiểm thử xác nhận
150.000 dòng đi qua reader thành ba lô khi chọn 65.536 dòng/lô trong fixture.
FilterExec giữ projection, fetch và predicate khi thay kích thước lô.

## Phân biệt phát triển và đánh giá độc lập

SF30 và Taxi 2025-02 đã được xem trong quá trình phát triển hiện hành. Các lần đo lại
trên chúng là kiểm chứng kỹ thuật trên workload đã biết, **không còn là holdout
độc lập cho hiện hành**. Không gọi dữ liệu đã dùng phát triển là holdout độc lập.

Mã và model phải được khóa trước đợt đo lặp chính. Công bố đủ truy vấn, lỗi,
regression và chi phí dự đoán. Số câu có thời gian đại diện thấp hơn không đồng
nghĩa tất cả đều cải thiện ổn định. Trong bảng tổng kết, ngưỡng cải thiện thực
tiễn được công bố trước là giảm ít nhất 5%, kèm khoảng bootstrap của tỷ số hoàn
toàn trên 1 trong đợt đo. Khoảng này vẫn chỉ mang tính mô tả.

## Chạy lại

Sau khi chuẩn bị dữ liệu và build release, chạy một lệnh cho cả hai bộ:

```bash
pfbench run-standard --output results/run-new
```

Output phải mới. Hai bộ chạy tuần tự, cùng 15 lượt chính, 1 warmup, 4 threads,
4096 MiB, timeout 180 giây. Không sinh dữ liệu, đổi SF hoặc build đồng thời.
Chi tiết thống kê và điều kiện đo ở [quy trình thực nghiệm](benchmark-protocol.md).
