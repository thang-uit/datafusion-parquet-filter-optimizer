# Bộ lựa chọn v4: giảm chi phí dự đoán và đồng bộ lô xử lý

TPC-H giữ nguyên **SF30**, Parquet và 22 SQL. Taxi vẫn dùng nguyên tệp tháng
2025-02 và 12 SQL đã gắn tháng. Bản v3 được lưu riêng làm đối chứng, không ghi
đè kết quả cũ. Thử nghiệm v4 tiếp tục dùng DataFusion 56.0.0.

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
3. **Pilot có ngân sách nhỏ.** Bản v4 mặc định lấy một cửa sổ 512 dòng ở nhóm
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
| `previous` | Chạy lại binary v3 và model v3 đã lưu riêng |
| `adaptive` | Bản v4 với metadata, pilot và lựa chọn lô |
| `batched` | DataFusion nguyên bản, chỉ đặt batch size toàn session thành 32768 |

Nếu `adaptive` chỉ hơn `default` nhưng ngang `batched`, chưa được gán toàn bộ
lợi ích cho dự đoán chi phí. Phải đọc đồng thời cả bốn phương án. `previous`
thực sự gọi binary cũ, không dùng số liệu lịch sử thay cho một lượt chạy mới.
Checksum binary và model cũ nằm trong metadata của đợt đo.

## Tính đúng và giới hạn

Metadata NULL là số đếm. Phân bố của NULL bên trong nhóm hàng, tính đều của miền
khóa nguyên và tính gom cụm của thời gian vẫn là giả thuyết về chi phí. Khoảng
min/max hẹp chưa chứng minh các bản ghi bên trong đã sắp thứ tự. Thống kê sai
hoặc pilot không đại diện có thể gây chọn chậm hơn, nhưng mọi điều kiện SQL và
điều kiện nối bắt buộc vẫn phải được áp dụng.

`FileScanConfig::open` ghi đè batch hint của FileSource bằng batch size từ config
hoặc session. Vì vậy v4 đặt `FileScanConfig.batch_size`, kèm kiểm thử xác nhận
150.000 dòng đi qua reader thành ba lô khi chọn 65.536 dòng/lô trong fixture.
FilterExec giữ projection, fetch và predicate khi thay kích thước lô.

## Phân biệt phát triển và đánh giá độc lập

SF30 và Taxi 2025-02 đã được xem trong quá trình phát triển v4. Các lần đo lại
trên chúng là kiểm chứng kỹ thuật trên workload đã biết, **không còn là holdout
độc lập cho v4**. Không được dùng nhãn holdout của kết quả v3 cho thuật toán mới.

Mã và model phải được khóa trước đợt đo lặp chính. Công bố đủ truy vấn, lỗi,
regression và chi phí dự đoán. Số câu có thời gian đại diện thấp hơn không đồng
nghĩa tất cả đều cải thiện ổn định. Trong bảng tổng kết, ngưỡng cải thiện thực
tiễn được công bố trước là giảm ít nhất 5%, kèm khoảng bootstrap của tỷ số hoàn
toàn trên 1 trong đợt đo. Khoảng này vẫn chỉ mang tính mô tả.

## Chạy lại

Chạy ở thư mục repository sau khi kích hoạt `.venv` và build release:

```bash
pfbench run --manifest data/tpch/sf-30/manifest.json --queries benchmarks/tpch/queries --output results/tpch-v4-new --strategies default adaptive batched --model configs/model-v4.json --repeats 7 --warmups 1 --threads 4 --memory-mib 4096 --timeout 180
pfbench run --manifest data/taxi/2025-02/manifest.json --queries data/workloads/taxi-2025-02 --output results/taxi-v4-new --strategies default adaptive batched --model configs/model-v4.json --repeats 15 --warmups 1 --threads 4 --memory-mib 1024 --timeout 60
```

Để có thêm đối chứng v3, thêm `previous` vào strategies và chỉ rõ hai tệp đã
được lưu từ trước bằng `--previous-binary` và `--previous-model`. Không nhận
diện binary cũ bằng tên tệp, metadata ghi SHA256 của nội dung thực tế.

Các lệnh chạy tuần tự. Output phải là thư mục mới. Dữ liệu không được sinh lại,
không thay SF, không chạy build hoặc thí nghiệm khác trong lúc đo.
