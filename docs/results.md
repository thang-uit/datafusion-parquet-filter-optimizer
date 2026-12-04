# Kết quả lịch sử v3 · ngày 04/12/2026

> Bản v3, khóa trước khi xem SF30 và Taxi tháng 02. Bản v4 tiếp tục phát triển
> sau đó, dùng notebook 03 và có kết quả riêng. Không trộn các đợt đo.

Mô hình đã cải thiện thời gian một số truy vấn so với **DataFusion 56.0.0 nguyên
bản**, là stable mới nhất được kiểm tra ở mốc này. Đây là kết quả thực đo trên
một máy, chưa phải kết luận về mọi dữ liệu hoặc bằng chứng về tính mới.

## Kết quả chính

Trung vị 7 lượt chính, sau một warmup. Thời gian gồm đăng ký bảng, lập kế hoạch,
lấy mẫu, chọn chiến lược và thực thi. Không tính hiển thị, JSON và vẽ biểu đồ.

| Workload | DataFusion gốc | Bộ lựa chọn | Gốc / bộ lựa chọn | CI bootstrap theo cặp 95% |
|---|---:|---:|---:|---:|
| TPC-H SF30, Q17 | 5268,37 ms | 2209,59 ms | **2,384×** | 2,380–2,402× |
| Taxi 2025-02, T09 | 26,07 ms | 19,66 ms | **1,326×** | 1,310–1,367× |
| Taxi 2025-02, T10 | 21,58 ms | 15,33 ms | **1,407×** | 1,373–1,464× |
| Taxi 2025-02, T12 | 28,43 ms | 30,27 ms | **0,939×** | 0,921–0,950× |

CI mô tả biến động trong đợt đo, không tự chứng minh tính độc lập hoặc khả năng
tổng quát hóa. Bảng nêu các ví dụ để giải thích cơ chế. CSV bên dưới giữ toàn bộ
truy vấn, bao gồm trường hợp nhanh hơn, chậm hơn và lỗi.

![Tỷ số tốc độ trên các truy vấn TPC-H đủ cặp đo](results/2026-12-04/tpch-sf30-speedup.png)

![Tỷ số tốc độ của toàn bộ 12 truy vấn Taxi](results/2026-12-04/taxi-2025-02-speedup.png)

Trên **20/22** câu TPC-H có đủ cặp default/adaptive hợp lệ, trung bình nhân tỷ số
là **1,051×**, chủ yếu nhờ Q17. Q18 và Q21 không được đưa vào con số này do thiếu
bộ nhớ ở đợt 4 GiB. Trên đủ 12 câu Taxi, trung bình nhân là **1,041×**. Đây là
tổng hợp mô tả, không phải tuyên bố thắng cả bộ chuẩn.

## Cải thiện đến từ đâu

Q17 giữ nguyên SQL và thuật toán join của DataFusion. Quy tắc mở rộng nhận ra
một bộ lọc động được truyền xuống nhánh quét phục vụ phép tính trung bình. Nó
ước lượng cả công việc gom nhóm phía sau scan, rồi bật lọc trong reader ở nhánh
có đủ lợi ích. Nhánh scan còn lại vẫn giữ mặc định.

Counters của lượt chính cuối cho nhánh `projection=[l_partkey, l_quantity]`:

| Counter do DataFusion in ra | Gốc | Bộ lựa chọn |
|---|---:|---:|
| Dòng reader phát ra | 180,0 triệu | 182,7 nghìn |
| Dòng bị loại khi đọc | 0 | 179,8 triệu |
| Row group bị loại bởi bộ lọc động | 0 | 0 |

Các số trên được engine làm tròn. Reader giảm số dòng đưa vào phép gom nhóm,
không có nghĩa đã tránh đọc toàn bộ dữ liệu tương ứng. Đây là bằng chứng về
thay đổi cơ chế. Mức tăng tốc lấy từ thời gian toàn truy vấn, không cộng thời
gian các toán tử song song. Q17 của DuckDB vẫn nhanh hơn bộ lựa chọn trong đợt
này, với trung vị **1746,43 ms**.

T09 lọc chuyến có cước trên 200 USD và tính nhiều tổng tài chính. Mẫu cho thấy
điều kiện thưa, đủ cơ hội tránh giải mã/materialize payload để bù chi phí lựa
chọn. T10 lọc `passenger_count IS NULL`. Mẫu của T10 có các đoạn khớp gom cụm,
khác trường hợp các dòng sống sót rải rác. Hai cơ chế đều được ghi trong bảng
quyết định và counters của notebook. Không suy từ việc lọc ít dòng rằng IO chắc
chắn giảm, T10 có cùng counter byte quét ở hai phương án.

T12 là regression rõ: bộ lựa chọn trả chi phí lấy mẫu rồi quyết định giữ lọc
sau đọc. Nó chậm hơn gốc khoảng **6,5%**. Luôn bật cũng chưa phải đáp án chung,
Q6 SF30 có trung vị 1049,51 ms khi luôn bật, so với 804,61 ms ở mặc định.
Ở T09/T10, luôn bật nhanh hơn bộ lựa chọn vì không trả chi phí quyết định.

## Điều kiện và tính đúng

- Máy Mac M2 Pro, 12 CPU logic, 16 GiB RAM. Native macOS arm64, 4 threads.
- TPC-H SF30 có **179.998.372 dòng lineitem**, tám tệp Parquet tổng khoảng 6,67 GiB.
  Đợt chính giới hạn engine 4096 MiB, timeout 180 giây.
- Taxi tháng 2025-02 có **3.577.543 chuyến**, dùng nguyên tệp TLC. Giới hạn 1024 MiB,
  timeout 60 giây. Tiền tính bằng USD, quãng đường bằng dặm.
- Cùng binary Rust cho default/on/off/adaptive. DuckDB 2.0.1 đọc cùng Parquet.
  PostgreSQL không nằm trong đợt kiểm chứng SF30 này.
- Mỗi lượt là process mới, các phương án chạy tuần tự và shuffle với seed 42.
  Có warmup, không xóa cache OS. Không coi đây là thí nghiệm cold-cache.
- TPC-H chạy **880 lượt**, gồm warmup. **824 lượt thành công đều khớp đối chứng**,
  56 lượt lỗi tài nguyên. Taxi chạy **480 lượt và cả 480 đều khớp đối chứng**.
  Kiểm tra NULL, multiplicity và tolerance theo [protocol](benchmark-protocol.md).
- Mô hình khóa ở commit `0f4d97c`, sau phát triển trên SF0.1/SF1 và Taxi 2025-01.
  Không chỉnh hệ số hoặc thuật toán theo kết quả SF30/2025-02.
- Hai truy vấn thời gian Taxi đổi literal tháng 01 thành 02, giữ nguyên ngày,
  giờ và cấu trúc. Đợt giữ literal 01 trên tệp tháng 02 được giữ riêng, có hai
  điều kiện không khớp. Việc gắn tháng không thay đổi mô hình tối ưu.

## Lỗi bộ nhớ được giữ nguyên

Ở 4 GiB, Q18 lỗi với default/off/adaptive, Q21 lỗi với cả bốn phương án
DataFusion. Log nêu `HashJoinInput` có reservation không thể spill. DuckDB hoàn
thành cả 22 câu, còn luôn bật hoàn thành Q18.

Kiểm tra riêng mỗi ngân sách chỉ một lượt, không dùng để kết luận tốc độ:

| Ngân sách engine | Q18 | Q21 |
|---|---|---|
| 6 GiB | default/off/adaptive lỗi, on/DuckDB chạy được | Bốn phương án DataFusion lỗi, DuckDB chạy được |
| 8 GiB | default/off/adaptive vẫn lỗi, on/DuckDB chạy được | Cả năm phương án chạy được |

Không ghép các lần kiểm tra tài nguyên vào đợt đo 7 lượt. Bộ lựa chọn hiện chưa
mô hình hóa đầy đủ rủi ro bộ nhớ của các nhánh join này.

## Xem và tái lập

- [Notebook chạy lại và đọc số liệu](../notebooks/02_SF30_Validation.ipynb).
  Bản có output nằm cục bộ tại `results/02_SF30_Validation.executed.ipynb`.
- [Lệnh chuẩn bị và chạy](../README.md), [giải thích mã](code-walkthrough.md).
- [Tất cả timing TPC-H](results/2026-12-04/tpch-sf30-timings.csv),
  [tất cả speedup TPC-H](results/2026-12-04/tpch-sf30-speedups.csv),
  [trạng thái TPC-H](results/2026-12-04/tpch-sf30-status.csv).
- [Tất cả timing Taxi](results/2026-12-04/taxi-2025-02-timings.csv),
  [tất cả speedup Taxi](results/2026-12-04/taxi-2025-02-speedups.csv),
  [trạng thái Taxi](results/2026-12-04/taxi-2025-02-status.csv).
- [Môi trường, checksum, model và revision](results/2026-12-04/environment.json).
  Các tệp công bố đã bỏ đường dẫn cá nhân. Log và kế hoạch đầy đủ giữ cục bộ.

Đóng góp hiện tại là quy tắc chọn vị trí lọc theo chi phí, có hai đường tĩnh và
động, tích hợp qua API mở rộng kế hoạch vật lý. Không cần sửa SQL hoặc fork bộ
giải mã. Cần khảo sát related work, thêm phân bố dữ liệu, máy và truy vấn chưa
dùng để phát triển trước khi khẳng định tính mới hoặc đề xuất đóng góp upstream.
