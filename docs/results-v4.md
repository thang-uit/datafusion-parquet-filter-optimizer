# Kết quả v4 · giữ nguyên TPC-H SF30

Đo ngày 04/12/2026 trên Mac M2 Pro, RAM 16 GiB. Đối chứng là **DataFusion 56.0.0**,
stable mới nhất đã kiểm tra khi khóa đợt đo. Bản v4 cải thiện phạm vi so với v3,
nhưng chưa vượt trội ở mọi truy vấn. Các số dưới đây là thời gian thu đủ kết quả,
bao gồm metadata, lấy mẫu và chọn chiến lược.

## Kết quả chính

| Workload | Trung vị thấp hơn gốc | Giảm ≥5% và CI tỷ số trên 1 | Chậm hơn | Thiếu kết quả |
|---|---:|---|---|---|
| Taxi, đủ 12 câu | **11/12** | **T02, T07, T08, T09, T10** | T12 tăng 3,05% | Không |
| TPC-H SF30, đủ 22 câu đã chạy | **14/20 câu so sánh được** | **Q17 giảm 57,91%** | 6 câu tăng tối đa 1,76% | Q18, Q21 lỗi bộ nhớ |

Taxi đo 15 lượt chính, TPC-H đo 7 lượt chính. Mỗi phương án có thêm một warmup.
“Thấp hơn” chỉ nói về trung vị. Cột giảm ≥5% dùng ngưỡng thực tiễn và bootstrap
95% theo cặp đã công bố trước đợt đo. Khoảng này mô tả biến động của đợt đo,
không tự chứng minh tính độc lập hoặc khả năng tổng quát hóa.

![Toàn bộ 12 truy vấn Taxi, số ms và phần trăm thay đổi](results/2026-12-04-v4/taxi-2025-02-latency-changes.png)

### Thời gian Taxi

| Truy vấn | Gốc (ms) | V4 (ms) | Giảm thời gian |
|---|---:|---:|---:|
| T01 | 6.382 | 6.185 | +3.08% |
| T02 | 17.657 | 16.280 | +7.80% |
| T03 | 9.264 | 8.809 | +4.91% |
| T04 | 11.565 | 11.194 | +3.21% |
| T05 | 10.523 | 10.285 | +2.27% |
| T06 | 13.280 | 12.809 | +3.55% |
| T07 | 6.650 | 5.586 | +16.01% |
| T08 | 23.233 | 21.168 | +8.89% |
| T09 | 27.092 | 18.924 | +30.15% |
| T10 | 21.600 | 13.867 | +35.80% |
| T11 | 34.166 | 33.485 | +1.99% |
| T12 | 29.550 | 30.450 | -3.05% |

### Thời gian TPC-H SF30

![Đủ 22 câu TPC-H, có cả hai câu lỗi](results/2026-12-04-v4/tpch-sf30-latency-changes.png)

| Truy vấn | Gốc (ms) | V4 (ms) | Giảm thời gian |
|---|---:|---:|---:|
| Q01 | 2562.828 | 2537.719 | +0.98% |
| Q02 | 475.071 | 474.003 | +0.22% |
| Q03 | 1748.894 | 1777.645 | -1.64% |
| Q04 | 874.134 | 853.104 | +2.41% |
| Q05 | 2644.433 | 2636.714 | +0.29% |
| Q06 | 798.009 | 775.258 | +2.85% |
| Q07 | 3137.066 | 3104.953 | +1.02% |
| Q08 | 2231.539 | 2235.565 | -0.18% |
| Q09 | 4608.281 | 4651.422 | -0.94% |
| Q10 | 2125.972 | 2127.164 | -0.06% |
| Q11 | 369.815 | 360.681 | +2.47% |
| Q12 | 771.457 | 744.703 | +3.47% |
| Q13 | 2107.140 | 2144.246 | -1.76% |
| Q14 | 1281.605 | 1263.706 | +1.40% |
| Q15 | 2376.467 | 2326.101 | +2.12% |
| Q16 | 328.626 | 322.231 | +1.95% |
| Q17 | 5108.202 | 2149.866 | +57.91% |
| Q18 | — | — | Lỗi bộ nhớ |
| Q19 | 1782.132 | 1757.248 | +1.40% |
| Q20 | 1899.085 | 1917.648 | -0.98% |
| Q21 | — | — | Lỗi bộ nhớ |
| Q22 | 420.276 | 410.869 | +2.24% |

Giá trị dương là giảm thời gian, âm là tăng. Dấu — không phải thời gian bằng 0.
Q18/Q21 không được đưa vào tỷ số tốc độ hoặc trung bình của các cặp hợp lệ.

## Phần nào do lựa chọn chi phí, phần nào do batch

Cùng đợt đo có bốn phương án: DataFusion gốc, binary v3 chạy lại, v4 và DataFusion
gốc chỉ đặt session batch size 32768. Chỉ so với mặc định chưa đủ để quy toàn bộ
speedup cho bộ lựa chọn.

| So với DataFusion gốc | Taxi: thấp hơn / cải thiện ≥5% kèm CI | TPC-H: thấp hơn / cải thiện ≥5% kèm CI |
|---|---:|---:|
| V3 chạy lại | 3/12 · 2 câu | 8/20 · 1 câu |
| V4 | **11/12 · 5 câu** | **14/20 · 1 câu** |
| Chỉ batch 32K | 12/12 · 8 câu | 20/20 · 6 câu |

Trong cùng đợt đo, v4 có trung vị thấp hơn v3 ở 12/12 câu Taxi và 16/20 câu TPC-H.
Số 4/12 của v3 trong đợt lịch sử là số liệu của một đợt khác. Không trộn thời
gian lịch sử với lần chạy v4 để tạo tỷ số.

V4 cũng vượt đối chứng batch 32K ít nhất 5%, kèm khoảng thuận lợi, ở **cả năm câu
T02, T07, T08, T09, T10** và **Q17**. Vì vậy lợi ích ở các câu này không chỉ được
giải thích bằng tăng batch. Ở phần lớn các câu còn lại, batch 32K đơn thuần vẫn
nhanh hơn v4. Đây là chi phí và giới hạn thật của bộ lựa chọn hiện tại.

Q17: gốc 5108,202 ms, v3 2198,410 ms, v4 2149,866 ms, batch 32K 4963,564 ms.
V4 giữ lợi ích lớn của bộ lọc động qua nhánh gom nhóm. So với v3, cải thiện thêm
chỉ khoảng 2,21%, chưa đạt ngưỡng 5% của đợt này. Không coi Q17 là một cải thiện
mới lớn của v4.

Trung bình nhân tỷ số gốc/v4 là khoảng 1,116× trên 12 câu Taxi và 1,053× trên
20 câu TPC-H hợp lệ, tương ứng mức giảm thời gian chuẩn hóa 10,37% và 5,07%.
Đây là tổng hợp cho các câu có trọng số bằng nhau, **không phải phần trăm giảm
của tổng thời gian chạy cả bộ**.

![Taxi: đối chứng đủ bốn phương án](results/2026-12-04-v4/taxi-2025-02-timings-strategies.png)

## Các thay đổi kỹ thuật và bằng chứng

- **Metadata trước pilot.** Số NULL, miền khóa nguyên và khoảng thời gian có
  kiểm tra locality giúp một số scan quyết định mà không giải mã mẫu.
- **Pilot có chi phí chunk.** Dùng một cửa sổ 512 dòng khi cần, tính cả công việc
  chunk nén trước khi lấy mẫu. Cửa sổ nhỏ có thể thiên lệch, không là mẫu đại diện
  được bảo đảm.
- **Selection theo run.** Phân biệt bitmap và ranh giới run thay vì coi mọi dòng
  sống sót tốn công như nhau.
- **Exact-filter cleanup.** Gọi quy tắc upstream để loại residual được xác nhận
  chính xác, không xóa điều kiện SQL theo kết quả mẫu.
- **Reader và coalescing.** Đặt batch ở FileScanConfig. Chỉ tăng ghép lô cho đầu
  ra thưa, giữ buffering upstream cho đầu ra dày để tránh sao chép dư.
- **Dynamic filter trong AND.** Ghép expression ID với join tạo bộ lọc, không dùng
  tên bảng hoặc mã truy vấn để chọn câu thắng.

Ở lượt chính cuối của T07, cả hai phương án vẫn có cùng mức byte quét do engine
báo cáo. V4 có lọc tại reader và không còn FilterExec dư phía sau. Số dòng reader
phát ra giảm, nhưng không được diễn giải thành đã tránh đọc đĩa tương ứng.
Kế hoạch và counters đầy đủ nằm trong notebook.

T12 vẫn là regression: gốc 29,550 ms, v4 30,450 ms. Trung vị thời gian lựa chọn
khoảng 2,16 ms. Pha thực thi giảm nhưng chưa bù được công việc dự đoán. Không
chỉ công bố pha thực thi để biến câu này thành một trường hợp thắng.

Một bản phát triển trước v4 cuối đã làm T11 chậm hơn khi tăng ghép lô cho đầu
ra dày. Phân tích counters dẫn tới quy tắc đầu ra thưa ở trên. Các đợt phát triển
vẫn giữ cục bộ, không dùng thay cho số liệu của bản đã khóa.

## Điều kiện, tính đúng và giới hạn

- Core và model khóa ở commit `9491cd6` trước hai đợt lặp. SHA256 model,
  executable, SQL và manifest có trong [metadata](results/2026-12-04-v4/environment.json).
- Manifest, SQL, số luồng và giới hạn RAM không đổi so với đợt v3. Không sinh
  lại hoặc đổi layout dữ liệu. TPC-H giữ **SF30, 179.998.372 dòng lineitem**.
- Bốn phương án cùng 4 threads. TPC-H 4096 MiB, Taxi 1024 MiB. Process mới mỗi
  lượt, thứ tự shuffle seed 42, không xóa cache OS. Đo tuần tự, không build đồng thời.
- Taxi có 768 lượt gồm warmup, tất cả đúng. TPC-H có 704 lượt, 640 lượt thành công
  đều đúng, 64 lỗi bộ nhớ ở Q18/Q21. Không có mismatch. Lỗi nêu reservation
  `HashJoinInput` không spill được trong memory pool 4 GiB. Không đổi RAM để
  tạo số đo thay thế trong biểu đồ này.
- SF30 và tháng Taxi 02 đã được xem khi phát triển v4, không là holdout độc lập.
  Chỉ có một máy và hệ số phát triển. Chưa chứng minh tối ưu toàn cục, tính mới
  hoặc sẵn sàng gửi upstream.
- Đã kiểm tra 21 test Rust, 19 test Python, Clippy, Ruff và notebook đủ 17 cell.
  Việc v4 thắng một nhóm query không có nghĩa mọi thành phần đều tốt hơn upstream.

## Xem và chạy lại

- [Notebook nguồn](../notebooks/03_Optimizer_v4_SF30.ipynb).
  Bản có output giữ cục bộ tại `results/03_Optimizer_v4_SF30.executed.ipynb`.
- [Thiết kế v4](optimizer-v4.md), [đọc mã](code-walkthrough.md),
  [cài đặt và lệnh chạy](../README.md), [quy trình đo](benchmark-protocol.md).
- [Từng lượt Taxi](results/2026-12-04-v4/taxi-2025-02-runs.csv),
  [từng lượt TPC-H](results/2026-12-04-v4/tpch-sf30-runs.csv), giữ cả warmup và lỗi.
- [Bảng thời gian Taxi](results/2026-12-04-v4/taxi-2025-02-latency.csv),
  [bảng thời gian TPC-H](results/2026-12-04-v4/tpch-sf30-latency.csv).
- [Khoảng tỷ số Taxi](results/2026-12-04-v4/taxi-2025-02-speedups.csv),
  [khoảng tỷ số TPC-H](results/2026-12-04-v4/tpch-sf30-speedups.csv).

Các tệp công bố đã bỏ đường dẫn cá nhân. Dữ liệu, binary, notebook có output,
log và kế hoạch đầy đủ vẫn nằm ngoài Git. Chưa push hoặc gửi PR upstream.
