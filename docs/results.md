# Current results / Kết quả hiện hành

## English

Measured on 4 December 2026 with **fixed-7-v1**, one frozen model and one binary.
Both workloads use seven measured repetitions, one warmup, four threads,
4096 MiB and a 180-second invocation timeout. Selection overhead is included.
The machine is an Apple M2 Pro with 16 GiB RAM. OS caches are not flushed.

| Workload | Complete pairs | Lower median | ≥5% reduction and ratio CI >1 | Slower median |
|---|---:|---:|---:|---:|
| TPC-H SF30 | 20/22 | 16 | 1 (Q17) | 4 |
| NYC Yellow Taxi 2025-02 | 12/12 | 11 | 6 (T01, T02, T07, T08, T09, T10) | 1 |

Q18 and Q21 fail with memory exhaustion in all three modes, including warmups.
They are retained and excluded from speedup aggregation, not counted as 0 ms.
All 768 successful invocations passed output validation. There are 48 recorded
resource errors, for a total of 816 invocations including warmups.

Q17 changes from **5200.254 to 2175.716 ms (−58.16%)**. Taxi T10 changes from
**21.734 to 13.856 ms (−36.25%)**. T12 regresses from 29.680 to 30.681 ms
(+3.38%): lower execution time does not repay selection/planning overhead.
No query reaches the predefined ≥5% regression plus ratio-CI-below-1 criterion.
This does not mean no regressions exist.

Compared with the **batch-only** control, only Q17 and Taxi T07–T10 meet the
practical-improvement criterion. T01 has no filter decision, so its benefit
must not be credited to filter placement. The geometric mean of default/new
ratios corresponds to 5.11% and 11.05% lower time over the complete TPC-H and
Taxi groups respectively. This is not a measured suite makespan.

Seven observations and bootstrap intervals are descriptive. The workloads were
seen during development; these are known-workload verification results, not
an independent holdout or proof of universal optimality.

### Evidence

- [TPC-H exact timing table](results/current/tpch/summary.csv), [all invocations](results/current/tpch/runs.csv), [paired intervals](results/current/tpch/paired-speedups.csv).
- [Taxi exact timing table](results/current/taxi/summary.csv), [all invocations](results/current/taxi/runs.csv), [paired intervals](results/current/taxi/paired-speedups.csv).
- Each folder includes anonymized environment, manifests, decisions, batch comparison and selected real plans.
- The sole notebook checks local protocol, model, manifests, binary and source hashes before displaying current results.

![TPC-H timing changes](results/current/tpch/latency-changes.png)

![Taxi timing changes](results/current/taxi/latency-changes.png)

## Tiếng Việt

Đo ngày 04/12/2026 với cùng **7 lượt chính, 1 warmup, 4 threads, 4096 MiB,
timeout 180 giây** cho hai bộ. Model và binary được khóa. Tổng thời gian đã gồm
đăng ký, lập kế hoạch, metadata, pilot, lựa chọn và thu đủ kết quả.

- TPC-H SF30: 16/20 câu hợp lệ có trung vị thấp hơn, nhưng chỉ Q17 đạt ngưỡng
  giảm ít nhất 5% kèm khoảng bootstrap tỷ số trên 1. Q18, Q21 thiếu bộ nhớ ở
  cả ba phương án. Giữ nguyên SF30 và công bố đầy đủ lỗi.
- Taxi: 11/12 câu có trung vị thấp hơn. Sáu câu T01, T02, T07, T08, T09, T10
  đạt ngưỡng thực tiễn. T12 tăng 3,38%, dù pha thực thi riêng thấp hơn.
- Khi đối chiếu với chỉ đổi batch, còn Q17 và T07–T10 đạt ngưỡng thực tiễn.
  Không được quy mọi mức tăng tốc cho mô hình vị trí lọc.
- 768 lượt thành công đều qua kiểm tra đáp án. 48 lượt lỗi tài nguyên vẫn được
  lưu. Số lượt trên gồm cả warmup. Không thay lỗi bằng thời gian 0.
- Khoảng bootstrap chỉ mô tả biến động của đợt này. Dữ liệu đã dùng phát triển
  nên cần đánh giá độc lập trước khi khẳng định khả năng tổng quát.

Nguồn số liệu: CSV và JSON đã ẩn đường dẫn máy cá nhân trong thư mục hiện hành.
Không trộn kết quả 15 lượt hoặc các model cũ vào bảng này.
