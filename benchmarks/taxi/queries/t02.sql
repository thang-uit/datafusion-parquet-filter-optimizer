-- Doanh thu trong một giờ cụ thể. Bộ đọc có thể tận dụng thống kê thời gian.
SELECT COUNT(*) AS trips, SUM(total_amount) AS total_revenue
FROM trips
WHERE tpep_pickup_datetime >= TIMESTAMP '2025-01-15 12:00:00'
  AND tpep_pickup_datetime < TIMESTAMP '2025-01-15 13:00:00';
