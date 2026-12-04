-- Báo cáo theo hình thức thanh toán trong một tuần.
SELECT payment_type, COUNT(*) AS trips, SUM(total_amount) AS total_revenue
FROM trips
WHERE tpep_pickup_datetime >= TIMESTAMP '2025-01-08 00:00:00'
  AND tpep_pickup_datetime < TIMESTAMP '2025-01-15 00:00:00'
GROUP BY payment_type ORDER BY payment_type;
