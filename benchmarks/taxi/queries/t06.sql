-- Kết hợp điều kiện trên hai cột số và chỉ tổng hợp một cột khác.
SELECT COUNT(*) AS trips, SUM(tip_amount) AS tips
FROM trips WHERE fare_amount BETWEEN 10 AND 20 AND trip_distance > 3;
