-- Điều kiện giữ lại phần lớn chuyến đi, nhằm quan sát chi phí lọc sớm.
SELECT COUNT(*) AS trips, SUM(total_amount) AS total_revenue
FROM trips WHERE fare_amount > 0;
