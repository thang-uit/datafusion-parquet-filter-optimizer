-- Báo cáo theo một điểm đón. Tên cột gốc được giữ nguyên chữ hoa/chữ thường.
SELECT COUNT(*) AS trips, SUM(total_amount) AS total_revenue, SUM(trip_distance) AS distance
FROM trips WHERE "PULocationID" = 132;
