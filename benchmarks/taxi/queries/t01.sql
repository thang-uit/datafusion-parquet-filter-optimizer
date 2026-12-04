-- Tổng số chuyến và tổng tiền: mốc đọc/tổng hợp, không có điều kiện lọc.
SELECT COUNT(*) AS trips, SUM(total_amount) AS total_revenue FROM trips;
