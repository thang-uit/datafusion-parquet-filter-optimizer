-- Kiểm tra đúng ngữ nghĩa SQL đối với giá trị thiếu.
SELECT COUNT(*) AS trips, SUM(total_amount) AS total_revenue
FROM trips WHERE passenger_count IS NULL;
