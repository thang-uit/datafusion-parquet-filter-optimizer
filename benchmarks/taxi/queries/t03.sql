-- Những chuyến có tiền cước rất cao; kiểm tra lọc chọn ít dòng.
SELECT COUNT(*) AS trips, SUM(tip_amount) AS tips
FROM trips WHERE fare_amount > 200;
