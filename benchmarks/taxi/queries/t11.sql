-- Báo cáo nhiều chỉ tiêu giữ phần lớn chuyến, đối chứng bộ lọc dày.
SELECT
    count(*) AS trips,
    sum(total_amount) AS total_revenue,
    sum(tip_amount) AS tips,
    sum(tolls_amount) AS tolls,
    sum(extra) AS extra_charges,
    sum(mta_tax) AS taxes,
    sum(improvement_surcharge) AS improvement,
    sum(congestion_surcharge) AS congestion,
    sum(cbd_congestion_fee) AS cbd_fees,
    sum("Airport_fee") AS airport_fees,
    sum(trip_distance) AS distance
FROM trips
WHERE fare_amount > 0;
