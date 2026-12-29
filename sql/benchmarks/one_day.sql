-- One day, by hour and zone. The month filter lets a monthly layout skip other months.
SELECT dataset, hour(pickup_at) AS pickup_hour, pickup_location_id, count(*) AS trips
FROM trips
WHERE year_month = '2026-03' AND pickup_date = DATE'2026-03-18'
GROUP BY ALL
