-- One pickup zone (JFK Airport) over all months: no layout can skip partitions here.
SELECT dataset, pickup_date, count(*) AS trips, avg(duration_seconds) AS avg_seconds
FROM trips
WHERE pickup_location_id = 132
GROUP BY ALL
