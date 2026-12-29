-- One month of one dataset, by route.
SELECT pickup_location_id, dropoff_location_id, count(*) AS trips, sum(fare_amount) AS fares
FROM trips
WHERE dataset = 'fhvhv' AND year_month = '2026-02'
GROUP BY ALL
